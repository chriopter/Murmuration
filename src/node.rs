use crate::{
    Config, Result, err,
    mesh::{
        Link, Links,
        wire::{
            Packet,
            mesh_server::{Mesh, MeshServer},
        },
    },
    stray::{Record, Row, Target},
    synchronized::{C, Command, Group, Store},
};
use futures_util::future::join_all;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::{BasicNode, raft::StreamAppendResult, storage::Snapshot};
use rusqlite::Connection;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tonic::{Request, Response, Status};
#[derive(Clone)]
pub struct Node(Arc<Inner>);
struct Inner {
    cfg: Config,
    peer: crate::Peer,
    bootstrap: bool,
    membership_lock: tokio::sync::Mutex<()>,
    links: Links,
    raft: Group,
    target: Mutex<Target>,
    parity_work: tokio::sync::Notify,
    seen: Mutex<BTreeMap<u64, (Instant, Duration)>>,
    distances: Mutex<BTreeMap<u64, BTreeMap<u64, Duration>>>,
    stop: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}
impl Node {
    pub async fn start(cfg: Config) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::from_listener(cfg, socket).await
    }
    pub async fn from_listener(cfg: Config, socket: TcpListener) -> Result<Self> {
        Self::launch(cfg, socket, None).await
    }
    pub async fn join(cfg: Config, token: &str) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::launch(cfg, socket, Some(token)).await
    }
    async fn launch(cfg: Config, socket: TcpListener, token: Option<&str>) -> Result<Self> {
        cfg.validate()?;
        let dir = &cfg.node.data_dir;
        std::fs::create_dir_all(dir)?;
        let identity = Arc::new(crate::auth::Identity::open(&dir.join(&cfg.node.key))?);
        let key = identity.key();
        let mut addr = socket.local_addr()?;
        if addr.ip().is_unspecified() {
            let own = cfg
                .cluster
                .seeds
                .iter()
                .find(|s| s.split('.').next() == Some(&cfg.node.id))
                .map(|s| s.as_str())
                .unwrap_or(&cfg.node.id);
            let host = own.rsplit_once(':').map_or(own, |(host, _)| host);
            addr = tokio::net::lookup_host((host, addr.port()))
                .await?
                .next()
                .ok_or_else(|| err("cannot resolve advertised node address"))?;
        }
        let peer = crate::Peer {
            id: crate::auth::node_id(&key),
            name: cfg.node.id.clone(),
            zone: cfg.node.zone.clone(),
            addr,
            key,
        };
        migrate_database(dir, "coordinated.db", "synchronized.db")?;
        migrate_database(dir, "roaming.db", "stray.db")?;
        migrate_database(dir, "partitioned.db", "stray.db")?;
        migrate_database(dir, "targeted.db", "stray.db")?;
        let c = Connection::open(dir.join("synchronized.db")).map_err(err)?;
        let store = Store::init(
            c,
            cfg.tables
                .iter()
                .filter(|(_, table)| matches!(table, crate::Table::Synced {}))
                .map(|(name, _)| name.clone())
                .collect(),
        )?;
        let saved = store.roster()?;
        let restarting = !saved.peers.is_empty() && token.is_none();
        if restarting && saved.removed.contains(&peer.key) {
            return Err(err(REMOVED));
        }
        if restarting {
            refresh_roster(&cfg, &peer, &identity, &store).await?;
        }
        if saved.peers.is_empty() || token.is_some() {
            let (roster, through) = if let Some(token) = token {
                use base64::Engine;
                let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(err)?;
                let (leader, secret): (crate::Peer, Vec<u8>) =
                    serde_json::from_slice(&bytes).map_err(err)?;
                if !saved.peers.is_empty() && !saved.peers.values().any(|p| p.key == leader.key) {
                    return Err(err("invite belongs to an unknown leader"));
                }
                let (r, index) = Link::new(&leader, &identity)?
                    .call("join", &(peer.clone(), secret))
                    .await?;
                tracing::info!(node=%peer.name, leader=%leader.name, "joined mesh");
                (r, Some(index))
            } else {
                let mut r = crate::synchronized::Roster::default();
                r.peers.insert(peer.id, peer.clone());
                (r, None)
            };
            store.seed(roster, through)?;
        }
        let roster = store.roster()?;
        if !roster.peers.get(&peer.id).is_some_and(|member| {
            member.key == peer.key && member.name == peer.name && member.addr == peer.addr
        }) {
            return Err(err(
                "local identity or address differs from admitted member",
            ));
        }
        let bootstrap = roster.peers.len() == 1;
        let tls = tokio_rustls::TlsAcceptor::from(identity.server(store.clone())?);
        let links = Links {
            store: store.clone(),
            identity,
            cache: Default::default(),
        };
        let target = Target::open(dir.clone())?;
        attached(dir)?;
        let settings = openraft::Config {
            cluster_name: "murmur".into(),
            heartbeat_interval: 100,
            election_timeout_min: 350,
            election_timeout_max: 700,
            ..Default::default()
        }
        .validate()
        .map_err(err)?;
        let raft = Group::new(
            peer.id,
            Arc::new(settings),
            links.clone(),
            store.clone(),
            store,
        )
        .await
        .map_err(err)?;
        let (stop, mut rx) = watch::channel(false);
        // Give configured peers the same three-second startup window as an observed peer.
        let seen = store_peers(&links)?
            .iter()
            .map(|p| (p.id, (Instant::now(), Duration::MAX)))
            .collect();
        let n = Self(Arc::new(Inner {
            cfg,
            peer,
            bootstrap,
            membership_lock: Default::default(),
            links,
            raft,
            target: Mutex::new(target),
            parity_work: Default::default(),
            seen: Mutex::new(seen),
            distances: Default::default(),
            stop,
            tasks: Mutex::new(vec![]),
        }));
        let service = MeshServer::new(n.clone());
        let server = tokio::spawn(async move {
            if let Err(e) = tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(incoming(socket, tls), async move {
                    let _ = rx.changed().await;
                })
                .await
            {
                tracing::error!(%e,"mesh server stopped")
            }
        });
        let bg = n.clone();
        let heart = tokio::spawn(async move { bg.heartbeat().await });
        let bg = n.clone();
        let maintenance = tokio::spawn(async move { bg.maintain().await });
        let bg = n.clone();
        let parity = tokio::spawn(async move { bg.apply_parity().await });
        n.0.tasks
            .lock()
            .unwrap()
            .extend([server, heart, maintenance, parity]);
        if restarting && !bootstrap {
            let confirmed = timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(leader) = n.leader() {
                        let check = if leader == n.id() {
                            n.confirm_member(n.id()).await
                        } else {
                            n.0.links.get(leader)?.call("confirm_member", &()).await
                        };
                        if let Ok(member) = check {
                            return if member { Ok(()) } else { Err(err(REMOVED)) };
                        }
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap_or_else(|_| Err(err("cannot confirm membership with the mesh leader")));
            if let Err(error) = confirmed {
                n.stop().await?;
                return Err(error);
            }
        }
        Ok(n)
    }
    pub fn id(&self) -> u64 {
        self.0.peer.id
    }
    pub fn connection(&self) -> Result<Connection> {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        let mut db = attached(&self.0.cfg.node.data_dir)?;
        db.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Insert { .. } | AuthAction::Update { .. } | AuthAction::Delete { .. }
                if ctx.database_name == Some("synchronized") =>
            {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }))
        .map_err(err)?;
        Ok(db)
    }
    pub fn leader(&self) -> Option<u64> {
        self.0.raft.metrics().borrow_watched().current_leader
    }
    pub fn live_members(&self) -> Vec<u64> {
        self.live()
    }
    fn live(&self) -> Vec<u64> {
        let Ok(roster) = self.0.links.store.roster() else {
            return vec![];
        };
        let seen = self.0.seen.lock().unwrap();
        roster
            .peers
            .keys()
            .copied()
            .filter(|id| {
                *id == self.id()
                    || seen
                        .get(id)
                        .is_some_and(|(last, _)| last.elapsed() < Duration::from_secs(3))
            })
            .collect()
    }
    pub fn holders(&self, addr: &str) -> Vec<u64> {
        self.placement(addr, &[])
    }
    fn placement(&self, addr: &str, aliases: &[String]) -> Vec<u64> {
        self.placement_on(addr, aliases, self.live())
    }
    fn placement_on(&self, addr: &str, aliases: &[String], live: Vec<u64>) -> Vec<u64> {
        let Some((table, value)) = addr.split_once('\0') else {
            return live.into_iter().take(2).collect();
        };
        let crate::Table::Stray { parity } = self.0.cfg.table(table) else {
            return live.into_iter().take(2).collect();
        };
        let Some(rule) = parity else { return live };
        let peers = store_peers(&self.0.links).unwrap_or_default();
        let homes: Vec<_> = std::iter::once(value)
            .chain(
                aliases
                    .iter()
                    .filter_map(|a| a.split_once('\0').map(|(_, v)| v)),
            )
            .filter(|_| rule.preferred_nodes.is_some())
            .map(|name| peers.iter().find(|p| p.name == name).map(|p| p.id))
            .collect();
        let distances = self.0.distances.lock().unwrap();
        let latency = |origin: Option<u64>, id: u64| {
            let rtt = match origin {
                Some(home) => distances
                    .get(&home)
                    .and_then(|d| d.get(&id))
                    .or_else(|| distances.get(&id)?.get(&home)),
                None => distances.values().filter_map(|d| d.get(&id)).min(),
            };
            rtt.copied().unwrap_or(Duration::MAX)
        };
        let mut candidates = live;
        candidates.sort_by_key(|id| {
            (
                homes
                    .iter()
                    .position(|h| *h == Some(*id))
                    .unwrap_or(usize::MAX),
                homes
                    .iter()
                    .map(|home| latency(*home, *id))
                    .min()
                    .unwrap_or_else(|| latency(None, *id)),
                *id,
            )
        });
        let required = rule.required_copies(peers.len(), homes.len());
        let zones = rule.min_zones.map_or(1, |n| n.get());
        let mut covered = BTreeSet::new();
        let mut dest = Vec::new();
        let zone = |id| {
            peers
                .iter()
                .find(|p| p.id == id)
                .map_or("", |p| p.zone.as_str())
        };
        while !candidates.is_empty() && (dest.len() < required || covered.len() < zones) {
            let index = if required.saturating_sub(dest.len())
                <= zones.saturating_sub(covered.len())
                && covered.len() < zones
            {
                candidates
                    .iter()
                    .position(|id| !covered.contains(zone(*id)))
                    .unwrap_or(0)
            } else {
                0
            };
            let id = candidates.remove(index);
            covered.insert(zone(id));
            dest.push(id);
        }
        dest
    }
    pub async fn put_stray(&self, table: &str, mut row: Row) -> Result<()> {
        let crate::Table::Stray { parity } = self.0.cfg.table(table) else {
            return Err(err("expected stray table"));
        };
        let mut addresses = Vec::new();
        if let Some(entries) = parity.as_ref().and_then(|p| p.preferred_nodes.as_ref()) {
            let peers = store_peers(&self.0.links)?;
            let values = serde_json::from_str::<serde_json::Value>(&row.value).ok();
            for column in entries {
                let field = values.as_ref().and_then(|v| v.get(column));
                let fixed = peers.iter().any(|p| p.name == *column);
                let value = if fixed {
                    if column == "id" || field.is_some() {
                        return Err(err(format!(
                            "ambiguous preferred_nodes entry {column}: both member and column"
                        )));
                    }
                    column
                } else if column == "id" {
                    &row.id
                } else {
                    field.and_then(|v| v.as_str()).ok_or_else(|| {
                        err(format!("missing string preferred_nodes column {column}"))
                    })?
                };
                addresses.push(format!("{table}\0{value}"));
            }
        } else {
            addresses.push(format!("{table}\0{}", row.id));
        }
        let addr = addresses.remove(0);
        addresses.retain(|a| a != &addr);
        addresses.sort();
        addresses.dedup();
        row.id = format!("{table}\0{}", row.id);
        let record = Record {
            addr,
            aliases: addresses,
            row,
            written: crate::stray::write_time(),
            deleted: None,
        };
        let mut holders = self.record_holders(&record);
        if holders.contains(&self.id()) {
            return self.first_copy(&record);
        }
        {
            let seen = self.0.seen.lock().unwrap();
            holders.sort_by_key(|id| seen.get(id).map_or(Duration::MAX, |(_, rtt)| *rtt));
        }
        let nearest = holders.first().ok_or_else(|| err("no valid holder"))?;
        self.0
            .links
            .get(*nearest)?
            .call("first_copy", &record)
            .await
    }
    async fn put_record(&self, record: &Record) -> Result<()> {
        let dest = loop {
            let dest = self.record_holders(record);
            self.check_placement(&dest, record)?;
            let mut unavailable = Vec::new();
            for &id in &dest {
                if id != self.id()
                    && self
                        .0
                        .links
                        .get(id)?
                        .call::<_, BTreeMap<u64, Duration>>("ping", &())
                        .await
                        .is_err()
                {
                    unavailable.push(id);
                }
            }
            if unavailable.is_empty() {
                break dest;
            }
            let mut seen = self.0.seen.lock().unwrap();
            for id in unavailable {
                seen.remove(&id);
            }
        };
        let mut inserted = Vec::new();
        for id in dest {
            let result = if id == self.id() {
                self.insert_copy(record)
            } else {
                match self.0.links.get(id) {
                    Ok(link) => link.call("insert_copy", record).await,
                    Err(e) => Err(e),
                }
            };
            match result {
                Ok(true) => inserted.push(id),
                Ok(false) => (),
                Err(error) => {
                    let tomb = Record::tomb(
                        (record.addr.clone(), record.aliases.clone()),
                        record.row.id.clone(),
                    );
                    self.replicate(&inserted, &tomb).await?;
                    return Err(error);
                }
            }
        }
        Ok(())
    }
    pub async fn stray_rows(&self, table: &str, key: &str) -> Result<Vec<Row>> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        self.rows(&format!("{table}\0{key}"))
            .await?
            .into_iter()
            .map(unqualify_row)
            .collect()
    }
    pub async fn delete_stray_returning(&self, table: &str, key: &str) -> Result<Option<Row>> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        self.delete_returning(&format!("{table}\0{key}"))
            .await?
            .map(unqualify_row)
            .transpose()
    }
    pub async fn delete_stray(&self, table: &str, id: &str) -> Result<()> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        self.delete(&format!("{table}\0{id}")).await
    }
    async fn heartbeat(&self) {
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        loop {
            timer.tick().await;
            let peers = store_peers(&self.0.links).unwrap_or_default();
            join_all(
                peers
                    .iter()
                    .filter(|p| p.id != self.id())
                    .map(|p| async move {
                        let start = Instant::now();
                        if let Ok(Ok(distances)) = timeout(Duration::from_millis(800), async {
                            self.0
                                .links
                                .get(p.id)?
                                .call::<_, BTreeMap<u64, Duration>>("ping", &())
                                .await
                        })
                        .await
                        {
                            let mut map = self.0.distances.lock().unwrap();
                            map.insert(p.id, distances);
                            let rtt = start.elapsed();
                            map.entry(self.id())
                                .or_default()
                                .entry(p.id)
                                .and_modify(|best| *best = (*best).min(rtt))
                                .or_insert(rtt);
                            self.0
                                .seen
                                .lock()
                                .unwrap()
                                .insert(p.id, (Instant::now(), rtt));
                        }
                    }),
            )
            .await;
        }
    }
    async fn maintain(&self) {
        let mut previous_leader = None;
        let mut repaired = BTreeSet::new();
        let mut last = Instant::now();
        loop {
            if self.0.bootstrap && matches!(self.0.raft.is_initialized().await, Ok(false)) {
                let _ = self
                    .0
                    .raft
                    .initialize(BTreeMap::from([(
                        self.id(),
                        BasicNode::new(self.0.peer.addr.to_string()),
                    )]))
                    .await;
            }
            let leader = self.leader();
            if leader != previous_leader {
                tracing::info!(?leader, "leader changed");
                previous_leader = leader;
            }
            if leader == Some(self.id())
                && let Err(e) = self.update_membership().await
            {
                tracing::debug!(%e,"membership pending");
            }
            let live = self.live().into_iter().collect();
            if live != repaired || last.elapsed() >= Duration::from_secs(3) {
                match self.repair().await {
                    Ok(()) => {
                        tracing::info!("stray repair complete");
                        repaired = live;
                        last = Instant::now()
                    }
                    Err(e) => tracing::debug!(%e,"repair pending"),
                }
            }
            if let Err(e) = self.0.target.lock().unwrap().expire() {
                tracing::error!(%e,"expire failed")
            }
            sleep(Duration::from_millis(350)).await;
        }
    }
    fn record_holders(&self, r: &Record) -> Vec<u64> {
        self.placement(&r.addr, &r.aliases)
    }
    fn first_copy(&self, record: &Record) -> Result<()> {
        self.0.target.lock().unwrap().merge(record, true)?;
        self.0.parity_work.notify_one();
        Ok(())
    }
    async fn apply_parity(&self) {
        loop {
            tokio::select! {
                _ = self.0.parity_work.notified() => (),
                _ = sleep(Duration::from_secs(1)) => (),
            }
            let pending = self.0.target.lock().unwrap().pending();
            if let Ok(records) = pending {
                for r in records {
                    let dest = self.record_holders(&r);
                    if self.copy_to(&dest, &r).await.is_ok()
                        && self.check_placement(&dest, &r).is_ok()
                    {
                        let _ = self.0.target.lock().unwrap().finish_parity(&r);
                    }
                }
            }
        }
    }
    async fn repair(&self) -> Result<()> {
        let records = self.0.target.lock().unwrap().scan(None, true, -1)?;
        let mut failure = None;
        for r in records {
            let dest = self.record_holders(&r);
            if let Err(e) = self.replicate(&dest, &r).await {
                failure = Some(e);
                continue;
            }
            if !dest.contains(&self.id()) && self.record_holders(&r) == dest {
                self.0.target.lock().unwrap().discard(&r)?;
            }
        }
        failure.map_or(Ok(()), Err)
    }
    async fn replicate(&self, dest: &[u64], r: &Record) -> Result<()> {
        self.check_placement(dest, r)?;
        self.copy_to(dest, r).await
    }
    async fn copy_to(&self, dest: &[u64], r: &Record) -> Result<()> {
        for result in join_all(dest.iter().map(|id| async move {
            if *id == self.id() {
                self.merge(r)
            } else {
                self.0.links.get(*id)?.call("merge", r).await
            }
        }))
        .await
        {
            result?
        }
        Ok(())
    }
    fn check_placement(&self, dest: &[u64], r: &Record) -> Result<()> {
        let required = match r.addr.split_once('\0').map(|(t, _)| self.0.cfg.table(t)) {
            Some(crate::Table::Stray { parity }) => {
                let peers = store_peers(&self.0.links)?;
                if let Some(rule) = parity {
                    let zones: BTreeSet<_> = peers
                        .iter()
                        .filter(|p| dest.contains(&p.id))
                        .map(|p| &p.zone)
                        .collect();
                    if r.deleted.is_none() && rule.min_zones.is_some_and(|n| zones.len() < n.get())
                    {
                        return Err(err("not enough distinct zones for configured replication"));
                    }
                    rule.required_copies(
                        peers.len(),
                        if rule.preferred_nodes.is_some() {
                            1 + r.aliases.len()
                        } else {
                            0
                        },
                    )
                } else {
                    peers.len()
                }
            }
            _ => 2,
        };
        if r.deleted.is_none() && dest.len() < required {
            return Err(err("not enough holders for configured replication"));
        }
        Ok(())
    }
    fn insert_copy(&self, r: &Record) -> Result<bool> {
        let mut target = self.0.target.lock().unwrap();
        let new = target.find_addr(&r.row.id)?.is_none();
        target.merge(r, false)?;
        Ok(new)
    }
    fn merge(&self, r: &Record) -> Result<()> {
        self.0.target.lock().unwrap().merge(r, false)
    }
    pub async fn put(&self, addr: &str, row: Row) -> Result<()> {
        self.put_record(&Record {
            addr: addr.into(),
            aliases: Vec::new(),
            row,
            written: crate::stray::write_time(),
            deleted: None,
        })
        .await
    }
    pub async fn rows(&self, addr: &str) -> Result<Vec<Row>> {
        let peers = store_peers(&self.0.links)?;
        let mut preferred = Vec::new();
        if let Some((table, key)) = addr.split_once('\0')
            && let crate::Table::Stray { parity: Some(rule) } = self.0.cfg.table(table)
            && let Some(entries) = &rule.preferred_nodes
        {
            // Only a unique-id lookup can finish early. An address or alias can
            // match additional rows still waiting for parity on another holder.
            let fixed = entries
                .iter()
                .all(|entry| peers.iter().any(|p| &p.name == entry));
            if fixed && !entries.iter().any(|entry| entry == key) {
                preferred.extend(
                    peers
                        .iter()
                        .filter(|p| entries.contains(&p.name))
                        .map(|p| p.id),
                );
            } else if entries.as_slice() == ["id"] {
                preferred.extend(peers.iter().filter(|p| p.name == key).map(|p| p.id));
            }
        }
        let query = |id| async move {
            self.0
                .links
                .get(id)?
                .call::<_, Vec<(Row, Option<i64>)>>("rows", &addr)
                .await
        };
        let mut replies = join_all(preferred.iter().copied().map(query)).await;
        if replies.is_empty()
            || !replies
                .iter()
                .all(|r| r.as_ref().is_ok_and(|rows| !rows.is_empty()))
        {
            replies.extend(
                join_all(
                    peers
                        .iter()
                        .filter(|p| !preferred.contains(&p.id))
                        .map(|p| query(p.id)),
                )
                .await,
            );
        }
        let mut rows = BTreeMap::new();
        let mut reachable = false;
        for reply in replies.into_iter().flatten() {
            reachable = true;
            for (row, dead) in reply {
                let entry = rows.entry(row.id.clone()).or_insert((row, None));
                entry.1 = entry.1.max(dead);
            }
        }
        if !reachable {
            return Err(err("no reachable peer"));
        }
        Ok(rows
            .into_values()
            .filter_map(|(r, dead)| dead.is_none().then_some(r))
            .collect())
    }
    async fn copies(&self, id: &str) -> Vec<(u64, (String, Vec<String>))> {
        let peers = self.live();
        let found = join_all(peers.iter().map(|peer| async move {
            self.0
                .links
                .get(*peer)?
                .call::<_, Option<(String, Vec<String>)>>("locate", &id)
                .await
        }))
        .await;
        peers
            .into_iter()
            .zip(found)
            .filter_map(|(peer, result)| result.ok().flatten().map(|address| (peer, address)))
            .collect()
    }
    pub async fn delete(&self, id: &str) -> Result<()> {
        let copies = self.copies(id).await;
        let (_, addr) = copies
            .first()
            .ok_or_else(|| err("row ID not found on reachable peers"))?;
        let tomb = Record::tomb(addr.clone(), id.into());
        let mut dest = self.record_holders(&tomb);
        dest.extend(copies.into_iter().map(|(peer, _)| peer));
        dest.sort_unstable();
        dest.dedup();
        self.replicate(&dest, &tomb).await
    }
    pub async fn delete_returning(&self, addr: &str) -> Result<Option<Row>> {
        let candidates = join_all(self.live().into_iter().map(|peer| async move {
            self.0
                .links
                .get(peer)?
                .call::<_, Option<(i64, String, String)>>("candidate", &addr)
                .await
        }))
        .await;
        if candidates.iter().all(Result::is_err) {
            return Err(err("no reachable peer"));
        }
        let Some((_, id, primary_addr)) = candidates
            .into_iter()
            .filter_map(|r| r.ok().flatten())
            .min()
        else {
            return Ok(None);
        };
        // Route every alias to the same live copy, even while placement is being repaired.
        let copies = self.copies(&id).await;
        let Some((first, _)) = copies.first() else {
            return Ok(None);
        };
        let home = primary_addr.split_once('\0').and_then(|(_, name)| {
            store_peers(&self.0.links)
                .ok()?
                .into_iter()
                .find(|p| p.name == name)
                .map(|p| p.id)
        });
        let primary = home
            .filter(|p| copies.iter().any(|(id, _)| id == p))
            .unwrap_or(*first);
        self.0
            .links
            .get(primary)?
            .call("claim", &(primary_addr, id))
            .await
    }
    async fn claim(&self, addr: &str, id: &str) -> Result<Option<Row>> {
        let row = self
            .0
            .target
            .lock()
            .unwrap()
            .delete_returning(addr, Some(id))?;
        if row.is_some() {
            self.delete(id).await?;
        }
        Ok(row)
    }
    async fn command(&self, cmd: Command) -> Result<bool> {
        let leader = self
            .leader()
            .ok_or_else(|| err("leader election in progress"))?;
        if leader == self.id() {
            self.write(cmd).await
        } else {
            self.0.links.get(leader)?.call("write", &cmd).await
        }
    }
    async fn write(&self, cmd: Command) -> Result<bool> {
        if let Command::Sql(sql, args) = &cmd {
            self.0.links.store.validate_sql(sql, args.len())?;
        }
        Ok(self.0.raft.client_write(cmd).await.map_err(err)?.data)
    }
    /// Execute a synced INSERT, UPDATE or DELETE with positional text parameters.
    pub async fn execute_synced(&self, sql: &str, params: &[&str]) -> Result<()> {
        let cmd = Command::Sql(sql.into(), params.iter().map(|v| (*v).into()).collect());
        if self.command(cmd).await? {
            Ok(())
        } else {
            Err(err("synced table constraint violation"))
        }
    }
    pub async fn insert_unique(&self, key: &str, value: &str) -> Result<bool> {
        self.command(Command::Insert(key.into(), value.into(), None))
            .await
    }
    pub async fn insert_unique_row(&self, row: Row) -> Result<bool> {
        self.command(Command::Insert(row.id, row.value, row.blob))
            .await
    }
    pub async fn update_synchronized_row(&self, row: Row) -> Result<bool> {
        self.command(Command::UpdateRow(row)).await
    }
    pub async fn update_synchronized(&self, key: &str, value: &str) -> Result<bool> {
        self.command(Command::Update(key.into(), value.into()))
            .await
    }
    pub async fn leave(&self) -> Result<()> {
        if self.leader() == Some(self.id()) {
            let live = self.live();
            let next = self
                .0
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership()
                .voter_ids()
                .find(|id| *id != self.id() && live.contains(id))
                .ok_or_else(|| err("no successor"))?;
            self.0
                .raft
                .trigger()
                .transfer_leader(next)
                .await
                .map_err(err)?;
            timeout(Duration::from_secs(5), async {
                loop {
                    if self.leader().is_some_and(|id| id != self.id()) {
                        break;
                    }
                    sleep(Duration::from_millis(25)).await
                }
            })
            .await
            .map_err(err)?;
        }
        let _ = timeout(Duration::from_secs(3), self.handoff()).await;
        self.stop().await
    }
    async fn handoff(&self) -> Result<()> {
        let peers: Vec<_> = self
            .live()
            .into_iter()
            .filter(|id| *id != self.id())
            .collect();
        join_all(
            peers.iter().map(|id| async move {
                self.0.links.get(*id)?.call::<_, ()>("leaving", &()).await
            }),
        )
        .await;
        let mut slot = 0;
        loop {
            let next = self.0.target.lock().unwrap().next_after(slot)?;
            let Some((k, record)) = next else {
                return Ok(());
            };
            slot = k;
            for id in self.placement_on(&record.addr, &record.aliases, peers.clone()) {
                if let Ok(link) = self.0.links.get(id) {
                    let _ = link.call::<_, ()>("first_copy", &record).await;
                }
            }
            tokio::task::yield_now().await;
        }
    }
    /// Stop without requesting a leadership transfer.
    pub async fn stop(&self) -> Result<()> {
        self.0.stop.send_replace(true);
        let tasks = std::mem::take(&mut *self.0.tasks.lock().unwrap());
        for t in tasks {
            t.abort();
            let _ = t.await;
        }
        self.0.raft.shutdown().await.map_err(err)
    }
}
fn migrate_database(dir: &std::path::Path, old: &str, new: &str) -> Result<()> {
    let old = dir.join(old);
    let new = dir.join(new);
    if old.exists() && !new.exists() {
        let db = Connection::open(&old).map_err(err)?;
        let busy: i64 = db
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
            .map_err(err)?;
        if busy != 0 {
            return Err(err("old database is busy"));
        }
        drop(db);
        std::fs::rename(old, new)?;
    }
    Ok(())
}

fn attached(dir: &Path) -> Result<Connection> {
    let mut c = Connection::open_in_memory().map_err(err)?;
    for name in ["synchronized", "stray", "local"] {
        let path = dir.join(format!("{name}.db"));
        c.execute(
            &format!("ATTACH DATABASE ? AS \"{name}\""),
            [path.to_str().ok_or_else(|| err("non-UTF8 path"))?],
        )
        .map_err(err)?;
    }
    // Local SQL readers share the replicated database. Writes enter through execute_synced.
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    c.authorizer(Some(|ctx: AuthContext<'_>| {
        if ctx.database_name == Some("synchronized")
            && matches!(
                ctx.action,
                AuthAction::Insert { .. }
                    | AuthAction::Update { .. }
                    | AuthAction::Delete { .. }
                    | AuthAction::AlterTable { .. }
            )
        {
            Authorization::Deny
        } else {
            Authorization::Allow
        }
    }))
    .map_err(err)?;
    Ok(c)
}
#[tonic::async_trait]
impl Mesh for Node {
    async fn call(&self, req: Request<Packet>) -> std::result::Result<Response<Packet>, Status> {
        use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
        let certs = req
            .extensions()
            .get::<TlsConnectInfo<TcpConnectInfo>>()
            .and_then(|i| i.peer_certs())
            .ok_or_else(|| Status::unauthenticated("missing certificate"))?;
        let key = crate::auth::public(
            certs
                .first()
                .ok_or_else(|| Status::unauthenticated("missing certificate"))?,
        )
        .map_err(|e| Status::unauthenticated(e.to_string()))?;
        let p = req.into_inner();
        if p.method == "join" {
            let (peer, secret): (crate::Peer, Vec<u8>) = serde_json::from_slice(&p.data)
                .map_err(|_| Status::invalid_argument("invalid join"))?;
            if peer.key != key || peer.id != crate::auth::node_id(&key) {
                return Err(Status::permission_denied("identity mismatch"));
            }
            let peers = self
                .admit(peer, secret)
                .await
                .map_err(|e| Status::permission_denied(e.to_string()))?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data: serde_json::to_vec(&peers).unwrap(),
            }));
        }
        if matches!(p.method.as_str(), "membership" | "confirm_member") {
            let store = &self.0.links.store;
            let roster = store
                .roster()
                .map_err(|e| Status::internal(e.to_string()))?;
            let id = crate::auth::node_id(&key);
            let member = roster.peers.get(&id).is_some_and(|p| p.key == key);
            if !member && !roster.removed.contains(&key) {
                return Err(Status::permission_denied("unknown member"));
            }
            let data = if p.method == "membership" {
                let state = if member {
                    if let Ok(link) = self.0.links.get(id) {
                        link.mark_returning();
                    }
                    Some(
                        store
                            .admission()
                            .map_err(|e| Status::unavailable(e.to_string()))?,
                    )
                } else {
                    None
                };
                serde_json::to_vec(&state)
            } else {
                serde_json::to_vec(
                    &self
                        .confirm_member(id)
                        .await
                        .map_err(|e| Status::unavailable(e.to_string()))?,
                )
            }
            .map_err(|e| Status::internal(e.to_string()))?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data,
            }));
        }
        if !self
            .0
            .links
            .store
            .roster()
            .is_ok_and(|r| r.peers.values().any(|p| p.key == key))
        {
            return Err(Status::permission_denied("unknown member"));
        }

        let data = self
            .dispatch(&p, crate::auth::node_id(&key))
            .await
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        Ok(Response::new(Packet {
            method: String::new(),
            data,
        }))
    }
}
impl Node {
    async fn confirm_member(&self, id: u64) -> Result<bool> {
        self.0
            .raft
            .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
            .await
            .map_err(err)?;
        Ok(self.0.links.store.roster()?.peers.contains_key(&id))
    }
    async fn dispatch(&self, p: &Packet, sender: u64) -> Result<Vec<u8>> {
        if *self.0.stop.borrow() {
            return Err(err("node stopped"));
        }
        macro_rules! arg {
            () => {
                serde_json::from_slice(&p.data).map_err(err)?
            };
        }
        macro_rules! reply {
            ($e:expr) => {
                serde_json::to_vec(&$e).map_err(err)
            };
        }
        let raft = &self.0.raft;
        match p.method.as_str() {
            "leaving" => {
                self.0.links.get(sender)?.mark_leaving();
                self.0.seen.lock().unwrap().remove(&sender);
                reply!(())
            }
            "ping" => reply!(
                self.0
                    .distances
                    .lock()
                    .unwrap()
                    .get(&self.id())
                    .cloned()
                    .unwrap_or_default()
            ),
            "append" => {
                let r: StreamAppendResult<C> = raft
                    .append_entries(arg!())
                    .await
                    .map_err(err)?
                    .map_err(Into::into);
                reply!(r)
            }
            "vote" => reply!(raft.vote(arg!()).await.map_err(err)?),
            "prevote" => reply!(raft.pre_vote(arg!()).await.map_err(err)?),
            "transfer" => reply!(raft.handle_transfer_leader(arg!()).await.map_err(err)?),
            "snapshot" => {
                let (v, meta, snapshot) = arg!();
                reply!(
                    raft.install_full_snapshot(v, Snapshot { meta, snapshot })
                        .await
                        .map_err(err)?
                )
            }
            "invite" => reply!(self.issue_invite().await?),
            "write" => {
                let cmd = arg!();
                if !matches!(
                    cmd,
                    Command::Sql(..)
                        | Command::Insert(..)
                        | Command::Update(..)
                        | Command::UpdateRow(_)
                ) {
                    return Err(err("invalid write"));
                }
                reply!(self.write(cmd).await?)
            }
            "first_copy" => reply!(self.first_copy(&arg!())?),
            "insert_copy" => reply!(self.insert_copy(&arg!())?),
            "remove" => reply!(
                self.remove_member(serde_json::from_slice::<&str>(&p.data).map_err(err)?)
                    .await?
            ),
            "merge" => {
                self.merge(&arg!())?;
                reply!(())
            }
            "rows" => {
                let addr: String = arg!();
                let rows: Vec<_> = self
                    .0
                    .target
                    .lock()
                    .unwrap()
                    .scan(Some(&addr), true, -1)?
                    .into_iter()
                    .map(|r| (r.row, r.deleted))
                    .collect();
                reply!(rows)
            }
            "claim" => {
                let (addr, id): (String, String) = arg!();
                reply!(self.claim(&addr, &id).await?)
            }
            "locate" => {
                let id: String = arg!();
                reply!(self.0.target.lock().unwrap().find_addr(&id)?)
            }
            "candidate" => {
                let addr: String = arg!();
                reply!(self.0.target.lock().unwrap().candidate(&addr)?)
            }
            _ => Err(err("unknown method")),
        }
    }
}

const REMOVED: &str = "removed from the mesh; join again with a new token";

// Seeds are alternate endpoints, not trust anchors. Authenticate each against
// an admitted key before accepting its committed membership information.
async fn refresh_roster(
    cfg: &Config,
    me: &crate::Peer,
    identity: &crate::auth::Identity,
    store: &Store,
) -> Result<()> {
    let saved = store.roster()?;
    let mut endpoints = Vec::new();
    for seed in &cfg.cluster.seeds {
        if let Ok(addrs) = tokio::net::lookup_host(seed).await {
            endpoints.extend(addrs.filter(|addr| *addr != me.addr));
        }
    }
    let mut contacts = Vec::new();
    for peer in saved.peers.values().filter(|p| p.id != me.id) {
        let mut addresses = endpoints.iter().copied().collect::<BTreeSet<_>>();
        addresses.insert(peer.addr);
        for addr in addresses {
            let mut p = peer.clone();
            p.addr = addr;
            contacts.push(p);
        }
    }
    let replies = join_all(contacts.iter().map(|p| async {
        timeout(Duration::from_secs(2), async {
            Link::new(p, identity)?
                .call::<_, Option<(crate::synchronized::Roster, u64)>>("membership", &())
                .await
        })
        .await
        .ok()?
        .ok()
    }))
    .await;
    let mut newest = None;
    for reply in replies.into_iter().flatten() {
        let Some((roster, index)) = reply else {
            return Err(err(REMOVED));
        };
        if newest.as_ref().is_none_or(|(_, i)| index > *i) {
            newest = Some((roster, index));
        }
    }
    if let Some((roster, index)) = newest
        && index >= store.membership_index()?
    {
        store.seed(roster, Some(index))?;
    }
    Ok(())
}

fn store_peers(links: &Links) -> Result<Vec<crate::Peer>> {
    Ok(links.store.roster()?.peers.into_values().collect())
}
fn incoming(
    socket: TcpListener,
    tls: tokio_rustls::TlsAcceptor,
) -> impl futures_util::Stream<Item = Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>>>
{
    use futures_util::StreamExt;
    tokio_stream::wrappers::TcpListenerStream::new(socket)
        .map(move |tcp| {
            let tls = tls.clone();
            async move {
                let tcp = tcp?;
                tcp.set_nodelay(true)?;
                timeout(Duration::from_secs(5), tls.accept(tcp))
                    .await
                    .map_err(err)?
            }
        })
        .buffer_unordered(128)
        .filter_map(|r| async move { r.ok().map(Ok) })
}
impl Node {
    async fn update_membership(&self) -> Result<()> {
        let _guard = self.0.membership_lock.lock().await;
        let mut peers = store_peers(&self.0.links)?;
        {
            let seen = self.0.seen.lock().unwrap();
            peers.sort_by_key(|p| seen.get(&p.id).map_or(Duration::MAX, |(_, rtt)| *rtt));
        }
        let m = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        for p in &peers {
            if m.membership().get_node(&p.id).is_none() {
                self.0
                    .raft
                    .add_learner(p.id, BasicNode::new(p.addr.to_string()), false)
                    .await
                    .map_err(err)?;
                return Ok(());
            }
        }
        let live = self.live();
        let mut voters: BTreeSet<_> = m
            .membership()
            .voter_ids()
            .filter(|id| peers.iter().any(|p| p.id == *id))
            .collect();
        for p in peers {
            if voters.len() >= self.0.cfg.cluster.voters {
                break;
            }
            if live.contains(&p.id) {
                voters.insert(p.id);
            }
        }
        if !voters.is_empty() && voters != m.membership().voter_ids().collect() {
            self.0
                .raft
                .change_membership(voters, false)
                .await
                .map_err(err)?;
        }
        Ok(())
    }
    pub async fn invite(&self) -> Result<String> {
        let leader = self
            .leader()
            .ok_or_else(|| err("leader election in progress"))?;
        if leader == self.id() {
            self.issue_invite().await
        } else {
            self.0.links.get(leader)?.call("invite", &()).await
        }
    }
    async fn issue_invite(&self) -> Result<String> {
        use base64::Engine;
        let secret = crate::auth::secret()?;
        self.write(Command::Invite(crate::auth::hash(&secret)))
            .await?;
        Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&(self.0.peer.clone(), secret)).map_err(err)?))
    }
    async fn admit(
        &self,
        peer: crate::Peer,
        secret: Vec<u8>,
    ) -> Result<(crate::synchronized::Roster, u64)> {
        let signature = self.0.links.identity.sign(&peer)?;
        if !self
            .write(Command::Admit {
                peer,
                signature,
                signer: self.id(),
                token: crate::auth::hash(&secret),
            })
            .await?
        {
            return Err(err("invalid invite or existing member"));
        }
        tracing::info!("member joined");
        self.0.links.store.admission()
    }
    pub async fn remove(&self, name: &str) -> Result<()> {
        let leader = self
            .leader()
            .ok_or_else(|| err("leader election in progress"))?;
        if leader != self.id() {
            return self.0.links.get(leader)?.call("remove", &name).await;
        }
        self.remove_member(name).await
    }
    async fn remove_member(&self, name: &str) -> Result<()> {
        let _guard = self.0.membership_lock.lock().await;
        let peer = store_peers(&self.0.links)?
            .into_iter()
            .find(|p| p.name == name)
            .ok_or_else(|| err("unknown member"))?;
        if peer.id == self.id() {
            return Err(err("transfer leadership before removing this node"));
        }
        let current = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        if current.membership().voter_ids().any(|id| id == peer.id) {
            let voters: BTreeSet<_> = current
                .membership()
                .voter_ids()
                .filter(|id| *id != peer.id)
                .collect();
            self.0
                .raft
                .change_membership(voters, false)
                .await
                .map_err(err)?;
        }
        self.0
            .raft
            .change_membership(
                openraft::impls::ChangeMembers::RemoveNodes(BTreeSet::from([peer.id])),
                false,
            )
            .await
            .map_err(err)?;
        if !self.write(Command::Remove(peer.id)).await? {
            return Err(err("member already removed"));
        }
        Ok(())
    }
}

fn unqualify_row(mut row: Row) -> Result<Row> {
    row.id = row
        .id
        .split_once('\0')
        .ok_or_else(|| err("invalid table row id"))?
        .1
        .to_owned();
    Ok(row)
}
