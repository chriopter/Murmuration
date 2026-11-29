use crate::{
    Config, Result, err,
    mesh::{
        Link, Links,
        wire::{
            Packet,
            mesh_server::{Mesh, MeshServer},
        },
    },
    stray::{CopyAck, Record, Row, Target},
    synchronized::{C, Command, Group, Store},
};
use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};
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
#[derive(Debug, PartialEq)]
pub struct StrayQueryResult {
    pub rows: Vec<Row>,
    pub complete: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Member {
    pub id: u64,
    pub name: String,
    pub zone: String,
    pub live: bool,
}
#[derive(Clone)]
pub struct Node(Arc<Inner>);
struct Inner {
    cfg: Config,
    peer: crate::Peer,
    bootstrap: bool,
    sql_lock: tokio::sync::Mutex<()>,
    membership_lock: tokio::sync::Mutex<()>,
    links: Links,
    raft: Group,
    target: Mutex<Target>,
    parity_work: tokio::sync::Notify,
    seen: Mutex<BTreeMap<u64, (Instant, Duration)>>,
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
        let store = Store::init(c, Connection::open(dir.join("app.db")).map_err(err)?)?;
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
        let target = Target::open(dir.clone(), &cfg.tables, store.events().clone())?;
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
            sql_lock: Default::default(),
            membership_lock: Default::default(),
            links,
            raft,
            target: Mutex::new(target),
            parity_work: Default::default(),
            seen: Mutex::new(seen),
            stop,
            tasks: Mutex::new(vec![]),
        }));
        // Snapshot and attachment requests can exceed tonic's default 4 MiB limit.
        let service = MeshServer::new(n.clone()).max_decoding_message_size(u32::MAX as usize);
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
    /// Receive committed row arrivals and removals on this node. On
    /// broadcast::error::RecvError::Lagged, re-query the table to recover missed changes.
    pub fn subscribe(&self, table: &str) -> tokio::sync::broadcast::Receiver<crate::RowEvent> {
        if matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            let _target = self.0.target.lock().unwrap();
            self.0.links.store.events().subscribe(table)
        } else {
            self.0.links.store.subscribe(table)
        }
    }
    pub fn id(&self) -> u64 {
        self.0.peer.id
    }
    pub fn connection(&self) -> Result<Connection> {
        attached(&self.0.cfg.node.data_dir)
    }
    pub fn leader(&self) -> Option<u64> {
        self.0.raft.metrics().borrow_watched().current_leader
    }
    pub fn live_members(&self) -> Vec<u64> {
        self.live()
    }
    fn live(&self) -> Vec<u64> {
        self.members()
            .into_iter()
            .filter(|p| p.live)
            .map(|p| p.id)
            .collect()
    }
    /// Registered members, including those currently unreachable.
    pub fn members(&self) -> Vec<Member> {
        let peers = store_peers(&self.0.links).unwrap_or_default();
        let seen = self.0.seen.lock().unwrap();
        peers
            .into_iter()
            .map(|p| Member {
                id: p.id,
                name: p.name,
                zone: p.zone,
                live: p.id == self.id()
                    || seen
                        .get(&p.id)
                        .is_some_and(|(last, _)| last.elapsed() < Duration::from_secs(3)),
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
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return live.into_iter().take(2).collect();
        };
        let Some(rule) = parity else { return live };
        let peers = store_peers(&self.0.links).unwrap_or_default();
        let values: Vec<_> = std::iter::once(value)
            .chain(
                aliases
                    .iter()
                    .filter_map(|a| a.split_once('\0').map(|(_, v)| v)),
            )
            .collect();
        let homes: Vec<_> = values
            .iter()
            .filter(|_| rule.preferred_nodes.is_some())
            .map(|name| peers.iter().find(|p| p.name == **name).map(|p| p.id))
            .collect();
        let mut candidates = live;
        candidates.sort_by_cached_key(|id| {
            let name = peers
                .iter()
                .find(|p| p.id == *id)
                .map_or("", |p| p.name.as_str());
            let key = serde_json::to_vec(&(&values, name)).expect("string tuple");
            (
                homes
                    .iter()
                    .position(|h| *h == Some(*id))
                    .unwrap_or(usize::MAX),
                std::cmp::Reverse(crate::auth::hash(&key)),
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
        while !candidates.is_empty()
            && (dest.len() < required
                || covered.len() < zones
                || homes.contains(&Some(candidates[0])))
        {
            let index = if !homes.contains(&Some(candidates[0]))
                && required.saturating_sub(dest.len()) <= zones.saturating_sub(covered.len())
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
    pub async fn put_stray(&self, table: &str, row: Row) -> Result<()> {
        self.put_stray_source(table, row, None).await
    }
    pub async fn put_stray_reader(
        &self,
        table: &str,
        row: Row,
        mut reader: impl tokio::io::AsyncRead + Unpin,
    ) -> Result<()> {
        if row.blob.is_some() {
            return Err(err("two file sources"));
        }
        let tmp = tempfile::NamedTempFile::new_in(&self.0.cfg.node.data_dir)?;
        let mut file = tokio::fs::File::from_std(tmp.reopen()?);
        tokio::io::copy(&mut reader, &mut file).await?;
        tokio::io::AsyncWriteExt::flush(&mut file).await?;
        self.put_stray_source(table, row, Some(tmp.path().to_owned()))
            .await
    }
    async fn put_stray_source(
        &self,
        table: &str,
        mut row: Row,
        path: Option<std::path::PathBuf>,
    ) -> Result<()> {
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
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
            path,
            addr,
            aliases: addresses,
            row,
            written: crate::stray::write_time(),
            deleted: None,
        };
        let holders = self.record_holders(&record);
        if holders.contains(&self.id()) {
            self.first_copy(&record)?;
        } else {
            let nearest = {
                let seen = self.0.seen.lock().unwrap();
                holders
                    .iter()
                    .copied()
                    .min_by_key(|id| seen.get(id).map_or(Duration::MAX, |(_, rtt)| *rtt))
            }
            .ok_or_else(|| err("no valid holder"))?;
            self.0
                .links
                .get(nearest)?
                .copy_record::<()>("first_copy", &record)
                .await?;
        }
        Ok(())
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
                    Ok(link) => link.copy_record("insert_copy", record).await,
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
    /// Release this node's copy of an immutable stray ID, including future repairs.
    pub fn forget_local(&self, table: &str, id: &str) -> Result<()> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        self.0
            .target
            .lock()
            .unwrap()
            .discard(&format!("{table}\0{id}"), None, true)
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
                        if let Ok(Ok(_)) = timeout(Duration::from_millis(800), async {
                            self.0
                                .links
                                .get(p.id)?
                                .call::<_, BTreeMap<u64, Duration>>("ping", &())
                                .await
                        })
                        .await
                        {
                            let rtt = start.elapsed();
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
        self.0
            .target
            .lock()
            .unwrap()
            .merge(record, true)?
            .require_stored()?;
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
        let records = self.0.target.lock().unwrap().records()?;
        let mut failure = None;
        for r in records {
            let dest = self.record_holders(&r);
            match self.replicate(&dest, &r).await {
                Ok(true) => (),
                Ok(false) => continue, // Every destination intentionally released this ID.
                Err(e) => {
                    failure = Some(e);
                    continue;
                }
            }
            if !dest.contains(&self.id()) && self.record_holders(&r) == dest {
                self.0
                    .target
                    .lock()
                    .unwrap()
                    .discard(&r.row.id, r.deleted, false)?;
            }
        }
        failure.map_or(Ok(()), Err)
    }
    async fn replicate(&self, dest: &[u64], r: &Record) -> Result<bool> {
        self.check_placement(dest, r)?;
        self.copy_to(dest, r).await
    }
    async fn copy_to(&self, dest: &[u64], r: &Record) -> Result<bool> {
        let mut stored = false;
        let mut failure = None;
        for &id in dest {
            let result = if id == self.id() {
                self.merge(r)
            } else {
                match self.0.links.get(id) {
                    Ok(link) => link.copy_record("merge", r).await,
                    Err(e) => Err(e),
                }
            };
            match result {
                Ok(CopyAck::Stored) => stored = true,
                Ok(CopyAck::Released) => (),
                Err(e) => failure = Some(e),
            }
        }
        failure.map_or(Ok(stored), Err)
    }
    fn check_placement(&self, dest: &[u64], r: &Record) -> Result<()> {
        let required = match r.addr.split_once('\0').map(|(t, _)| self.0.cfg.table(t)) {
            Some(crate::Table::Stray { parity, .. }) => {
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
        target.merge(r, false)?.require_stored()?;
        Ok(new)
    }
    fn merge(&self, r: &Record) -> Result<CopyAck> {
        self.0.target.lock().unwrap().merge(r, false)
    }
    pub async fn put(&self, addr: &str, row: Row) -> Result<()> {
        self.put_record(&Record {
            path: None,
            addr: addr.into(),
            aliases: Vec::new(),
            row,
            written: crate::stray::write_time(),
            deleted: None,
        })
        .await
    }
    async fn visit_peer(
        &self,
        peer: u64,
        query: &crate::query::Query,
        mut visit: impl FnMut(crate::query::Hit) -> Result<()>,
    ) -> Result<()> {
        use tokio::io::AsyncBufReadExt;
        let packet = Packet {
            method: String::new(),
            data: serde_json::to_vec(query).map_err(err)?,
        };
        let offline = |e| std::io::Error::new(std::io::ErrorKind::NotConnected, e);
        let status = |e: Status| match e.code() {
            tonic::Code::Unavailable | tonic::Code::Cancelled | tonic::Code::DeadlineExceeded => {
                offline(e.to_string())
            }
            _ => err(e),
        };
        let stream = self
            .0
            .links
            .get(peer)
            .map_err(|e| offline(e.to_string()))?
            .client()
            .map_err(|e| offline(e.to_string()))?
            .query(packet)
            .await
            .map_err(status)?
            .into_inner();
        use futures_util::TryStreamExt;
        let mut lines = tokio_util::io::StreamReader::new(
            stream
                .map_ok(|p| tonic::codegen::Bytes::from(p.data))
                .map_err(status),
        )
        .lines();
        while let Some(line) = lines.next_line().await? {
            visit(serde_json::from_str(&line).map_err(err)?)?;
        }
        Ok(())
    }
    /// Filter the declared SQL columns on their holders. A missing preferred
    /// node yields the rows available on live replicas with complete = false.
    pub async fn query_stray(
        &self,
        table: &str,
        where_sql: &str,
        params: &[crate::Value],
        order_by: &str,
        limit: usize,
    ) -> Result<StrayQueryResult> {
        use crate::query::Query;
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return Err(err("expected stray table"));
        };
        let preferred = parity
            .as_ref()
            .and_then(|p| p.preferred_nodes.as_deref())
            .unwrap_or_default();
        let roster = store_peers(&self.0.links)?;
        let pins = crate::query::pinned(where_sql, params, preferred, &roster);
        let live = self.live();
        let mut complete = if pins.is_empty() {
            live.len() == roster.len()
        } else {
            pins.iter().all(|p| live.contains(p))
        };
        let mut peers = if pins.is_empty() || !complete {
            live.clone()
        } else {
            pins.clone()
        };
        let limit = i64::try_from(limit).map_err(err)?;
        let query = |take| Query::Sql {
            table: table.into(),
            predicate: if where_sql.is_empty() { "1" } else { where_sql }.into(),
            params: params.iter().cloned().map(crate::value::Bound).collect(),
            order: if order_by.is_empty() { "id" } else { order_by }.into(),
            take,
        };
        if pins.is_empty() && limit > 0 && crate::query::exact_id(where_sql, params) {
            let row = self.first_row(&query(1)).await?;
            return Ok(StrayQueryResult {
                rows: row.into_iter().collect(),
                complete,
            });
        }
        let mut unavailable = BTreeSet::new();
        if let [home] = pins.as_slice()
            && complete
        {
            let mut rows = Vec::new();
            match self
                .visit_peer(*home, &query(limit), |hit| {
                    if hit.deleted.is_none() {
                        rows.push(unqualify_row(hit.row())?);
                    }
                    Ok(())
                })
                .await
            {
                Ok(()) if !rows.is_empty() || limit == 0 => {
                    return Ok(StrayQueryResult { rows, complete });
                }
                Ok(()) => peers = live.clone(),
                Err(e) if e.kind() == std::io::ErrorKind::NotConnected => {
                    complete = false;
                    unavailable.insert(*home);
                    peers = live.iter().copied().filter(|id| id != home).collect();
                }
                Err(e) => return Err(e),
            }
        }
        let mut take = limit;
        loop {
            let db = Connection::open_in_memory().map_err(err)?;
            db.execute_batch(
                "CREATE TABLE records(id TEXT PRIMARY KEY,blob INTEGER,deleted INTEGER); BEGIN",
            )
            .map_err(err)?;
            let relation = self.0.target.lock().unwrap().query_workspace(&db, table)?;
            let db = Mutex::new(db);
            let request = query(take);
            let fetch = |peer| {
                let (db, relation, request) = (&db, &relation, &request);
                async move {
                    let mut count = 0;
                    self.visit_peer(peer, request, |hit| {
                        let db = db.lock().unwrap();
                        let fresh = db
                            .execute(
                                "INSERT OR IGNORE INTO records VALUES(?,?,?)",
                                rusqlite::params![hit.id, hit.file, hit.deleted],
                            )
                            .map_err(err)?
                            != 0;
                        let id = hit
                            .id
                            .split_once('\0')
                            .ok_or_else(|| err("invalid qualified id"))?
                            .1;
                        if hit.deleted.is_some() {
                            if !fresh {
                                relation.remove(&db, id, false)?;
                            }
                        } else {
                            count += 1;
                            if fresh {
                                relation.insert(&db, id, &hit.value, false)?;
                            }
                        }
                        Ok(())
                    })
                    .await?;
                    Ok::<_, std::io::Error>(count)
                }
            };
            let mut full = false;
            let mut failed = Vec::new();
            for (&peer, result) in peers
                .iter()
                .zip(join_all(peers.iter().copied().map(fetch)).await)
            {
                match result {
                    Ok(count) => full |= count == take,
                    Err(e) if e.kind() == std::io::ErrorKind::NotConnected => failed.push(peer),
                    Err(e) => return Err(e),
                }
            }
            if !failed.is_empty() {
                complete = false;
                unavailable.extend(failed);
                peers = live
                    .iter()
                    .copied()
                    .filter(|p| !unavailable.contains(p))
                    .collect();
                if !peers.is_empty() {
                    continue;
                }
                return Ok(StrayQueryResult {
                    rows: Vec::new(),
                    complete,
                });
            }
            let db = db.into_inner().unwrap();
            let mut rows = Vec::new();
            query(limit).visit(&db, |h| {
                rows.push(unqualify_row(h.row())?);
                Ok(())
            })?;
            if rows.len() as i64 == limit || !full {
                return Ok(StrayQueryResult { rows, complete });
            }
            take = take.saturating_mul(2);
        }
    }
    async fn key_hits(
        &self,
        query: crate::query::Query,
    ) -> Result<BTreeMap<String, (crate::query::Hit, u64)>> {
        use std::collections::btree_map::Entry;
        let mut hits = BTreeMap::new();
        let peers = self.live();
        if peers.is_empty() {
            return Err(err("no live holders"));
        }
        for peer in peers {
            self.visit_peer(peer, &query, |hit| {
                match hits.entry(hit.id.clone()) {
                    Entry::Vacant(slot) => {
                        slot.insert((hit, peer));
                    }
                    Entry::Occupied(mut slot) => {
                        if hit.deleted > slot.get().0.deleted {
                            slot.insert((hit, peer));
                        }
                    }
                }
                Ok(())
            })
            .await?;
        }
        Ok(hits)
    }
    async fn file_from(
        &self,
        peer: u64,
        id: &str,
    ) -> Result<impl tokio::io::AsyncBufRead + Unpin + use<>> {
        let packet = Packet {
            method: String::new(),
            data: serde_json::to_vec(id).map_err(err)?,
        };
        let response = self
            .0
            .links
            .get(peer)?
            .client()?
            .read_file(packet)
            .await
            .map_err(err)?;
        Ok(packet_reader(response.into_inner()))
    }
    pub async fn open_stray_file(
        &self,
        table: &str,
        id: &str,
    ) -> Result<impl tokio::io::AsyncRead + Unpin + use<>> {
        self.open_stray_file_from(table, id, None).await
    }
    /// Try the named peer ID first, or resolve the table's preferred holders.
    pub async fn open_stray_file_from(
        &self,
        table: &str,
        id: &str,
        node: Option<u64>,
    ) -> Result<impl tokio::io::AsyncRead + Unpin + use<>> {
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return Err(err("expected stray table"));
        };
        let key = format!("{table}\0{id}");
        let live = self.live();
        let preferred = match (
            node,
            parity.as_ref().and_then(|p| p.preferred_nodes.as_deref()),
        ) {
            (Some(peer), _) => vec![peer],
            (None, Some(entries)) => self.preferred_file_peers(entries, id, &key, &live).await?,
            (None, None) => vec![self.id()],
        };
        for &peer in &preferred {
            if live.contains(&peer)
                && let Ok(file) = self.file_from(peer, &key).await
            {
                return Ok(file);
            }
        }
        let mut reads: FuturesUnordered<_> = live
            .into_iter()
            .filter(|p| !preferred.contains(p))
            .map(|p| self.file_from(p, &key))
            .collect();
        while let Some(reply) = reads.next().await {
            if let Ok(file) = reply {
                return Ok(file);
            }
        }
        Err(err("file not found on reachable holders"))
    }
    async fn preferred_file_peers(
        &self,
        entries: &[String],
        id: &str,
        key: &str,
        live: &[u64],
    ) -> Result<Vec<u64>> {
        let roster = store_peers(&self.0.links)?;
        let member = |name: &str| roster.iter().find(|p| p.name == name).map(|p| p.id);
        if entries.iter().all(|e| e == "id" || member(e).is_some()) {
            return Ok(entries
                .iter()
                .filter_map(|e| member(if e == "id" { id } else { e }))
                .collect());
        }
        // Column-based placement is recorded with the row. Look up just its
        // routing metadata before opening a file stream on a preferred peer.
        let mut address = self.0.target.lock().unwrap().find_addr(key)?;
        for &peer in live {
            if address.is_some() {
                break;
            }
            if peer != self.id()
                && let Ok(link) = self.0.links.get(peer)
                && let Ok(Some(binding)) = link.call("stray_address", &key).await
            {
                address = Some(binding);
            }
        }
        let Some((addr, aliases)) = address else {
            return Ok(vec![self.id()]);
        };
        Ok(std::iter::once(addr)
            .chain(aliases)
            .filter_map(|a| member(a.split_once('\0')?.1))
            .collect())
    }
    /// Look up row metadata by immutable id, returning the first holder's hit.
    pub async fn get_stray(&self, table: &str, id: &str) -> Result<Option<Row>> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        let query = crate::query::Query::Exact(format!("{table}\0{id}"));
        self.first_row(&query).await
    }
    async fn first_row(&self, query: &crate::query::Query) -> Result<Option<Row>> {
        let mut reads: FuturesUnordered<_> = self
            .live()
            .into_iter()
            .map(|peer| async move {
                let mut found = None;
                self.visit_peer(peer, query, |h| {
                    found = Some(h);
                    Ok(())
                })
                .await?;
                Ok::<_, std::io::Error>(found)
            })
            .collect();
        let mut failure = None;
        while let Some(reply) = reads.next().await {
            match reply {
                Ok(Some(hit)) => {
                    return if hit.deleted.is_none() {
                        Ok(Some(unqualify_row(hit.row())?))
                    } else {
                        Ok(None)
                    };
                }
                Err(e) => failure = Some(e),
                Ok(None) => (),
            }
        }
        failure.map_or(Ok(None), Err)
    }
    pub async fn rows(&self, addr: &str) -> Result<Vec<Row>> {
        use tokio::io::AsyncReadExt;
        let mut rows = Vec::new();
        for (h, peer) in self
            .key_hits(crate::query::Query::Key(addr.into()))
            .await?
            .into_values()
        {
            if h.deleted.is_some() {
                continue;
            }
            let file = h.file;
            let mut row = h.row();
            if file {
                let mut bytes = Vec::new();
                self.file_from(peer, &row.id)
                    .await?
                    .read_to_end(&mut bytes)
                    .await?;
                row.blob = Some(bytes);
            }
            rows.push(row);
        }
        Ok(rows)
    }
    async fn copies(&self, id: &str) -> Vec<(u64, Record)> {
        let peers = self.live();
        let found = join_all(peers.iter().map(|peer| async move {
            self.0
                .links
                .get(*peer)?
                .call::<_, Option<Record>>("locate", &id)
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
        let (_, tomb) = copies
            .first()
            .ok_or_else(|| err("row ID not found on reachable peers"))?;
        let tomb = tomb.clone();
        let mut dest = self.record_holders(&tomb);
        dest.extend(copies.into_iter().map(|(peer, _)| peer));
        dest.sort_unstable();
        dest.dedup();
        self.replicate(&dest, &tomb).await.map(|_| ())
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
        let packet = Packet {
            method: "claim".into(),
            data: serde_json::to_vec(&(primary_addr, id)).map_err(err)?,
        };
        let mut stream = self
            .0
            .links
            .get(primary)?
            .client()?
            .read_file(packet)
            .await
            .map_err(err)?
            .into_inner();
        let header = stream
            .message()
            .await
            .map_err(err)?
            .ok_or_else(|| err("missing claim result"))?;
        let claimed: Option<(Row, bool)> = serde_json::from_slice(&header.data).map_err(err)?;
        let Some((mut row, file)) = claimed else {
            return Ok(None);
        };
        if file {
            let mut bytes = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut packet_reader(stream), &mut bytes).await?;
            row.blob = Some(bytes);
        }
        Ok(Some(row))
    }
    async fn write(&self, cmd: Command) -> Result<bool> {
        Ok(self.0.raft.client_write(cmd).await.map_err(err)?.data)
    }
    pub async fn execute_synced(
        &self,
        sql: &str,
        params: &[crate::Value],
    ) -> Result<crate::WriteResult> {
        Ok(self
            .transaction_synced(vec![(sql.to_owned(), params.to_vec())])
            .await?
            .remove(0))
    }
    /// Commit the entire batch on the leader and return results in input order.
    pub async fn transaction_synced(
        &self,
        statements: Vec<(String, Vec<crate::Value>)>,
    ) -> Result<Vec<crate::WriteResult>> {
        let statements = statements
            .into_iter()
            .map(|(s, p)| (s, p.into_iter().map(crate::value::Bound).collect()))
            .collect();
        Ok(self
            .submit_sql(statements, None)
            .await?
            .into_iter()
            .map(|(changes, rows)| crate::WriteResult {
                changes,
                rows: rows
                    .into_iter()
                    .map(|row| row.into_iter().map(|v| v.0).collect())
                    .collect(),
            })
            .collect())
    }
    /// Attach a file to the single unique key returned by the SQL write.
    /// Read the bytes from <table>_attachments using row_key.
    pub async fn execute_synced_with_file(
        &self,
        sql: &str,
        params: &[&str],
        table: &str,
        key: &str,
        bytes: Vec<u8>,
    ) -> Result<()> {
        self.submit_sql(
            vec![(
                sql.to_owned(),
                params
                    .iter()
                    .map(|p| crate::value::Bound(crate::Value::Text((*p).into())))
                    .collect(),
            )],
            Some(crate::synchronized::Attachment {
                table: table.into(),
                key: key.into(),
                bytes,
            }),
        )
        .await
        .map(|_| ())
    }
    async fn submit_sql(
        &self,
        statements: crate::value::Statements,
        file: Option<crate::synchronized::Attachment>,
    ) -> Result<crate::value::Results> {
        let leader = self
            .leader()
            .ok_or_else(|| err("leader election in progress"))?;
        if leader == self.id() {
            self.write_sql(&statements, file.as_ref()).await
        } else {
            self.0
                .links
                .get(leader)?
                .call("write", &(statements, file))
                .await
        }
    }
    async fn write_sql(
        &self,
        statements: &crate::value::Statements,
        file: Option<&crate::synchronized::Attachment>,
    ) -> Result<crate::value::Results> {
        let _guard = self.0.sql_lock.lock().await;
        self.0
            .raft
            .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
            .await
            .map_err(err)?;
        let (cmd, results) = self.0.links.store.prepare(statements, file)?;
        if self.write(cmd).await? {
            Ok(results)
        } else {
            Err(err("synced database changed during write"))
        }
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
                    let _ = link.copy_record::<()>("first_copy", &record).await;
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
    let c = Connection::open_in_memory().map_err(err)?;
    for (name, file) in [
        ("synchronized", "app.db"),
        ("stray", "stray.db"),
        ("local", "local.db"),
    ] {
        let path = dir.join(file);
        let path = path.to_str().ok_or_else(|| err("non-UTF8 path"))?;
        let uri = if name == "synchronized" {
            format!(
                "file:{}?mode=ro",
                path.replace('%', "%25")
                    .replace('?', "%3F")
                    .replace('#', "%23")
            )
        } else {
            path.to_owned()
        };
        c.execute(&format!("ATTACH DATABASE ? AS {name}"), [uri])
            .map_err(err)?;
    }
    Ok(c)
}
fn packet_reader(stream: tonic::Streaming<Packet>) -> impl tokio::io::AsyncBufRead + Unpin {
    use futures_util::TryStreamExt;
    tokio_util::io::StreamReader::new(
        stream
            .map_ok(|p| tonic::codegen::Bytes::from(p.data))
            .map_err(err),
    )
}
type PacketStream =
    std::pin::Pin<Box<dyn futures_util::Stream<Item = std::result::Result<Packet, Status>> + Send>>;
fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}
fn failed(e: impl std::fmt::Display) -> Status {
    Status::failed_precondition(e.to_string())
}
fn peer_key<T>(req: &Request<T>) -> std::result::Result<Vec<u8>, Status> {
    use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
    let certs = req
        .extensions()
        .get::<TlsConnectInfo<TcpConnectInfo>>()
        .and_then(|i| i.peer_certs())
        .ok_or_else(|| Status::unauthenticated("missing certificate"))?;
    crate::auth::public(
        certs
            .first()
            .ok_or_else(|| Status::unauthenticated("missing certificate"))?,
    )
    .map_err(|e| Status::unauthenticated(e.to_string()))
}
impl Node {
    fn require_member<T>(&self, req: &Request<T>) -> std::result::Result<(), Status> {
        let key = peer_key(req)?;
        if !self
            .0
            .links
            .store
            .roster()
            .is_ok_and(|r| r.peers.values().any(|p| p.key == key))
        {
            return Err(Status::permission_denied("unknown member"));
        }
        if *self.0.stop.borrow() {
            return Err(Status::unavailable("node stopped"));
        }
        Ok(())
    }
}
#[tonic::async_trait]
impl Mesh for Node {
    async fn upload(
        &self,
        req: Request<tonic::Streaming<Packet>>,
    ) -> std::result::Result<Response<Packet>, Status> {
        self.require_member(&req)?;
        let mut stream = req.into_inner();
        let header = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("missing header"))?;
        let (mut record, expected): (Record, u64) =
            serde_json::from_slice(&header.data).map_err(invalid)?;
        if header.method == "merge"
            && record.deleted.is_none()
            && self
                .0
                .target
                .lock()
                .unwrap()
                .released(&record.row.id)
                .map_err(failed)?
        {
            return Ok(Response::new(Packet {
                method: String::new(),
                data: serde_json::to_vec(&CopyAck::Released).map_err(failed)?,
            }));
        }
        let tmp = tempfile::NamedTempFile::new_in(&self.0.cfg.node.data_dir).map_err(failed)?;
        let mut out = tokio::fs::File::from_std(tmp.reopen().map_err(failed)?);
        use tokio::io::AsyncWriteExt;
        let mut received = 0;
        while let Some(chunk) = stream.message().await? {
            received += chunk.data.len() as u64;
            if received > expected {
                return Err(invalid("file length exceeded"));
            }
            out.write_all(&chunk.data).await.map_err(failed)?;
        }
        if received != expected {
            return Err(invalid("incomplete file"));
        }
        out.flush().await.map_err(failed)?;
        record.path = Some(tmp.path().to_owned());
        let data = match header.method.as_str() {
            "merge" => serde_json::to_vec(&self.merge(&record).map_err(failed)?),
            "first_copy" => serde_json::to_vec(&self.first_copy(&record).map_err(failed)?),
            "insert_copy" => serde_json::to_vec(&self.insert_copy(&record).map_err(failed)?),
            _ => return Err(invalid("unknown upload")),
        }
        .map_err(failed)?;
        Ok(Response::new(Packet {
            method: String::new(),
            data,
        }))
    }
    type QueryStream = PacketStream;
    async fn query(
        &self,
        req: Request<Packet>,
    ) -> std::result::Result<Response<PacketStream>, Status> {
        self.require_member(&req)?;
        let query: crate::query::Query =
            serde_json::from_slice(&req.get_ref().data).map_err(invalid)?;
        let path = self.0.cfg.node.data_dir.join("stray.db");
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        tokio::task::spawn_blocking(move || {
            let run = || {
                let mut db =
                    Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                        .map_err(err)?;
                let snapshot = db.transaction().map_err(err)?;
                query.pages(&snapshot, |packet| {
                    tx.blocking_send(Ok(packet)).map_err(err)
                })
            };
            if let Err(e) = run() {
                let _ = tx.blocking_send(Err(failed(e)));
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }
    type ReadFileStream = PacketStream;
    async fn read_file(
        &self,
        req: Request<Packet>,
    ) -> std::result::Result<Response<PacketStream>, Status> {
        self.require_member(&req)?;
        use futures_util::{StreamExt, stream};
        let packet = req.into_inner();
        let mut header = None;
        let file = if packet.method == "claim" {
            let (addr, id): (String, String) =
                serde_json::from_slice(&packet.data).map_err(invalid)?;
            let claimed = self
                .0
                .target
                .lock()
                .unwrap()
                .claim(&addr, &id)
                .map_err(failed)?;
            let (row, file) = match claimed {
                Some((row, file)) => {
                    self.delete(&id).await.map_err(failed)?;
                    (Some((row, file.is_some())), file)
                }
                None => (None, None),
            };
            header = Some(Ok(Packet {
                method: String::new(),
                data: serde_json::to_vec(&row).map_err(failed)?,
            }));
            file
        } else {
            let id: String = serde_json::from_slice(&packet.data).map_err(invalid)?;
            Some(
                self.0
                    .target
                    .lock()
                    .unwrap()
                    .open_file(&id)
                    .map_err(failed)?,
            )
        };
        let chunks = file.into_iter().map(|file| {
            crate::mesh::file_chunks(tokio::fs::File::from_std(file)).map(|r| r.map_err(failed))
        });
        Ok(Response::new(Box::pin(
            stream::iter(header).chain(stream::iter(chunks).flatten()),
        )))
    }
    async fn call(&self, req: Request<Packet>) -> std::result::Result<Response<Packet>, Status> {
        let key = peer_key(&req)?;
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
                    .seen
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(id, (_, rtt))| (*id, *rtt))
                    .collect::<BTreeMap<_, _>>()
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
                let (statements, file): (
                    crate::value::Statements,
                    Option<crate::synchronized::Attachment>,
                ) = arg!();
                reply!(self.write_sql(&statements, file.as_ref()).await?)
            }
            "first_copy" => reply!(self.first_copy(&arg!())?),
            "insert_copy" => reply!(self.insert_copy(&arg!())?),
            "remove" => reply!(
                self.remove_member(serde_json::from_slice::<&str>(&p.data).map_err(err)?)
                    .await?
            ),
            "merge" => reply!(self.merge(&arg!())?),
            "stray_address" => {
                let id: String = arg!();
                reply!(self.0.target.lock().unwrap().find_addr(&id)?)
            }
            "locate" => {
                let id: String = arg!();
                reply!(self.0.target.lock().unwrap().tombstone(&id)?)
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
