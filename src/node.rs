use crate::{
    Config, Result, err, io_to_status, is_transport_error,
    mesh::{
        Link, Links, SeenMap,
        wire::{
            Packet,
            mesh_server::{Mesh, MeshServer},
        },
    },
    not_connected, not_found,
    stray::{CopyAck, Record, Row, Target},
    synchronized::{C, Command, Group, Store},
    timed_out,
};
use futures_util::{StreamExt, future::join_all, stream::FuturesUnordered};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::{
    BasicNode,
    raft::StreamAppendResult,
    storage::Snapshot,
    type_config::alias::{SnapshotMetaOf, VoteOf},
};
use rusqlite::Connection;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::watch,
    task::JoinHandle,
    time::{sleep, timeout},
};
mod rpc;

const FULL_REPAIR_INTERVAL: Duration = Duration::from_secs(3600);
const REPAIR_BATCH_SIZE: usize = 128;
const ELECTION_MIN_MS: u64 = 2000;
const ELECTION_MAX_MS: u64 = 4000;
const HEARTBEAT_TICK: Duration = Duration::from_millis(500);
const FOLLOWER_APPLY_WAIT: Duration = Duration::from_secs(5);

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
    sql_lock: Arc<tokio::sync::Mutex<()>>,
    membership_lock: tokio::sync::Mutex<()>,
    links: Links,
    raft: Group,
    target: Arc<Mutex<Target>>,
    parity_work: tokio::sync::Notify,
    membership_work: tokio::sync::Notify,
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
        let app_path = dir.join("app.db");
        let c = Connection::open(dir.join("synchronized.db")).map_err(err)?;
        let store = Store::init_at(
            Some(app_path.clone()),
            c,
            Connection::open(&app_path).map_err(err)?,
        )?;
        let saved = store.roster();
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
        let roster = store.roster();
        if !roster.peers.get(&peer.id).is_some_and(|member| {
            member.key == peer.key && member.name == peer.name && member.addr == peer.addr
        }) {
            return Err(err(
                "local identity or address differs from admitted member",
            ));
        }
        let bootstrap = roster.peers.len() == 1;
        let tls = tokio_rustls::TlsAcceptor::from(identity.server(store.clone())?);
        let seen: SeenMap = Arc::new(Mutex::new(
            roster
                .peers
                .keys()
                .map(|&id| (id, (Instant::now(), Duration::MAX)))
                .collect(),
        ));
        let links = Links {
            store: store.clone(),
            identity,
            cache: Default::default(),
            seen,
            seen_gen: Default::default(),
            rpc_count: Default::default(),
        };
        let target = Target::open(dir.clone(), &cfg.tables, store.events().clone())?;
        // Ensure local.db runs in WAL mode with synchronous=NORMAL.
        {
            let local = Connection::open(dir.join("local.db")).map_err(err)?;
            local
                .execute_batch(
                    "PRAGMA journal_mode=WAL;
                     PRAGMA synchronous=NORMAL;
                     PRAGMA wal_autocheckpoint=16384;
                     PRAGMA busy_timeout=5000;",
                )
                .map_err(err)?;
        }
        attached(dir)?;
        let settings = openraft::Config {
            cluster_name: "murmur".into(),
            heartbeat_interval: HEARTBEAT_TICK.as_millis() as u64,
            election_timeout_min: ELECTION_MIN_MS,
            election_timeout_max: ELECTION_MAX_MS,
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
        let n = Self(Arc::new(Inner {
            cfg,
            peer,
            bootstrap,
            sql_lock: Default::default(),
            membership_lock: Default::default(),
            links,
            raft,
            target: Arc::new(Mutex::new(target)),
            parity_work: Default::default(),
            membership_work: Default::default(),
            stop,
            tasks: Mutex::new(vec![]),
        }));
        // Snapshot and attachment requests can exceed tonic's default 4 MiB limit.
        let service = MeshServer::new(n.clone()).max_decoding_message_size(u32::MAX as usize);
        let server = tokio::spawn(async move {
            if let Err(e) = tonic::transport::Server::builder()
                .http2_keepalive_interval(Some(Duration::from_secs(10)))
                .http2_keepalive_timeout(Some(Duration::from_secs(5)))
                .max_concurrent_streams(1024)
                .concurrency_limit_per_connection(1024)
                .initial_connection_window_size(Some(4 * 1024 * 1024))
                .initial_stream_window_size(Some(1024 * 1024))
                .tcp_nodelay(true)
                .add_service(service)
                .serve_with_incoming_shutdown(incoming(socket, tls), async move {
                    let _ = rx.changed().await;
                })
                .await
            {
                tracing::error!(%e, "mesh server stopped")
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
            .unwrap_or_else(|_| {
                Err(not_connected(
                    "cannot confirm membership with the mesh leader",
                ))
            });
            if let Err(error) = confirmed {
                n.stop().await?;
                return Err(error);
            }
        }
        Ok(n)
    }

    async fn with_target<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Target) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let target = self.0.target.clone();
        tokio::task::spawn_blocking(move || f(&mut target.lock().unwrap()))
            .await
            .map_err(err)?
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
    /// Total outbound mesh RPCs sent by this node since start.
    pub fn outbound_rpc_count(&self) -> u64 {
        self.0.links.rpc_count()
    }
    pub fn live_members(&self) -> Vec<u64> {
        self.live()
    }
    fn live_ttl(peer_count: usize) -> Duration {
        let remote = peer_count.saturating_sub(1) as u64;
        let cycle_ms = remote.saturating_mul(HEARTBEAT_TICK.as_millis() as u64);
        Duration::from_millis(cycle_ms.saturating_mul(2).max(4000))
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
        let roster = self.0.links.store.roster();
        let ttl = Self::live_ttl(roster.peers.len());
        let seen = self.0.links.seen.lock().unwrap();
        roster
            .peers
            .values()
            .map(|p| Member {
                id: p.id,
                name: p.name.clone(),
                zone: p.zone.clone(),
                live: p.id == self.id()
                    || seen
                        .get(&p.id)
                        .is_some_and(|(last, _)| last.elapsed() < ttl),
            })
            .collect()
    }
    fn note_inbound_peer(&self, id: u64) {
        if id == self.id() {
            return;
        }
        let existing_rtt = self
            .0
            .links
            .seen
            .lock()
            .unwrap()
            .get(&id)
            .map_or(Duration::MAX, |(_, rtt)| *rtt);
        self.0.links.mark_seen(id, existing_rtt);
    }
    pub fn holders(&self, addr: &str) -> Vec<u64> {
        self.placement(addr, &[])
    }
    fn placement(&self, addr: &str, aliases: &[String]) -> Vec<u64> {
        self.placement_on(addr, aliases, self.live())
    }
    fn ideal_holders(&self, r: &Record) -> Vec<u64> {
        let all: Vec<u64> = self.0.links.store.roster().peers.keys().copied().collect();
        self.placement_on(&r.addr, &r.aliases, all)
    }
    fn placement_on(&self, addr: &str, aliases: &[String], live: Vec<u64>) -> Vec<u64> {
        let Some((table, value)) = addr.split_once('\0') else {
            return live.into_iter().take(2).collect();
        };
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return live.into_iter().take(2).collect();
        };
        let Some(rule) = parity else { return live };
        let roster = self.0.links.store.roster();
        let peers = &roster.peers;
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
            .map(|name| peers.values().find(|p| p.name == **name).map(|p| p.id))
            .collect();
        let mut candidates = live;
        candidates.sort_by_cached_key(|id| {
            let name = peers.get(id).map_or("", |p| p.name.as_str());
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
        let zone = |id| peers.get(&id).map_or("", |p| p.zone.as_str());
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
            let roster = self.0.links.store.roster();
            let values = serde_json::from_str::<serde_json::Value>(&row.value).ok();
            for column in entries {
                let field = values.as_ref().and_then(|v| v.get(column));
                let fixed = roster.peers.values().any(|p| p.name == *column);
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
        let mut tried = BTreeSet::new();
        let mut last_err = None;
        for _ in 0..2 {
            let mut candidates = self.record_holders(&record);
            if candidates.contains(&self.id()) {
                return self.first_copy(&record).await;
            }
            candidates.retain(|id| !tried.contains(id));
            if candidates.is_empty() {
                break;
            }
            {
                let seen = self.0.links.seen.lock().unwrap();
                candidates.sort_by_key(|id| seen.get(id).map_or(Duration::MAX, |(_, rtt)| *rtt));
            }
            for id in candidates {
                tried.insert(id);
                let result = match self.0.links.get(id) {
                    Ok(link) => link.copy_record::<()>("first_copy", &record).await,
                    Err(e) => Err(e),
                };
                match result {
                    Ok(()) => return Ok(()),
                    Err(e) if is_transport_error(&e) => {
                        self.0.links.evict(id);
                        last_err = Some(e);
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Err(last_err.unwrap_or_else(|| not_connected("no valid holder")))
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
            for id in unavailable {
                self.0.links.evict(id);
            }
        };
        let mut inserted = Vec::new();
        for id in dest {
            let result = if id == self.id() {
                self.insert_copy(record).await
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
                    let _ = self.copy_to(&inserted, &tomb).await;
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
        self.delete_stray_on(table, id, &[]).await
    }
    /// Delete a stray row, checking `self` and `hint_nodes` (e.g. known home holders)
    /// before any broader search, and replicating the tombstone only to the row's holders.
    pub async fn delete_stray_on(&self, table: &str, id: &str, hint_nodes: &[u64]) -> Result<()> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        self.delete_with_hints(&format!("{table}\0{id}"), hint_nodes)
            .await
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
        let mut timer = tokio::time::interval(HEARTBEAT_TICK);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut probed: BTreeSet<u64> = BTreeSet::new();
        let mut cursor = 0usize;
        loop {
            timer.tick().await;
            let roster = self.0.links.store.roster();
            let remotes: Vec<u64> = roster
                .peers
                .keys()
                .copied()
                .filter(|&id| id != self.id())
                .collect();
            probed.retain(|id| roster.peers.contains_key(id));
            if remotes.is_empty() {
                continue;
            }
            // Probe newly admitted peers promptly (up to 4 per tick) so they become live quickly.
            let mut batch: Vec<u64> = remotes
                .iter()
                .copied()
                .filter(|id| !probed.contains(id))
                .take(4)
                .collect();
            for &id in &batch {
                probed.insert(id);
            }
            // Otherwise probe at most 1 peer per tick in round-robin order (<= 2 RPCs/s per node),
            // skipping peers already seen recently via Raft heartbeats or normal traffic.
            if batch.is_empty() {
                let fresh_window = Duration::from_millis(
                    ((remotes.len() as u64) * (HEARTBEAT_TICK.as_millis() as u64) / 2).max(1000),
                );
                let len = remotes.len();
                let seen = self.0.links.seen.lock().unwrap();
                for offset in 0..len {
                    let idx = (cursor + offset) % len;
                    let id = remotes[idx];
                    let is_fresh = seen
                        .get(&id)
                        .is_some_and(|(last, _)| last.elapsed() < fresh_window);
                    if !is_fresh {
                        batch.push(id);
                        cursor = (idx + 1) % len;
                        break;
                    }
                }
                if batch.is_empty() {
                    cursor = (cursor + 1) % len;
                }
            }
            join_all(batch.into_iter().map(|id| async move {
                let res = timeout(Duration::from_millis(1000), async {
                    self.0
                        .links
                        .get(id)?
                        .call::<_, BTreeMap<u64, Duration>>("ping", &())
                        .await
                })
                .await;
                match res {
                    Ok(Ok(_)) => (),
                    Err(_) => {
                        self.0.links.evict(id);
                    }
                    Ok(Err(e)) if is_transport_error(&e) => {
                        self.0.links.evict(id);
                    }
                    Ok(Err(_)) => (),
                }
            }))
            .await;
        }
    }
    async fn maintain(&self) {
        let mut previous_leader = None;
        let mut repaired = Vec::new();
        let mut repaired_gen: u64 = self.0.links.seen_generation();
        let mut last_full_sweep = Instant::now();
        let mut last_expire = Instant::now();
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
                && let Ok(Err(e)) | Err(e) =
                    timeout(Duration::from_secs(3), self.update_membership())
                        .await
                        .map_err(timed_out)
            {
                tracing::debug!(%e, "membership pending");
            }
            let current_gen = self.0.links.seen_generation();
            let live = self.live();
            let periodic = last_full_sweep.elapsed() >= FULL_REPAIR_INTERVAL;
            if periodic || live != repaired || current_gen != repaired_gen {
                self.0.parity_work.notify_one();
                // A peer can leave and return between ticks with no net change.
                let old = (!periodic && live != repaired).then_some(repaired.as_slice());
                match self.repair(old, &live).await {
                    Ok(()) => {
                        if old.is_none() {
                            last_full_sweep = Instant::now();
                        }
                        repaired = live;
                        repaired_gen = current_gen;
                    }
                    Err(e) => tracing::debug!(%e, "repair pending"),
                }
            }
            if last_expire.elapsed() >= Duration::from_secs(2) {
                if let Err(e) = self.with_target(|t| t.expire()).await {
                    tracing::error!(%e, "expire failed");
                }
                last_expire = Instant::now();
            }
            tokio::select! {
                _ = self.0.membership_work.notified() => (),
                _ = sleep(Duration::from_millis(350)) => (),
            }
        }
    }
    fn record_holders(&self, r: &Record) -> Vec<u64> {
        self.placement(&r.addr, &r.aliases)
    }
    async fn first_copy(&self, record: &Record) -> Result<()> {
        let rec = record.clone();
        self.with_target(move |t| t.merge(&rec, true)?.require_stored())
            .await?;
        self.0.parity_work.notify_one();
        Ok(())
    }
    async fn apply_parity(&self) {
        loop {
            let mut after_slot = 0i64;
            let mut retry_soon = false;
            let mut waiting_offline = false;
            loop {
                let batch = match self
                    .with_target(move |t| t.batch(after_slot, REPAIR_BATCH_SIZE, true))
                    .await
                {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::error!(%e, "parity pending read failed");
                        retry_soon = true;
                        break;
                    }
                };
                if batch.is_empty() {
                    break;
                }
                for (slot, r) in batch {
                    after_slot = slot;
                    let dest = self.record_holders(&r);
                    let remote: Vec<u64> =
                        dest.iter().copied().filter(|&id| id != self.id()).collect();
                    match self.copy_to(&remote, &r).await {
                        Ok(stored) => {
                            let complete = if r.deleted.is_some() {
                                self.ideal_holders(&r).iter().all(|h| dest.contains(h))
                            } else {
                                self.check_placement(&dest, &r).is_ok()
                            };
                            if !complete {
                                waiting_offline = true;
                                continue;
                            }
                            let discard = stored
                                && !dest.contains(&self.id())
                                && self.record_holders(&r) == dest;
                            if let Err(e) = self
                                .with_target(move |t| {
                                    if discard {
                                        t.discard(&r.row.id, r.deleted, false)
                                    } else {
                                        t.finish_parity(&r)
                                    }
                                })
                                .await
                            {
                                tracing::debug!(%e, "parity completion pending");
                                retry_soon = true;
                            }
                        }
                        Err(_) => retry_soon = true,
                    }
                }
                tokio::task::yield_now().await;
            }
            if retry_soon {
                tokio::select! {
                    _ = self.0.parity_work.notified() => (),
                    _ = sleep(Duration::from_secs(1)) => (),
                }
            } else if waiting_offline {
                tokio::select! {
                    _ = self.0.parity_work.notified() => (),
                    _ = sleep(Duration::from_secs(30)) => (),
                }
            } else {
                self.0.parity_work.notified().await;
            }
        }
    }
    async fn repair(&self, old_live: Option<&[u64]>, live: &[u64]) -> Result<()> {
        let mut after_slot = 0i64;
        let old_live = old_live.map(<[_]>::to_vec);
        let live = live.to_vec();
        loop {
            let node = self.clone();
            let old = old_live.clone();
            let live = live.clone();
            let last = self
                .with_target(move |target| {
                    target.queue_repair(after_slot, REPAIR_BATCH_SIZE, |addr, aliases| {
                        old.as_ref().is_none_or(|old| {
                            node.placement_on(addr, aliases, old.clone())
                                != node.placement_on(addr, aliases, live.clone())
                        })
                    })
                })
                .await?;
            let Some(last) = last else {
                return Ok(());
            };
            after_slot = last;
            self.0.parity_work.notify_one();
        }
    }
    async fn copy_to(&self, dest: &[u64], r: &Record) -> Result<bool> {
        let mut stored = false;
        let mut failure = None;
        let results = join_all(dest.iter().map(async |&id| {
            if id == self.id() {
                self.merge(r).await
            } else {
                self.0.links.get(id)?.copy_record("merge", r).await
            }
        }))
        .await;
        for (&id, result) in dest.iter().zip(results) {
            match result {
                Ok(CopyAck::Stored) => stored = true,
                Ok(CopyAck::Released) => (),
                Err(e) => {
                    if is_transport_error(&e) {
                        self.0.links.evict(id);
                    }
                    failure = Some(e);
                }
            }
        }
        failure.map_or(Ok(stored), Err)
    }
    fn check_placement(&self, dest: &[u64], r: &Record) -> Result<()> {
        let required = match r.addr.split_once('\0').map(|(t, _)| self.0.cfg.table(t)) {
            Some(crate::Table::Stray { parity, .. }) => {
                let roster = self.0.links.store.roster();
                let peers = &roster.peers;
                if let Some(rule) = parity {
                    let zones: BTreeSet<_> = peers
                        .values()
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
    async fn insert_copy(&self, r: &Record) -> Result<bool> {
        let rec = r.clone();
        self.with_target(move |target| {
            let new = target.find_addr(&rec.row.id)?.is_none();
            target.merge(&rec, false)?.require_stored()?;
            Ok(new)
        })
        .await
    }
    async fn merge(&self, r: &Record) -> Result<CopyAck> {
        // If we are receiving a copy while not currently in our own view of holders
        // (asymmetric failure detection during handoff/repair), queue parity so we
        // either confirm the peer is down or hand it back and discard once converged.
        let queue_parity = !self.record_holders(r).contains(&self.id());
        let rec = r.clone();
        let ack = self
            .with_target(move |t| t.merge(&rec, queue_parity))
            .await?;
        if queue_parity {
            self.0.parity_work.notify_one();
        }
        Ok(ack)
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
        if peer == self.id() {
            let path = self.0.cfg.node.data_dir.join("stray.db");
            let query = query.clone();
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Vec<crate::query::Hit>>>(4);
            tokio::task::spawn_blocking(move || {
                if let Err(e) = query.pages(&path, |batch| tx.blocking_send(Ok(batch)).map_err(err))
                {
                    let _ = tx.blocking_send(Err(e));
                }
            });
            while let Some(batch) = rx.recv().await {
                for hit in batch? {
                    visit(hit)?;
                }
            }
            return Ok(());
        }
        let packet = Packet {
            method: String::new(),
            data: crate::codec::to_vec(query)?,
        };
        let link = self
            .0
            .links
            .get(peer)
            .map_err(|e| not_connected(e.to_string()))?;
        let mut client = link.client()?;
        link.note_rpc_start();
        let start = Instant::now();
        let mut stream = client
            .query(packet)
            .await
            .map_err(|s| link.handle_status(s))?
            .into_inner();
        while let Some(chunk) = stream.message().await.map_err(|s| link.handle_status(s))? {
            let hits: Vec<crate::query::Hit> = crate::codec::from_slice(&chunk.data)?;
            for hit in hits {
                visit(hit)?;
            }
        }
        link.note_success(start.elapsed());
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
        let roster: Vec<crate::Peer> = self
            .0
            .links
            .store
            .roster()
            .peers
            .values()
            .cloned()
            .collect();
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
            let row = self.first_row_with_hints(&query(1), &[]).await?;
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
                // Trust a complete pinned home answer even when 0 rows match (no fan-out).
                // Only fall back when an exact `id = ?` point lookup misses while parity
                // may still be in flight from another writer.
                Ok(())
                    if !rows.is_empty() || limit == 0 || !crate::query::has_exact_id(where_sql) =>
                {
                    return Ok(StrayQueryResult { rows, complete });
                }
                Ok(()) => peers = live.clone(),
                Err(e) if is_transport_error(&e) => {
                    self.0.links.evict(*home);
                    complete = false;
                    unavailable.insert(*home);
                    peers = live.iter().copied().filter(|id| id != home).collect();
                }
                Err(e) => return Err(e),
            }
        }
        let mut take = limit;
        loop {
            let tbl = table.to_owned();
            let (db, relation) = self
                .with_target(move |t| {
                    let db = Connection::open_in_memory().map_err(err)?;
                    db.execute_batch(
                        "CREATE TABLE records(id TEXT PRIMARY KEY,blob INTEGER,deleted INTEGER); BEGIN",
                    )
                    .map_err(err)?;
                    let relation = t.query_workspace(&db, &tbl)?;
                    Ok((db, relation))
                })
                .await?;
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
                    Err(e) if is_transport_error(&e) => {
                        self.0.links.evict(peer);
                        failed.push(peer);
                    }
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
            let final_query = query(limit);
            let rows = tokio::task::spawn_blocking(move || {
                let mut rows = Vec::new();
                final_query.visit(&db, |h| {
                    rows.push(unqualify_row(h.row())?);
                    Ok(())
                })?;
                Ok::<_, std::io::Error>(rows)
            })
            .await
            .map_err(err)??;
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
            return Err(not_connected("no live holders"));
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
    ) -> Result<Pin<Box<dyn tokio::io::AsyncBufRead + Send>>> {
        if peer == self.id() {
            let key = id.to_owned();
            let file = self.with_target(move |t| t.open_file(&key)).await?;
            return Ok(Box::pin(tokio::io::BufReader::new(
                tokio::fs::File::from_std(file),
            )));
        }
        let packet = Packet {
            method: String::new(),
            data: crate::codec::to_vec(id)?,
        };
        let link = self.0.links.get(peer)?;
        let mut client = link.client()?;
        link.note_rpc_start();
        let start = Instant::now();
        let response = client
            .read_file(packet)
            .await
            .map_err(|s| link.handle_status(s))?;
        link.note_success(start.elapsed());
        Ok(Box::pin(packet_reader(response.into_inner())))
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
        Err(not_found("file not found on reachable holders"))
    }
    async fn preferred_file_peers(
        &self,
        entries: &[String],
        id: &str,
        key: &str,
        live: &[u64],
    ) -> Result<Vec<u64>> {
        let roster = self.0.links.store.roster();
        let member = |name: &str| roster.peers.values().find(|p| p.name == name).map(|p| p.id);
        if entries.iter().all(|e| e == "id" || member(e).is_some()) {
            return Ok(entries
                .iter()
                .filter_map(|e| member(if e == "id" { id } else { e }))
                .collect());
        }
        // Column-based placement is recorded with the row. Look up just its
        // routing metadata before opening a file stream on a preferred peer.
        let k = key.to_owned();
        let mut address = self.with_target(move |t| t.find_addr(&k)).await?;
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
        self.get_stray_from(table, id, &[]).await
    }
    /// Look up row metadata by immutable id, checking `self` and `hint_nodes` first.
    pub async fn get_stray_from(
        &self,
        table: &str,
        id: &str,
        hint_nodes: &[u64],
    ) -> Result<Option<Row>> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        let query = crate::query::Query::Exact(format!("{table}\0{id}"));
        self.first_row_with_hints(&query, hint_nodes).await
    }
    async fn first_row_with_hints(
        &self,
        query: &crate::query::Query,
        hint_nodes: &[u64],
    ) -> Result<Option<Row>> {
        let fetch = async |peer| {
            let mut found = None;
            self.visit_peer(peer, query, |hit| {
                found = Some(hit);
                Ok(())
            })
            .await?;
            Ok::<_, std::io::Error>(found)
        };
        let row = |hit: crate::query::Hit| {
            if hit.deleted.is_some() {
                Ok(None)
            } else {
                unqualify_row(hit.row()).map(Some)
            }
        };
        if let Some(hit) = fetch(self.id()).await? {
            return row(hit);
        }
        let live = self.live();
        for hinted in [true, false] {
            let mut reads: FuturesUnordered<_> = live
                .iter()
                .copied()
                .filter(|&p| p != self.id() && hint_nodes.contains(&p) == hinted)
                .map(&fetch)
                .collect();
            while let Some(reply) = reads.next().await {
                match reply {
                    Ok(Some(hit)) => return row(hit),
                    Err(e) if !hinted && !is_transport_error(&e) => return Err(e),
                    _ => (),
                }
            }
        }
        Ok(None)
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
    async fn locate_on(&self, peers: &[u64], id: &str) -> Vec<(u64, Record)> {
        let found = join_all(peers.iter().copied().map(|peer| async move {
            if peer == self.id() {
                let key = id.to_owned();
                self.with_target(move |t| t.tombstone(&key)).await
            } else {
                self.0
                    .links
                    .get(peer)?
                    .call::<_, Option<Record>>("locate", &id)
                    .await
            }
        }))
        .await;
        peers
            .iter()
            .copied()
            .zip(found)
            .filter_map(|(peer, result)| result.ok().flatten().map(|rec| (peer, rec)))
            .collect()
    }
    async fn copies(&self, id: &str) -> Vec<(u64, Record)> {
        let peers = self.live();
        self.locate_on(&peers, id).await
    }
    fn deterministic_holders_for_id(&self, id: &str) -> Option<Vec<u64>> {
        let (table, key) = id.split_once('\0')?;
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return None;
        };
        let Some(rule) = parity else {
            return Some(self.live());
        };
        let Some(entries) = &rule.preferred_nodes else {
            return Some(self.placement(id, &[]));
        };
        let roster = self.0.links.store.roster();
        if entries
            .iter()
            .all(|e| e == "id" || roster.peers.values().any(|p| p.name == *e))
        {
            let mut addrs: Vec<String> = entries
                .iter()
                .map(|e| format!("{table}\0{}", if e == "id" { key } else { e }))
                .collect();
            let primary = addrs.remove(0);
            addrs.retain(|a| a != &primary);
            addrs.sort();
            addrs.dedup();
            return Some(self.placement(&primary, &addrs));
        }
        None
    }
    pub async fn delete(&self, id: &str) -> Result<()> {
        self.delete_with_hints(id, &[]).await
    }
    async fn delete_with_hints(&self, id: &str, hint_nodes: &[u64]) -> Result<()> {
        // 1. Check local target first (0 remote RPCs if this node holds the row).
        let local_key = id.to_owned();
        let mut copies: Vec<(u64, Record)> =
            match self.with_target(move |t| t.tombstone(&local_key)).await? {
                Some(tomb) => vec![(self.id(), tomb)],
                None => Vec::new(),
            };
        // 2. If not local, query hinted or deterministic holders without scanning all nodes.
        let mut searched = BTreeSet::from([self.id()]);
        if copies.is_empty() {
            let live = self.live();
            let mut priority = Vec::new();
            for &h in hint_nodes {
                if live.contains(&h) && searched.insert(h) {
                    priority.push(h);
                }
            }
            if priority.is_empty()
                && let Some(det) = self.deterministic_holders_for_id(id)
            {
                for h in det {
                    if live.contains(&h) && searched.insert(h) {
                        priority.push(h);
                    }
                }
            }
            if !priority.is_empty() {
                copies = self.locate_on(&priority, id).await;
            }
        }
        // 3. Fallback to remaining live peers only if not found on local or pinned holders.
        if copies.is_empty() {
            let remaining: Vec<u64> = self
                .live()
                .into_iter()
                .filter(|p| !searched.contains(p))
                .collect();
            if !remaining.is_empty() {
                copies = self.locate_on(&remaining, id).await;
            }
        }
        let (_, tomb) = copies
            .first()
            .ok_or_else(|| not_found("row ID not found on reachable peers"))?;
        let tomb = tomb.clone();
        let mut dest = self.record_holders(&tomb);
        dest.extend(copies.iter().map(|(peer, _)| *peer));
        dest.sort_unstable();
        dest.dedup();
        let remote: Vec<_> = dest.iter().copied().filter(|&p| p != self.id()).collect();
        let needs_parity = self.copy_to(&remote, &tomb).await.is_err()
            || self
                .ideal_holders(&tomb)
                .iter()
                .any(|id| !dest.contains(id));
        if needs_parity {
            self.first_copy(&tomb).await?;
        } else if dest.contains(&self.id()) {
            self.with_target(move |t| t.merge(&tomb, false)).await?;
        }
        Ok(())
    }
    pub async fn delete_returning(&self, addr: &str) -> Result<Option<Row>> {
        let live = self.live();
        let holders = self.placement(addr, &[]);
        let mut searched = BTreeSet::new();
        let mut probe_sets: Vec<Vec<u64>> = Vec::new();
        let primary_set: Vec<u64> = holders
            .into_iter()
            .filter(|p| live.contains(p) && searched.insert(*p))
            .collect();
        if !primary_set.is_empty() {
            probe_sets.push(primary_set);
        }
        let rest: Vec<u64> = live
            .iter()
            .copied()
            .filter(|p| searched.insert(*p))
            .collect();
        if !rest.is_empty() {
            probe_sets.push(rest);
        }
        let mut best: Option<(i64, String, String)> = None;
        let mut any_ok = false;
        for group in probe_sets {
            let candidates = join_all(group.into_iter().map(|peer| async move {
                if peer == self.id() {
                    let a = addr.to_owned();
                    self.with_target(move |t| t.candidate(&a)).await
                } else {
                    self.0
                        .links
                        .get(peer)?
                        .call::<_, Option<(i64, String, String)>>("candidate", &addr)
                        .await
                }
            }))
            .await;
            for opt in candidates.into_iter().flatten() {
                any_ok = true;
                if let Some(cand) = opt
                    && best.as_ref().is_none_or(|cur| cand < *cur)
                {
                    best = Some(cand);
                }
            }
            if best.is_some() {
                break;
            }
        }
        if !any_ok {
            return Err(not_connected("no reachable peer"));
        }
        let Some((_, id, primary_addr)) = best else {
            return Ok(None);
        };
        // Route every alias to the same live copy, even while placement is being repaired.
        let mut candidate_holders = self.placement(&primary_addr, &[]);
        let home = primary_addr.split_once('\0').and_then(|(_, name)| {
            self.0
                .links
                .store
                .roster()
                .peers
                .values()
                .find(|p| p.name == name)
                .map(|p| p.id)
        });
        if let Some(h) = home
            && !candidate_holders.contains(&h)
        {
            candidate_holders.insert(0, h);
        }
        let mut copies = self.locate_on(&candidate_holders, &id).await;
        if copies.is_empty() {
            copies = self.copies(&id).await;
        }
        let Some((first, _)) = copies.first() else {
            return Ok(None);
        };
        let primary = home
            .filter(|p| copies.iter().any(|(id, _)| id == p))
            .unwrap_or(*first);
        if primary == self.id() {
            let a = primary_addr.clone();
            let k = id.clone();
            let claimed = self.with_target(move |t| t.claim(&a, &k)).await?;
            let Some((mut row, file)) = claimed else {
                return Ok(None);
            };
            self.delete(&id).await?;
            if let Some(file) = file {
                let mut bytes = Vec::new();
                tokio::io::AsyncReadExt::read_to_end(
                    &mut tokio::fs::File::from_std(file),
                    &mut bytes,
                )
                .await?;
                row.blob = Some(bytes);
            }
            return Ok(Some(row));
        }
        let packet = Packet {
            method: "claim".into(),
            data: crate::codec::to_vec(&(primary_addr, id))?,
        };
        let link = self.0.links.get(primary)?;
        let mut client = link.client()?;
        link.note_rpc_start();
        let start = Instant::now();
        let mut stream = client
            .read_file(packet)
            .await
            .map_err(|s| link.handle_status(s))?
            .into_inner();
        let header = stream
            .message()
            .await
            .map_err(|s| link.handle_status(s))?
            .ok_or_else(|| err("missing claim result"))?;
        let claimed: Option<(Row, bool)> = crate::codec::from_slice(&header.data)?;
        let Some((mut row, file)) = claimed else {
            link.note_success(start.elapsed());
            return Ok(None);
        };
        if file {
            let mut bytes = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut packet_reader(stream), &mut bytes).await?;
            row.blob = Some(bytes);
        }
        link.note_success(start.elapsed());
        Ok(Some(row))
    }
    async fn client_write_classified(
        &self,
        cmd: Command,
    ) -> Result<openraft::raft::ClientWriteResponse<C>> {
        use openraft::errors::{ClientWriteError, RaftError};
        self.0.raft.client_write(cmd).await.map_err(|e| match e {
            RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => {
                not_connected(format!("forward to leader: {fwd}"))
            }
            RaftError::APIError(ClientWriteError::LogEntryDiscarded(fwd)) => {
                not_connected(format!("log entry discarded: {fwd}"))
            }
            RaftError::Fatal(f) => not_connected(f),
            other => err(other),
        })
    }
    async fn write(&self, cmd: Command) -> Result<bool> {
        Ok(self.client_write_classified(cmd).await?.data)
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
        let deadline = Instant::now() + Duration::from_millis(ELECTION_MAX_MS);
        let mut backoff = Duration::from_millis(50);
        loop {
            let leader = self.leader();
            let response = match leader {
                Some(id) if id == self.id() => {
                    self.write_sql(statements.clone(), file.clone()).await
                }
                Some(id) => {
                    self.0
                        .links
                        .get(id)?
                        .call("write", &(&statements, &file))
                        .await
                }
                None => Err(not_connected("leader election in progress")),
            };
            match response {
                Ok((results, index)) => {
                    if leader != Some(self.id()) {
                        self.0
                            .links
                            .store
                            .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut self.0.stop.subscribe())
                            .await?;
                    }
                    return Ok(results);
                }
                Err(e) if is_retryable_write_error(&e) && Instant::now() < deadline => {
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_millis(250));
                }
                Err(e) => return Err(e),
            }
        }
    }
    async fn wait_leader_caught_up(&self) -> Result<()> {
        // The leader's blank entry fences preparation against unapplied writes
        // from previous terms. In steady state the first metrics read suffices.
        let mut rx = self.0.raft.metrics();
        let budget = Duration::from_millis(ELECTION_MAX_MS);
        match timeout(budget, async {
            loop {
                {
                    let cur = rx.borrow_watched();
                    if cur.current_leader != Some(self.id()) {
                        return Err(not_connected("forward to leader: leadership changed"));
                    }
                    if cur.last_applied.map(|id| id.leader_id) == Some(cur.vote.leader_id) {
                        return Ok(());
                    }
                }
                if rx.changed().await.is_err() {
                    return Err(not_connected("raft stopped"));
                }
            }
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(timed_out("timed out waiting for leader apply catch-up")),
        }
    }
    async fn write_sql(
        &self,
        statements: crate::value::Statements,
        file: Option<crate::synchronized::Attachment>,
    ) -> Result<(crate::value::Results, u64)> {
        // Spawn-protect sql_lock + client_write so cancelling an RPC never releases
        // sql_lock before the in-flight Raft entry finishes applying.
        let node = self.clone();
        let guard = node.0.sql_lock.clone().lock_owned().await;
        tokio::spawn(async move {
            let _guard = guard;
            node.wait_leader_caught_up().await?;
            for _ in 0..3 {
                let (cmd, results) = node
                    .0
                    .links
                    .store
                    .prepare_async(statements.clone(), file.clone())
                    .await?;
                let resp = node.client_write_classified(cmd).await?;
                if resp.data {
                    return Ok((results, resp.log_id.index));
                }
            }
            Err(err("synced database changed during write"))
        })
        .await
        .map_err(err)?
    }
    pub async fn leave(&self) -> Result<()> {
        if self.leader() == Some(self.id()) {
            let find_next = || {
                let live = self.live();
                self.0
                    .raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .membership()
                    .voter_ids()
                    .find(|id| *id != self.id() && live.contains(id))
            };
            let next = match find_next() {
                Some(id) => id,
                None => {
                    let _ = timeout(Duration::from_secs(2), self.update_membership()).await;
                    find_next().ok_or_else(|| not_connected("no successor"))?
                }
            };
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
            .map_err(timed_out)?;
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
            let s = slot;
            let next = self
                .with_target(move |t| Ok(t.batch(s, 1, false)?.pop()))
                .await?;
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

fn is_retryable_write_error(e: &std::io::Error) -> bool {
    if e.kind() != std::io::ErrorKind::NotConnected {
        return false;
    }
    let lower = e.to_string().to_ascii_lowercase();
    lower.contains("leader election in progress")
        || lower.contains("forward to leader")
        || lower.contains("has to forward request")
        || lower.contains("peer leaving")
        || lower.contains("node stopped")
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
    c.execute_batch(
        "PRAGMA busy_timeout=5000;
         PRAGMA local.synchronous=NORMAL;
         PRAGMA local.wal_autocheckpoint=16384;
         PRAGMA stray.synchronous=NORMAL;
         PRAGMA stray.wal_autocheckpoint=16384;",
    )
    .map_err(err)?;
    Ok(c)
}

fn packet_reader(stream: tonic::Streaming<Packet>) -> impl tokio::io::AsyncBufRead + Unpin {
    use futures_util::TryStreamExt;
    tokio_util::io::StreamReader::new(
        stream
            .map_ok(|p| tonic::codegen::Bytes::from(p.data))
            .map_err(crate::status_err),
    )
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
    let saved = store.roster();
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
                    .map_err(timed_out)?
            }
        })
        .buffer_unordered(128)
        .filter_map(|r| async move { r.ok().map(Ok) })
}
impl Node {
    async fn update_membership(&self) -> Result<()> {
        let _guard = self.0.membership_lock.lock().await;
        let mut peers: Vec<crate::Peer> = self
            .0
            .links
            .store
            .roster()
            .peers
            .values()
            .cloned()
            .collect();
        {
            let seen = self.0.links.seen.lock().unwrap();
            peers.sort_by_key(|p| seen.get(&p.id).map_or(Duration::MAX, |(_, rtt)| *rtt));
        }
        let mut m = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        let mut added_learner = false;
        for p in &peers {
            if m.membership().get_node(&p.id).is_none() {
                self.0
                    .raft
                    .add_learner(p.id, BasicNode::new(p.addr.to_string()), false)
                    .await
                    .map_err(err)?;
                added_learner = true;
            }
        }
        if added_learner {
            m = self
                .0
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .clone();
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
            .ok_or_else(|| not_connected("leader election in progress"))?;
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
        self.0.membership_work.notify_one();
        tracing::info!("member joined");
        self.0.links.store.admission_async().await
    }
    pub async fn remove(&self, name: &str) -> Result<()> {
        let leader = self
            .leader()
            .ok_or_else(|| not_connected("leader election in progress"))?;
        if leader != self.id() {
            return self.0.links.get(leader)?.call("remove", &name).await;
        }
        self.remove_member(name).await
    }
    async fn remove_member(&self, name: &str) -> Result<()> {
        let _guard = self.0.membership_lock.lock().await;
        let peer = self
            .0
            .links
            .store
            .roster()
            .peers
            .values()
            .find(|p| p.name == name)
            .cloned()
            .ok_or_else(|| not_found("unknown member"))?;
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
        self.0.links.evict(peer.id);
        self.0.links.reset_channel(peer.id);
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

#[tokio::test]
async fn cancelling_a_queued_write_does_not_submit_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::from_toml(include_str!("../murmuration.example.toml")).unwrap();
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = "127.0.0.1:0".parse().unwrap();
    let node = Node::start(cfg).await.unwrap();
    node.execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    let guard = node.0.sql_lock.lock().await;
    let mut write =
        Box::pin(node.write_sql(vec![("INSERT INTO account VALUES(1)".into(), vec![])], None));
    assert!(futures_util::poll!(&mut write).is_pending());
    drop(write);
    tokio::task::yield_now().await;
    drop(guard);
    node.execute_synced("INSERT INTO account VALUES(2)", &[])
        .await
        .unwrap();
    let count: i64 = node
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM synchronized.account", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 1);
    node.stop().await.unwrap();
}
