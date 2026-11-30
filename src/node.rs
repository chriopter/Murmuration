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
    stray::{CopyAck, Record, Row, Target, Write},
    synchronized::{C, Command, Group, Roster, Store},
    timed_out,
};
use futures_util::{StreamExt, TryStreamExt, future::join_all, stream::FuturesUnordered};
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

const POINT_PROBES: usize = 8;
const FULL_REPAIR_INTERVAL: Duration = Duration::from_secs(3600);
const REPAIR_BATCH_SIZE: usize = 256;
// Keep wire pages large, but yield the SQLite writer between replica commits.
const PARITY_COMMIT_ROWS: usize = 96;
const PARITY_IN_FLIGHT: usize = 2;
type PlacementView = (Arc<Roster>, Vec<u64>);
enum ParityWrite {
    Merge(Vec<Write>),
    Maintenance(Box<dyn FnOnce(&mut Target) + Send>),
}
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
enum Launch<'a> {
    Start,
    Found,
    Join(&'a str),
}
struct Inner {
    // Serialize overlapping repair offers while a missing copy is in flight.
    repair_offers: tokio::sync::Mutex<()>,
    copy_count: std::sync::atomic::AtomicU64,
    cfg: Config,
    peer: crate::Peer,
    bootstrap: bool,
    sql_lock: tokio::sync::Mutex<()>,
    membership_lock: tokio::sync::Mutex<()>,
    handoff_complete: tokio::sync::OnceCell<()>,
    links: Links,
    raft: Group,
    target: Arc<Mutex<Target>>,
    query_readers: Arc<crate::query::Readers>,
    relations: Arc<BTreeMap<String, crate::relation::Relation>>,
    writer: Mutex<Option<std::thread::JoinHandle<()>>>,
    checkpoints: Mutex<Vec<crate::checkpoint::Checkpoint>>,
    writes: tokio::sync::mpsc::Sender<Write>,
    parity_writes: tokio::sync::mpsc::Sender<ParityWrite>,
    parity_work: tokio::sync::Notify,
    membership_work: tokio::sync::Notify,
    stop: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

fn holder_score(id: &str, member: &str) -> Vec<u8> {
    // Keep the existing wire-independent score for tables addressed by ID.
    crate::auth::hash(&serde_json::to_vec(&([id], member)).expect("string tuple"))
}

impl Node {
    pub async fn start(cfg: Config) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::from_listener(cfg, socket).await
    }
    pub async fn from_listener(cfg: Config, socket: TcpListener) -> Result<Self> {
        Self::launch(cfg, socket, Launch::Start).await
    }
    /// Create a one-node mesh in a data directory without a saved roster.
    pub async fn found(cfg: Config) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::found_from_listener(cfg, socket).await
    }
    /// Found a mesh using an already bound listener.
    pub async fn found_from_listener(cfg: Config, socket: TcpListener) -> Result<Self> {
        Self::launch(cfg, socket, Launch::Found).await
    }
    pub async fn join(cfg: Config, token: &str) -> Result<Self> {
        let socket = TcpListener::bind(cfg.node.listen).await?;
        Self::launch(cfg, socket, Launch::Join(token)).await
    }
    async fn launch(cfg: Config, socket: TcpListener, mode: Launch<'_>) -> Result<Self> {
        cfg.validate()?;
        let dir = cfg.node.data_dir.clone();
        let key_path = dir.join(&cfg.node.key);
        let tables = cfg.tables.clone();
        let (identity, store, mut target, reader, checkpoints) =
            tokio::task::spawn_blocking(move || -> Result<_> {
                std::fs::create_dir_all(&dir)?;
                let identity = Arc::new(crate::auth::Identity::open(&key_path)?);
                let app_path = dir.join("app.db");
                let app = Connection::open(&app_path).map_err(err)?;
                let meta = Connection::open(dir.join("synchronized.db")).map_err(err)?;
                let store = Store::init_at(app_path, meta, app)?;
                let mut target = Target::open(dir.clone(), &tables, store.events().clone())?;
                target.bind_legacy_nodes(&store.roster())?;
                Connection::open(dir.join("local.db"))
                    .map_err(err)?
                    .execute_batch(
                        "PRAGMA journal_mode=WAL;
                 PRAGMA synchronous=NORMAL;
                 PRAGMA wal_autocheckpoint=0;
                 PRAGMA busy_timeout=5000;",
                    )
                    .map_err(err)?;
                attached(&dir)?;
                let path = dir.join("stray.db");
                let reader = target.reader(&path)?;
                let checkpoints = ["stray.db", "app.db", "local.db", "synchronized.db"]
                    .iter()
                    .map(|file| crate::checkpoint::Checkpoint::start(&dir.join(file)))
                    .collect::<Result<Vec<_>>>()?;
                Ok((identity, store, target, reader, checkpoints))
            })
            .await
            .map_err(err)??;
        let saved = store.roster();
        match mode {
            Launch::Start if saved.peers.is_empty() => {
                return Err(err(format!(
                    "no mesh in {}: join one with an invite token, or found a new mesh explicitly (murmur start --new-mesh / Node::found)",
                    cfg.node.data_dir.display()
                )));
            }
            Launch::Found if !saved.peers.is_empty() => {
                return Err(err("data dir already belongs to a mesh; use start"));
            }
            _ => {}
        }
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
        let seed = match mode {
            Launch::Start => {
                if saved.removed.contains(&peer.key) {
                    return Err(err(REMOVED));
                }
                refresh_roster(&cfg, &peer, &identity, &store).await?;
                None
            }
            Launch::Found => {
                let mut r = Roster::default();
                r.register(peer.clone());
                Some((r, None))
            }
            Launch::Join(token) => {
                use base64::Engine;
                let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(token)
                    .map_err(err)?;
                let (leader, secret): (crate::Peer, Vec<u8>) =
                    serde_json::from_slice(&bytes).map_err(err)?;
                if !saved.peers.is_empty() && !saved.peers.values().any(|p| p.key == leader.key) {
                    return Err(err("invite belongs to an unknown leader"));
                }
                let link = Link::new(&leader, &crate::auth::Identity::from_der(secret)?)?;
                let request = (peer.clone(), identity.sign(&peer)?);
                // An election in progress (no leader known, or the inviter unreachable a moment): try again for a
                // while instead of failing the join, which an operator would then retry by hand.
                let mut tries = 0;
                let (r, index) = loop {
                    match link.call("join", &request).await {
                        Err(e) if tries < JOIN_TRIES && join_retryable(&e) => {
                            tries += 1;
                            tracing::warn!(error=%e, "join not taken yet; trying again");
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        }
                        result => break result?,
                    }
                };
                tracing::info!(node=%peer.name, leader=%leader.name, "joined mesh");
                Some((r, Some(index)))
            }
        };
        if let Some((roster, through)) = seed {
            let store = store.clone();
            tokio::task::spawn_blocking(move || store.seed(roster, through))
                .await
                .map_err(err)??;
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
        let seen: SeenMap = Arc::new(Mutex::new(crate::mesh::Contacts {
            peers: roster
                .peers
                .keys()
                .map(|&id| (id, crate::mesh::Contact::Seen(Instant::now())))
                .collect(),
            changed: Default::default(),
        }));
        let links = Links {
            store: store.clone(),
            identity,
            cache: Default::default(),
            seen,
            rpc_count: Default::default(),
        };
        let settings = openraft::Config {
            cluster_name: "murmur".into(),
            // OpenRaft wraps the heartbeat round trip in this same timeout.
            heartbeat_interval: 1000,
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
        target.draining = roster.is_retired(peer.id);
        let relations = target.tables.clone();
        let target = Arc::new(Mutex::new(target));
        let (writes, mut queued) = tokio::sync::mpsc::channel::<Write>(256);
        let (parity_writes, mut replicas) = tokio::sync::mpsc::channel::<ParityWrite>(32);
        let writer_target = target.clone();
        let writer_store = links.store.clone();
        let mut writer_stop = stop.subscribe();
        let runtime = tokio::runtime::Handle::current();
        let writer = std::thread::Builder::new()
            .name("stray-writer".into())
            .spawn(move || {
                let mut last_replica = Instant::now();
                loop {
                    let mut first = Vec::new();
                    let next = runtime.block_on(async {
                        tokio::select! {
                            biased;
                            _ = writer_stop.changed() => None,
                            n = queued.recv_many(&mut first, 256) => {
                                if n == 0 { return None }
                                Some((last_replica.elapsed() >= Duration::from_millis(4))
                                    .then(|| replicas.try_recv().ok()).flatten())
                            }
                            job = replicas.recv() => {
                                job.map(Some)
                            }
                        }
                    });
                    let Some(replica) = next else { break };
                    if replica.is_some() {
                        last_replica = Instant::now();
                    }
                    {
                        let mut target = writer_target.lock().unwrap();
                        target.single_member = writer_store.roster().peers.len() == 1;
                        // Include arrivals while the writer was acquiring the lock.
                        while first.len() < 256 {
                            let Ok(write) = queued.try_recv() else { break };
                            first.push(write);
                        }
                        if !first.is_empty() {
                            target.write_available(first, || queued.try_recv().ok());
                        }
                        if let Some(job) = replica {
                            let mut merges = Vec::new();
                            for job in std::iter::once(job)
                                .chain(std::iter::from_fn(|| replicas.try_recv().ok()))
                                .take(32)
                            {
                                match job {
                                    ParityWrite::Merge(rows) => merges.extend(rows),
                                    ParityWrite::Maintenance(work) => {
                                        if !merges.is_empty() {
                                            target.write_batch(std::mem::take(&mut merges));
                                        }
                                        work(&mut target);
                                    }
                                }
                                if merges.len() >= 256 {
                                    break;
                                }
                            }
                            if !merges.is_empty() {
                                target.write_batch(merges);
                            }
                        }
                    }
                }
            })?;
        let n = Self(Arc::new(Inner {
            writer: Mutex::new(Some(writer)),
            relations,
            query_readers: Arc::new(crate::query::Readers::new(
                cfg.node.data_dir.join("stray.db"),
            )),
            cfg,
            peer,
            bootstrap,
            sql_lock: Default::default(),
            membership_lock: Default::default(),
            repair_offers: Default::default(),
            copy_count: Default::default(),
            handoff_complete: Default::default(),
            links,
            raft,
            target,
            checkpoints: Mutex::new(checkpoints),
            writes,
            parity_writes,
            parity_work: Default::default(),
            membership_work: Default::default(),
            stop,
            tasks: Mutex::new(vec![]),
        }));
        // Snapshot and file requests can exceed tonic's default 4 MiB limit.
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
        let parity = tokio::spawn(async move { bg.apply_parity(reader).await });
        n.0.tasks
            .lock()
            .unwrap()
            .extend([server, heart, maintenance, parity]);
        if matches!(mode, Launch::Start) && !bootstrap {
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
        self.0.links.store.subscribe(table)
    }
    pub fn id(&self) -> u64 {
        self.0.peer.id
    }
    pub fn connection(&self) -> Result<Connection> {
        sync_io(|| attached(&self.0.cfg.node.data_dir))
    }
    /// Retired from the mesh (a leave under way): its synced copy no longer follows, so its reads are stale.
    pub fn leaving(&self) -> bool {
        self.0.links.store.roster().is_retired(self.id())
    }
    pub fn leader(&self) -> Option<u64> {
        self.0.raft.metrics().borrow_watched().current_leader
    }
    /// Total outbound mesh RPCs sent by this node since start.
    pub fn outbound_rpc_count(&self) -> u64 {
        self.0.links.rpc_count()
    }
    /// Number of parity and delete record copies sent since start, including retries.
    pub fn outbound_copy_count(&self) -> u64 {
        self.0.copy_count.load(std::sync::atomic::Ordering::Relaxed)
    }
    fn live_ttl(peer_count: usize) -> Duration {
        let remote = peer_count.saturating_sub(1) as u64;
        let cycle_ms = remote.saturating_mul(HEARTBEAT_TICK.as_millis() as u64);
        Duration::from_millis(cycle_ms.saturating_mul(2).max(4000))
    }
    pub fn live_members(&self) -> Vec<u64> {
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
                    || seen.peers.get(&p.id).is_some_and(|last| last.recent(ttl)),
            })
            .collect()
    }
    fn note_inbound_peer(&self, id: u64) {
        self.0.links.seen.lock().unwrap().touch(id);
    }
    /// Rank holders using the primary address value as the row ID. For distinct
    /// preferred values and row IDs, use [Self::placement_for_row].
    pub fn placement(&self, addr: &str, aliases: &[String]) -> Vec<u64> {
        self.placement_for_row(
            addr,
            aliases,
            addr.split_once('\0').map_or(addr, |(_, id)| id),
        )
    }
    /// Rank holders for an addressed row using its unqualified row ID.
    pub fn placement_for_row(&self, addr: &str, aliases: &[String], id: &str) -> Vec<u64> {
        self.placement_on(
            addr,
            Some(aliases),
            id,
            self.live_members(),
            &self.0.links.store.roster(),
        )
    }
    fn ideal_holders(&self, r: &Record) -> Vec<u64> {
        let roster = self.0.links.store.roster();
        let all = roster.peers.keys().copied().collect();
        self.placement_on(&r.addr, r.node_aliases(), r.id(), all, &roster)
    }
    fn placement_on(
        &self,
        addr: &str,
        aliases: Option<&[String]>,
        id: &str,
        mut live: Vec<u64>,
        roster: &Roster,
    ) -> Vec<u64> {
        let Some((table, value)) = addr.split_once('\0') else {
            return Vec::new();
        };
        let crate::Table::Stray { parity, .. } = self.0.cfg.table(table) else {
            return Vec::new();
        };
        live.retain(|p| !roster.is_retired(*p));
        let Some(rule) = parity else { return live };
        let peers = &roster.peers;
        let homes = aliases
            .into_iter()
            .flat_map(|aliases| {
                std::iter::once(value).chain(
                    aliases
                        .iter()
                        .filter_map(|a| a.split_once('\0').map(|(_, v)| v)),
                )
            })
            .filter_map(|value| roster.resolve(value));
        let required = rule.required_copies(
            roster.placement_members(),
            aliases.map_or(0, |a| a.len() + 1),
        );
        let zones = rule.zones.map_or(1, |n| n.get());
        let zone = |id| peers.get(&id).map_or("", |p| p.zone.as_str());
        let mut covered = BTreeSet::new();
        let mut dest = Vec::new();
        let mut candidates = live;
        // Preferred homes have a fixed order. Hash only when a spare is needed.
        for home in homes {
            if let Some(i) = candidates.iter().position(|&p| p == home) {
                candidates.swap_remove(i);
                dest.push(home);
                covered.insert(zone(home));
            }
        }
        if dest.len() >= required && covered.len() >= zones {
            return dest;
        }
        candidates.sort_by_cached_key(|peer| {
            let name = peers.get(peer).map_or("", |p| p.name.as_str());
            (std::cmp::Reverse(holder_score(id, name)), *peer)
        });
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
    /// Store an immutable row. With parity configured, prefer the named nodes
    /// before filling the remaining copies by row ID. Pass an empty slice for hash placement.
    pub async fn put_stray(&self, table: &str, row: Row, nodes: &[&str]) -> Result<()> {
        self.put_stray_source(table, row, nodes, None).await
    }
    async fn incoming_file(&self) -> Result<(tempfile::TempPath, tokio::fs::File)> {
        let dir = self.0.cfg.node.data_dir.join("blobs");
        tokio::task::spawn_blocking(move || {
            let (file, path) = tempfile::Builder::new()
                .prefix("incoming")
                .tempfile_in(dir)?
                .into_parts();
            Ok((path, tokio::fs::File::from_std(file)))
        })
        .await
        .map_err(err)?
    }
    /// Store a streamed file with the same placement rules as [Self::put_stray].
    pub async fn put_stray_reader(
        &self,
        table: &str,
        row: Row,
        mut reader: impl tokio::io::AsyncRead + Unpin,
        nodes: &[&str],
    ) -> Result<()> {
        let (tmp, mut file) = self.incoming_file().await?;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut digest = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        let mut buf = vec![0; 64 * 1024];
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            digest.update(&buf[..n]);
            file.write_all(&buf[..n]).await?;
        }
        tokio::io::AsyncWriteExt::flush(&mut file).await?;
        self.put_stray_source(
            table,
            row,
            nodes,
            Some((tmp.to_path_buf(), digest.finish().as_ref().to_vec())),
        )
        .await
    }
    async fn put_stray_source(
        &self,
        table: &str,
        mut row: Row,
        nodes: &[&str],
        file: Option<(std::path::PathBuf, Vec<u8>)>,
    ) -> Result<()> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        row.id = format!("{table}\0{}", row.id);
        let roster = self.0.links.store.roster();
        let mut addresses = nodes.iter().map(|name| {
            let id = roster
                .binding_id(name)
                .ok_or_else(|| not_found(format!("unknown placement node {name}")))?;
            Ok(format!("{table}\0\0{id}"))
        });
        let addr = addresses
            .next()
            .transpose()?
            .unwrap_or_else(|| row.id.clone());
        let mut aliases = addresses.collect::<Result<Vec<_>>>()?;
        aliases.retain(|a| a != &addr);
        aliases.sort_unstable();
        aliases.dedup();
        if row.blob.is_some() {
            return Err(err("use put_stray_reader for files"));
        }
        let (path, digest) = file.unzip();
        let record = Record {
            known_holders: None,
            path,
            digest,
            addr,
            has_nodes: !nodes.is_empty(),
            aliases,
            row,
            written: crate::stray::write_time(),
            deleted: None,
        };
        if roster.peers.len() == 1 && !roster.is_retired(self.id()) {
            return self.first_copy(record).await;
        }
        let mut tried = BTreeSet::new();
        let mut last_err = None;
        for _ in 0..2 {
            let mut candidates = self.record_holders(&record);
            if candidates.contains(&self.id()) {
                return self.first_copy(record).await;
            }
            candidates.retain(|id| !tried.contains(id));
            if candidates.is_empty() {
                break;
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
    pub async fn delete_stray(&self, table: &str, id: &str) -> Result<()> {
        self.delete_stray_on(table, id, &[]).await
    }
    /// Delete a stray row, checking `self` and `hint_nodes` (e.g. known home holders)
    /// before any broader search, and replicating the tombstone only to the row's holders.
    pub async fn delete_stray_on(&self, table: &str, id: &str, hint_nodes: &[u64]) -> Result<()> {
        self.delete_stray_many(table, &[id], hint_nodes)
            .await
            .pop()
            .unwrap()
    }

    /// Delete immutable rows in batches, returning one result per ID in input order.
    pub async fn delete_stray_many(
        &self,
        table: &str,
        ids: &[&str],
        hint_nodes: &[u64],
    ) -> Vec<Result<()>> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return ids
                .iter()
                .map(|_| Err(err("expected stray table")))
                .collect();
        }
        let roster = self.0.links.store.roster();
        let hints: Vec<_> = hint_nodes
            .iter()
            .filter_map(|&id| roster.resolve_id(id))
            .collect();
        let mut results = Vec::with_capacity(ids.len());
        for page in ids.chunks(REPAIR_BATCH_SIZE) {
            let keys: Vec<_> = page.iter().map(|id| format!("{table}\0{id}")).collect();
            let local = self
                .with_target(move |t| {
                    Ok(keys
                        .into_iter()
                        .map(|key| {
                            let row = t.lookup(&key);
                            (key, row)
                        })
                        .collect::<Vec<_>>())
                })
                .await;
            let local = match local {
                Ok(rows) => rows,
                Err(e) => {
                    results.extend(page.iter().map(|_| Err(err(&e))));
                    continue;
                }
            };
            let hints = &hints;
            let mut found = futures_util::stream::iter(local.into_iter().enumerate().map(
                |(i, (key, row))| async move {
                    let copies = match row {
                        Ok(Some(row)) => Ok((row, vec![self.id()])),
                        Ok(None) => self.remote_delete_source(&key, hints).await,
                        Err(e) => Err(e),
                    };
                    (i, copies)
                },
            ))
            .buffer_unordered(POINT_PROBES);
            let start = results.len();
            results.extend(page.iter().map(|_| Ok(())));
            let mut tombs = Vec::new();
            while let Some((i, source)) = found.next().await {
                match source {
                    Ok((mut row, mut dest)) => {
                        row.path = None;
                        row.row.value.clear();
                        row.deleted = Some(crate::stray::now());
                        dest.extend(self.record_holders(&row));
                        dest.sort_unstable();
                        dest.dedup();
                        tombs.push((start + i, row, dest));
                    }
                    Err(e) => results[start + i] = Err(e),
                }
            }
            let copies: Vec<_> = tombs
                .iter()
                .map(|(_, row, dest)| (row, dest.as_slice()))
                .collect();
            let remote = self.copy_batch(&copies).await;
            let mut local = Vec::new();
            let mut indices = Vec::new();
            let mut repair = Vec::new();
            for ((i, row, dest), ack) in tombs.into_iter().zip(remote) {
                if ack.is_err() || self.ideal_holders(&row).iter().any(|id| !dest.contains(id)) {
                    repair.push(async move { (i, self.first_copy(row).await) });
                } else if dest.contains(&self.id()) {
                    indices.push(i);
                    local.push(row);
                }
            }
            if !local.is_empty() {
                match self.merge_batch(local).await {
                    Ok(acks) => {
                        for (i, ack) in indices.into_iter().zip(acks) {
                            results[i] = ack.map(|_| ());
                        }
                    }
                    Err(e) => {
                        for i in indices {
                            results[i] = Err(err(&e));
                        }
                    }
                }
            }
            for (i, result) in join_all(repair).await {
                results[i] = result;
            }
        }
        results
    }
    /// Release this node's copy of an immutable stray ID, including future repairs.
    pub fn forget_local(&self, table: &str, id: &str) -> Result<()> {
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        sync_io(|| {
            self.0
                .target
                .lock()
                .unwrap()
                .discard(&format!("{table}\0{id}"), None, true)
        })
    }
    async fn heartbeat(&self) {
        let mut timer = tokio::time::interval(HEARTBEAT_TICK);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut cursor = 0;
        loop {
            timer.tick().await;
            let roster = self.0.links.store.roster();
            let peers: Vec<_> = roster
                .peers
                .keys()
                .copied()
                .filter(|p| *p != self.id())
                .collect();
            let fresh = Self::live_ttl(roster.peers.len()) / 2;
            let batch = {
                let seen = self.0.links.seen.lock().unwrap();
                peers
                    .iter()
                    .cycle()
                    .skip(cursor)
                    .take(peers.len())
                    .filter(|p| seen.peers.get(p).is_none_or(|t| !t.recent(fresh)))
                    .take(4)
                    .copied()
                    .collect::<Vec<_>>()
            };
            if let Some(last) = batch.last() {
                cursor = (peers.iter().position(|p| p == last).unwrap() + 1) % peers.len();
            }
            join_all(batch.into_iter().map(|id| async move {
                if timeout(Duration::from_secs(1), async {
                    self.0.links.get(id)?.call::<_, ()>("ping", &()).await
                })
                .await
                .is_err()
                {
                    self.0.links.evict(id);
                }
            }))
            .await;
        }
    }
    async fn maintain(&self) {
        let mut previous_leader = None;
        let mut repaired = Vec::new();
        let mut previous: Option<Arc<Roster>> = None;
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
            let roster = self.0.links.store.roster();
            let roster_changed = previous.as_ref().is_none_or(|old| {
                !Arc::ptr_eq(old, &roster)
                    && !old
                        .peers
                        .keys()
                        .map(|&p| (p, old.resolve_id(p)))
                        .eq(roster.peers.keys().map(|&p| (p, roster.resolve_id(p))))
            });
            let live = self.live_members();
            let full = previous.is_none() || last_full_sweep.elapsed() >= FULL_REPAIR_INTERVAL;
            let mut changed = std::mem::take(&mut self.0.links.seen.lock().unwrap().changed);
            if full || roster_changed || live != repaired || !changed.is_empty() {
                changed.extend(
                    live.iter()
                        .chain(&repaired)
                        .copied()
                        .filter(|p| live.contains(p) != repaired.contains(p)),
                );
                let scans = if full || roster_changed {
                    vec![None]
                } else {
                    changed.iter().copied().map(Some).collect()
                };
                let delta = previous.as_ref().filter(|_| !full).map(|old| {
                    (
                        (old.clone(), repaired.clone()),
                        (roster.clone(), live.clone()),
                    )
                });
                let queued = if roster.peers.len() == 1 {
                    let store = self.0.links.store.clone();
                    self.parity_write(move |t| {
                        if store.roster().peers.len() == 1 {
                            t.clear_copy_work()?;
                        }
                        Ok(())
                    })
                    .await
                } else {
                    self.queue_repairs(scans, delta).await
                };
                if queued.is_ok() {
                    if roster.peers.len() > 1 {
                        self.0.parity_work.notify_one();
                    }
                    if full {
                        last_full_sweep = Instant::now();
                    }
                    previous = Some(roster);
                    repaired = live;
                } else {
                    self.0.links.seen.lock().unwrap().changed.extend(changed);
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
    async fn index_standalone_rows(&self) -> Result<()> {
        for (table, relation) in self.0.relations.iter() {
            if !relation.compact {
                continue;
            }
            let name = table.clone();
            let Some(through) = self
                .with_target(move |t| t.compact_high_water(&name))
                .await?
            else {
                continue;
            };
            let mut first = i64::MIN;
            while first <= through {
                let name = table.clone();
                let last = self
                    .parity_write(move |t| {
                        t.index_compact_page(&name, first, through, REPAIR_BATCH_SIZE)
                    })
                    .await?;
                let Some(last) = last else { break };
                first = last + 1;
            }
        }
        Ok(())
    }
    async fn queue_repairs(
        &self,
        scans: Vec<Option<u64>>,
        delta: Option<(PlacementView, PlacementView)>,
    ) -> Result<()> {
        // Bound the sweep even when new first copies are arriving continuously.
        if scans.contains(&None) {
            self.index_standalone_rows().await?;
        }
        let through = self.with_target(|t| t.last_slot()).await?;
        for peer in scans {
            let mut after = 0;
            while after < through {
                let delta = delta.clone();
                let node = self.clone();
                let next = self
                    .parity_write(move |t| {
                        let Some((old, new)) = delta else {
                            return t.queue_repair(peer, after, through, REPAIR_BATCH_SIZE, None);
                        };
                        let compare = |addr: &str, aliases: Option<&[String]>, id: &str| {
                            let place = |(roster, live): &PlacementView| {
                                node.placement_and_dependencies(addr, aliases, id, live, roster)
                            };
                            let (mut before, old_deps) = place(&old);
                            let (after, new_deps) = place(&new);
                            let moved = before.len() != after.len()
                                || before.iter().any(|p| !after.contains(p));
                            // A lost and restored connection between scans can hide a peer restart.
                            let reconnected =
                                peer.is_some_and(|p| before.contains(&p) && after.contains(&p));
                            if reconnected {
                                before.retain(|p| Some(*p) != peer);
                            }
                            (
                                (moved || reconnected).then_some(before),
                                (old_deps != new_deps).then_some(new_deps),
                            )
                        };
                        t.queue_repair(peer, after, through, REPAIR_BATCH_SIZE, Some(&compare))
                    })
                    .await?;
                let Some(slot) = next else { break };
                after = slot;
                self.0.parity_work.notify_one();
            }
        }
        Ok(())
    }
    fn record_holders(&self, r: &Record) -> Vec<u64> {
        self.placement_on(
            &r.addr,
            r.node_aliases(),
            r.id(),
            self.live_members(),
            &self.0.links.store.roster(),
        )
    }
    fn holders_and_dependencies(
        &self,
        r: &Record,
        live: &[u64],
        roster: &Roster,
    ) -> (Vec<u64>, Vec<u64>) {
        self.placement_and_dependencies(&r.addr, r.node_aliases(), r.id(), live, roster)
    }
    fn placement_and_dependencies(
        &self,
        addr: &str,
        aliases: Option<&[String]>,
        id: &str,
        live: &[u64],
        roster: &Roster,
    ) -> (Vec<u64>, Vec<u64>) {
        let holders = self.placement_on(addr, aliases, id, live.to_vec(), roster);
        // Only remote liveness changes trigger a dependency repair.
        let mut deps: Vec<_> = holders
            .iter()
            .copied()
            .filter(|&peer| peer != self.id())
            .collect();
        for peer in roster.peers.keys().filter(|p| !live.contains(p)) {
            let mut returned = live.to_vec();
            returned.push(*peer);
            if self
                .placement_on(addr, aliases, id, returned, roster)
                .contains(peer)
            {
                deps.push(*peer);
            }
        }
        (holders, deps)
    }
    async fn first_copy(&self, record: Record) -> Result<()> {
        // Check membership while holding the same mutex as the repair scan.
        // A row written beyond the scan's high-water mark must queue copies.
        if self.0.writes.capacity() == self.0.writes.max_capacity()
            && !self.0.writes.is_closed()
            && self.0.links.store.roster().peers.len() == 1
            && tokio::runtime::Handle::current().runtime_flavor()
                == tokio::runtime::RuntimeFlavor::MultiThread
            && let Ok(target) = self.0.target.try_lock()
            && self.0.links.store.roster().peers.len() == 1
            && target.try_single(&record)?
        {
            return Ok(());
        }
        // Decode independent client payloads before entering the serialized
        // writer. Existing IDs still go through the immutable merge check.
        let columns = record
            .row
            .id
            .split_once('\0')
            .and_then(|(table, _)| self.0.relations.get(table))
            .filter(|t| {
                t.compact_inserts
                    && !record.has_nodes
                    && record.deleted.is_none()
                    && record.path.is_none()
                    && self.0.links.store.roster().peers.len() == 1
            })
            .and_then(|t| t.decode(&record.row.value).ok());
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.0
            .writes
            .send(Write {
                columns,
                record,
                parity: true,
                dependencies: None,
                reply,
            })
            .await
            .map_err(err)?;
        rx.await.map_err(err)??.require_stored()?;
        if self.0.links.store.roster().peers.len() > 1 {
            self.0.parity_work.notify_one();
        }
        Ok(())
    }

    /// A copy handed over by a leaving node: a tombstone already here means the row is deleted, a release that this
    /// holder let it go on purpose (`forget_local`): nothing to take in either case.
    async fn handoff_copy(&self, record: Record) -> Result<()> {
        let live = record.deleted.is_none();
        match self.first_copy(record).await {
            Err(e)
                if live
                    && matches!(
                        e.to_string().as_str(),
                        "row ID already deleted" | "row intentionally released here"
                    ) =>
            {
                Ok(())
            }
            other => other,
        }
    }

    async fn parity_write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Target) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.0
            .parity_writes
            .send(ParityWrite::Maintenance(Box::new(move |t| {
                let _ = reply.send(f(t));
            })))
            .await
            .map_err(err)?;
        rx.await.map_err(err)?
    }

    async fn apply_parity(&self, reader: Target) {
        let reader = Arc::new(Mutex::new(reader));
        loop {
            let pages = futures_util::stream::try_unfold(0, |slot| {
                let reader = reader.clone();
                async move {
                    let batch = tokio::task::spawn_blocking(move || {
                        reader.lock().unwrap().batch(slot, REPAIR_BATCH_SIZE, true)
                    })
                    .await
                    .map_err(err)??;
                    let next = batch.last().map(|(slot, _)| *slot);
                    Ok::<_, std::io::Error>(next.map(|slot| (batch, slot)))
                }
            });
            let results = pages
                .map_ok(|batch| self.apply_parity_page(batch))
                .try_buffer_unordered(PARITY_IN_FLIGHT);
            tokio::pin!(results);
            let mut retry_soon = false;
            let mut waiting_offline = false;
            while let Some(result) = results.next().await {
                match result {
                    Ok((retry, offline)) => {
                        retry_soon |= retry;
                        waiting_offline |= offline;
                    }
                    Err(e) => {
                        tracing::error!(%e, "parity pending read failed");
                        retry_soon = true;
                    }
                }
            }
            // A delete or a repair can replace an entry behind the batch cursor
            // while its old version is in flight. Revisit it before going idle.
            if !waiting_offline && !retry_soon {
                retry_soon = self.with_target(|t| t.has_pending()).await.unwrap_or(true);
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
                // Let a burst of first copies fill a wire page after an idle scan.
                sleep(Duration::from_millis(25)).await;
            }
        }
    }
    async fn apply_parity_page(&self, batch: Vec<(i64, Record)>) -> Result<(bool, bool)> {
        let mut retry_soon = false;
        let mut waiting_offline = false;
        let mut completed = Vec::new();
        let roster = self.0.links.store.roster();
        let live = self.live_members();
        let placements: Vec<_> = batch
            .iter()
            .map(|(_, r)| self.holders_and_dependencies(r, &live, &roster))
            .collect();
        let copies: Vec<_> = batch
            .iter()
            .zip(&placements)
            .map(|((_, record), (dest, _))| (record, dest.as_slice()))
            .collect();
        let results = self.copy_batch(&copies).await;
        for (((slot, r), (dest, deps)), result) in batch.into_iter().zip(placements).zip(results) {
            match result {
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
                    if stored && !dest.contains(&self.id()) {
                        let node = self.clone();
                        if let Err(e) = self
                            .parity_write(move |t| {
                                if node.record_holders(&r) == dest {
                                    t.discard(&r.row.id, r.deleted, false)?;
                                }
                                Ok(())
                            })
                            .await
                        {
                            tracing::debug!(%e, "parity discard pending");
                            retry_soon = true;
                        }
                    } else {
                        completed.push((slot, r.deleted, r.known_holders, deps));
                    }
                }
                Err(_) => retry_soon = true,
            }
        }
        let mut completed = completed.into_iter();
        while completed.len() > 0 {
            let completed: Vec<_> = completed.by_ref().take(PARITY_COMMIT_ROWS).collect();
            let node = self.clone();
            let roster = roster.clone();
            let live = live.clone();
            if let Err(e) = self
                .parity_write(move |t| {
                    // Revalidate placement under the writer lock without ranking every row again.
                    if !Arc::ptr_eq(&roster, &node.0.links.store.roster())
                        || node.live_members() != live
                    {
                        return Err(retry_write("membership changed during parity"));
                    }
                    t.complete_parity(completed.into_iter())
                })
                .await
            {
                tracing::debug!(%e, "parity completion pending");
                retry_soon = true;
            }
        }
        Ok((retry_soon, waiting_offline))
    }
    async fn copy_batch(&self, batch: &[(&Record, &[u64])]) -> Vec<Result<bool>> {
        let mut peers = BTreeMap::<u64, Vec<usize>>::new();
        for (index, (record, dest)) in batch.iter().enumerate() {
            // A displaced holder checks the surviving copies before discarding its own.
            let known = if dest.contains(&self.id()) {
                record.known_holders.as_deref().unwrap_or_default()
            } else {
                &[]
            };
            for &peer in dest
                .iter()
                .filter(|&&id| id != self.id() && !known.contains(&id))
            {
                peers.entry(peer).or_default().push(index);
            }
        }
        let mut results: Vec<_> = batch.iter().map(|_| Ok(false)).collect();
        let calls = peers.into_iter().map(|(peer, indices)| async move {
            let (offers, indices): (Vec<_>, Vec<_>) = indices
                .into_iter()
                .partition(|&i| batch[i].0.known_holders.is_some());
            let mut replies = Vec::new();
            if !offers.is_empty() {
                let keys: Vec<_> = offers
                    .iter()
                    .map(|&i| (&batch[i].0.row.id, batch[i].0.deleted))
                    .collect();
                let reply: Result<Vec<CopyAck>> =
                    async { self.0.links.get(peer)?.call("offer", &keys).await }.await;
                match reply {
                    Ok(acks) if acks.len() == offers.len() => {
                        replies.extend(offers.into_iter().zip(acks.into_iter().map(Ok)))
                    }
                    _ => replies.extend(
                        offers
                            .into_iter()
                            .map(|i| (i, Err(not_connected("repair offer incomplete")))),
                    ),
                }
            }
            self.0
                .copy_count
                .fetch_add(indices.len() as u64, std::sync::atomic::Ordering::Relaxed);
            let (rows, files): (Vec<_>, Vec<_>) = indices
                .into_iter()
                .partition(|&i| batch[i].0.path.is_none());
            if !rows.is_empty() {
                let records: Vec<_> = rows.iter().map(|&i| batch[i].0).collect();
                let result: Result<Vec<std::result::Result<CopyAck, String>>> = async {
                    let acks: Vec<_> = self
                        .0
                        .links
                        .get(peer)?
                        .call("merge_batch", &records)
                        .await?;
                    if acks.len() != records.len() {
                        return Err(err("incomplete batch acknowledgement"));
                    }
                    Ok(acks)
                }
                .await;
                match result {
                    Ok(acks) => replies.extend(
                        rows.into_iter()
                            .zip(acks.into_iter().map(|ack| ack.map_err(err))),
                    ),
                    Err(e) => replies.extend(rows.into_iter().map(|i| (i, Err(err(&e))))),
                }
            }
            for i in files {
                let ack = async {
                    self.0
                        .links
                        .get(peer)?
                        .copy_record("merge", batch[i].0)
                        .await
                }
                .await;
                replies.push((i, ack));
            }
            replies
        });
        for (i, ack) in join_all(calls).await.into_iter().flatten() {
            match ack {
                Ok(CopyAck::Stored) => {
                    if let Ok(stored) = &mut results[i] {
                        *stored = true;
                    }
                }
                Ok(CopyAck::Released) => (),
                Err(e) => results[i] = Err(e),
            }
        }
        results
    }
    async fn merge_batch(&self, records: Vec<Record>) -> Result<Vec<Result<CopyAck>>> {
        if records.len() > REPAIR_BATCH_SIZE {
            return Err(err("too many records in merge batch"));
        }
        let mut writes = Vec::with_capacity(records.len());
        let mut replies = Vec::with_capacity(records.len());
        let mut wake = false;
        let roster = self.0.links.store.roster();
        let live = self.live_members();
        for record in records {
            let (reply, rx) = tokio::sync::oneshot::channel();
            let (holders, dependencies) = self.holders_and_dependencies(&record, &live, &roster);
            let parity = !holders.contains(&self.id());
            wake |= parity;
            writes.push(Write {
                columns: None,
                record,
                parity,
                dependencies: Some(dependencies),
                reply,
            });
            replies.push(rx);
        }
        self.0
            .parity_writes
            .send(ParityWrite::Merge(writes))
            .await
            .map_err(err)?;
        let mut acks = Vec::with_capacity(replies.len());
        for rx in replies {
            acks.push(rx.await.map_err(err)?);
        }
        if wake {
            self.0.parity_work.notify_one();
        }
        Ok(acks)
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
                    if r.deleted.is_none() && rule.zones.is_some_and(|n| zones.len() < n.get()) {
                        return Err(err("not enough distinct zones for configured replication"));
                    }
                    rule.required_copies(
                        roster.placement_members(),
                        r.node_aliases().map_or(0, |a| a.len() + 1),
                    )
                } else {
                    roster.placement_members()
                }
            }
            _ => return Err(err("expected qualified stray address")),
        };
        if r.deleted.is_none() && dest.len() < required {
            return Err(err("not enough holders for configured replication"));
        }
        Ok(())
    }
    async fn merge(&self, record: Record) -> Result<CopyAck> {
        // If we are receiving a copy while not currently in our own view of holders
        // (asymmetric failure detection during handoff/repair), queue parity so we
        // either confirm the peer is down or hand it back and discard once converged.
        self.merge_batch(vec![record]).await?.pop().unwrap()
    }
    async fn deleted_ids(&self, ids: Vec<String>) -> Result<Vec<String>> {
        let readers = self.0.query_readers.clone();
        tokio::task::spawn_blocking(move || {
            readers.snapshot(|db| crate::query::deleted_ids(db, &ids))
        })
        .await
        .map_err(err)?
    }

    async fn visit_peer<F>(
        &self,
        peer: u64,
        query: &crate::query::Query,
        mut visit: impl FnMut(Vec<Row>) -> F + Send,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send,
    {
        if peer == self.id() {
            let readers = self.0.query_readers.clone();
            let query = query.clone();
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Vec<Row>>>(4);
            tokio::task::spawn_blocking(move || {
                if let Err(e) = readers.snapshot(|db| {
                    query.pages(db, |batch| tx.blocking_send(Ok(batch)).map_err(err))
                }) {
                    let _ = tx.blocking_send(Err(e));
                }
            });
            while let Some(batch) = rx.recv().await {
                visit(batch?).await?;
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
        let mut stream = client
            .query(packet)
            .await
            .map_err(|s| link.handle_status(s))?
            .into_inner();
        while let Some(chunk) = stream.message().await.map_err(|s| link.handle_status(s))? {
            let hits: Vec<Row> = crate::codec::from_slice(&chunk.data)?;
            visit(hits).await?;
        }
        link.note_success();
        Ok(())
    }
    /// Filter the declared SQL columns on the hinted names or decimal IDs (including heirs).
    /// Empty hints scan all reachable members.
    pub async fn query_stray(
        &self,
        table: &str,
        where_sql: &str,
        params: &[crate::Value],
        order_by: &str,
        limit: usize,
        hint_nodes: &[&str],
    ) -> Result<StrayQueryResult> {
        use crate::query::Query;
        if !matches!(self.0.cfg.table(table), crate::Table::Stray { .. }) {
            return Err(err("expected stray table"));
        }
        let roster = self.0.links.store.roster();
        let live = self.live_members();
        let (mut peers, mut complete) = if hint_nodes.is_empty() {
            let complete = live.len() == roster.peers.len();
            (live, complete)
        } else {
            let mut peers = BTreeSet::new();
            let mut complete = true;
            for hint in hint_nodes {
                if let Some(id) = roster.resolve(hint).filter(|id| live.contains(id)) {
                    peers.insert(id);
                } else {
                    complete = false;
                }
                // A name taken again by a new node: what was addressed to it before lives with the old node's heir.
                for id in roster.former(hint) {
                    if live.contains(&id) {
                        peers.insert(id);
                    } else {
                        complete = false;
                    }
                }
            }
            (peers.into_iter().collect(), complete)
        };
        let limit = i64::try_from(limit).map_err(err)?;
        let scan_limit = limit.max(crate::query::PAGE_LIMIT);
        let query = |take| Query {
            table: table.into(),
            predicate: if where_sql.is_empty() { "1" } else { where_sql }.into(),
            params: params.iter().cloned().map(crate::value::Bound).collect(),
            order: if order_by.is_empty() { "id" } else { order_by }.into(),
            take,
        };
        if peers == [self.id()] {
            let query = query(limit);
            let readers = self.0.query_readers.clone();
            let rows = tokio::task::spawn_blocking(move || {
                readers.snapshot(|db| {
                    let mut rows = Vec::new();
                    query.visit(db, |row| {
                        rows.push(unqualify_row(row)?);
                        Ok(())
                    })?;
                    Ok(rows)
                })
            })
            .await
            .map_err(err)??;
            return Ok(StrayQueryResult { rows, complete });
        }
        if hint_nodes.is_empty()
            && limit > 0
            && let [crate::Value::Text(id)] = params
            && crate::query::exact_id(where_sql)
        {
            let row = self.get_stray_from(table, id, &[]).await?;
            return Ok(StrayQueryResult {
                rows: row.into_iter().collect(),
                complete,
            });
        }
        let mut take = limit;
        'scan: loop {
            let tbl = table.to_owned();
            let (db, relation) = self
                .with_target(move |t| {
                    let db = Connection::open_in_memory().map_err(err)?;
                    db.execute_batch("CREATE TABLE records(id TEXT PRIMARY KEY); BEGIN")
                        .map_err(err)?;
                    let relation = t.query_workspace(&db, &tbl)?;
                    Ok((db, relation))
                })
                .await?;
            let (pages, mut incoming) = tokio::sync::mpsc::channel::<Vec<Row>>(4);
            let worker = tokio::task::spawn_blocking(move || -> Result<_> {
                while let Some(batch) = incoming.blocking_recv() {
                    for hit in batch {
                        let fresh = db
                            .execute("INSERT OR IGNORE INTO records VALUES(?)", [&hit.id])
                            .map_err(err)?
                            != 0;
                        let id = hit
                            .id
                            .split_once('\0')
                            .ok_or_else(|| err("invalid qualified id"))?
                            .1;
                        if fresh {
                            relation.insert(&db, id, &hit.value, false)?;
                        }
                    }
                }
                Ok((db, relation))
            });
            let request = &query(take);
            let pages_tx = &pages;
            let mut fetches = Vec::with_capacity(peers.len());
            for &peer in &peers {
                fetches.push(async move {
                    let mut live_rows = 0;
                    let result = self
                        .visit_peer(peer, request, |hits| {
                            live_rows += hits.len();
                            async move { pages_tx.send(hits).await.map_err(err) }
                        })
                        .await;
                    (peer, result.map(|_| live_rows))
                });
            }
            let mut full = false;
            let mut failed = Vec::new();
            let replies = futures_util::stream::iter(fetches)
                .buffer_unordered(POINT_PROBES)
                .collect::<Vec<_>>()
                .await;
            drop(pages);
            let (db, relation) = worker.await.map_err(err)??;
            for (peer, result) in replies {
                match result {
                    Ok(n) => full |= n as i64 == take,
                    Err(e) if is_transport_error(&e) => {
                        self.0.links.evict(peer);
                        failed.push(peer);
                    }
                    Err(e) => return Err(e),
                }
            }
            if !failed.is_empty() {
                complete = false;
                peers.retain(|p| !failed.contains(p));
                if !peers.is_empty() {
                    continue;
                }
                return Ok(StrayQueryResult {
                    rows: Vec::new(),
                    complete,
                });
            }
            // Check only candidate IDs. Independent clocks (and retried immutable puts)
            // make a wall-clock cutoff unsafe for a stale copy from another holder.
            let (db, invalid) = if peers.len() <= 1 {
                (db, Vec::new())
            } else {
                let (db, keys) = tokio::task::spawn_blocking(move || -> Result<_> {
                    let keys = db
                        .prepare("SELECT id FROM records")
                        .map_err(err)?
                        .query_map([], |r| r.get::<_, String>(0))
                        .map_err(err)?
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .map_err(err)?;
                    Ok((db, keys))
                })
                .await
                .map_err(err)??;
                let mut invalid = Vec::new();
                for &peer in &peers {
                    for ids in keys.chunks(crate::query::PAGE_LIMIT as usize) {
                        let deleted: Vec<String> = if peer == self.id() {
                            self.deleted_ids(ids.to_vec()).await?
                        } else {
                            let reply =
                                async { self.0.links.get(peer)?.call("deleted_ids", &ids).await }
                                    .await;
                            match reply {
                                Ok(deleted) => deleted,
                                Err(e) if is_transport_error(&e) => {
                                    self.0.links.evict(peer);
                                    complete = false;
                                    peers.retain(|p| *p != peer);
                                    continue 'scan;
                                }
                                Err(e) => return Err(e),
                            }
                        };
                        invalid.extend(deleted);
                    }
                }
                (db, invalid)
            };
            let final_query = query(limit);
            let rows = tokio::task::spawn_blocking(move || {
                let mut rows = Vec::new();
                for key in invalid {
                    if let Some((_, id)) = key.split_once('\0') {
                        relation.remove(&db, id, false)?;
                    }
                }
                final_query.visit(&db, |row| {
                    rows.push(unqualify_row(row)?);
                    Ok(())
                })?;
                Ok::<_, std::io::Error>(rows)
            })
            .await
            .map_err(err)??;
            if rows.len() as i64 == limit || !full {
                return Ok(StrayQueryResult { rows, complete });
            }
            if take == scan_limit {
                return Ok(StrayQueryResult {
                    rows,
                    complete: false,
                });
            }
            take = take.saturating_mul(2).min(scan_limit);
        }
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
        let response = client
            .read_file(packet)
            .await
            .map_err(|s| link.handle_status(s))?;
        link.note_success();
        Ok(Box::pin(packet_reader(response.into_inner())))
    }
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
        let live = self.live_members();
        let preferred = match node {
            Some(peer) => self
                .0
                .links
                .store
                .roster()
                .resolve_id(peer)
                .into_iter()
                .collect(),
            None if parity.is_some() => self.preferred_file_peers(&key).await?,
            None => vec![self.id()],
        };
        let mut failure = None;
        for &peer in preferred.iter().filter(|p| live.contains(p)) {
            match self.file_from(peer, &key).await {
                Ok(file) => return Ok(file),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => failure = Some(e),
            }
        }
        let truncated = live.iter().filter(|p| !preferred.contains(p)).count() > POINT_PROBES;
        let mut reads: FuturesUnordered<_> = live
            .into_iter()
            .filter(|p| !preferred.contains(p))
            .take(POINT_PROBES)
            .map(|p| self.file_from(p, &key))
            .collect();
        while let Some(reply) = reads.next().await {
            match reply {
                Ok(file) => return Ok(file),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => failure = Some(e),
            }
        }
        if let Some(e) = failure {
            return Err(e);
        }
        if truncated {
            return Err(not_connected("incomplete file lookup"));
        }
        Err(not_found("file not found on reachable holders"))
    }
    async fn preferred_file_peers(&self, key: &str) -> Result<Vec<u64>> {
        let k = key.to_owned();
        let mut addresses = self.with_target(move |t| t.node_addresses(&k)).await?;
        let mut holder = self.id();
        if addresses.is_none() {
            for peer in self.point_peers(key, &[]).0 {
                if let Ok(link) = self.0.links.get(peer)
                    && let Ok(Some(binding)) = link.call("stray_node_addresses", &key).await
                {
                    addresses = Some(binding);
                    holder = peer;
                    break;
                }
            }
        }
        let roster = self.0.links.store.roster();
        let mut preferred: Vec<_> = addresses
            .into_iter()
            .flatten()
            .filter_map(|addr| {
                let (_, name) = addr.split_once('\0')?;
                roster.resolve(name)
            })
            .collect();
        if !preferred.contains(&holder) {
            preferred.push(holder);
        }
        Ok(preferred)
    }
    /// Prefer the named members or decimal node IDs, following any recorded heirs.
    pub async fn get_stray_from(
        &self,
        table: &str,
        id: &str,
        hint_nodes: &[&str],
    ) -> Result<Option<Row>> {
        if let Some(hit) = self.local_row(table, id)? {
            return Ok(hit);
        }
        let roster = self.0.links.store.roster();
        let hints: Vec<_> = hint_nodes
            .iter()
            .filter_map(|name| roster.binding_id(name))
            .collect();
        self.remote_row(table, id, &hints).await
    }

    pub async fn get_stray_from_ids(
        &self,
        table: &str,
        id: &str,
        hint_nodes: &[u64],
    ) -> Result<Option<Row>> {
        if let Some(hit) = self.local_row(table, id)? {
            return Ok(hit);
        }
        self.remote_row(table, id, hint_nodes).await
    }

    // Outer None is a local miss. A tombstone is a definitive Some(None).
    fn local_row(&self, table: &str, id: &str) -> Result<Option<Option<Row>>> {
        let relation = self
            .0
            .relations
            .get(table)
            .ok_or_else(|| err("expected stray table"))?;
        let db = self.0.query_readers.point()?;
        if let Some(value) = relation.point(db, id)? {
            return Ok(Some(Some(Row {
                id: id.into(),
                value,
                blob: None,
            })));
        }
        let tomb = db
            .prepare_cached("SELECT 1 FROM records WHERE id=? AND deleted IS NOT NULL")
            .map_err(err)?
            .exists([format!("{table}\0{id}")])
            .map_err(err)?;
        Ok(tomb.then_some(None))
    }

    async fn remote_row(&self, table: &str, id: &str, hint_nodes: &[u64]) -> Result<Option<Row>> {
        let key = format!("{table}\0{id}");
        let row = |hit: Record| {
            if hit.deleted.is_some() {
                Ok(None)
            } else {
                unqualify_row(hit.row).map(Some)
            }
        };
        let roster = self.0.links.store.roster();
        let hint_nodes: Vec<_> = hint_nodes
            .iter()
            .filter_map(|&id| roster.resolve_id(id))
            .collect();
        let (peers, truncated) = self.point_peers(&key, &hint_nodes);
        let mut unavailable = None;
        for hinted in [true, false] {
            let probes: Vec<_> = peers
                .iter()
                .copied()
                .filter(|p| hint_nodes.contains(p) == hinted)
                .map(|peer| self.lookup(peer, &key))
                .collect();
            let mut reads = futures_util::stream::iter(probes).buffer_unordered(POINT_PROBES);
            while let Some(result) = reads.next().await {
                match result {
                    Ok(Some(hit)) => return row(hit),
                    Err(e) if !is_transport_error(&e) => return Err(e),
                    Err(e) => unavailable = Some(e),
                    Ok(None) => (),
                }
            }
        }
        if let Some(error) = unavailable {
            return Err(error);
        }
        if truncated {
            return Err(not_connected("incomplete row lookup"));
        }
        Ok(None)
    }
    fn point_peers(&self, key: &str, hints: &[u64]) -> (Vec<u64>, bool) {
        let live = self.live_members();
        let mut peers = Vec::new();
        // Without a stored record its preferences are unknown. Try the hash
        // holders first, then other live members within the point-read budget.
        let row_id = key.split_once('\0').map_or(key, |(_, id)| id);
        let holders = self.placement_on(
            key,
            None,
            row_id,
            live.clone(),
            &self.0.links.store.roster(),
        );
        for id in hints.iter().chain(&holders).chain(&live) {
            if *id != self.id() && live.contains(id) && !peers.contains(id) {
                peers.push(*id);
            }
        }
        let budget = POINT_PROBES.max(hints.len());
        let truncated = peers.len() > budget;
        peers.truncate(budget);
        (peers, truncated)
    }
    async fn lookup(&self, peer: u64, id: &str) -> Result<Option<Record>> {
        if peer == self.id() {
            let id = id.to_owned();
            self.with_target(move |t| t.lookup(&id)).await
        } else {
            self.0.links.get(peer)?.call("lookup", &id).await
        }
    }
    async fn remote_delete_source(&self, id: &str, hints: &[u64]) -> Result<(Record, Vec<u64>)> {
        let (peers, truncated) = self.point_peers(id, hints);
        let mut unavailable = None;
        for group in peers.chunks(POINT_PROBES) {
            let replies = join_all(group.iter().map(|&peer| self.lookup(peer, id))).await;
            let mut record = None;
            let mut holders = Vec::new();
            for (&peer, reply) in group.iter().zip(replies) {
                match reply {
                    Ok(Some(row)) => {
                        record.get_or_insert(row);
                        holders.push(peer);
                    }
                    Ok(None) => (),
                    Err(e) => unavailable = Some(e),
                }
            }
            if let Some(row) = record {
                return Ok((row, holders));
            }
        }
        Err(unavailable.unwrap_or_else(|| {
            if truncated {
                not_connected("incomplete delete lookup")
            } else {
                not_found("row ID not found on reachable holders")
            }
        }))
    }
    async fn client_write_classified(
        &self,
        cmd: Command,
    ) -> Result<openraft::raft::ClientWriteResponse<C>> {
        use openraft::errors::{ClientWriteError, RaftError};
        self.0.raft.client_write(cmd).await.map_err(|e| match e {
            RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)) => {
                retry_write(format!("forward to leader: {fwd}"))
            }
            RaftError::APIError(ClientWriteError::LogEntryDiscarded(fwd)) => {
                retry_write(format!("log entry discarded: {fwd}"))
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
            .submit_sql(statements)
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
    async fn submit_sql(
        &self,
        statements: crate::value::Statements,
    ) -> Result<crate::value::Results> {
        let deadline = Instant::now() + Duration::from_millis(ELECTION_MAX_MS);
        let mut backoff = Duration::from_millis(50);
        loop {
            let leader = self.leader();
            let response = match leader {
                Some(id) if id == self.id() => self.write_sql(statements.clone()).await,
                Some(id) => self.0.links.get(id)?.call("write", &statements).await,
                None => Err(retry_write("leader election in progress")),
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
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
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
                        return Err(retry_write("forward to leader: leadership changed"));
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
    ) -> Result<(crate::value::Results, u64)> {
        self.wait_leader_caught_up().await?;
        loop {
            let (cmd, results) = {
                let _guard = self.0.sql_lock.lock().await;
                self.0.links.store.prepare_async(statements.clone()).await?
            };
            let resp = self.client_write_classified(cmd).await?;
            if resp.data {
                return Ok((results, resp.log_id.index));
            }
        }
    }
    pub async fn leave(&self) -> Result<()> {
        if self.leader() == Some(self.id()) {
            let find_next = || {
                let live = self.live_members();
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
        // Removal can retire and drain us before leave is called. Once revoked,
        // we can no longer request retirement from the leader.
        let retired = || self.0.links.store.roster().is_retired(self.id());
        if !retired() {
            let leader = self
                .leader()
                .ok_or_else(|| not_connected("no leader for handoff"))?;
            match self.0.links.get(leader)?.call("retire", &()).await {
                Ok(index) => self.wait_for_retirement(index).await?,
                Err(_) if retired() => (), // A concurrent removal committed first.
                Err(e) => return Err(e),
            }
        }
        self.handoff().await?;
        self.stop().await
    }
    async fn wait_for_retirement(&self, index: u64) -> Result<()> {
        self.0
            .links
            .store
            .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut self.0.stop.subscribe())
            .await
    }
    async fn handoff(&self) -> Result<()> {
        if !self.0.links.store.roster().is_retired(self.id()) {
            return Err(err("handoff requires a committed retirement"));
        }
        self.0
            .handoff_complete
            .get_or_try_init(|| self.drain())
            .await?;
        Ok(())
    }
    async fn drain(&self) -> Result<()> {
        // Serialize the fence with foreground and parity commits. A stale writer
        // cannot receive an acknowledgement for a row arriving after the scan.
        self.with_target(|t| {
            t.draining = true;
            Ok(())
        })
        .await?;
        self.index_standalone_rows().await?;
        let peers: Vec<_> = self
            .live_members()
            .into_iter()
            .filter(|id| *id != self.id())
            .collect();
        join_all(
            peers
                .iter()
                .copied()
                .map(|id| async move { self.0.links.get(id)?.call::<_, ()>("leaving", &()).await }),
        )
        .await;
        let mut slot = 0;
        let mut retried = None;
        loop {
            let s = slot;
            let next = self
                .with_target(move |t| Ok(t.batch(s, 1, false)?.pop()))
                .await?;
            let Some((k, record)) = next else {
                return Ok(());
            };
            let holders = self.placement_on(
                &record.addr,
                record.node_aliases(),
                record.id(),
                peers.clone(),
                &self.0.links.store.roster(),
            );
            if holders.is_empty() {
                return Err(not_connected("no reachable holder for handoff"));
            }
            let mut deleted_meanwhile = false;
            for id in holders {
                match self
                    .0
                    .links
                    .get(id)?
                    .copy_record::<()>("handoff", &record)
                    .await
                {
                    Ok(()) => {}
                    // Deleted since the scan, its file with it: the slot is read again, now as a tombstone.
                    Err(_)
                        if record.path.as_ref().is_some_and(|p| !p.exists())
                            && retried != Some(k) =>
                    {
                        deleted_meanwhile = true;
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
            if deleted_meanwhile {
                retried = Some(k);
                continue;
            }
            slot = k;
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
        let stopped = self.0.raft.shutdown().await.map_err(err);
        let checkpoints = std::mem::take(&mut *self.0.checkpoints.lock().unwrap());
        let writer = self.0.writer.lock().unwrap().take();
        tokio::task::spawn_blocking(move || {
            if let Some(writer) = writer {
                writer.join().expect("stray writer panicked");
            }
            drop(checkpoints);
        })
        .await
        .map_err(err)?;
        stopped
    }
}

// Synchronous hub calls can hand a multi-thread runtime worker back to Tokio.
fn sync_io<T>(work: impl FnOnce() -> Result<T>) -> Result<T> {
    match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "synchronous database access requires a thread outside the current-thread runtime",
        )),
        Err(_) => work(),
    }
}

fn retry_write(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::WouldBlock, e.to_string())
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
         PRAGMA stray.synchronous=NORMAL;
         PRAGMA wal_autocheckpoint=0;",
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
/// Seconds a join keeps trying while the mesh has no leader to take it (an election, a restarting inviter).
const JOIN_TRIES: u32 = 60;

fn join_retryable(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    matches!(
        e.kind(),
        NotConnected | TimedOut | ConnectionRefused | ConnectionReset
    ) || e.to_string().contains("has to forward request")
}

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
    let replies = join_all(contacts.into_iter().map(|p| async move {
        timeout(Duration::from_secs(2), async {
            Link::new(&p, identity)?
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
    if let Some((roster, index)) = newest {
        let store = store.clone();
        tokio::task::spawn_blocking(move || {
            if index >= store.membership_index()? {
                store.seed(roster, Some(index))?;
            }
            Ok::<_, std::io::Error>(())
        })
        .await
        .map_err(err)??;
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
        .then(|result| async {
            if result.is_err() {
                sleep(Duration::from_millis(200)).await;
            }
            result
        })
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
        let peers: Vec<crate::Peer> = self
            .0
            .links
            .store
            .roster()
            .peers
            .values()
            .cloned()
            .collect();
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
        let live = self.live_members();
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
            .ok_or_else(|| retry_write("leader election in progress"))?;
        if leader == self.id() {
            self.issue_invite().await
        } else {
            self.0.links.get(leader)?.call("invite", &()).await
        }
    }
    async fn issue_invite(&self) -> Result<String> {
        use base64::Engine;
        let secret = crate::auth::invite_key()?;
        self.write(Command::Invite {
            key: crate::auth::Identity::from_der(secret.clone())?.key(),
            issued: crate::auth::now(),
        })
        .await?;
        Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&(self.0.peer.clone(), secret)).map_err(err)?))
    }
    async fn admit(
        &self,
        peer: crate::Peer,
        secret: Vec<u8>,
    ) -> Result<(crate::synchronized::Roster, u64)> {
        let _guard = self.0.membership_lock.lock().await;
        let roster = self.0.links.store.roster();
        // Admitted already (a join tried again after its answer was lost, or a node started again with a new
        // invite): the same answer as the first time.
        if roster.peers.get(&peer.id).is_some_and(|member| {
            member.key == peer.key && member.name == peer.name && member.addr == peer.addr
        }) && !roster.is_retired(peer.id)
        {
            return self.0.links.store.admission_async().await;
        }
        if !roster.valid_invite(&secret, crate::auth::now()) {
            return Err(err("invalid invite"));
        }
        if let Some(old) = roster
            .peers
            .values()
            .find(|p| p.name == peer.name && roster.is_retired(p.id))
        {
            // A graceful leave keeps its offline member visible until removal or replacement.
            // Use the normal drain and Raft removal before granting the name to a new key.
            if old.id != peer.id
                && !roster
                    .peers
                    .values()
                    .any(|p| p.id == peer.id || (p.id != old.id && p.addr == peer.addr))
            {
                self.remove_registered(old.id).await?;
            }
        }
        let signature = self.0.links.identity.sign(&peer)?;
        if !self
            .write(Command::Admit {
                peer,
                signature,
                signer: self.id(),
                token: secret,
                admitted: crate::auth::now(),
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
            .ok_or_else(|| retry_write("leader election in progress"))?;
        if leader == self.id() {
            self.remove_member(name).await?;
        } else {
            let index = self.0.links.get(leader)?.call("remove", &name).await?;
            if name != self.0.peer.name {
                self.0
                    .links
                    .store
                    .wait_applied(index, FOLLOWER_APPLY_WAIT, &mut self.0.stop.subscribe())
                    .await?;
            }
        }
        Ok(())
    }
    async fn retire_member(&self, id: u64) -> Result<u64> {
        let roster = self.0.links.store.roster();
        let heir = if roster.is_retired(id) {
            roster.resolve_id(id)
        } else {
            self.members()
                .into_iter()
                .filter(|m| m.id != id && m.live && !roster.is_retired(m.id))
                .min_by_key(|m| m.name.clone())
                .map(|m| m.id)
        }
        .ok_or_else(|| not_connected("no successor"))?;
        let response = self
            .client_write_classified(Command::Retire { id, heir })
            .await?;
        if !response.data {
            return Err(retry_write("membership changed during retirement"));
        }
        Ok(response.log_id.index)
    }

    async fn remove_member(&self, name: &str) -> Result<u64> {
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
        self.remove_registered(peer.id).await
    }

    // Caller holds membership_lock across drain, revocation and any subsequent admission.
    async fn remove_registered(&self, id: u64) -> Result<u64> {
        if id == self.id() {
            return Err(err("transfer leadership before removing this node"));
        }
        let index = self.retire_member(id).await?;
        // A reachable member can still own the only copy. Drain it before revocation.
        let link = self.0.links.get(id)?;
        match link.call::<_, ()>("ping", &()).await {
            Ok(()) => link.call::<_, ()>("drain", &index).await?,
            Err(e) if is_transport_error(&e) => (),
            Err(e) => return Err(e),
        }
        let current = self
            .0
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        if current.membership().voter_ids().any(|voter| voter == id) {
            let voters: BTreeSet<_> = current
                .membership()
                .voter_ids()
                .filter(|voter| *voter != id)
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
                openraft::impls::ChangeMembers::RemoveNodes(BTreeSet::from([id])),
                false,
            )
            .await
            .map_err(err)?;
        let removed = self.client_write_classified(Command::Remove(id)).await?;
        if !removed.data {
            return Err(err("member already removed"));
        }
        self.0.links.evict(id);
        self.0.links.reset_channel(id);
        Ok(removed.log_id.index)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn founding_a_mesh_requires_explicit_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = "127.0.0.1:0".parse().unwrap();
    cfg.cluster.seeds.clear();

    let error = Node::start(cfg.clone())
        .await
        .err()
        .expect("empty node started");
    assert_eq!(
        error.to_string(),
        format!(
            "no mesh in {}: join one with an invite token, or found a new mesh explicitly (murmur start --new-mesh / Node::found)",
            dir.path().display()
        )
    );
    let meta = Connection::open(dir.path().join("synchronized.db")).unwrap();
    assert!(
        !meta
            .prepare("SELECT 1 FROM raft_meta WHERE key='roster'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    drop(meta);

    let node = Node::found(cfg.clone()).await.unwrap();
    let id = node.id();
    cfg.node.listen = node.0.peer.addr;
    node.stop().await.unwrap();

    let error = Node::found(cfg.clone())
        .await
        .err()
        .expect("existing mesh refounded");
    assert_eq!(
        error.to_string(),
        "data dir already belongs to a mesh; use start"
    );
    let node = Node::start(cfg).await.unwrap();
    assert_eq!(node.id(), id);
    node.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_queued_write_does_not_submit_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    cfg.node.data_dir = dir.path().into();
    cfg.node.listen = "127.0.0.1:0".parse().unwrap();
    let node = Node::found(cfg).await.unwrap();
    node.execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    let guard = node.0.sql_lock.lock().await;
    let mut write =
        Box::pin(node.write_sql(vec![("INSERT INTO account VALUES(1)".into(), vec![])]));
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

#[test]
fn extra_holder_distribution() {
    let candidates = ["peer-1", "peer-2", "peer-3"];
    let mut counts = [0; 3];
    for i in 0u32..12_000 {
        let id = format!("{:x?}", crate::auth::hash(&i.to_le_bytes()));
        let winner = (0..3)
            .max_by_key(|&n| holder_score(&id, candidates[n]))
            .unwrap();
        counts[winner] += 1;
    }
    assert!(
        counts.iter().all(|&n| (3800..=4200).contains(&n)),
        "{counts:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synced_writes_commit_over_a_slow_voter_link() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    cfg.node.listen = "127.0.0.1:0".parse().unwrap();
    cfg.node.data_dir = dir.path().join("leader");
    cfg.cluster.voters = 3;
    let leader = Node::found(cfg.clone()).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while leader.leader() != Some(leader.id()) {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let mut followers = Vec::new();
    for name in ["fast", "slow"] {
        cfg.node.id = name.into();
        cfg.node.data_dir = dir.path().join(name);
        followers.push(
            Node::join(cfg.clone(), &leader.invite().await.unwrap())
                .await
                .unwrap(),
        );
    }
    let slow = &followers[1];
    timeout(Duration::from_secs(15), async {
        while leader
            .0
            .raft
            .metrics()
            .borrow_watched()
            .committed_membership_config
            .membership()
            .voter_ids()
            .count()
            != 3
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let term = leader.0.raft.metrics().borrow_watched().current_term;
    let link = leader.0.links.get(slow.id()).unwrap();
    link.append_delay_ms
        .store(300, std::sync::atomic::Ordering::Relaxed);
    leader
        .execute_synced("CREATE TABLE account(id INTEGER PRIMARY KEY)", &[])
        .await
        .unwrap();
    // Require the slow voter's acknowledgement, including a round trip beyond the former 500 ms budget.
    followers[0].stop().await.unwrap();
    timeout(Duration::from_secs(15), async {
        for delay in [300, 450, 600] {
            link.append_delay_ms
                .store(delay, std::sync::atomic::Ordering::Relaxed);
            let start = Instant::now();
            slow.execute_synced("INSERT INTO account DEFAULT VALUES", &[])
                .await
                .unwrap();
            assert!(start.elapsed() >= Duration::from_millis(delay));
        }
        sleep(Duration::from_millis(ELECTION_MAX_MS + 100)).await;
    })
    .await
    .unwrap();
    for node in [&leader, slow] {
        assert_eq!(node.0.raft.metrics().borrow_watched().current_term, term);
        assert_eq!(node.leader(), Some(leader.id()));
        let count: i64 = node
            .connection()
            .unwrap()
            .query_row("SELECT count(*) FROM synchronized.account", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(count, 3);
    }
    slow.stop().await.unwrap();
    leader.stop().await.unwrap();
}
