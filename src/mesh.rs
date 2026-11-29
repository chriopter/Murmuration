use crate::{Result, err, not_connected, status_err, synchronized::C};
use openraft::{
    BasicNode, OptionalSend,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
    raft::*,
    type_config::alias::*,
};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    error::Error as StdError,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tonic::transport::{Channel, Endpoint};

pub(crate) mod wire {
    tonic::include_proto!("murmur");
}
use wire::{Packet, mesh_client::MeshClient};

pub(crate) type SeenMap = Arc<Mutex<BTreeMap<u64, (Instant, Duration)>>>;

#[derive(Clone)]
pub(crate) struct Links {
    pub store: crate::synchronized::Store,
    pub identity: Arc<crate::auth::Identity>,
    pub cache: Arc<Mutex<BTreeMap<u64, Link>>>,
    pub seen: SeenMap,
    pub seen_gen: Arc<AtomicU64>,
    pub rpc_count: Arc<AtomicU64>,
}

impl Links {
    pub fn get(&self, id: u64) -> Result<Link> {
        let roster = self.store.roster();
        let p = roster
            .peers
            .get(&id)
            .ok_or_else(|| not_connected("unknown peer"))?;
        let mut cache = self.cache.lock().unwrap();
        if let Some(link) = cache.get(&id) {
            return Ok(link.clone());
        }
        let link = Link::new_tracked(
            p,
            &self.identity,
            Some(PeerTracker {
                id,
                cache: Arc::downgrade(&self.cache),
                seen: self.seen.clone(),
                seen_gen: self.seen_gen.clone(),
                rpc_count: self.rpc_count.clone(),
            }),
        )?;
        cache.insert(id, link.clone());
        Ok(link)
    }

    pub fn evict(&self, id: u64) {
        if self.seen.lock().unwrap().remove(&id).is_some() {
            self.seen_gen.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn reset_channel(&self, id: u64) {
        self.cache.lock().unwrap().remove(&id);
    }

    pub fn mark_seen(&self, id: u64, rtt: Duration) {
        if let Some(link) = self.cache.lock().unwrap().get(&id)
            && link.is_leaving()
        {
            return;
        }
        if self
            .seen
            .lock()
            .unwrap()
            .insert(id, (Instant::now(), rtt))
            .is_none()
        {
            self.seen_gen.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn seen_generation(&self) -> u64 {
        self.seen_gen.load(Ordering::Relaxed)
    }

    pub fn rpc_count(&self) -> u64 {
        self.rpc_count.load(Ordering::Relaxed)
    }
}

#[derive(Clone)]
struct PeerTracker {
    id: u64,
    cache: std::sync::Weak<Mutex<BTreeMap<u64, Link>>>,
    seen: SeenMap,
    seen_gen: Arc<AtomicU64>,
    rpc_count: Arc<AtomicU64>,
}

#[derive(Clone)]
pub(crate) struct Link {
    channel: Option<Channel>,
    retry: Arc<Mutex<Retry>>,
    tracker: Option<PeerTracker>,
}

#[derive(Default)]
struct Retry {
    next: Option<Instant>,
    delay: Duration,
    warned: Option<Instant>,
    leaving_until: Option<Instant>,
}

fn status_is_transport_failure(status: &tonic::Status) -> bool {
    if status.source().is_some() {
        return true;
    }
    let lower = status.message().to_ascii_lowercase();
    lower.contains("transport error")
        || lower.contains("h2 protocol error")
        || lower.contains("broken pipe")
        || lower.contains("connection reset")
        || lower.contains("connection refused")
        || lower.contains("reconnect backoff")
        || lower.contains("error trying to connect")
        || lower.contains("channel closed")
        || lower.contains("node stopped")
        || lower.contains("peer leaving")
        || status.code() == tonic::Code::DeadlineExceeded
}

fn status_is_broken_connection(status: &tonic::Status) -> bool {
    let mut text = status.message().to_ascii_lowercase();
    let mut cur = status.source();
    while let Some(src) = cur {
        text.push(' ');
        text.push_str(&src.to_string().to_ascii_lowercase());
        cur = src.source();
    }
    if text.contains("reconnect backoff") {
        return false;
    }
    text.contains("broken pipe")
        || text.contains("connection reset")
        || text.contains("h2 protocol error")
        || text.contains("http2 error")
        || text.contains("channel closed")
        || text.contains("unexpected eof")
}

impl Link {
    pub fn new(p: &crate::Peer, identity: &crate::auth::Identity) -> Result<Self> {
        Self::new_tracked(p, identity, None)
    }

    fn new_tracked(
        p: &crate::Peer,
        identity: &crate::auth::Identity,
        tracker: Option<PeerTracker>,
    ) -> Result<Self> {
        let addr = p.addr;
        let tls = tokio_rustls::TlsConnector::from(identity.client(&p.key)?);
        let retry = Arc::new(Mutex::new(Retry::default()));
        let state = retry.clone();
        let connector = tower::service_fn(move |_| {
            let tls = tls.clone();
            let state = state.clone();
            async move {
                if state
                    .lock()
                    .unwrap()
                    .next
                    .is_some_and(|t| t > Instant::now())
                {
                    return Err(not_connected("peer in reconnect backoff"));
                }
                let result = tokio::time::timeout(Duration::from_secs(2), async {
                    let tcp = tokio::net::TcpStream::connect(addr).await?;
                    tcp.set_nodelay(true)?;
                    let io = tls.connect("murmur".try_into().unwrap(), tcp).await?;
                    Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(io))
                })
                .await
                .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()));
                let mut state = state.lock().unwrap();
                if let Err(error) = &result {
                    let now = Instant::now();
                    state.delay = (state.delay * 2)
                        .clamp(Duration::from_millis(250), Duration::from_secs(30));
                    state.next = Some(now + state.delay);
                    if state
                        .warned
                        .is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
                    {
                        tracing::warn!(%addr, %error, "mesh connection failed");
                        state.warned = Some(now);
                    }
                } else {
                    state.delay = Duration::ZERO;
                    state.next = None;
                }
                result
            }
        });
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .map_err(err)?
            .http2_keep_alive_interval(Duration::from_secs(10))
            .keep_alive_timeout(Duration::from_secs(5))
            .keep_alive_while_idle(true)
            .tcp_nodelay(true)
            .initial_connection_window_size(Some(4 * 1024 * 1024))
            .initial_stream_window_size(Some(1024 * 1024))
            .connect_with_connector_lazy(connector);
        Ok(Self {
            channel: Some(channel),
            retry,
            tracker,
        })
    }

    pub fn is_leaving(&self) -> bool {
        self.retry
            .lock()
            .unwrap()
            .leaving_until
            .is_some_and(|t| t > Instant::now())
    }

    pub fn mark_leaving(&self) {
        let mut state = self.retry.lock().unwrap();
        state.leaving_until = Some(Instant::now() + Duration::from_secs(30));
        state.delay = Duration::from_secs(30);
    }

    pub fn mark_returning(&self) {
        let mut state = self.retry.lock().unwrap();
        state.leaving_until = None;
        state.next = None;
        state.delay = Duration::ZERO;
    }

    pub(crate) fn note_rpc_start(&self) {
        if let Some(ref t) = self.tracker {
            t.rpc_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn note_success(&self, rtt: Duration) {
        if let Some(ref t) = self.tracker
            && !self.is_leaving()
            && t.seen
                .lock()
                .unwrap()
                .insert(t.id, (Instant::now(), rtt))
                .is_none()
        {
            t.seen_gen.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn handle_status(&self, status: tonic::Status) -> std::io::Error {
        if let Some(ref t) = self.tracker {
            if status_is_transport_failure(&status)
                && t.seen.lock().unwrap().remove(&t.id).is_some()
            {
                t.seen_gen.fetch_add(1, Ordering::Relaxed);
            }
            if status_is_broken_connection(&status)
                && let Some(cache) = t.cache.upgrade()
            {
                let mut cache = cache.lock().unwrap();
                if cache
                    .get(&t.id)
                    .is_some_and(|link| Arc::ptr_eq(&link.retry, &self.retry))
                {
                    cache.remove(&t.id);
                }
            }
        }
        status_err(status)
    }

    pub(crate) fn client(&self) -> Result<MeshClient<Channel>> {
        if self.is_leaving() {
            return Err(not_connected("peer leaving"));
        }
        let ch = self
            .channel
            .clone()
            .ok_or_else(|| not_connected("peer removed"))?;
        Ok(MeshClient::new(ch).max_decoding_message_size(u32::MAX as usize))
    }

    pub async fn copy_record<R: DeserializeOwned>(
        &self,
        method: &str,
        r: &crate::stray::Record,
    ) -> Result<R> {
        use futures_util::StreamExt;
        use tokio::io::AsyncRead;
        let (reader, len): (Box<dyn AsyncRead + Unpin + Send>, u64) = if let Some(path) = &r.path {
            let f = tokio::fs::File::open(path.clone()).await?;
            let len = f.metadata().await?.len();
            (Box::new(f), len)
        } else if let Some(bytes) = &r.row.blob {
            (
                Box::new(std::io::Cursor::new(bytes.clone())),
                bytes.len() as u64,
            )
        } else {
            return self.call(method, r).await;
        };
        let metadata = crate::stray::Record {
            path: None,
            addr: r.addr.clone(),
            aliases: r.aliases.clone(),
            written: r.written,
            deleted: r.deleted,
            row: crate::Row {
                id: r.row.id.clone(),
                value: r.row.value.clone(),
                blob: None,
            },
        };
        let header = Packet {
            method: method.into(),
            data: crate::codec::to_vec(&(metadata, len))?,
        };
        // A short stream is rejected by the receiver against the header length.
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(header).await.map_err(err)?;
        tokio::spawn(async move {
            let mut chunks = file_chunks(reader);
            while let Some(Ok(packet)) = chunks.next().await {
                if tx.send(packet).await.is_err() {
                    break;
                }
            }
        });
        let mut client = self.client()?;
        self.note_rpc_start();
        let start = Instant::now();
        let reply = client
            .upload(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .map_err(|s| self.handle_status(s))?
            .into_inner();
        self.note_success(start.elapsed());
        crate::codec::from_slice(&reply.data)
    }

    pub async fn call<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<R> {
        let packet = Packet {
            method: m.into(),
            data: crate::codec::to_vec(v)?,
        };
        let mut client = self.client()?;
        let mut req = tonic::Request::new(packet);
        req.set_timeout(Duration::from_secs(10));
        self.note_rpc_start();
        let start = Instant::now();
        let reply = client
            .call(req)
            .await
            .map_err(|s| self.handle_status(s))?
            .into_inner();
        self.note_success(start.elapsed());
        crate::codec::from_slice(&reply.data)
    }

    async fn raft<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> std::result::Result<R, RPCError<C>> {
        self.call(m, v)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}

impl RaftNetworkFactory<C> for Links {
    type Network = Link;
    async fn new_client(&mut self, id: u64, _: &BasicNode) -> Link {
        self.get(id).unwrap_or(Link {
            channel: None,
            retry: Default::default(),
            tracker: None,
        })
    }
}

impl RaftNetworkV2<C> for Link {
    type SnapshotData = Vec<u8>;
    async fn append_entries(
        &mut self,
        r: AppendEntriesRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<AppendResult<C>, RPCError<C>> {
        let r: StreamAppendResult<C> = self.raft("append", &r).await?;
        Ok(r.map_err(Into::into))
    }
    async fn vote(
        &mut self,
        r: VoteRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<VoteResponse<C>, RPCError<C>> {
        self.raft("vote", &r).await
    }
    async fn pre_vote(
        &mut self,
        r: VoteRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<VoteResponse<C>, RPCError<C>> {
        self.raft("prevote", &r).await
    }
    async fn transfer_leader(
        &mut self,
        r: TransferLeaderRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<TransferLeaderResponse<C>, RPCError<C>> {
        self.raft("transfer", &r).await
    }
    async fn full_snapshot(
        &mut self,
        v: VoteOf<C>,
        s: SnapshotOf<C, Vec<u8>>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> std::result::Result<SnapshotResponse<C>, StreamingError<C>> {
        let send = async {
            let total = s.snapshot.len() as u64;
            let header = Packet {
                method: "snapshot".into(),
                data: crate::codec::to_vec(&(v, s.meta, total))?,
            };
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tx.send(header).await.map_err(err)?;
            let bytes = s.snapshot;
            tokio::spawn(async move {
                for chunk in bytes.chunks(256 * 1024) {
                    if tx
                        .send(Packet {
                            method: String::new(),
                            data: chunk.to_vec(),
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let mut client = self.client()?;
            self.note_rpc_start();
            let start = Instant::now();
            let reply = client
                .upload(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .map_err(|st| self.handle_status(st))?
                .into_inner();
            self.note_success(start.elapsed());
            crate::codec::from_slice::<SnapshotResponse<C>>(&reply.data)
        };
        tokio::select! {
            r = send => r.map_err(|e| StreamingError::Unreachable(Unreachable::new(&e))),
            c = cancel => Err(StreamingError::Closed(c)),
        }
    }
}

pub(crate) fn file_chunks(
    reader: impl tokio::io::AsyncRead,
) -> impl futures_util::Stream<Item = Result<Packet>> {
    use futures_util::StreamExt;
    tokio_util::io::ReaderStream::with_capacity(reader, 256 * 1024).map(|r| {
        r.map(|bytes| Packet {
            method: String::new(),
            data: bytes.to_vec(),
        })
    })
}

#[test]
fn stale_channel_failure_preserves_replacement_and_releases_cache() {
    let cache = Arc::new(Mutex::new(BTreeMap::new()));
    let tracker = PeerTracker {
        id: 42,
        cache: Arc::downgrade(&cache),
        seen: Default::default(),
        seen_gen: Default::default(),
        rpc_count: Default::default(),
    };
    let old = Link {
        channel: None,
        retry: Default::default(),
        tracker: Some(tracker),
    };
    let replacement = Link {
        retry: Default::default(),
        ..old.clone()
    };
    cache.lock().unwrap().insert(42, replacement);
    old.handle_status(tonic::Status::unavailable("broken pipe"));
    assert!(cache.lock().unwrap().contains_key(&42));
    let weak = Arc::downgrade(&cache);
    drop(cache);
    assert!(weak.upgrade().is_none());
}
