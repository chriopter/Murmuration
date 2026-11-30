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

pub(crate) type SeenMap = Arc<Mutex<Contacts>>;
#[derive(Default)]
pub(crate) struct Contacts {
    pub peers: BTreeMap<u64, Contact>,
    pub changed: std::collections::BTreeSet<u64>,
}
impl Contacts {
    pub fn touch(&mut self, id: u64) {
        if self.peers.get(&id).is_some_and(|c| c.leaving()) {
            return;
        }
        if !matches!(
            self.peers.insert(id, Contact::Seen(Instant::now())),
            Some(Contact::Seen(_))
        ) {
            self.changed.insert(id);
        }
    }
    pub fn leave(&mut self, id: u64) {
        self.peers.insert(id, Contact::Leaving(Instant::now()));
        self.changed.insert(id);
    }
    fn evict(&mut self, id: u64) {
        if matches!(self.peers.get(&id), Some(Contact::Seen(_))) {
            self.peers.remove(&id);
            self.changed.insert(id);
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Contact {
    Seen(Instant),
    Leaving(Instant),
}
impl Contact {
    pub fn recent(self, ttl: Duration) -> bool {
        matches!(self,Self::Seen(last) if last.elapsed()<ttl)
    }
    fn leaving(self) -> bool {
        matches!(self,Self::Leaving(at) if at.elapsed()<Duration::from_secs(3))
    }
}
#[derive(Clone)]
pub(crate) struct Links {
    pub store: crate::synchronized::Store,
    pub identity: Arc<crate::auth::Identity>,
    pub cache: Arc<Mutex<BTreeMap<u64, Link>>>,
    pub seen: SeenMap,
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
        let link = Link {
            seen: self.seen.clone(),
            rpc_count: self.rpc_count.clone(),
            ..Link::new(p, &self.identity)?
        };
        cache.insert(id, link.clone());
        Ok(link)
    }

    pub fn evict(&self, id: u64) {
        self.seen.lock().unwrap().evict(id);
    }

    pub fn reset_channel(&self, id: u64) {
        self.cache.lock().unwrap().remove(&id);
    }

    pub fn rpc_count(&self) -> u64 {
        self.rpc_count.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Default)]
pub(crate) struct Link {
    #[cfg(test)]
    pub append_delay_ms: Arc<AtomicU64>,
    channel: Option<Channel>,
    id: u64,
    seen: SeenMap,
    rpc_count: Arc<AtomicU64>,
}
impl Link {
    pub fn new(p: &crate::Peer, identity: &crate::auth::Identity) -> Result<Self> {
        let addr = p.addr;
        let tls = tokio_rustls::TlsConnector::from(identity.client(&p.key)?);
        let connector = tower::service_fn(move |_| {
            let tls = tls.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(2), async {
                    let tcp = tokio::net::TcpStream::connect(addr).await?;
                    tcp.set_nodelay(true)?;
                    let io = tls.connect("murmur".try_into().unwrap(), tcp).await?;
                    Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(io))
                })
                .await
                .map_err(crate::timed_out)?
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
            id: p.id,
            ..Self::default()
        })
    }

    pub(crate) fn note_rpc_start(&self) {
        self.rpc_count.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn note_success(&self) {
        self.seen.lock().unwrap().touch(self.id);
    }
    pub(crate) fn handle_status(&self, status: tonic::Status) -> std::io::Error {
        let error = status_err(status);
        if crate::is_transport_error(&error) {
            self.seen.lock().unwrap().evict(self.id);
        }
        error
    }
    pub(crate) fn client(&self) -> Result<MeshClient<Channel>> {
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
        let Some(path) = &r.path else {
            return self.call(method, r).await;
        };
        let reader = tokio::fs::File::open(path).await?;
        let len = reader.metadata().await?.len();
        let header = Packet {
            method: method.into(),
            data: crate::codec::to_vec(&(r, len))?,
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
        let reply = client
            .upload(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .map_err(|s| self.handle_status(s))?
            .into_inner();
        self.note_success();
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
        match m {
            "append" => req.set_timeout(Duration::from_secs(2)),
            // These calls wait for a batch of streamed files, just as upload does.
            "offer" | "send_missing" => (),
            _ => req.set_timeout(Duration::from_secs(10)),
        }
        self.note_rpc_start();
        let reply = client
            .call(req)
            .await
            .map_err(|s| self.handle_status(s))?
            .into_inner();
        self.note_success();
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
        self.get(id).unwrap_or_default()
    }
}

impl RaftNetworkV2<C> for Link {
    type SnapshotData = Vec<u8>;
    async fn append_entries(
        &mut self,
        r: AppendEntriesRequest<C>,
        _: RPCOption,
    ) -> std::result::Result<AppendResult<C>, RPCError<C>> {
        #[cfg(test)]
        if let ms @ 1.. = self.append_delay_ms.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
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
            let reply = client
                .upload(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
                .map_err(|st| self.handle_status(st))?
                .into_inner();
            self.note_success();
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
fn rpc_status_updates_liveness() {
    let seen = SeenMap::default();
    let link = Link {
        id: 42,
        seen: seen.clone(),
        ..Default::default()
    };
    link.note_success();
    link.handle_status(tonic::Status::invalid_argument("bad args"));
    assert!(seen.lock().unwrap().peers.contains_key(&42));
    link.handle_status(tonic::Status::unavailable("offline"));
    assert!(seen.lock().unwrap().peers.is_empty());
}
