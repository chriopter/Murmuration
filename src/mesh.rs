use crate::{Result, err, synchronized::C};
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
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tonic::transport::{Channel, Endpoint};
pub(crate) mod wire {
    tonic::include_proto!("murmur");
}
use wire::{Packet, mesh_client::MeshClient};
#[derive(Clone)]
pub(crate) struct Links {
    pub store: crate::synchronized::Store,
    pub identity: std::sync::Arc<crate::auth::Identity>,
    pub cache: std::sync::Arc<std::sync::Mutex<BTreeMap<u64, Link>>>,
}
impl Links {
    pub fn get(&self, id: u64) -> Result<Link> {
        let roster = self.store.roster()?;
        let p = roster.peers.get(&id).ok_or_else(|| err("unknown peer"))?;
        let mut cache = self.cache.lock().unwrap();
        if let Some(link) = cache.get(&id) {
            return Ok(link.clone());
        }
        let link = Link::new(p, &self.identity)?;
        cache.insert(id, link.clone());
        Ok(link)
    }
}
#[derive(Clone)]
pub(crate) struct Link(Option<Channel>, Arc<Mutex<Retry>>);
#[derive(Default)]
struct Retry {
    next: Option<Instant>,
    delay: Duration,
    warned: Option<Instant>,
    leaving_until: Option<Instant>,
}
impl Link {
    pub fn new(p: &crate::Peer, identity: &crate::auth::Identity) -> Result<Self> {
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
                    return Err(std::io::Error::other("peer in reconnect backoff"));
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
                        tracing::warn!(%addr,%error,"mesh connection failed");
                        state.warned = Some(now);
                    }
                } else {
                    state.delay = Duration::ZERO;
                    state.next = None;
                }
                result
            }
        });
        Ok(Self(
            Some(
                Endpoint::from_shared(format!("http://{addr}"))
                    .map_err(err)?
                    .timeout(Duration::from_secs(10))
                    .connect_with_connector_lazy(connector),
            ),
            retry,
        ))
    }
    pub fn mark_leaving(&self) {
        let mut state = self.1.lock().unwrap();
        state.leaving_until = Some(Instant::now() + Duration::from_secs(30));
        state.delay = Duration::from_secs(30);
    }
    pub fn mark_returning(&self) {
        let mut state = self.1.lock().unwrap();
        state.leaving_until = None;
        state.next = None;
        state.delay = Duration::ZERO;
    }
    pub(crate) fn client(&self) -> Result<MeshClient<Channel>> {
        if self
            .1
            .lock()
            .unwrap()
            .leaving_until
            .is_some_and(|t| t > Instant::now())
        {
            return Err(err("peer leaving"));
        }
        Ok(MeshClient::new(
            self.0.clone().ok_or_else(|| err("peer removed"))?,
        ))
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
            data: serde_json::to_vec(&(metadata, len)).map_err(err)?,
        };
        // A short stream is rejected by the receiver against the header length.
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        tx.send(header).await.map_err(err)?;
        tokio::spawn(async move {
            let mut chunks = file_chunks(reader);
            while let Some(Ok(packet)) = chunks.next().await {
                if tx.send(packet).await.is_err() {
                    break;
                }
            }
        });
        let reply = self
            .client()?
            .upload(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .map_err(err)?
            .into_inner();
        serde_json::from_slice(&reply.data).map_err(err)
    }
    pub async fn call<T: Serialize + Sync, R: DeserializeOwned>(
        &self,
        m: &str,
        v: &T,
    ) -> Result<R> {
        let packet = Packet {
            method: m.into(),
            data: serde_json::to_vec(v).map_err(err)?,
        };
        let mut client = self.client()?;
        if m == "locate" {
            // A tombstone carries the original columns for predicate matching.
            client = client.max_decoding_message_size(u32::MAX as usize);
        }
        let reply = client.call(packet).await.map_err(err)?.into_inner();
        serde_json::from_slice(&reply.data).map_err(err)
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
        self.get(id).unwrap_or(Link(None, Default::default()))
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
        let args = (v, s.meta, s.snapshot);
        tokio::select! {r=self.call("snapshot",&args)=>r.map_err(|e|StreamingError::Unreachable(Unreachable::new(&e))),c=cancel=>Err(StreamingError::Closed(c))}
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
