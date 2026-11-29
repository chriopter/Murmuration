use crate::{Result, err, synchronized::C};
use openraft::{
    BasicNode, OptionalSend,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
    raft::*,
    type_config::alias::*,
};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, future::Future, time::Duration};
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
pub(crate) struct Link(Option<Channel>);
impl Link {
    pub fn new(p: &crate::Peer, identity: &crate::auth::Identity) -> Result<Self> {
        let addr = p.addr;
        let tls = tokio_rustls::TlsConnector::from(identity.client(&p.key)?);
        let connector = tower::service_fn(move |_| {
            let tls = tls.clone();
            async move {
                let tcp = tokio::net::TcpStream::connect(addr)
                    .await
                    .inspect_err(|error| tracing::warn!(%addr,%error,"mesh connection failed"))?;
                tcp.set_nodelay(true)?;
                let io = tls.connect("murmur".try_into().unwrap(), tcp).await?;
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(io))
            }
        });
        Ok(Self(Some(
            Endpoint::from_shared(format!("http://{addr}"))
                .map_err(err)?
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(10))
                .connect_with_connector_lazy(connector),
        )))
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
        let reply = MeshClient::new(self.0.clone().ok_or_else(|| err("peer removed"))?)
            .call(packet)
            .await
            .map_err(err)?
            .into_inner();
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
        self.get(id).unwrap_or(Link(None))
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
