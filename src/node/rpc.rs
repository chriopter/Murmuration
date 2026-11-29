use super::*;
use tonic::{Request, Response, Status};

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
    fn require_member<T>(&self, req: &Request<T>) -> std::result::Result<u64, Status> {
        let key = peer_key(req)?;
        let roster = self.0.links.store.roster();
        if !roster.peers.values().any(|p| p.key == key) {
            return Err(Status::permission_denied("unknown member"));
        }
        if *self.0.stop.borrow() {
            return Err(Status::unavailable("node stopped"));
        }
        Ok(crate::auth::node_id(&key))
    }
}
#[tonic::async_trait]
impl Mesh for Node {
    async fn upload(
        &self,
        req: Request<tonic::Streaming<Packet>>,
    ) -> std::result::Result<Response<Packet>, Status> {
        let sender = self.require_member(&req)?;
        self.note_inbound_peer(sender);
        let mut stream = req.into_inner();
        let header = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("missing header"))?;
        if header.method == "snapshot" {
            let (v, meta, expected): (VoteOf<C>, SnapshotMetaOf<C>, u64) =
                crate::codec::from_slice(&header.data).map_err(invalid)?;
            let mut snapshot = Vec::with_capacity(expected.min(64 * 1024 * 1024) as usize);
            while let Some(chunk) = stream.message().await? {
                if (snapshot.len() as u64).saturating_add(chunk.data.len() as u64) > expected {
                    return Err(invalid("snapshot length exceeded"));
                }
                snapshot.extend_from_slice(&chunk.data);
            }
            if snapshot.len() as u64 != expected {
                return Err(invalid("incomplete snapshot"));
            }
            let resp = self
                .0
                .raft
                .install_full_snapshot(v, Snapshot { meta, snapshot })
                .await
                .map_err(failed)?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data: crate::codec::to_vec(&resp).map_err(failed)?,
            }));
        }
        let (mut record, expected): (Record, u64) =
            crate::codec::from_slice(&header.data).map_err(invalid)?;
        if header.method == "merge" && record.deleted.is_none() {
            let id = record.row.id.clone();
            if self
                .with_target(move |t| t.released(&id))
                .await
                .map_err(io_to_status)?
            {
                return Ok(Response::new(Packet {
                    method: String::new(),
                    data: crate::codec::to_vec(&CopyAck::Released).map_err(failed)?,
                }));
            }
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
            "merge" => crate::codec::to_vec(&self.merge(&record).await.map_err(io_to_status)?),
            "first_copy" => {
                crate::codec::to_vec(&self.first_copy(&record).await.map_err(io_to_status)?)
            }
            "insert_copy" => {
                crate::codec::to_vec(&self.insert_copy(&record).await.map_err(io_to_status)?)
            }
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
        let sender = self.require_member(&req)?;
        self.note_inbound_peer(sender);
        let query: crate::query::Query =
            crate::codec::from_slice(&req.get_ref().data).map_err(invalid)?;
        let path = self.0.cfg.node.data_dir.join("stray.db");
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::task::spawn_blocking(move || {
            if let Err(e) = query.pages(&path, |batch| {
                let packet = Packet {
                    method: String::new(),
                    data: crate::codec::to_vec(&batch)?,
                };
                tx.blocking_send(Ok(packet)).map_err(err)
            }) {
                let _ = tx.blocking_send(Err(io_to_status(e)));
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
        let sender = self.require_member(&req)?;
        self.note_inbound_peer(sender);
        use futures_util::{StreamExt, stream};
        let packet = req.into_inner();
        let mut header = None;
        let file = if packet.method == "claim" {
            let (addr, id): (String, String) =
                crate::codec::from_slice(&packet.data).map_err(invalid)?;
            let a = addr.clone();
            let k = id.clone();
            let claimed = self
                .with_target(move |t| t.claim(&a, &k))
                .await
                .map_err(io_to_status)?;
            let (row, file) = match claimed {
                Some((row, file)) => {
                    self.delete(&id).await.map_err(io_to_status)?;
                    (Some((row, file.is_some())), file)
                }
                None => (None, None),
            };
            header = Some(Ok(Packet {
                method: String::new(),
                data: crate::codec::to_vec(&row).map_err(failed)?,
            }));
            file
        } else {
            let id: String = crate::codec::from_slice(&packet.data).map_err(invalid)?;
            Some(
                self.with_target(move |t| t.open_file(&id))
                    .await
                    .map_err(io_to_status)?,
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
            let (peer, secret): (crate::Peer, Vec<u8>) = crate::codec::from_slice(&p.data)
                .map_err(|_| Status::invalid_argument("invalid join"))?;
            if peer.key != key || peer.id != crate::auth::node_id(&key) {
                return Err(Status::permission_denied("identity mismatch"));
            }
            let peers = self.admit(peer, secret).await.map_err(|e| match e.kind() {
                std::io::ErrorKind::NotConnected | std::io::ErrorKind::TimedOut => io_to_status(e),
                _ => Status::permission_denied(e.to_string()),
            })?;
            return Ok(Response::new(Packet {
                method: String::new(),
                data: crate::codec::to_vec(&peers).map_err(failed)?,
            }));
        }
        if matches!(p.method.as_str(), "membership" | "confirm_member") {
            let store = &self.0.links.store;
            let roster = store.roster();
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
                    self.note_inbound_peer(id);
                    Some(
                        store
                            .admission_async()
                            .await
                            .map_err(|e| Status::unavailable(e.to_string()))?,
                    )
                } else {
                    None
                };
                crate::codec::to_vec(&state)
            } else {
                crate::codec::to_vec(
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
        let roster = self.0.links.store.roster();
        if !roster.peers.values().any(|p| p.key == key) {
            return Err(Status::permission_denied("unknown member"));
        }
        let sender = crate::auth::node_id(&key);
        if p.method != "leaving" {
            self.note_inbound_peer(sender);
        }
        let data = self.dispatch(&p, sender).await.map_err(io_to_status)?;
        Ok(Response::new(Packet {
            method: String::new(),
            data,
        }))
    }
}
impl Node {
    pub(super) async fn confirm_member(&self, id: u64) -> Result<bool> {
        self.0
            .raft
            .ensure_linearizable(openraft::ReadPolicy::ReadIndex)
            .await
            .map_err(not_connected)?;
        Ok(self.0.links.store.roster().peers.contains_key(&id))
    }
    async fn dispatch(&self, p: &Packet, sender: u64) -> Result<Vec<u8>> {
        if *self.0.stop.borrow() {
            return Err(not_connected("node stopped"));
        }
        macro_rules! arg {
            () => {
                crate::codec::from_slice(&p.data)?
            };
        }
        macro_rules! reply {
            ($e:expr) => {
                crate::codec::to_vec(&$e)
            };
        }
        let raft = &self.0.raft;
        match p.method.as_str() {
            "leaving" => {
                self.0.links.get(sender)?.mark_leaving();
                self.0.links.evict(sender);
                reply!(())
            }
            "ping" => reply!(
                self.0
                    .links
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
            "invite" => reply!(self.issue_invite().await?),
            "write" => {
                let (statements, file): (
                    crate::value::Statements,
                    Option<crate::synchronized::Attachment>,
                ) = arg!();
                reply!(self.write_sql(statements, file).await?)
            }
            "first_copy" => reply!(self.first_copy(&arg!()).await?),
            "insert_copy" => reply!(self.insert_copy(&arg!()).await?),
            "remove" => {
                let name: String = arg!();
                reply!(self.remove_member(&name).await?)
            }
            "merge" => reply!(self.merge(&arg!()).await?),
            "stray_address" => {
                let id: String = arg!();
                reply!(self.with_target(move |t| t.find_addr(&id)).await?)
            }
            "locate" => {
                let id: String = arg!();
                reply!(self.with_target(move |t| t.tombstone(&id)).await?)
            }
            "candidate" => {
                let addr: String = arg!();
                reply!(self.with_target(move |t| t.candidate(&addr)).await?)
            }
            _ => Err(err("unknown method")),
        }
    }
}
