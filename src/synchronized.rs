use crate::{Result, err};
use futures_util::StreamExt;
use openraft::{
    BasicNode, OptionalSend, Raft, StoredMembership, entry::RaftEntry, storage::*,
    type_config::alias::*,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fmt::Debug,
    ops::{Bound, RangeBounds},
    sync::{Arc, Mutex},
};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Pages {
        base: u64,
        len: usize,
        pages: Vec<(usize, Vec<u8>)>,
    },
    Invite(Vec<u8>),
    Admit {
        token: Vec<u8>,
        peer: crate::Peer,
        signer: u64,
        signature: Vec<u8>,
    },
    Remove(u64),
}
impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self {
            Self::Pages { .. } => "synced SQL",
            Self::Admit { .. } => "admit",
            Self::Remove(_) => "remove",
            Self::Invite(_) => "invite",
        })
    }
}
openraft::declare_raft_types!(pub C: D=Command,R=bool,Node=BasicNode);
pub type Group = Raft<C, Store>;
#[derive(Clone)]
pub struct Store(pub Arc<Mutex<Connection>>, Arc<Mutex<Connection>>);
fn encode(v: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(v).map_err(err)
}
fn meta<T: DeserializeOwned>(c: &Connection, k: &str) -> Result<Option<T>> {
    let bytes: Option<Vec<u8>> = c
        .query_row("SELECT value FROM raft_meta WHERE key=?", [k], |r| r.get(0))
        .optional()
        .map_err(err)?;
    bytes
        .map(|b| serde_json::from_slice(&b).map_err(err))
        .transpose()
}
fn set(c: &Connection, k: &str, v: &impl Serialize) -> Result<()> {
    c.execute(
        "REPLACE INTO raft_meta VALUES (?,?)",
        params![k, encode(v)?],
    )
    .map_err(err)?;
    Ok(())
}
impl Store {
    pub fn init(c: Connection, mut app: Connection) -> Result<Self> {
        c.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS raft_meta(key TEXT PRIMARY KEY,value BLOB NOT NULL);
        CREATE TABLE IF NOT EXISTS raft_log(idx INTEGER PRIMARY KEY,entry BLOB NOT NULL);").map_err(err)?;
        if c.table_exists(None, "records").map_err(err)? {
            return Err(err(
                "legacy fixed-schema database requires export and import into a new cluster",
            ));
        }
        app.execute_batch("PRAGMA journal_mode=WAL").map_err(err)?;
        if let Some(bytes) = database(&c)? {
            publish(&mut app, &bytes)?;
        }
        Ok(Self(Arc::new(Mutex::new(c)), Arc::new(Mutex::new(app))))
    }

    pub fn prepare(
        &self,
        sql: &str,
        args: &[String],
        file: Option<&Attachment>,
    ) -> Result<Command> {
        use rusqlite::fallible_iterator::FallibleIterator;
        use rusqlite::hooks::{AuthAction::*, AuthContext, Authorization};
        let c = self.0.lock().unwrap();
        let before = database(&c)?.unwrap_or_default();
        let base = meta(&c, "sql_index")?.unwrap_or(0);
        drop(c);
        let mut db = memory(&before)?;
        db.execute_batch("PRAGMA foreign_keys=ON").map_err(err)?;
        db.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            Attach { .. } | Detach { .. } | Pragma { .. } => Authorization::Deny,
            _ if ctx.database_name == Some("temp") => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .map_err(err)?;
        let mut batch = rusqlite::Batch::new(&db, sql);
        let mut offset = 0;
        let mut key = None;
        while let Some(mut stmt) = batch.next().map_err(err)? {
            let end = offset + stmt.parameter_count();
            let params = args
                .get(offset..end)
                .ok_or_else(|| err("missing SQL parameters"))?;
            let mut rows = stmt
                .query(rusqlite::params_from_iter(params))
                .map_err(err)?;
            while let Some(row) = rows.next().map_err(err)? {
                if file.is_some() {
                    if key.is_some() {
                        return Err(err("attachment requires one RETURNING key"));
                    }
                    key = Some(row.get::<_, rusqlite::types::Value>(0).map_err(err)?);
                }
            }
            offset = end;
        }
        if !db.is_autocommit() {
            return Err(err("synced SQL batch ended with an open transaction"));
        }
        if offset != args.len() {
            return Err(err("unused SQL parameters"));
        }
        if let Some(file) = file {
            let key = key.ok_or_else(|| err("attachment requires RETURNING key"))?;
            let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
            let side = quote(&format!("{}_attachments", file.table));
            let table = quote(&file.table);
            let column = quote(&file.key);
            db.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS {side}(
                    row_key PRIMARY KEY NOT NULL REFERENCES {table}({column})
                    ON DELETE CASCADE ON UPDATE CASCADE, file BLOB NOT NULL)"
            ))
            .map_err(err)?;
            db.execute(
                &format!("INSERT OR REPLACE INTO {side} VALUES(?,?)"),
                params![key, file.bytes],
            )
            .map_err(err)?;
        }
        db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .map_err(err)?;
        let after = db.serialize(rusqlite::MAIN_DB).map_err(err)?;
        let pages = after
            .chunks(BLOCK)
            .enumerate()
            .filter(|(i, page)| before.get(i * BLOCK..i * BLOCK + page.len()) != Some(*page))
            .map(|(i, page)| (i, page.to_vec()))
            .collect();
        Ok(Command::Pages {
            base,
            len: after.len(),
            pages,
        })
    }
}
#[derive(Serialize, Deserialize)]
pub(crate) struct Attachment {
    pub table: String,
    pub key: String,
    pub bytes: Vec<u8>,
}

const BLOCK: usize = 4096;
fn database(c: &Connection) -> Result<Option<Vec<u8>>> {
    c.query_row(
        "SELECT value FROM raft_meta WHERE key='database'",
        [],
        |r| r.get(0),
    )
    .optional()
    .map_err(err)
}
fn memory(bytes: &[u8]) -> Result<Connection> {
    let mut db = Connection::open_in_memory().map_err(err)?;
    if bytes.is_empty() {
        db.execute_batch("PRAGMA user_version=0").map_err(err)?;
    } else {
        db.deserialize_read_exact(rusqlite::MAIN_DB, bytes, bytes.len(), false)
            .map_err(err)?;
    }
    Ok(db)
}
// The image and applied index commit together. Rebuild the local reader copy on restart.
fn publish(app: &mut Connection, bytes: &[u8]) -> Result<()> {
    let source = memory(bytes)?;
    rusqlite::backup::Backup::new(&source, app)
        .map_err(err)?
        .run_to_completion(128, std::time::Duration::from_millis(1), None)
        .map_err(err)
}
impl RaftLogReader<C> for Store {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        r: R,
    ) -> Result<Vec<EntryOf<C>>> {
        let lo = match r.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(n) => *n,
            Bound::Excluded(n) => n.saturating_add(1),
        };
        let hi = match r.end_bound() {
            Bound::Unbounded => i64::MAX as u64,
            Bound::Included(n) => *n,
            Bound::Excluded(0) => return Ok(vec![]),
            Bound::Excluded(n) => n - 1,
        };
        let c = self.0.lock().unwrap();
        let mut s = c
            .prepare_cached("SELECT entry FROM raft_log WHERE idx BETWEEN ? AND ? ORDER BY idx")
            .map_err(err)?;
        s.query_map(params![lo as i64, hi.min(i64::MAX as u64) as i64], |r| {
            r.get::<_, Vec<u8>>(0)
        })
        .map_err(err)?
        .map(|b| serde_json::from_slice(&b.map_err(err)?).map_err(err))
        .collect()
    }
    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>> {
        meta(&self.0.lock().unwrap(), "vote")
    }
}
impl RaftLogStorage<C> for Store {
    type LogReader = Self;
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn get_log_state(&mut self) -> Result<LogState<C>> {
        let c = self.0.lock().unwrap();
        let last_purged_log_id = meta(&c, "purged")?;
        let bytes: Option<Vec<u8>> = c
            .query_row(
                "SELECT entry FROM raft_log ORDER BY idx DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(err)?;
        let last_log_id = bytes
            .map(|b| serde_json::from_slice::<EntryOf<C>>(&b).map(|e| e.log_id()))
            .transpose()
            .map_err(err)?
            .or(last_purged_log_id);
        Ok(LogState {
            last_log_id,
            last_purged_log_id,
        })
    }
    async fn save_vote(&mut self, v: &VoteOf<C>) -> Result<()> {
        set(&self.0.lock().unwrap(), "vote", v)
    }
    async fn save_committed(&mut self, v: Option<LogIdOf<C>>) -> Result<()> {
        set(&self.0.lock().unwrap(), "commit", &v)
    }
    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>> {
        Ok(meta(&self.0.lock().unwrap(), "commit")?.flatten())
    }
    async fn append<I>(&mut self, entries: I, cb: IOFlushed<C>) -> Result<()>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let result = (|| {
            let mut c = self.0.lock().unwrap();
            let tx = c.transaction().map_err(err)?;
            for e in entries {
                tx.execute(
                    "REPLACE INTO raft_log VALUES (?,?)",
                    params![e.log_id().index as i64, encode(&e)?],
                )
                .map_err(err)?;
            }
            tx.commit().map_err(err)
        })();
        cb.io_completed(result.as_ref().map(|_| ()).map_err(err));
        result
    }
    async fn truncate_after(&mut self, id: Option<LogIdOf<C>>) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .execute(
                "DELETE FROM raft_log WHERE idx>?",
                [id.map_or(-1, |l| l.index as i64)],
            )
            .map_err(err)?;
        Ok(())
    }
    async fn purge(&mut self, id: LogIdOf<C>) -> Result<()> {
        let mut c = self.0.lock().unwrap();
        let tx = c.transaction().map_err(err)?;
        tx.execute("DELETE FROM raft_log WHERE idx<=?", [id.index as i64])
            .map_err(err)?;
        set(&tx, "purged", &id)?;
        tx.commit().map_err(err)
    }
}
type Applied = (Option<LogIdOf<C>>, StoredMembershipOf<C>);
fn applied(c: &Connection) -> Result<Applied> {
    Ok((meta(c, "applied")?, meta(c, "members")?.unwrap_or_default()))
}
#[derive(Serialize, Deserialize)]
struct Image {
    database: Vec<u8>,
    sql_index: u64,
    roster: Option<Roster>,
}
impl RaftSnapshotBuilder<C> for Store {
    type SnapshotData = Vec<u8>;
    async fn build_snapshot(&mut self) -> Result<SnapshotOf<C, Vec<u8>>> {
        let c = self.0.lock().unwrap();
        let (last_log_id, last_membership) = applied(&c)?;
        Ok(Snapshot {
            meta: SnapshotMeta {
                last_log_id,
                last_membership,
            },
            snapshot: encode(&Image {
                database: database(&c)?.unwrap_or_default(),
                sql_index: meta(&c, "sql_index")?.unwrap_or(0),
                roster: meta(&c, "roster")?,
            })?,
        })
    }
}
impl RaftStateMachine<C> for Store {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;
    async fn applied_state(&mut self) -> Result<Applied> {
        applied(&self.0.lock().unwrap())
    }
    async fn apply<S>(&mut self, mut entries: S) -> Result<()>
    where
        S: futures_util::Stream<Item = Result<EntryResponder<C>>> + Unpin + OptionalSend,
    {
        while let Some(item) = entries.next().await {
            let (e, reply) = item?;
            let id = e.log_id();
            let mut c = self.0.lock().unwrap();
            let tx = c.transaction().map_err(err)?;
            use openraft::impls::EntryPayload::*;
            let mut updated_database = None;
            let won = match e.payload {
                Blank => true,
                Membership(m) => {
                    set(&tx, "members", &StoredMembership::new(Some(id), m))?;
                    true
                }
                Normal(Command::Pages { base, len, pages }) => {
                    if base != meta(&tx, "sql_index")?.unwrap_or(0) {
                        false
                    } else {
                        let mut bytes = database(&tx)?.unwrap_or_default();
                        bytes.resize(len, 0);
                        for (i, page) in pages {
                            bytes[i * BLOCK..i * BLOCK + page.len()].copy_from_slice(&page);
                        }
                        tx.execute("REPLACE INTO raft_meta VALUES('database',?)", [&bytes])
                            .map_err(err)?;
                        set(&tx, "sql_index", &id.index)?;
                        updated_database = Some(bytes);
                        true
                    }
                }
                Normal(cmd @ (Command::Invite(_) | Command::Admit { .. } | Command::Remove(_))) => {
                    if meta::<u64>(&tx, "roster_through")?.is_some_and(|i| id.index <= i) {
                        true
                    } else {
                        let mut r: Roster = meta(&tx, "roster")?.unwrap_or_default();
                        let changed = match cmd {
                            Command::Invite(t) => r.invites.insert(t),
                            Command::Remove(id) => r.peers.remove(&id).is_some_and(|peer| {
                                r.removed.insert(peer.key);
                                true
                            }),
                            Command::Admit {
                                token,
                                peer,
                                signer,
                                signature,
                            } => {
                                let valid = r.peers.get(&signer).is_some_and(|p| {
                                    aws_lc_rs::signature::UnparsedPublicKey::new(
                                        &aws_lc_rs::signature::ED25519,
                                        &p.key,
                                    )
                                    .verify(&serde_json::to_vec(&peer).unwrap(), &signature)
                                    .is_ok()
                                });
                                if valid
                                    && !r.peers.contains_key(&peer.id)
                                    && !r
                                        .peers
                                        .values()
                                        .any(|p| p.name == peer.name || p.addr == peer.addr)
                                    && r.invites.remove(&token)
                                {
                                    r.removed.remove(&peer.key);
                                    r.peers.insert(peer.id, peer);
                                    true
                                } else {
                                    false
                                }
                            }
                            _ => unreachable!(),
                        };
                        if changed {
                            set(&tx, "roster", &r)?
                        }
                        changed
                    }
                }
            };
            set(&tx, "applied", &id)?;
            tx.commit().map_err(err)?;
            if let Some(bytes) = updated_database {
                publish(&mut self.1.lock().unwrap(), &bytes)?;
            }
            if let Some(r) = reply {
                r.send(won)
            }
        }
        Ok(())
    }
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn install_snapshot(&mut self, m: &SnapshotMetaOf<C>, bytes: Vec<u8>) -> Result<()> {
        let image: Image = serde_json::from_slice(&bytes).map_err(err)?;
        let mut c = self.0.lock().unwrap();
        let tx = c.transaction().map_err(err)?;
        tx.execute(
            "REPLACE INTO raft_meta VALUES('database',?)",
            [&image.database],
        )
        .map_err(err)?;
        set(&tx, "sql_index", &image.sql_index)?;
        if let Some(r) = image.roster
            && meta::<u64>(&tx, "roster_through")?
                .is_none_or(|through| m.last_log_id.is_some_and(|id| id.index >= through))
        {
            set(&tx, "roster", &r)?;
        }
        set(&tx, "applied", &m.last_log_id)?;
        set(&tx, "members", &m.last_membership)?;
        tx.commit().map_err(err)?;
        publish(&mut self.1.lock().unwrap(), &image.database)
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<SnapshotOf<C, Vec<u8>>>> {
        if self.applied_state().await?.0.is_none() {
            Ok(None)
        } else {
            self.build_snapshot().await.map(Some)
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Roster {
    pub peers: std::collections::BTreeMap<u64, crate::Peer>,
    #[serde(default)]
    pub removed: std::collections::BTreeSet<Vec<u8>>,
    pub invites: std::collections::BTreeSet<Vec<u8>>,
}
impl Store {
    pub(crate) fn roster(&self) -> Result<Roster> {
        Ok(meta(&self.0.lock().unwrap(), "roster")?.unwrap_or_default())
    }
    pub(crate) fn admission(&self) -> Result<(Roster, u64)> {
        let c = self.0.lock().unwrap();
        Ok((
            meta(&c, "roster")?.unwrap_or_default(),
            applied(&c)?
                .0
                .ok_or_else(|| err("missing committed admission"))?
                .index,
        ))
    }
    pub(crate) fn membership_index(&self) -> Result<u64> {
        let c = self.0.lock().unwrap();
        Ok(meta::<u64>(&c, "roster_through")?
            .unwrap_or(0)
            .max(applied(&c)?.0.map_or(0, |id| id.index)))
    }
    pub(crate) fn seed(&self, r: Roster, through: Option<u64>) -> Result<()> {
        let mut c = self.0.lock().unwrap();
        let tx = c.transaction().map_err(err)?;
        set(&tx, "roster", &r)?;
        if let Some(index) = through {
            set(&tx, "roster_through", &index)?
        }
        tx.commit().map_err(err)
    }
}
