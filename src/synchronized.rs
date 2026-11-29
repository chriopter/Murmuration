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
    Insert(String, String, #[serde(default)] Option<Vec<u8>>),
    Update(String, String),
    UpdateRow(crate::Row),
    Sql(String, Vec<String>),
    Claim(String),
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
            Self::Insert(..) => "insert",
            Self::Update(..) | Self::UpdateRow(_) => "update",
            Self::Sql(..) => "synced SQL",
            Self::Claim(..) => "claim",
            Self::Admit { .. } => "admit",
            Self::Remove(_) => "remove",
            Self::Invite(_) => "invite",
        })
    }
}
openraft::declare_raft_types!(pub C: D=Command,R=bool,Node=BasicNode);
pub type Group = Raft<C, Store>;
#[derive(Clone)]
pub struct Store(pub Arc<Mutex<Connection>>, Arc<Vec<String>>);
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
    pub fn init(c: Connection, tables: Vec<String>) -> Result<Self> {
        c.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS raft_meta(key TEXT PRIMARY KEY,value BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS raft_log(idx INTEGER PRIMARY KEY,entry BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS records(key TEXT PRIMARY KEY,value TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS claims(id TEXT PRIMARY KEY);").map_err(err)?;
        let has_blob: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('records') WHERE name='blob')",
                [],
                |r| r.get(0),
            )
            .map_err(err)?;
        if !has_blob {
            c.execute_batch("ALTER TABLE records ADD COLUMN blob BLOB")
                .map_err(err)?;
        }
        for table in &tables {
            if ["raft_meta", "raft_log", "records", "claims"]
                .iter()
                .any(|s| table.eq_ignore_ascii_case(s))
            {
                return Err(err("synced table name reserved for internal storage"));
            }
            let table = identifier(table);
            c.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {table}(id TEXT PRIMARY KEY, value TEXT NOT NULL, blob BLOB) STRICT, WITHOUT ROWID")).map_err(err)?;
        }
        Ok(Self(Arc::new(Mutex::new(c)), Arc::new(tables)))
    }
}
fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
impl Store {
    // Validate with SQLite's parser on the leader, before anything enters the log.
    pub fn validate_sql(&self, sql: &str, bindings: usize) -> Result<()> {
        use rusqlite::hooks::{AuthAction::*, AuthContext, Authorization};
        let mut tokens = sql.split_whitespace();
        let verb = tokens.next().unwrap_or_default().to_ascii_uppercase();
        let next = tokens.next().unwrap_or_default().to_ascii_uppercase();
        let simple_update = verb == "UPDATE"
            && self.1.iter().any(|t| {
                t.eq_ignore_ascii_case(&next) || identifier(t).eq_ignore_ascii_case(&next)
            });
        if !matches!(
            (verb.as_str(), next.as_str()),
            ("INSERT", "INTO") | ("DELETE", "FROM")
        ) && !simple_update
        {
            return Err(err(
                "expected INSERT INTO, UPDATE or DELETE FROM a synced table",
            ));
        }
        let tables = self.1.clone();
        let mut c = self.0.lock().unwrap();
        c.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
            Insert { table_name }
            | Delete { table_name }
            | Update { table_name, .. }
            | Read { table_name, .. }
                if ctx.accessor.is_none() && tables.iter().any(|t| t == table_name) =>
            {
                Authorization::Allow
            }
            _ => Authorization::Deny,
        }))
        .map_err(err)?;
        use rusqlite::fallible_iterator::FallibleIterator;
        let mut batch = rusqlite::Batch::new(&c, sql);
        let result = (|| {
            let s = batch.next().map_err(err)?.ok_or_else(|| err("empty SQL"))?;
            if batch.next().map_err(err)?.is_some() {
                return Err(err("expected one synced statement"));
            }

            if s.parameter_count() == bindings && s.column_count() == 0 {
                Ok(())
            } else {
                Err(err("invalid synced statement parameters or result columns"))
            }
        })();
        c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .map_err(err)?;
        result
    }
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
struct SnapshotRow(String, String, #[serde(default)] Option<Vec<u8>>);

#[derive(Serialize, Deserialize)]
struct Image {
    records: Vec<SnapshotRow>,
    #[serde(default)]
    tables: std::collections::BTreeMap<String, Vec<SnapshotRow>>,
    claims: Vec<String>,
    #[serde(default)]
    roster: Option<Roster>,
}
impl RaftSnapshotBuilder<C> for Store {
    type SnapshotData = Vec<u8>;
    async fn build_snapshot(&mut self) -> Result<SnapshotOf<C, Vec<u8>>> {
        let c = self.0.lock().unwrap();
        let (last_log_id, last_membership) = applied(&c)?;
        let records = c
            .prepare("SELECT key,value,blob FROM records")
            .map_err(err)?
            .query_map([], |r| Ok(SnapshotRow(r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?;
        let claims = c
            .prepare("SELECT id FROM claims")
            .map_err(err)?
            .query_map([], |r| r.get(0))
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?;
        let mut tables = std::collections::BTreeMap::new();
        for name in self.1.iter() {
            let sql = format!("SELECT id,value,blob FROM {}", identifier(name));
            let rows = c
                .prepare(&sql)
                .map_err(err)?
                .query_map([], |r| Ok(SnapshotRow(r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(err)?
                .collect::<rusqlite::Result<_>>()
                .map_err(err)?;
            tables.insert(name.clone(), rows);
        }
        Ok(Snapshot {
            meta: SnapshotMeta {
                last_log_id,
                last_membership,
            },
            snapshot: encode(&Image {
                records,
                tables,
                claims,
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
            let won = match e.payload {
                Blank => true,
                Membership(m) => {
                    set(&tx, "members", &StoredMembership::new(Some(id), m))?;
                    true
                }
                Normal(Command::Sql(sql, args)) => {
                    match tx.execute(&sql, rusqlite::params_from_iter(args)) {
                        Ok(_) => true,
                        Err(rusqlite::Error::SqliteFailure(e, _)) if e.code == rusqlite::ErrorCode::ConstraintViolation => false,
                        Err(e) => return Err(err(e)),
                    }
                }
                Normal(Command::Insert(k, v, blob)) => {
                    tx.execute(
                        "INSERT INTO records(key,value,blob) VALUES (?,?,?) ON CONFLICT(key) DO NOTHING",
                        params![k, v, blob],
                    )
                    .map_err(err)?
                        == 1
                }
                Normal(Command::UpdateRow(row)) => {
                    tx.execute("UPDATE records SET value=?2,blob=?3 WHERE key=?1", params![row.id, row.value, row.blob]).map_err(err)? == 1
                }
                Normal(Command::Update(k, v)) => {
                    tx.execute("UPDATE records SET value=?2 WHERE key=?1", params![k, v])
                        .map_err(err)?
                        == 1
                }
                Normal(cmd @ (Command::Invite(_) | Command::Admit { .. } | Command::Remove(_))) => {
                    if meta::<u64>(&tx, "roster_through")?.is_some_and(|i| id.index <= i) {
                        true
                    } else {
                        let mut r: Roster = meta(&tx, "roster")?.unwrap_or_default();
                        let changed = match cmd {
                            Command::Invite(t) => r.invites.insert(t),
                            Command::Remove(id) => r.peers.remove(&id).is_some_and(|peer| {r.removed.insert(peer.key); true}),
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
                Normal(Command::Claim(k)) => {
                    tx.execute(
                        "INSERT INTO claims VALUES (?) ON CONFLICT(id) DO NOTHING",
                        [k],
                    )
                    .map_err(err)?
                        == 1
                }
            };
            set(&tx, "applied", &id)?;
            tx.commit().map_err(err)?;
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
        tx.execute_batch("DELETE FROM records;DELETE FROM claims;")
            .map_err(err)?;
        if let Some(r) = image.roster
            && meta::<u64>(&tx, "roster_through")?
                .is_none_or(|through| m.last_log_id.is_some_and(|id| id.index >= through))
        {
            set(&tx, "roster", &r)?;
        }
        for name in self.1.iter() {
            let table = identifier(name);
            tx.execute(&format!("DELETE FROM {table}"), [])
                .map_err(err)?;
            if let Some(rows) = image.tables.get(name) {
                let mut insert = tx
                    .prepare(&format!("INSERT INTO {table}(id,value,blob) VALUES(?,?,?)"))
                    .map_err(err)?;
                for SnapshotRow(id, value, blob) in rows {
                    insert.execute(params![id, value, blob]).map_err(err)?;
                }
            }
        }
        for SnapshotRow(k, v, blob) in image.records {
            tx.execute(
                "INSERT INTO records(key,value,blob) VALUES (?,?,?)",
                params![k, v, blob],
            )
            .map_err(err)?;
        }
        for k in image.claims {
            tx.execute("INSERT INTO claims VALUES (?)", [k])
                .map_err(err)?;
        }
        set(&tx, "applied", &m.last_log_id)?;
        set(&tx, "members", &m.last_membership)?;
        tx.commit().map_err(err)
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
