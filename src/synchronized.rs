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
    Sql {
        base: u64,
        operations: Vec<Operation>,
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
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Operation {
    Ddl(String),
    Changes(Vec<u8>),
}
impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self {
            Self::Sql { .. } => "synced SQL",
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
        app.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON")
            .map_err(err)?;
        if let Some(bytes) = database(&c)? {
            publish(&mut app, &bytes)?;
            c.execute("DELETE FROM raft_meta WHERE key='database'", [])
                .map_err(err)?;
        }
        Ok(Self(Arc::new(Mutex::new(c)), Arc::new(Mutex::new(app))))
    }

    pub fn prepare(
        &self,
        statements: &crate::value::Statements,
        file: Option<&Attachment>,
    ) -> Result<(Command, crate::value::Results)> {
        use rusqlite::fallible_iterator::FallibleIterator;
        use rusqlite::hooks::{AuthAction::*, AuthContext, Authorization};
        let c = self.0.lock().unwrap();
        let base = meta(&c, "sql_index")?.unwrap_or(0);
        let mut app = self.1.lock().unwrap();
        drop(c);
        let db = &mut *app;
        db.execute_batch("BEGIN").map_err(err)?;
        let ddl = Arc::new(std::sync::atomic::AtomicBool::new(false));
        use std::sync::atomic::Ordering::Relaxed;
        let internal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let extracting = internal.clone();
        let flag = ddl.clone();
        db.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
            Savepoint {
                savepoint_name: "changeset",
                ..
            } if extracting.load(Relaxed) => Authorization::Allow,
            Pragma {
                pragma_name: "table_xinfo",
                ..
            } => Authorization::Allow,
            Attach { .. }
            | Detach { .. }
            | Pragma { .. }
            | Transaction { .. }
            | Savepoint { .. }
            | CreateVtable { .. }
            | DropVtable { .. }
            | Analyze { .. } => Authorization::Deny,
            _ if ctx.database_name == Some("temp") => Authorization::Deny,
            CreateTable { .. }
            | AlterTable { .. }
            | DropTable { .. }
            | CreateIndex { .. }
            | DropIndex { .. }
            | CreateTrigger { .. }
            | DropTrigger { .. }
            | CreateView { .. }
            | DropView { .. } => {
                flag.store(true, Relaxed);
                Authorization::Allow
            }
            _ => Authorization::Allow,
        }))
        .map_err(err)?;
        let result = (|| {
            let mut operations = Vec::new();
            let mut results = Vec::new();
            let mut key = None;
            let mut capture = None;
            let flush = |capture: Capture, ops: &mut Vec<Operation>| {
                internal.store(true, Relaxed);
                let result = capture.finish(ops);
                internal.store(false, Relaxed);
                result
            };
            for (sql, args) in statements {
                let mut returned = Vec::new();
                let mut changes = 0;
                let mut batch = rusqlite::Batch::new(db, sql);
                let mut offset = 0;
                loop {
                    ddl.store(false, Relaxed);
                    let Some(mut stmt) = batch.next().map_err(err)? else {
                        break;
                    };
                    let is_ddl = ddl.load(Relaxed);
                    if is_ddl {
                        if let Some(c) = capture.take() {
                            flush(c, &mut operations)?;
                        }
                    } else if capture.is_none() {
                        capture = Some(Capture::new(db)?);
                    }
                    let end = offset + stmt.parameter_count();
                    let params = args
                        .get(offset..end)
                        .ok_or_else(|| err("missing SQL parameters"))?;
                    if is_ddl {
                        validate_ddl(
                            db,
                            &stmt.expanded_sql().ok_or_else(|| err("missing DDL text"))?,
                        )?;
                    }
                    let cols = stmt.column_count();
                    let write = !is_ddl && !stmt.readonly();
                    let before = db.total_changes();
                    let mut rows = stmt
                        .query(rusqlite::params_from_iter(params.iter().map(|p| &p.0)))
                        .map_err(err)?;
                    while let Some(row) = rows.next().map_err(err)? {
                        returned.push(
                            (0..cols)
                                .map(|i| row.get(i).map(crate::value::Bound))
                                .collect::<rusqlite::Result<Vec<_>>>()
                                .map_err(err)?,
                        );
                        if file.is_some() {
                            if key.is_some() {
                                return Err(err("attachment requires one RETURNING key"));
                            }
                            key = Some(row.get::<_, rusqlite::types::Value>(0).map_err(err)?);
                        }
                    }
                    drop(rows);
                    if write && db.total_changes() != before {
                        changes += db.changes();
                    }
                    if is_ddl {
                        let sql = stmt.expanded_sql().ok_or_else(|| err("missing DDL text"))?;
                        operations.push(Operation::Ddl(sql));
                    }
                    offset = end;
                }
                if offset != args.len() {
                    return Err(err("unused SQL parameters"));
                }
                results.push((changes, returned));
            }
            if let Some(c) = capture {
                flush(c, &mut operations)?;
            }
            if let Some(file) = file {
                let key = key.ok_or_else(|| err("attachment requires RETURNING key"))?;
                let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
                let side = quote(&format!("{}_attachments", file.table));
                let table = quote(&file.table);
                let column = quote(&file.key);
                let ddl = format!(
                    "CREATE TABLE IF NOT EXISTS {side}(
                    row_key PRIMARY KEY NOT NULL REFERENCES {table}({column})
                    ON DELETE CASCADE ON UPDATE CASCADE, file BLOB NOT NULL)"
                );
                db.execute_batch(&ddl).map_err(err)?;
                operations.push(Operation::Ddl(ddl));
                let session = Capture::new(db)?;
                db.execute(
                    &format!("INSERT OR REPLACE INTO {side} VALUES(?,?)"),
                    params![key, file.bytes],
                )
                .map_err(err)?;
                internal.store(true, Relaxed);
                session.finish(&mut operations)?;
                internal.store(false, Relaxed);
            }
            // Preparing rolls back instead of committing, so check deferred constraints here.
            let mut deferred = 0;
            let mut unused = 0;
            unsafe {
                Capture::check(rusqlite::ffi::sqlite3_db_status(
                    db.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_DEFERRED_FKS,
                    &mut deferred,
                    &mut unused,
                    0,
                ))?;
            }
            if deferred != 0 {
                return Err(err("FOREIGN KEY constraint failed"));
            }
            Ok((Command::Sql { base, operations }, results))
        })();
        db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .map_err(err)?;
        if !db.is_autocommit() {
            db.execute_batch("ROLLBACK").map_err(err)?;
        }
        result
    }
}

// EXPLAIN exposes functions evaluated by the DDL itself. Defaults stored in
// the schema are evaluated later, when the leader captures the inserted row.
fn validate_ddl(db: &Connection, sql: &str) -> Result<()> {
    let mut explain = db.prepare(&format!("EXPLAIN {sql}")).map_err(err)?;
    let mut rows = explain.raw_query();
    while let Some(row) = rows.next().map_err(err)? {
        if matches!(
            row.get::<_, String>(1).map_err(err)?.as_str(),
            "Function" | "PureFunc"
        ) {
            let function: String = row.get(5).map_err(err)?;
            let name = function.split('(').next().unwrap_or(&function);
            if matches!(
                name,
                "random"
                    | "randomblob"
                    | "current_timestamp"
                    | "current_date"
                    | "current_time"
                    | "date"
                    | "datetime"
                    | "time"
                    | "strftime"
                    | "julianday"
                    | "unixepoch"
                    | "timediff"
                    | "changes"
                    | "last_insert_rowid"
                    | "total_changes"
            ) {
                return Err(err(format!("synced DDL cannot evaluate {name}")));
            }
        }
    }
    Ok(())
}

// rusqlite's Session does not expose SQLITE_SESSION_OBJCONFIG_ROWID.
// Keep the native handle scoped to the connection and free it on every exit.
struct Capture<'a>(
    std::marker::PhantomData<&'a Connection>,
    *mut rusqlite::ffi::sqlite3_session,
);
impl<'a> Capture<'a> {
    fn new(db: &'a Connection) -> Result<Self> {
        use rusqlite::ffi::*;
        let mut ptr = std::ptr::null_mut();
        unsafe {
            Self::check(sqlite3session_create(
                db.handle(),
                c"main".as_ptr(),
                &mut ptr,
            ))?;
            let session = Self(std::marker::PhantomData, ptr);
            let mut enabled = 1_i32;
            Self::check(sqlite3session_object_config(
                ptr,
                SQLITE_SESSION_OBJCONFIG_ROWID,
                (&raw mut enabled).cast(),
            ))?;
            Self::check(sqlite3session_attach(ptr, std::ptr::null()))?;
            Ok(session)
        }
    }
    fn check(code: i32) -> Result<()> {
        if code == rusqlite::ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(err(rusqlite::ffi::Error::new(code)))
        }
    }
    fn finish(self, operations: &mut Vec<Operation>) -> Result<()> {
        use rusqlite::ffi::*;
        unsafe {
            let mut len = 0;
            let mut bytes = std::ptr::null_mut();
            Self::check(sqlite3session_changeset(self.1, &mut len, &mut bytes))?;
            if len > 0 {
                operations.push(Operation::Changes(
                    std::slice::from_raw_parts(bytes.cast(), len as usize).to_vec(),
                ));
            }
            sqlite3_free(bytes);
        }
        Ok(())
    }
}
impl Drop for Capture<'_> {
    fn drop(&mut self) {
        unsafe { rusqlite::ffi::sqlite3session_delete(self.1) };
    }
}
#[derive(Serialize, Deserialize)]
pub(crate) struct Attachment {
    pub table: String,
    pub key: String,
    pub bytes: Vec<u8>,
}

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
fn snapshot_database(app: &Connection) -> Result<Vec<u8>> {
    let mut db = memory(&[])?;
    rusqlite::backup::Backup::new(app, &mut db)
        .map_err(err)?
        .run_to_completion(128, std::time::Duration::from_millis(1), None)
        .map_err(err)?;
    let mut bytes = db.serialize(rusqlite::MAIN_DB).map_err(err)?.to_vec();
    // Deserialized databases run without a WAL file.
    bytes[18..20].fill(1);
    Ok(bytes)
}

fn apply_sql(app: &mut Connection, index: u64, operations: Vec<Operation>) -> Result<()> {
    use rusqlite::config::DbConfig::*;
    use rusqlite::session::ConflictAction::SQLITE_CHANGESET_ABORT;
    let tx = app.transaction().map_err(err)?;
    // Store the 64-bit index in SQLite's two application-owned header fields.
    // A crash after this commit but before raft_meta commits replays the same entry.
    let high: i32 = tx
        .query_row("PRAGMA application_id", [], |r| r.get(0))
        .map_err(err)?;
    let low: i32 = tx
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(err)?;
    if (u64::from(high as u32) << 32 | u64::from(low as u32)) == index {
        return Ok(());
    }
    for op in operations {
        match op {
            Operation::Ddl(sql) => tx.execute_batch(&sql).map_err(err)?,
            Operation::Changes(bytes) => {
                tx.set_db_config(SQLITE_DBCONFIG_ENABLE_TRIGGER, false)
                    .map_err(err)?;
                tx.set_db_config(SQLITE_DBCONFIG_ENABLE_FKEY, false)
                    .map_err(err)?;
                let result =
                    tx.apply_strm(&mut bytes.as_slice(), None::<fn(&str) -> bool>, |_, _| {
                        SQLITE_CHANGESET_ABORT
                    });
                tx.set_db_config(SQLITE_DBCONFIG_ENABLE_FKEY, true)
                    .map_err(err)?;
                tx.set_db_config(SQLITE_DBCONFIG_ENABLE_TRIGGER, true)
                    .map_err(err)?;
                result.map_err(err)?;
            }
        }
    }
    tx.pragma_update(None, "application_id", (index >> 32) as i32)
        .map_err(err)?;
    tx.pragma_update(None, "user_version", index as i32)
        .map_err(err)?;
    tx.commit().map_err(err)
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
                database: snapshot_database(&self.1.lock().unwrap())?,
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
            let won = match e.payload {
                Blank => true,
                Membership(m) => {
                    set(&tx, "members", &StoredMembership::new(Some(id), m))?;
                    true
                }
                Normal(Command::Sql { base, operations }) => {
                    if base != meta(&tx, "sql_index")?.unwrap_or(0) {
                        false
                    } else {
                        let mut app = self.1.lock().unwrap();
                        apply_sql(&mut app, id.index, operations)?;
                        set(&tx, "sql_index", &id.index)?;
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
        publish(&mut self.1.lock().unwrap(), &image.database)?;
        c.execute("DELETE FROM raft_meta WHERE key='database'", [])
            .map_err(err)?;
        Ok(())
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
