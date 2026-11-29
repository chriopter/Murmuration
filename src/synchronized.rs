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
pub struct Store(
    pub Arc<Mutex<Connection>>,
    Arc<Mutex<Connection>>,
    crate::events::Events,
);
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
    pub fn events(&self) -> &crate::events::Events {
        &self.2
    }
    pub fn subscribe(&self, table: &str) -> tokio::sync::broadcast::Receiver<crate::RowEvent> {
        let _app = self.1.lock().unwrap();
        self.events().subscribe(table)
    }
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
        Ok(Self(
            Arc::new(Mutex::new(c)),
            Arc::new(Mutex::new(app)),
            Default::default(),
        ))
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
    copy_database(&source, app)
}
fn copy_database(source: &Connection, app: &mut Connection) -> Result<()> {
    rusqlite::backup::Backup::new(source, app)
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

fn event_id(keys: Vec<crate::Value>) -> Result<String> {
    use crate::Value;
    match keys.as_slice() {
        [Value::Text(s)] => Ok(s.clone()),
        [Value::Integer(n)] => Ok(n.to_string()),
        _ => serde_json::to_string(
            &keys
                .into_iter()
                .map(crate::value::Bound)
                .collect::<Vec<_>>(),
        )
        .map_err(err),
    }
}

// A snapshot replaces the entire database. Compare only subscribed tables,
// and notify after the SQLite backup has committed the replacement.
fn snapshot_rows(
    db: &Connection,
    table: &str,
) -> Result<std::collections::BTreeMap<String, crate::RowEvent>> {
    use crate::{RowEvent, RowEventKind, relation::ident};
    let mut events = std::collections::BTreeMap::new();
    if !db.table_exists(None, table).map_err(err)? {
        return Ok(events);
    }
    let mut keys: Vec<String> = db
        .prepare("SELECT name FROM pragma_table_info(?) WHERE pk>0 ORDER BY pk")
        .map_err(err)?
        .query_map([table], |r| r.get(0))
        .map_err(err)?
        .collect::<rusqlite::Result<_>>()
        .map_err(err)?;
    if keys.is_empty() {
        keys.push("rowid".into());
    }
    let key_list = keys.iter().map(|s| ident(s)).collect::<Vec<_>>().join(",");
    let mut stmt = db
        .prepare(&format!("SELECT {key_list},* FROM {}", ident(table)))
        .map_err(err)?;
    let names: Vec<_> = stmt
        .column_names()
        .skip(keys.len())
        .map(str::to_owned)
        .collect();
    let mut rows = stmt.query([]).map_err(err)?;
    while let Some(row) = rows.next().map_err(err)? {
        let id = event_id(
            (0..keys.len())
                .map(|i| row.get(i))
                .collect::<rusqlite::Result<_>>()
                .map_err(err)?,
        )?;
        let columns = names
            .iter()
            .enumerate()
            .map(|(i, k)| Ok((k.clone(), row.get(i + keys.len())?)))
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?;
        events.insert(
            id.clone(),
            RowEvent {
                table: table.into(),
                id,
                kind: RowEventKind::Inserted,
                columns,
            },
        );
    }
    Ok(events)
}

type WatchedRows =
    std::collections::BTreeMap<String, std::collections::BTreeMap<String, crate::RowEvent>>;

fn watched_rows(db: &Connection, events: &crate::events::Events) -> Result<WatchedRows> {
    events
        .watched_tables()
        .into_iter()
        .map(|table| Ok((table.clone(), snapshot_rows(db, &table)?)))
        .collect()
}

fn diff_rows(before: WatchedRows, after: &Connection) -> Result<Vec<crate::RowEvent>> {
    let mut pending = Vec::new();
    for (table, mut previous) in before {
        for (id, event) in snapshot_rows(after, &table)? {
            if previous.remove(&id).as_ref() != Some(&event) {
                pending.push(event);
            }
        }
        for mut removed in previous.into_values() {
            removed.columns.clear();
            removed.kind = crate::RowEventKind::Deleted;
            pending.push(removed);
        }
    }
    Ok(pending)
}

fn changeset_events(
    db: &Connection,
    bytes: &[u8],
    subscriptions: &crate::events::Events,
    pending: &mut Vec<crate::RowEvent>,
) -> Result<()> {
    use crate::{RowEvent, RowEventKind, Value, relation::ident};
    use fallible_streaming_iterator::FallibleStreamingIterator;
    use rusqlite::hooks::Action;
    let mut input = bytes;
    let reader: &mut dyn std::io::Read = &mut input;
    let mut iter = rusqlite::session::ChangesetIter::start_strm(&reader).map_err(err)?;
    while let Some(change) = iter.next().map_err(err)? {
        let op = change.op().map_err(err)?;
        let table = op.table_name();
        if !subscriptions.listening(table) {
            continue;
        }
        let stmt = db
            .prepare_cached(&format!("SELECT * FROM {} LIMIT 0", ident(table)))
            .map_err(err)?;
        let names: Vec<_> = stmt.column_names().collect();
        let pk = change.pk().map_err(err)?;
        // SQLite's session extension prepends rowid for tables with an implicit key.
        let offset = usize::from(pk.len() == names.len() + 1);
        let mut keys = Vec::new();
        let mut where_terms = Vec::new();
        for (i, &position) in pk.iter().enumerate().filter(|(_, p)| **p != 0) {
            let value: Value = if op.code() == Action::SQLITE_INSERT {
                change.new_value(i)
            } else {
                change.old_value(i)
            }
            .map_err(err)?
            .try_into()
            .map_err(err)?;
            let key = if offset == 1 && i == 0 {
                "rowid"
            } else {
                names[i - offset]
            };
            where_terms.push(format!("{} IS ?", ident(key)));
            keys.push((position, value));
        }
        let deleted = op.code() == Action::SQLITE_DELETE;
        let columns = if deleted {
            Vec::new()
        } else {
            let sql = format!(
                "SELECT * FROM {} WHERE {}",
                ident(table),
                where_terms.join(" AND ")
            );
            db.query_row(
                &sql,
                rusqlite::params_from_iter(keys.iter().map(|(_, v)| v)),
                |r| {
                    names
                        .iter()
                        .enumerate()
                        .map(|(i, n)| Ok((n.to_string(), r.get(i)?)))
                        .collect()
                },
            )
            .map_err(err)?
        };
        keys.sort_by_key(|k| k.0);
        let id = event_id(keys.into_iter().map(|(_, v)| v).collect())?;
        pending.push(RowEvent {
            table: table.into(),
            id,
            kind: if deleted {
                RowEventKind::Deleted
            } else {
                RowEventKind::Inserted
            },
            columns,
        });
    }
    Ok(())
}

fn apply_sql(
    app: &mut Connection,
    index: u64,
    operations: Vec<Operation>,
    events: &crate::events::Events,
) -> Result<()> {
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
    // DDL can create, rename or drop populated tables outside a changeset.
    let before = if operations.iter().any(|op| matches!(op, Operation::Ddl(_))) {
        Some(watched_rows(&tx, events)?)
    } else {
        None
    };
    let mut pending = Vec::new();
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
                if before.is_none() {
                    changeset_events(&tx, &bytes, events, &mut pending)?;
                }
            }
        }
    }
    if let Some(before) = before {
        pending = diff_rows(before, &tx)?;
    }
    tx.pragma_update(None, "application_id", (index >> 32) as i32)
        .map_err(err)?;
    tx.pragma_update(None, "user_version", index as i32)
        .map_err(err)?;
    tx.commit().map_err(err)?;
    for event in pending {
        events.send(event);
    }
    Ok(())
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
                        apply_sql(&mut app, id.index, operations, &self.2)?;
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
        let mut app = self.1.lock().unwrap();
        let source = memory(&image.database)?;
        let pending = diff_rows(watched_rows(&app, self.events())?, &source)?;
        copy_database(&source, &mut app)?;
        for event in pending {
            self.events().send(event);
        }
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

#[tokio::test]
async fn snapshot_events_describe_committed_differences() {
    let mut store = Store::init(
        Connection::open_in_memory().unwrap(),
        Connection::open_in_memory().unwrap(),
    )
    .unwrap();
    store
        .1
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TABLE things(k INTEGER PRIMARY KEY); INSERT INTO things VALUES(1),(2)",
        )
        .unwrap();
    let snapshot = store.build_snapshot().await.unwrap();
    store
        .1
        .lock()
        .unwrap()
        .execute_batch("DELETE FROM things WHERE k=1; INSERT INTO things VALUES(3)")
        .unwrap();
    let mut rx = store.subscribe("things");
    store
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    let added = rx.try_recv().unwrap();
    assert_eq!(added.kind, crate::RowEventKind::Inserted);
    assert_eq!(added.columns, vec![("k".into(), crate::Value::Integer(1))]);
    let removed = rx.try_recv().unwrap();
    assert_eq!(
        (removed.kind, removed.id.as_str()),
        (crate::RowEventKind::Deleted, "3")
    );
    assert!(rx.try_recv().is_err());
}
