use crate::{Result, RowEvent, RowEventKind, err, events::Events, not_found, relation::Relation};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub id: String,
    pub value: String,
    #[serde(default)]
    pub blob: Option<Vec<u8>>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Record {
    #[serde(skip)]
    pub path: Option<PathBuf>,
    #[serde(skip)]
    // Present only for a queued membership delta. Full repairs deliver to every holder.
    pub known_holders: Option<Vec<u64>>,
    #[serde(skip)]
    pub digest: Option<Vec<u8>>,
    // With explicit nodes, addr is the first qualified node ID and aliases are the rest.
    // Otherwise addr is the qualified row ID.
    pub has_nodes: bool,
    pub addr: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub written: i64,
    pub row: Row,
    pub deleted: Option<i64>,
}
impl Record {
    pub fn node_aliases(&self) -> Option<&[String]> {
        self.has_nodes.then_some(self.aliases.as_slice())
    }
    pub fn id(&self) -> &str {
        self.row
            .id
            .split_once('\0')
            .map_or(&self.row.id, |(_, id)| id)
    }
}
#[cfg(test)]
impl Record {
    pub fn tomb((addr, aliases): (String, Vec<String>), id: String) -> Self {
        Self {
            path: None,
            known_holders: None,
            digest: None,
            has_nodes: false,
            addr,
            aliases,
            row: Row {
                id,
                value: String::new(),
                blob: None,
            },
            written: 0,
            deleted: Some(now()),
        }
    }
}
pub(crate) fn write_time() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}
pub(crate) fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) enum CopyAck {
    Released,
    Stored,
}
impl CopyAck {
    pub fn require_stored(self) -> Result<()> {
        match self {
            Self::Stored => Ok(()),
            Self::Released => Err(err("row intentionally released here")),
        }
    }
}
pub(crate) struct Write {
    pub record: Record,
    pub parity: bool,
    pub dependencies: Option<Vec<u64>>,
    pub reply: tokio::sync::oneshot::Sender<Result<CopyAck>>,
}

#[derive(Default)]
struct MergeEffects {
    event: Option<RowEvent>,
    inserted_blob: Option<tempfile::TempPath>,
    unlink: Option<i64>,
}

// Prior holders for a required repair, and replacement dependencies when they changed.
pub(crate) type RepairDelta<'a> =
    dyn Fn(&str, Option<&[String]>, &str) -> (Option<Vec<u64>>, Option<Vec<u64>>) + 'a;

pub(crate) struct Target {
    pub draining: bool,
    db: Connection,
    dir: PathBuf,
    tables: BTreeMap<String, Relation>,
    events: Events,
}
impl Target {
    pub fn open(
        dir: PathBuf,
        config: &BTreeMap<String, crate::Table>,
        events: Events,
    ) -> Result<Self> {
        let mut db = Connection::open(dir.join("stray.db")).map_err(err)?;
        // Acquire the writer lock before reading merge state. A TRUNCATE checkpoint
        // can hold that lock, and SQLite cannot wait on a deferred lock upgrade.
        db.set_transaction_behavior(rusqlite::TransactionBehavior::Immediate);
        db.execute_batch("PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA wal_autocheckpoint=0;
            PRAGMA busy_timeout=5000;
            CREATE TABLE IF NOT EXISTS records(slot INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,addr TEXT NOT NULL,value TEXT NOT NULL,blob INTEGER NOT NULL,deleted INTEGER,written INTEGER NOT NULL DEFAULT 0,digest BLOB,has_nodes INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS by_addr ON records(addr,deleted,id);
            CREATE INDEX IF NOT EXISTS by_deleted ON records(deleted) WHERE deleted IS NOT NULL;").map_err(err)?;
        db.execute_batch("PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS aliases(slot INTEGER REFERENCES records(slot) ON DELETE CASCADE, addr TEXT, PRIMARY KEY(slot,addr));
            CREATE INDEX IF NOT EXISTS alias_addr ON aliases(addr);
            CREATE TABLE IF NOT EXISTS __murm_dependencies(peer INTEGER,slot INTEGER REFERENCES records(slot) ON DELETE CASCADE,PRIMARY KEY(peer,slot));
            CREATE INDEX IF NOT EXISTS dependency_slot ON __murm_dependencies(slot);
            CREATE TABLE IF NOT EXISTS spread(slot INTEGER PRIMARY KEY REFERENCES records(slot) ON DELETE CASCADE,known_holders TEXT);
            CREATE TABLE IF NOT EXISTS __murm_released(id TEXT PRIMARY KEY);
            ").map_err(err)?;
        let tx = db.transaction().map_err(err)?;
        if !tx
            .prepare("SELECT 1 FROM pragma_table_info('spread') WHERE name='known_holders'")
            .map_err(err)?
            .exists([])
            .map_err(err)?
        {
            tx.execute_batch("ALTER TABLE spread ADD COLUMN known_holders TEXT")
                .map_err(err)?;
        }
        let has_nodes: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('records') WHERE name='has_nodes')",
                [],
                |r| r.get(0),
            )
            .map_err(err)?;
        if !has_nodes {
            // Old writes without preferences used the qualified ID as their sole address.
            // A preferred name identical to that ID is indistinguishable in the old format.
            tx.execute_batch("ALTER TABLE records ADD COLUMN has_nodes INTEGER NOT NULL DEFAULT 0;
                UPDATE records SET has_nodes=1 WHERE addr<>id OR slot IN (SELECT slot FROM aliases)")
                .map_err(err)?;
        }
        let mut tables = BTreeMap::new();
        for (name, rule) in config {
            let crate::Table::Stray { schema, .. } = rule else {
                continue;
            };
            if ["records", "aliases", "spread"]
                .iter()
                .any(|s| name.eq_ignore_ascii_case(s))
                || name.to_lowercase().starts_with("__murm_")
            {
                return Err(err("reserved stray table name"));
            }
            let relation = Relation::init(&tx, name, schema.as_deref())?;
            tables.insert(name.clone(), relation);
        }
        let version: u32 = tx
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(err)?;
        if version < 2 {
            Relation::scrub_legacy_tombs(&tx)?;
            tx.execute(
                "UPDATE records SET value='',blob=0,digest=NULL WHERE deleted IS NOT NULL",
                [],
            )
            .map_err(err)?;
            // Version zero still needs its address bindings upgraded against the saved roster.
            if version == 1 {
                tx.pragma_update(None, "user_version", 2).map_err(err)?;
            }
        }
        tx.commit().map_err(err)?;
        let dir = dir.join("blobs");
        fs::create_dir_all(&dir)?;
        // A crash between a SQLite commit and unlink can leave an unreferenced file.
        for file in fs::read_dir(&dir)? {
            let file = file?;
            let name = file.file_name();
            if name.to_str().is_some_and(|n| n.starts_with("incoming")) {
                fs::remove_file(file.path())?;
            } else if let Some(slot) = name.to_str().and_then(|n| n.parse::<i64>().ok()) {
                let used: bool = db
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM records WHERE slot=? AND blob=1)",
                        [slot],
                        |r| r.get(0),
                    )
                    .map_err(err)?;
                if !used {
                    fs::remove_file(file.path())?;
                }
            }
        }
        Ok(Self {
            draining: false,
            db,
            dir,
            tables,
            events,
        })
    }
    // Bind round-27 names against this node's saved membership before a restart
    // refresh can replace it with a roster containing a new incarnation.
    pub fn bind_legacy_nodes(&mut self, roster: &crate::synchronized::Roster) -> Result<()> {
        let tx = self.db.transaction().map_err(err)?;
        if tx
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .map_err(err)?
            >= 1
        {
            return Ok(());
        }
        let addresses = tx
            .prepare("SELECT addr FROM records WHERE has_nodes UNION SELECT addr FROM aliases")
            .map_err(err)?
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        for address in addresses {
            let (table, name) = address
                .split_once('\0')
                .ok_or_else(|| err("invalid placement address"))?;
            // Unknown legacy preferences previously used hash placement. Keep them
            // unbound even if that name joins the mesh later.
            let binding = roster
                .named_id(name)
                .map_or_else(|| format!("unknown:{name}"), |id| id.to_string());
            let qualified = format!("{table}\0\0{binding}");
            tx.execute(
                "UPDATE records SET addr=?1 WHERE has_nodes AND addr=?2",
                params![qualified, address],
            )
            .map_err(err)?;
            tx.execute(
                "UPDATE aliases SET addr=?1 WHERE addr=?2",
                params![qualified, address],
            )
            .map_err(err)?;
        }
        tx.pragma_update(None, "user_version", 2).map_err(err)?;
        tx.commit().map_err(err)
    }

    pub fn reader(&self, path: &std::path::Path) -> Result<Self> {
        let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(err)?;
        Ok(Self {
            draining: false,
            db,
            dir: self.dir.clone(),
            tables: self.tables.clone(),
            events: self.events.clone(),
        })
    }
    pub fn query_workspace(&self, db: &Connection, table: &str) -> Result<Relation> {
        let columns = Relation::column_definitions(&self.db, table)?;
        let relation = self
            .tables
            .get(table)
            .ok_or_else(|| err("unknown stray table"))?;
        db.execute_batch(&format!("CREATE TABLE {}({columns});", relation.table))
            .map_err(err)?;
        Relation::load(db, table)
    }
    fn aliases(&self, slot: i64) -> Result<Vec<String>> {
        self.db
            .prepare_cached("SELECT addr FROM aliases WHERE slot=? ORDER BY addr")
            .map_err(err)?
            .query_map([slot], |r| r.get(0))
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)
    }
    pub fn node_addresses(&self, id: &str) -> Result<Option<Vec<String>>> {
        let binding = self
            .db
            .query_row(
                "SELECT slot,addr,has_nodes FROM records WHERE id=?",
                [id],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, bool>(2)?,
                    ))
                },
            )
            .optional()
            .map_err(err)?;
        let Some((slot, addr, has_nodes)) = binding else {
            return Ok(None);
        };
        let mut addresses = Vec::new();
        if has_nodes {
            addresses.push(addr);
            addresses.extend(self.aliases(slot)?);
        }
        Ok(Some(addresses))
    }
    pub fn lookup(&self, id: &str) -> Result<Option<Record>> {
        let mut stmt = self
            .db
            .prepare_cached(
                "SELECT slot,id,addr,value,blob,deleted,written,has_nodes,NULL FROM records WHERE id=?",
            )
            .map_err(err)?;
        let mut rows = stmt.query([id]).map_err(err)?;
        let Some(row) = rows.next().map_err(err)? else {
            return Ok(None);
        };
        self.record(row).map(Some)
    }
    pub fn batch(
        &self,
        after_slot: i64,
        limit: usize,
        pending: bool,
    ) -> Result<Vec<(i64, Record)>> {
        let sql = if pending {
            "SELECT slot,id,addr,value,blob,deleted,written,has_nodes,known_holders FROM spread CROSS JOIN records USING(slot) WHERE spread.slot>? ORDER BY spread.slot LIMIT ?"
        } else {
            "SELECT slot,id,addr,value,blob,deleted,written,has_nodes,NULL FROM records WHERE slot>? ORDER BY slot LIMIT ?"
        };
        let mut q = self.db.prepare_cached(sql).map_err(err)?;
        let mut rows = q.query(params![after_slot, limit as i64]).map_err(err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(err)? {
            out.push((row.get(0).map_err(err)?, self.record(row)?));
        }
        Ok(out)
    }
    fn record(&self, r: &rusqlite::Row<'_>) -> Result<Record> {
        let slot: i64 = r.get(0).map_err(err)?;
        let path = r
            .get::<_, bool>(4)
            .map_err(err)?
            .then(|| self.dir.join(slot.to_string()));
        let id: String = r.get(1).map_err(err)?;
        let deleted: Option<i64> = r.get(5).map_err(err)?;
        let known: Option<String> = r.get(8).map_err(err)?;
        let value = match named(&self.tables, &id) {
            _ if deleted.is_some() || known.is_some() => String::new(),
            Some((_, key, table)) => table.value(&self.db, key, false)?,
            None => r.get(3).map_err(err)?,
        };
        Ok(Record {
            known_holders: known
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(err)?,
            path,
            digest: None,
            has_nodes: r.get(7).map_err(err)?,
            aliases: self.aliases(slot)?,
            addr: r.get(2).map_err(err)?,
            row: Row {
                id,
                value,
                blob: None,
            },
            written: r.get(6).map_err(err)?,
            deleted,
        })
    }
    pub fn open_file(&self, id: &str) -> Result<fs::File> {
        let slot: Option<i64> = self
            .db
            .query_row(
                "SELECT slot FROM records WHERE id=? AND deleted IS NULL AND blob=1",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(err)?;
        let slot = slot.ok_or_else(|| not_found("file not found"))?;
        fs::File::open(self.dir.join(slot.to_string()))
    }
    // Membership maintenance only queues affected rows. The parity worker owns
    // replication and discards a temporary holder only after delivery.
    pub fn last_slot(&self) -> Result<i64> {
        self.db
            .query_row("SELECT coalesce(max(slot),0) FROM records", [], |r| {
                r.get(0)
            })
            .map_err(err)
    }
    pub fn queue_repair(
        &mut self,
        peer: Option<u64>,
        after: i64,
        through: i64,
        limit: usize,
        delta: Option<&RepairDelta<'_>>,
    ) -> Result<Option<i64>> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        let select = match peer {
            Some(_) => {
                "SELECT slot FROM __murm_dependencies WHERE peer=?1 AND slot>?2 AND slot<=?3 ORDER BY slot LIMIT ?4"
            }
            None => "SELECT slot FROM records WHERE slot>?2 AND slot<=?3 ORDER BY slot LIMIT ?4",
        };
        let slots = tx
            .prepare_cached(select)
            .map_err(err)?
            .query_map(
                params![peer.map(|id| id as i64), after, through, limit as i64],
                |r| r.get::<_, i64>(0),
            )
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)?;
        for slot in &slots {
            if let Some(delta) = delta {
                let (id, addr, has_nodes): (String, String, bool) = tx
                    .prepare_cached("SELECT id,addr,has_nodes FROM records WHERE slot=?")
                    .map_err(err)?
                    .query_row([slot], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .map_err(err)?;
                let aliases = has_nodes.then(|| self.aliases(*slot)).transpose()?;
                let (known, deps) = delta(
                    &addr,
                    aliases.as_deref(),
                    id.split_once('\0').map_or(id.as_str(), |(_, id)| id),
                );
                if let Some(deps) = deps {
                    self.dependencies(*slot, &deps)?;
                }
                if let Some(known) = known {
                    // Overlapping deltas must check all holders. A pending full repair (NULL) wins.
                    tx.prepare_cached("INSERT INTO spread(slot,known_holders) VALUES(?1,?2)
                        ON CONFLICT(slot) DO UPDATE SET known_holders='[]' WHERE known_holders IS NOT NULL")
                        .map_err(err)?.execute(params![slot, serde_json::to_string(&known).map_err(err)?]).map_err(err)?;
                }
            } else {
                tx.prepare_cached("INSERT OR REPLACE INTO spread(slot) VALUES(?)")
                    .map_err(err)?
                    .execute([slot])
                    .map_err(err)?;
            }
        }
        tx.commit().map_err(err)?;
        Ok(slots.last().copied())
    }
    fn dependencies(&self, slot: i64, peers: &[u64]) -> Result<()> {
        self.db
            .prepare_cached("DELETE FROM __murm_dependencies WHERE slot=?")
            .map_err(err)?
            .execute([slot])
            .map_err(err)?;
        for peer in peers {
            self.db
                .prepare_cached("INSERT OR IGNORE INTO __murm_dependencies(peer,slot) VALUES(?,?)")
                .map_err(err)?
                .execute(params![*peer as i64, slot])
                .map_err(err)?;
        }
        Ok(())
    }
    pub fn has_pending(&self) -> Result<bool> {
        self.db
            .query_row("SELECT EXISTS(SELECT 1 FROM spread)", [], |row| row.get(0))
            .map_err(err)
    }
    pub fn complete_parity(
        &self,
        records: impl Iterator<Item = (i64, Option<i64>, Option<Vec<u64>>, Vec<u64>)>,
    ) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        for (slot, deleted, known, peers) in records {
            let known = known
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(err)?;
            // A newer tombstone or a full sweep queued during delivery still needs its turn.
            let removed = self
                .db
                .prepare_cached(
                    "DELETE FROM spread WHERE slot=?1 AND known_holders IS ?3
                 AND EXISTS(SELECT 1 FROM records WHERE slot=?1 AND deleted IS ?2)",
                )
                .map_err(err)?
                .execute(params![slot, deleted, known])
                .map_err(err)?;
            if removed != 0 {
                self.dependencies(slot, &peers)?;
            }
        }
        tx.commit().map_err(err)
    }
    pub fn copy_status(&self, id: &str, deleted: Option<i64>) -> Result<Option<CopyAck>> {
        let stored = self
            .db
            .prepare_cached("SELECT 1 FROM records WHERE id=?1 AND (?2 IS NULL OR deleted>=?2)")
            .map_err(err)?
            .exists(params![id, deleted])
            .map_err(err)?;
        if stored {
            Ok(Some(CopyAck::Stored))
        } else if deleted.is_none() && self.released(id)? {
            Ok(Some(CopyAck::Released))
        } else {
            Ok(None)
        }
    }
    pub fn released(&self, id: &str) -> Result<bool> {
        self.db
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM __murm_released WHERE id=?)")
            .map_err(err)?
            .query_row([id], |r| r.get(0))
            .map_err(err)
    }
    pub fn write_batch(&self, batch: Vec<Write>) {
        if self.draining {
            for write in batch {
                let _ = write.reply.send(Err(crate::not_connected(
                    "member is handing off its copies",
                )));
            }
            return;
        }

        let _subscriptions = self.events.writing();
        let mut results = Vec::with_capacity(batch.len());
        let mut try_commit = |isolate_rows: bool| -> Result<bool> {
            results.clear();
            let mut tx = self.db.unchecked_transaction().map_err(err)?;
            for write in &batch {
                let mut effects = MergeEffects::default();
                let result = (|| {
                    let save = isolate_rows
                        .then(|| tx.savepoint())
                        .transpose()
                        .map_err(err)?;
                    let ack = self.merge(write, &mut effects)?;
                    if let Some(save) = save {
                        save.commit().map_err(err)?;
                    }
                    Ok((ack, effects))
                })();
                if self.db.is_autocommit() {
                    return Err(err("SQLite rolled back the stray batch"));
                }
                if !isolate_rows && result.is_err() {
                    tx.rollback().map_err(err)?;
                    return Ok(false);
                }
                results.push(result);
            }
            tx.commit().map_err(err)?;
            Ok(true)
        };
        // Row-only work can be replayed after rollback. A file merge can move
        // its source, so give those batches per-row savepoints on the first pass.
        let moves_files = batch.iter().any(|w| w.record.path.is_some());
        let commit = try_commit(moves_files).and_then(|committed| {
            if committed {
                Ok(())
            } else {
                try_commit(true).map(|_| ())
            }
        });
        let mut results = results.into_iter();
        for write in batch {
            let result = match &commit {
                Err(e) => Err(err(e)),
                Ok(()) => results.next().unwrap().and_then(|(ack, effects)| {
                    if let Some(mut path) = effects.inserted_blob {
                        path.disable_cleanup(true);
                    }
                    if let Some(event) = effects.event {
                        self.events.send(event);
                    }
                    if let Some(slot) = effects.unlink {
                        fs::remove_file(self.dir.join(slot.to_string()))?;
                    }
                    Ok(ack)
                }),
            };
            let _ = write.reply.send(result);
        }
    }
    fn merge(&self, write: &Write, effects: &mut MergeEffects) -> Result<CopyAck> {
        let r = &write.record;
        if r.row.blob.is_some() {
            return Err(err("inline files are unsupported"));
        }
        if r.deleted.is_none() && self.released(&r.row.id)? {
            return Ok(CopyAck::Released);
        }
        let file = r.path.as_ref().filter(|_| r.deleted.is_none());
        let has_blob = file.is_some();
        let tx = &self.db;
        let old = tx
            .prepare_cached(
                "SELECT slot,addr,value,blob,deleted,digest,has_nodes FROM records WHERE id=?",
            )
            .map_err(err)?
            .query_row([&r.row.id], |s| {
                Ok((
                    s.get::<_, i64>(0)?,
                    s.get::<_, String>(1)?,
                    s.get::<_, String>(2)?,
                    s.get::<_, bool>(3)?,
                    s.get::<_, Option<i64>>(4)?,
                    s.get::<_, Option<Vec<u8>>>(5)?,
                    s.get::<_, bool>(6)?,
                ))
            })
            .optional()
            .map_err(err)?;
        let named = named(&self.tables, &r.row.id);
        let inserted = old.is_none() && r.deleted.is_none();
        let slot = if let Some((slot, addr, value, blob, deleted, digest, has_nodes)) = old {
            if self.aliases(slot)? != r.aliases {
                return Err(err("row ID belongs to other keys"));
            }
            if addr != r.addr || has_nodes != r.has_nodes {
                return Err(err("row ID belongs to another address"));
            }
            if let Some(at) = r.deleted {
                if deleted.is_none()
                    && let Some((table, key, relation)) = named
                {
                    relation.mark_deleted(tx, key)?;
                    relation.remove(tx, key, false)?;
                    effects.event = Some(deletion(table, key));
                }
                tx.execute("UPDATE records SET value='',blob=0,digest=NULL,deleted=max(coalesce(deleted,?1),?1) WHERE slot=?2",params![at,slot]).map_err(err)?;
                if blob {
                    effects.unlink = Some(slot)
                }
            } else if write.parity && deleted.is_some() {
                return Err(err("row ID already deleted"));
            } else if deleted.is_none()
                && (!match named {
                    Some((_, key, t)) => t.matches(tx, key, &r.row.value)?,
                    None => value == r.row.value,
                } || blob != has_blob
                    || (blob && digest != r.digest))
            {
                return Err(err("immutable row ID conflict"));
            }
            slot
        } else {
            tx.prepare_cached(
                "INSERT INTO records(id,addr,value,blob,deleted,written,digest,has_nodes) VALUES (?,?,?,?,?,?,?,?)").map_err(err)?.execute(
                params![
                    r.row.id,
                    r.addr,
                    if named.is_some() || r.deleted.is_some() { "" } else { &r.row.value },
                    has_blob,
                    r.deleted,
                    r.written, file.and(r.digest.as_ref()), r.has_nodes
                ],
            )
            .map_err(err)?;
            let slot = tx.last_insert_rowid();
            if let Some((_, key, relation)) = named {
                if r.deleted.is_some() {
                    relation.mark_deleted(tx, key)?;
                } else {
                    relation.insert(tx, key, &r.row.value, false)?;
                }
            }
            for addr in &r.aliases {
                tx.prepare_cached("INSERT INTO aliases VALUES(?,?)")
                    .map_err(err)?
                    .execute(params![slot, addr])
                    .map_err(err)?;
            }
            if let Some(source) = file {
                let path = self.dir.join(slot.to_string());
                fs::rename(source, &path)?;
                effects.inserted_blob = Some(tempfile::TempPath::try_from_path(path)?);
            }
            slot
        };
        if let Some(peers) = &write.dependencies {
            self.dependencies(slot, peers)?;
        }
        if write.parity {
            tx.prepare_cached("INSERT OR REPLACE INTO spread(slot) VALUES(?)")
                .map_err(err)?
                .execute([slot])
                .map_err(err)?;
        }
        if inserted
            && let Some((table, key, relation)) = named
            && self.events.listening(table)
        {
            effects.event = Some(RowEvent {
                table: table.into(),
                id: key.into(),
                kind: RowEventKind::Inserted,
                columns: relation.columns(&self.db, key)?,
            });
        }
        Ok(CopyAck::Stored)
    }
    pub fn discard(&mut self, id: &str, deleted: Option<i64>, release: bool) -> Result<()> {
        let tx = self.db.transaction().map_err(err)?;
        if release {
            tx.execute("INSERT OR IGNORE INTO __murm_released VALUES(?)", [id])
                .map_err(err)?;
        }
        let removed: Option<(i64, bool)> = tx
            .query_row(
                "DELETE FROM records WHERE id=?1 AND deleted IS ?2 RETURNING slot,blob",
                params![id, deleted],
                |s| Ok((s.get(0)?, s.get(1)?)),
            )
            .optional()
            .map_err(err)?;
        let mut event = None;
        if removed.is_some()
            && let Some((table, key, relation)) = named(&self.tables, id)
        {
            relation.remove(&tx, key, deleted.is_some())?;
            if deleted.is_none() {
                event = Some(deletion(table, key));
            }
        }
        tx.commit().map_err(err)?;
        if let Some(e) = event {
            self.events.send(e);
        }
        if let Some((slot, true)) = removed {
            fs::remove_file(self.dir.join(slot.to_string()))?
        }
        Ok(())
    }
    pub fn expire(&mut self) -> Result<()> {
        let tx = self.db.transaction().map_err(err)?;
        let cutoff = now().saturating_sub(24 * 60 * 60);
        {
            let mut stmt = tx.prepare("SELECT id FROM records WHERE deleted < ? AND slot NOT IN (SELECT slot FROM spread)").map_err(err)?;
            for id in stmt
                .query_map([cutoff], |r| r.get::<_, String>(0))
                .map_err(err)?
            {
                if let Some((_, key, relation)) = named(&self.tables, &id.map_err(err)?) {
                    relation.remove(&tx, key, true)?;
                }
            }
        }
        tx.execute(
            "DELETE FROM records WHERE deleted < ? AND slot NOT IN (SELECT slot FROM spread)",
            [cutoff],
        )
        .map_err(err)?;
        tx.commit().map_err(err)
    }
}

fn named<'a, 'b>(
    tables: &'a BTreeMap<String, Relation>,
    id: &'b str,
) -> Option<(&'b str, &'b str, &'a Relation)> {
    let (name, key) = id.split_once('\0')?;
    Some((name, key, tables.get(name)?))
}
fn deletion(table: &str, id: &str) -> RowEvent {
    RowEvent {
        table: table.into(),
        id: id.into(),
        kind: RowEventKind::Deleted,
        columns: Vec::new(),
    }
}

#[test]
fn legacy_placement_survives_migration_and_a_repair_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db = Connection::open(dir.path().join("stray.db")).unwrap();
    db.execute_batch("CREATE TABLE records(slot INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,addr TEXT NOT NULL,value TEXT NOT NULL,blob INTEGER NOT NULL,deleted INTEGER,written INTEGER NOT NULL DEFAULT 0,digest BLOB);
        CREATE TABLE aliases(slot INTEGER REFERENCES records(slot) ON DELETE CASCADE, addr TEXT, PRIMARY KEY(slot,addr));").unwrap();
    let plain = "mail\0peer-0";
    let routed = "mail\0message";
    let first = "mail\0peer-2";
    let alias = "mail\0peer-1";
    for (id, addr) in [(plain, plain), (routed, first)] {
        db.execute(
            "INSERT INTO records(id,addr,value,blob) VALUES(?,?,'payload',0)",
            [id, addr],
        )
        .unwrap();
    }
    db.execute(
        "INSERT INTO aliases VALUES(?,?)",
        params![db.last_insert_rowid(), alias],
    )
    .unwrap();
    drop(db);

    let mut source =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let mut roster = crate::synchronized::Roster::default();
    for id in [1, 2, 3] {
        roster.register(crate::Peer {
            id,
            name: format!("peer-{id}"),
            zone: String::new(),
            key: vec![],
            addr: "127.0.0.1:1".parse().unwrap(),
        });
    }
    source.bind_legacy_nodes(&roster).unwrap();
    source.queue_repair(None, 0, i64::MAX, 2, None).unwrap();
    let records: Vec<_> = source
        .batch(0, 2, true)
        .unwrap()
        .into_iter()
        .map(|(_, r)| r)
        .collect();
    let packet = crate::codec::to_vec(&records).unwrap();
    let copies: Vec<Record> = crate::codec::from_slice(&packet).unwrap();

    let dest = tempfile::tempdir().unwrap();
    let target = Target::open(dest.path().into(), &Default::default(), Default::default()).unwrap();
    for record in copies {
        let (reply, mut rx) = tokio::sync::oneshot::channel();
        target.write_batch(vec![Write {
            record,
            parity: false,
            dependencies: None,
            reply,
        }]);
        rx.try_recv().unwrap().unwrap().require_stored().unwrap();
    }
    assert_eq!(target.lookup(plain).unwrap().unwrap().node_aliases(), None);
    assert_eq!(
        target.node_addresses(routed).unwrap().unwrap(),
        ["mail\0\x002", "mail\0\x001"]
    );
    // Persist the retirement chain through a roster round-trip. Reusing the
    // original name changes future name lookups while both stored IDs follow it.
    assert!(roster.retire(2, 1));
    assert!(roster.retire(1, 3));
    let old = roster.peers.remove(&2).unwrap();
    roster.register(crate::Peer { id: 4, ..old });
    let roster: crate::synchronized::Roster =
        crate::codec::from_slice(&crate::codec::to_vec(&roster).unwrap()).unwrap();
    assert_eq!(roster.resolve("peer-2"), Some(4));
    for address in target.node_addresses(routed).unwrap().unwrap() {
        assert_eq!(roster.resolve(address.split_once('\0').unwrap().1), Some(3));
    }
    assert_eq!(
        target.batch(0, 2, false).unwrap(),
        source.batch(0, 2, false).unwrap()
    );
}

#[test]
fn repair_keeps_a_queued_tombstone_until_parity_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let mut target =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let tomb = Record::tomb(("addr".into(), vec![]), "id".into());
    let (reply, mut rx) = tokio::sync::oneshot::channel();
    target.write_batch(vec![Write {
        record: tomb.clone(),
        parity: true,
        dependencies: None,
        reply,
    }]);
    rx.try_recv().unwrap().unwrap();
    target.queue_repair(None, 0, i64::MAX, 1, None).unwrap();
    assert_eq!(target.batch(0, 1, true).unwrap().len(), 1);
    let slot = target.last_slot().unwrap();
    target
        .complete_parity(std::iter::once((slot, tomb.deleted, None, vec![42])))
        .unwrap();
    target.queue_repair(Some(99), 0, i64::MAX, 1, None).unwrap();
    assert!(target.batch(0, 1, true).unwrap().is_empty());
    target.queue_repair(Some(42), 0, i64::MAX, 1, None).unwrap();
    assert_eq!(target.batch(0, 1, true).unwrap().len(), 1);
    // An arriving replica can acknowledge a late live copy, but must keep its tombstone.
    let mut late = tomb.clone();
    late.deleted = None;
    late.row.value = "late payload".into();
    let (reply, mut rx) = tokio::sync::oneshot::channel();
    target.write_batch(vec![Write {
        record: late,
        parity: false,
        dependencies: None,
        reply,
    }]);
    rx.try_recv().unwrap().unwrap().require_stored().unwrap();
    assert_eq!(target.lookup("id").unwrap(), Some(tomb.clone()));
    target.discard("id", tomb.deleted, false).unwrap();
    assert!(target.lookup("id").unwrap().is_none());
}

#[cfg(test)]
fn test_write(id: &str) -> (Write, tokio::sync::oneshot::Receiver<Result<CopyAck>>) {
    let (reply, rx) = tokio::sync::oneshot::channel();
    let record = Record::tomb((id.into(), vec![]), id.into());
    (
        Write {
            record,
            parity: true,
            dependencies: None,
            reply,
        },
        rx,
    )
}

#[test]
fn stray_write_waits_for_checkpoint_with_active_reader() {
    use std::{sync::mpsc, thread, time::Duration};

    let dir = tempfile::tempdir().unwrap();
    let mut target =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let path = dir.path().join("stray.db");
    let reader =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM records")
        .unwrap();

    // TRUNCATE holds the writer lock while it waits for the reader's snapshot.
    let mut checkpoint = Connection::open(&path).unwrap();
    let (locked, ready) = mpsc::channel();
    checkpoint
        .busy_handler(Some(move |attempt| {
            if attempt == 0 {
                locked.send(()).unwrap();
            }
            thread::sleep(Duration::from_millis(1));
            attempt < 5000
        }))
        .unwrap();
    let checkpoint = thread::spawn(move || {
        checkpoint
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
                r.get::<_, i32>(0)
            })
            .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(5)).unwrap();

    // Release the snapshot when the writer waits. A deferred read-to-write
    // upgrade skips the busy handler and sends SQLITE_BUSY to the caller.
    target
        .db
        .busy_handler(Some(move |attempt| {
            if attempt == 0 && !reader.is_autocommit() {
                reader.execute_batch("ROLLBACK").unwrap();
            }
            thread::sleep(Duration::from_millis(1));
            attempt < 5000
        }))
        .unwrap();
    let (write, mut reply) = test_write("concurrent");
    target.write_batch(vec![write]);
    reply.try_recv().unwrap().unwrap().require_stored().unwrap();
    assert_eq!(checkpoint.join().unwrap(), 0);
}

#[test]
fn invalid_merge_rolls_back_only_its_own_row() {
    let dir = tempfile::tempdir().unwrap();
    let target = Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let (first, mut a) = test_write("first");
    let (mut bad, mut b) = test_write("bad");
    // The second alias fails after INSERT INTO records has succeeded.
    bad.record.aliases = vec!["dup".into(), "dup".into()];
    let (last, mut c) = test_write("last");
    target.write_batch(vec![first, bad, last]);
    assert!(a.try_recv().unwrap().is_ok());
    assert!(b.try_recv().unwrap().is_err());
    assert!(c.try_recv().unwrap().is_ok());
    assert!(target.lookup("bad").unwrap().is_none());
    assert_eq!(target.batch(0, 10, true).unwrap().len(), 2);
}

#[test]
fn commit_failure_rejects_whole_batch_and_cleans_blob() {
    for with_file in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let target =
            Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
        target.db.execute_batch("CREATE TABLE deferred(slot REFERENCES records(slot) DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER fail_commit AFTER INSERT ON spread BEGIN INSERT INTO deferred VALUES(-1); END").unwrap();
        let (mut first, mut a) = test_write("first");
        let (last, mut b) = test_write("last");
        if with_file {
            let source = dir.path().join("incoming");
            fs::write(&source, b"blob").unwrap();
            first.record.deleted = None;
            first.record.path = Some(source);
        }
        target.write_batch(vec![first, last]);
        assert!(a.try_recv().unwrap().is_err());
        assert!(b.try_recv().unwrap().is_err());
        assert!(target.batch(0, 10, false).unwrap().is_empty());
        assert_eq!(fs::read_dir(&target.dir).unwrap().count(), 0);
    }
}
