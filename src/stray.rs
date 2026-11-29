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
    pub addr: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub written: i64,
    pub row: Row,
    pub deleted: Option<i64>,
}
impl Record {
    pub fn tomb((addr, aliases): (String, Vec<String>), id: String) -> Self {
        Self {
            path: None,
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
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
// A stored copy has historically been acknowledged with JSON null.
#[derive(Serialize, Deserialize)]
enum Release {
    Released,
}
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(from = "Option<Release>", into = "Option<Release>")]
pub(crate) enum CopyAck {
    Released,
    Stored,
}
impl From<Option<Release>> for CopyAck {
    fn from(value: Option<Release>) -> Self {
        match value {
            Some(_) => Self::Released,
            None => Self::Stored,
        }
    }
}
impl From<CopyAck> for Option<Release> {
    fn from(value: CopyAck) -> Self {
        match value {
            CopyAck::Released => Some(Release::Released),
            CopyAck::Stored => None,
        }
    }
}
impl CopyAck {
    pub fn require_stored(self) -> Result<()> {
        match self {
            Self::Stored => Ok(()),
            Self::Released => Err(err("row intentionally released here")),
        }
    }
}
pub(crate) struct Target {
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
        db.execute_batch("PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA wal_autocheckpoint=16384;
            PRAGMA busy_timeout=5000;
            CREATE TABLE IF NOT EXISTS records(slot INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,addr TEXT NOT NULL,value TEXT NOT NULL,blob INTEGER NOT NULL,deleted INTEGER);
            CREATE INDEX IF NOT EXISTS by_addr ON records(addr,deleted,id);
            CREATE INDEX IF NOT EXISTS by_deleted ON records(deleted) WHERE deleted IS NOT NULL;").map_err(err)?;
        db.execute_batch("PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS aliases(slot INTEGER REFERENCES records(slot) ON DELETE CASCADE, addr TEXT, PRIMARY KEY(slot,addr));
            CREATE INDEX IF NOT EXISTS alias_addr ON aliases(addr);
            CREATE TABLE IF NOT EXISTS spread(slot INTEGER PRIMARY KEY REFERENCES records(slot) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS __murm_released(id TEXT PRIMARY KEY);
            DROP TABLE IF EXISTS delivered;").map_err(err)?;
        if db.prepare("SELECT written FROM records LIMIT 0").is_err() {
            db.execute(
                "ALTER TABLE records ADD COLUMN written INTEGER NOT NULL DEFAULT 0",
                [],
            )
            .map_err(err)?;
        }
        let tx = db.transaction().map_err(err)?;
        if tx
            .prepare("SELECT materialized FROM records LIMIT 0")
            .is_err()
        {
            tx.execute(
                "ALTER TABLE records ADD COLUMN materialized INTEGER NOT NULL DEFAULT 0",
                [],
            )
            .map_err(err)?;
        }
        let mut tables = BTreeMap::new();
        for (name, rule) in config {
            let crate::Table::Stray { schema, parity } = rule else {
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
            for column in parity
                .as_ref()
                .and_then(|p| p.preferred_nodes.as_ref())
                .into_iter()
                .flatten()
            {
                if relation.names.contains(column) {
                    tx.execute_batch(&format!(
                        "CREATE INDEX IF NOT EXISTS {} ON {}({})",
                        crate::relation::ident(&format!(
                            "__murm_pref_{}_{}_{}",
                            name.len(),
                            name,
                            column
                        )),
                        relation.tomb,
                        crate::relation::ident(column)
                    ))
                    .map_err(err)?;
                }
            }
            // Existing databases kept qualified rows in records.value.
            let mut stmt = tx.prepare("SELECT id,value,deleted IS NOT NULL FROM records WHERE id>=?1||char(0) AND id<?1||char(1) AND materialized=0").map_err(err)?;
            let mut rows = stmt.query([name]).map_err(err)?;
            while let Some(row) = rows.next().map_err(err)? {
                let key: String = row.get(0).map_err(err)?;
                relation.insert(
                    &tx,
                    &key[name.len() + 1..],
                    &row.get::<_, String>(1).map_err(err)?,
                    row.get(2).map_err(err)?,
                )?;
            }
            tx.execute("UPDATE records SET materialized=1,value='' WHERE id>=?1||char(0) AND id<?1||char(1) AND materialized=0",[name]).map_err(err)?;
            tables.insert(name.clone(), relation);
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
            db,
            dir,
            tables,
            events,
        })
    }
    pub fn query_workspace(&self, db: &Connection, table: &str) -> Result<Relation> {
        let columns = Relation::column_definitions(&self.db, table)?;
        let relation = self
            .tables
            .get(table)
            .ok_or_else(|| err("unknown stray table"))?;
        db.execute_batch(&format!(
            "CREATE TABLE {}({columns}); CREATE TABLE {}({columns});",
            relation.table, relation.tomb
        ))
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
    pub fn find_addr(&self, id: &str) -> Result<Option<(String, Vec<String>)>> {
        let row: Option<(i64, String)> = self
            .db
            .query_row("SELECT slot,addr FROM records WHERE id=?", [id], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()
            .map_err(err)?;
        row.map(|(slot, addr)| Ok((addr, self.aliases(slot)?)))
            .transpose()
    }
    pub fn tombstone(&self, id: &str) -> Result<Option<Record>> {
        let mut stmt = self
            .db
            .prepare_cached(
                "SELECT slot,id,addr,value,blob,deleted,written FROM records WHERE id=?",
            )
            .map_err(err)?;
        let mut rows = stmt.query([id]).map_err(err)?;
        let Some(row) = rows.next().map_err(err)? else {
            return Ok(None);
        };
        let mut record = self.record(row)?;
        record.path = None;
        record.deleted = Some(now());
        Ok(Some(record))
    }
    pub fn batch(
        &self,
        after_slot: i64,
        limit: usize,
        pending: bool,
    ) -> Result<Vec<(i64, Record)>> {
        let sql = if pending {
            "SELECT slot,id,addr,value,blob,deleted,written FROM spread CROSS JOIN records USING(slot) WHERE spread.slot>? ORDER BY spread.slot LIMIT ?"
        } else {
            "SELECT slot,id,addr,value,blob,deleted,written FROM records WHERE slot>? ORDER BY slot LIMIT ?"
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
        let value = match named(&self.tables, &id) {
            Some((_, key, table)) => table.value(&self.db, key, deleted.is_some())?,
            None => r.get(3).map_err(err)?,
        };
        Ok(Record {
            path,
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
    pub fn queue_repair(
        &mut self,
        after: i64,
        limit: usize,
        changed: impl Fn(&str, &[String]) -> bool,
    ) -> Result<Option<i64>> {
        let mut query = self
            .db
            .prepare_cached("SELECT slot,addr FROM records WHERE slot>? ORDER BY slot LIMIT ?")
            .map_err(err)?;
        let mut rows = query.query(params![after, limit as i64]).map_err(err)?;
        let mut slots = Vec::new();
        let mut last = None;
        while let Some(row) = rows.next().map_err(err)? {
            let slot = row.get(0).map_err(err)?;
            last = Some(slot);
            if changed(&row.get::<_, String>(1).map_err(err)?, &self.aliases(slot)?) {
                slots.push(slot);
            }
        }
        drop(rows);
        drop(query);
        let tx = self.db.transaction().map_err(err)?;
        for slot in slots {
            tx.execute("INSERT OR IGNORE INTO spread VALUES(?)", [slot])
                .map_err(err)?;
        }
        tx.commit().map_err(err)?;
        Ok(last)
    }
    pub fn finish_parity(&self, r: &Record) -> Result<()> {
        self.db.execute("DELETE FROM spread WHERE slot IN (SELECT slot FROM records WHERE id=? AND deleted IS ?)", params![r.row.id, r.deleted]).map_err(err)?;
        Ok(())
    }
    pub fn candidate(&self, addr: &str) -> Result<Option<(i64, String, String)>> {
        self.db.query_row("SELECT written,id,addr FROM records WHERE (addr=?1 OR slot IN (SELECT slot FROM aliases WHERE addr=?1)) AND deleted IS NULL ORDER BY written,id LIMIT 1",[addr],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(err)
    }
    pub fn claim(&mut self, addr: &str, id: &str) -> Result<Option<(Row, Option<fs::File>)>> {
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(err)?;
        let selected=tx.query_row("SELECT slot,id,value,blob FROM records WHERE addr=?1 AND id=?2 AND deleted IS NULL ORDER BY written,id LIMIT 1",params![addr,id],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,bool>(3)?))).optional().map_err(err)?;
        let Some((slot, id, value, has_blob)) = selected else {
            return Ok(None);
        };
        let mut event = None;
        let value = if let Some((table, key, relation)) = named(&self.tables, &id) {
            let payload = relation.value(&tx, key, false)?;
            relation.move_to_tomb(&tx, key)?;
            event = Some(deletion(table, key));
            payload
        } else {
            value
        };
        let path = self.dir.join(slot.to_string());
        let file = if has_blob {
            Some(fs::File::open(&path)?)
        } else {
            None
        };
        tx.execute(
            "UPDATE records SET deleted=?,value='',blob=0 WHERE slot=?",
            params![now(), slot],
        )
        .map_err(err)?;
        tx.commit().map_err(err)?;
        if let Some(e) = event {
            self.events.send(e);
        }
        if has_blob {
            fs::remove_file(path)?;
        }
        Ok(Some((
            Row {
                id,
                value,
                blob: None,
            },
            file,
        )))
    }
    pub fn released(&self, id: &str) -> Result<bool> {
        self.db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM __murm_released WHERE id=?)",
                [id],
                |r| r.get(0),
            )
            .map_err(err)
    }
    pub fn merge(&mut self, r: &Record, queue_parity: bool) -> Result<CopyAck> {
        if r.deleted.is_none() && self.released(&r.row.id)? {
            return Ok(CopyAck::Released);
        }
        let has_blob = r.path.is_some() || r.row.blob.is_some();
        let existing = self.find_addr(&r.row.id)?;
        if existing
            .as_ref()
            .is_some_and(|(_, aliases)| aliases != &r.aliases)
        {
            return Err(err("row ID belongs to other keys"));
        }
        let tx = self.db.transaction().map_err(err)?;
        let old = tx
            .query_row(
                "SELECT slot,addr,value,blob,deleted FROM records WHERE id=?",
                [&r.row.id],
                |s| {
                    Ok((
                        s.get::<_, i64>(0)?,
                        s.get::<_, String>(1)?,
                        s.get::<_, String>(2)?,
                        s.get::<_, bool>(3)?,
                        s.get::<_, Option<i64>>(4)?,
                    ))
                },
            )
            .optional()
            .map_err(err)?;
        let named = named(&self.tables, &r.row.id);
        let mut event = None;
        let mut unlink = None;
        if let Some((slot, addr, value, blob, deleted)) = old {
            if addr != r.addr {
                return Err(err("row ID belongs to another address"));
            }
            if let Some(at) = r.deleted {
                if deleted.is_none()
                    && let Some((table, key, relation)) = named
                {
                    relation.move_to_tomb(&tx, key)?;
                    event = Some(deletion(table, key));
                }
                tx.execute("UPDATE records SET value='',blob=0,deleted=max(coalesce(deleted,?1),?1) WHERE slot=?2",params![at,slot]).map_err(err)?;
                if blob {
                    unlink = Some(slot)
                }
            } else if queue_parity && deleted.is_some() {
                return Err(err("row ID already deleted"));
            } else if deleted.is_none()
                && (!match named {
                    Some((_, key, t)) => t.matches(&tx, key, &r.row.value)?,
                    None => value == r.row.value,
                } || blob != has_blob
                    || (blob && !same_file(&self.dir.join(slot.to_string()), r)?))
            {
                return Err(err("immutable row ID conflict"));
            }
        } else {
            tx.execute(
                "INSERT INTO records(id,addr,value,blob,deleted,written) VALUES (?,?,?,?,?,?)",
                params![
                    r.row.id,
                    r.addr,
                    if named.is_some() { "" } else { &r.row.value },
                    has_blob,
                    r.deleted,
                    r.written
                ],
            )
            .map_err(err)?;
            let slot = tx.last_insert_rowid();
            if let Some((table, key, relation)) = named {
                relation.insert(&tx, key, &r.row.value, r.deleted.is_some())?;
                tx.execute("UPDATE records SET materialized=1 WHERE slot=?", [slot])
                    .map_err(err)?;
                if r.deleted.is_none() && self.events.listening(table) {
                    event = Some(RowEvent {
                        table: table.into(),
                        id: key.into(),
                        kind: RowEventKind::Inserted,
                        columns: relation.columns(&tx, key)?,
                    });
                }
            }
            for addr in &r.aliases {
                tx.execute("INSERT INTO aliases VALUES(?,?)", params![slot, addr])
                    .map_err(err)?;
            }
            if has_blob {
                let path = self.dir.join(slot.to_string());
                let tmp = self.dir.join(format!("incoming-{slot}"));
                let mut f = fs::File::create(&tmp)?;
                std::io::copy(&mut r.reader()?, &mut f)?;
                fs::rename(tmp, path)?;
            }
        }
        if queue_parity {
            tx.execute(
                "INSERT OR IGNORE INTO spread SELECT slot FROM records WHERE id=?",
                [&r.row.id],
            )
            .map_err(err)?;
        }
        tx.commit().map_err(err)?;
        if let Some(e) = event {
            self.events.send(e);
        }
        if let Some(slot) = unlink {
            fs::remove_file(self.dir.join(slot.to_string()))?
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

impl Record {
    fn reader(&self) -> Result<Box<dyn std::io::Read + '_>> {
        match &self.path {
            Some(path) => Ok(Box::new(fs::File::open(path)?)),
            None => Ok(Box::new(self.row.blob.as_deref().unwrap_or_default())),
        }
    }
}
fn same_file(path: &std::path::Path, r: &Record) -> Result<bool> {
    use std::io::Read;
    if r.path.as_deref() == Some(path) {
        return Ok(true);
    }
    let mut left = fs::File::open(path)?;
    let mut right = r.reader()?;
    let mut a = [0; 16384];
    let mut b = [0; 16384];
    loop {
        let n = left.read(&mut a)?;
        if n == 0 {
            return Ok(right.read(&mut b)? == 0);
        }
        match right.read_exact(&mut b[..n]) {
            Ok(()) if a[..n] == b[..n] => (),
            Ok(()) => return Ok(false),
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(e) => return Err(e),
        }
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
fn repair_keeps_a_queued_tombstone_until_parity_finishes() {
    let dir = tempfile::tempdir().unwrap();
    let mut target =
        Target::open(dir.path().into(), &Default::default(), Default::default()).unwrap();
    let tomb = Record::tomb(("addr".into(), vec![]), "id".into());
    target.merge(&tomb, true).unwrap();
    assert!(target.queue_repair(0, 128, |_, _| true).unwrap().is_some());
    assert_eq!(target.batch(0, 1, true).unwrap().len(), 1);
    target.finish_parity(&tomb).unwrap();
    target.discard("id", tomb.deleted, false).unwrap();
    assert!(target.tombstone("id").unwrap().is_none());
}
