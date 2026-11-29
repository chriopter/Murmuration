use crate::{Result, err};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub id: String,
    pub value: String,
    pub blob: Option<Vec<u8>>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Record {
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
pub(crate) struct Target {
    db: Connection,
    dir: PathBuf,
}
impl Target {
    pub fn open(dir: PathBuf) -> Result<Self> {
        let db = Connection::open(dir.join("stray.db")).map_err(err)?;
        db.execute_batch("PRAGMA journal_mode=WAL;CREATE TABLE IF NOT EXISTS records(slot INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,addr TEXT NOT NULL,value TEXT NOT NULL,blob INTEGER NOT NULL,deleted INTEGER);CREATE INDEX IF NOT EXISTS by_addr ON records(addr,deleted,id);").map_err(err)?;
        db.execute_batch("PRAGMA foreign_keys=ON;
            CREATE TABLE IF NOT EXISTS aliases(slot INTEGER REFERENCES records(slot) ON DELETE CASCADE, addr TEXT, PRIMARY KEY(slot,addr));
            CREATE INDEX IF NOT EXISTS alias_addr ON aliases(addr);
            CREATE TABLE IF NOT EXISTS spread(slot INTEGER PRIMARY KEY REFERENCES records(slot) ON DELETE CASCADE);
            DROP TABLE IF EXISTS delivered;").map_err(err)?;
        if db.prepare("SELECT written FROM records LIMIT 0").is_err() {
            db.execute(
                "ALTER TABLE records ADD COLUMN written INTEGER NOT NULL DEFAULT 0",
                [],
            )
            .map_err(err)?;
        }
        let dir = dir.join("blobs");
        fs::create_dir_all(&dir)?;
        // A crash between a SQLite commit and unlink can leave an unreferenced file.
        for file in fs::read_dir(&dir)? {
            let file = file?;
            let name = file.file_name();
            if name == "incoming" {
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
        Ok(Self { db, dir })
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
    pub fn scan(&self, addr: Option<&str>, include_dead: bool, limit: i64) -> Result<Vec<Record>> {
        let mut q=self.db.prepare_cached("SELECT slot,id,addr,value,blob,deleted,written FROM records WHERE (?1 IS NULL OR addr=?1 OR id=?1 OR slot IN (SELECT slot FROM aliases WHERE addr=?1)) AND (?2 OR deleted IS NULL) ORDER BY id LIMIT ?3").map_err(err)?;
        let mut rows = q.query(params![addr, include_dead, limit]).map_err(err)?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().map_err(err)? {
            out.push(self.record(r)?);
        }
        Ok(out)
    }
    pub fn next_after(&self, slot: i64) -> Result<Option<(i64, Record)>> {
        let mut q = self.db.prepare_cached("SELECT slot,id,addr,value,blob,deleted,written FROM records WHERE slot>? ORDER BY slot LIMIT 1").map_err(err)?;
        let mut rows = q.query([slot]).map_err(err)?;
        rows.next()
            .map_err(err)?
            .map(|row| Ok((row.get(0).map_err(err)?, self.record(row)?)))
            .transpose()
    }
    fn record(&self, r: &rusqlite::Row<'_>) -> Result<Record> {
        let slot: i64 = r.get(0).map_err(err)?;
        let blob = if r.get::<_, bool>(4).map_err(err)? {
            Some(fs::read(self.dir.join(slot.to_string()))?)
        } else {
            None
        };
        Ok(Record {
            aliases: self.aliases(slot)?,
            addr: r.get(2).map_err(err)?,
            row: Row {
                id: r.get(1).map_err(err)?,
                value: r.get(3).map_err(err)?,
                blob,
            },
            written: r.get(6).map_err(err)?,
            deleted: r.get(5).map_err(err)?,
        })
    }
    pub fn pending(&self) -> Result<Vec<Record>> {
        let mut q = self.db.prepare_cached("SELECT slot,id,addr,value,blob,deleted,written FROM spread JOIN records USING(slot) ORDER BY slot").map_err(err)?;
        let mut rows = q.query([]).map_err(err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(err)? {
            out.push(self.record(row)?);
        }
        Ok(out)
    }
    pub fn finish_parity(&self, r: &Record) -> Result<()> {
        self.db.execute("DELETE FROM spread WHERE slot IN (SELECT slot FROM records WHERE id=? AND deleted IS ?)", params![r.row.id, r.deleted]).map_err(err)?;
        Ok(())
    }
    pub fn candidate(&self, addr: &str) -> Result<Option<(i64, String, String)>> {
        self.db.query_row("SELECT written,id,addr FROM records WHERE (addr=?1 OR slot IN (SELECT slot FROM aliases WHERE addr=?1)) AND deleted IS NULL ORDER BY written,id LIMIT 1",[addr],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(err)
    }
    pub fn delete_returning(&mut self, addr: &str, id: Option<&str>) -> Result<Option<Row>> {
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(err)?;
        let selected=tx.query_row("SELECT slot,id,value,blob FROM records WHERE addr=?1 AND (?2 IS NULL OR id=?2) AND deleted IS NULL ORDER BY written,id LIMIT 1",params![addr,id],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,bool>(3)?))).optional().map_err(err)?;
        let Some((slot, id, value, has_blob)) = selected else {
            return Ok(None);
        };
        let path = self.dir.join(slot.to_string());
        let blob = if has_blob {
            Some(fs::read(&path)?)
        } else {
            None
        };
        tx.execute(
            "UPDATE records SET deleted=?,value='',blob=0 WHERE slot=?",
            params![now(), slot],
        )
        .map_err(err)?;
        tx.commit().map_err(err)?;
        if has_blob {
            fs::remove_file(path)?;
        }
        Ok(Some(Row { id, value, blob }))
    }
    pub fn merge(&mut self, r: &Record, queue_parity: bool) -> Result<()> {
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
        let mut unlink = None;
        if let Some((slot, addr, value, blob, deleted)) = old {
            if addr != r.addr {
                return Err(err("row ID belongs to another address"));
            }
            if let Some(at) = r.deleted {
                tx.execute("UPDATE records SET value='',blob=0,deleted=max(coalesce(deleted,?1),?1) WHERE slot=?2",params![at,slot]).map_err(err)?;
                if blob {
                    unlink = Some(slot)
                }
            } else if deleted.is_none()
                && (value != r.row.value
                    || blob != r.row.blob.is_some()
                    || (blob && Some(fs::read(self.dir.join(slot.to_string()))?) != r.row.blob))
            {
                return Err(err("immutable row ID conflict"));
            }
        } else {
            tx.execute(
                "INSERT INTO records(id,addr,value,blob,deleted,written) VALUES (?,?,?,?,?,?)",
                params![
                    r.row.id,
                    r.addr,
                    r.row.value,
                    r.row.blob.is_some(),
                    r.deleted,
                    r.written
                ],
            )
            .map_err(err)?;
            let slot = tx.last_insert_rowid();
            for addr in &r.aliases {
                tx.execute("INSERT INTO aliases VALUES(?,?)", params![slot, addr])
                    .map_err(err)?;
            }
            if let Some(bytes) = &r.row.blob {
                let path = self.dir.join(slot.to_string());
                let tmp = self.dir.join("incoming");
                let mut f = fs::File::create(&tmp)?;
                std::io::Write::write_all(&mut f, bytes)?;
                f.sync_all()?;
                fs::rename(tmp, path)?;
                fs::File::open(&self.dir)?.sync_all()?;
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
        if let Some(slot) = unlink {
            fs::remove_file(self.dir.join(slot.to_string()))?
        }
        Ok(())
    }
    pub fn discard(&mut self, r: &Record) -> Result<()> {
        let slot: Option<i64> = self
            .db
            .query_row(
                "DELETE FROM records WHERE id=? AND deleted IS ? RETURNING slot",
                params![r.row.id, r.deleted],
                |s| s.get(0),
            )
            .optional()
            .map_err(err)?;
        if let Some(slot) = slot
            && r.row.blob.is_some()
        {
            fs::remove_file(self.dir.join(slot.to_string()))?
        }
        Ok(())
    }
    pub fn expire(&mut self) -> Result<()> {
        self.db
            .execute(
                "DELETE FROM records WHERE deleted < ? AND slot NOT IN (SELECT slot FROM spread)",
                [now().saturating_sub(24 * 60 * 60)],
            )
            .map_err(err)?;
        Ok(())
    }
}
