// The replication envelope uses Row.value. Only the legacy id/value schema
// stores it verbatim. Declared application columns are ordinary SQLite values.
use crate::{Result, Value, err};
use rusqlite::{Connection, params_from_iter};
pub(crate) fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
pub(crate) fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[derive(Clone)]
pub(crate) struct Relation {
    pub table: String,
    pub tomb: String,
    pub names: Vec<String>,
}

impl Relation {
    pub fn load(db: &Connection, table: &str) -> Result<Self> {
        let name = ident(table);
        let stmt = db
            .prepare(&format!("SELECT * FROM {name} LIMIT 0"))
            .map_err(err)?;
        let names: Vec<String> = stmt.column_names().map(String::from).collect();
        if !names.iter().any(|s| s == "id") {
            return Err(err("stray table requires an id column"));
        }
        Ok(Self {
            table: name,
            tomb: ident(&format!("__murm_deleted_{table}")),
            names,
        })
    }
    pub fn init(db: &Connection, table: &str, schema: Option<&str>) -> Result<Self> {
        if let Some(sql) = schema {
            db.execute_batch(sql).map_err(err)?;
        } else {
            db.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS {}(id TEXT PRIMARY KEY,value TEXT NOT NULL)",
                ident(table)
            ))
            .map_err(err)?;
        }
        let r = Self::load(db, table)?;
        let columns = Self::column_definitions(db, table)?;
        db.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {}({columns})", r.tomb))
            .map_err(err)?;
        Ok(r)
    }
    // Preserve application indexes on tomb columns, including tables no longer configured.
    pub fn scrub_legacy_tombs(db: &Connection) -> Result<()> {
        let mut tables = db.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB '__murm_deleted_*'").map_err(err)?;
        let names = tables
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(err)?;
        for name in names {
            let table = ident(&name.map_err(err)?);
            let set = db
                .prepare(&format!("SELECT * FROM {table} LIMIT 0"))
                .map_err(err)?
                .column_names()
                .filter(|&c| c != "id")
                .map(|c| format!("{}=NULL", ident(c)))
                .collect::<Vec<_>>()
                .join(",");
            if !set.is_empty() {
                db.execute(&format!("UPDATE {table} SET {set}"), [])
                    .map_err(err)?;
            }
        }
        Ok(())
    }
    // Preserve affinity, defaults and collation when matching tombstones or
    // merging pages. Only id is unique across independent holders.
    pub fn column_definitions(db: &Connection, table: &str) -> Result<String> {
        let mut stmt = db
            .prepare("SELECT name,type,dflt_value,pk FROM pragma_table_info(?) ORDER BY cid")
            .map_err(err)?;
        let mut rows = stmt.query([table]).map_err(err)?;
        let mut columns = Vec::new();
        let mut has_key = false;
        while let Some(row) = rows.next().map_err(err)? {
            let name: String = row.get(0).map_err(err)?;
            let ty: String = row.get(1).map_err(err)?;
            let default: Option<String> = row.get(2).map_err(err)?;
            let pk: i64 = row.get(3).map_err(err)?;
            let (_, collation, _, _, _) = db
                .column_metadata(None, table, name.as_str())
                .map_err(err)?;
            let coll = collation
                .map(|s| ident(&s.to_string_lossy()))
                .unwrap_or_else(|| "BINARY".into());
            let key = if name == "id" {
                has_key = pk == 1;
                " PRIMARY KEY"
            } else if pk != 0 {
                return Err(err("stray table requires id as its sole primary key"));
            } else {
                ""
            };
            let default = default
                .map(|d| format!(" DEFAULT ({d})"))
                .unwrap_or_default();
            columns.push(format!(
                "{} {} COLLATE {coll}{default}{key}",
                ident(&name),
                ident(&ty)
            ));
        }
        if !has_key {
            return Err(err("stray table requires id as its primary key"));
        }
        Ok(columns.join(","))
    }

    pub fn mark_deleted(&self, db: &Connection, id: &str) -> Result<()> {
        // An omitted application column might have a non-NULL default.
        let columns = db
            .prepare_cached(&format!("SELECT * FROM {} LIMIT 0", self.tomb))
            .map_err(err)?;
        let values = columns
            .column_names()
            .map(|name| if name == "id" { "?" } else { "NULL" })
            .collect::<Vec<_>>()
            .join(",");
        db.prepare_cached(&format!("INSERT INTO {} VALUES({values})", self.tomb))
            .map_err(err)?
            .execute([id])
            .map_err(err)?;
        Ok(())
    }
    fn raw(&self) -> bool {
        self.names.len() == 2 && self.names.iter().any(|c| c == "value")
    }
    pub fn payload(&self) -> String {
        if self.raw() {
            return ident("value");
        }
        let pairs = self
            .names
            .iter()
            .filter(|c| *c != "id")
            .map(|c| format!("{},{}", literal(c), ident(c)))
            .collect::<Vec<_>>()
            .join(",");
        format!("json_object({pairs})")
    }
    pub fn value(&self, db: &Connection, id: &str, deleted: bool) -> Result<String> {
        let table = if deleted { &self.tomb } else { &self.table };
        db.prepare_cached(&format!(
            "SELECT {} FROM {table} WHERE id=?",
            self.payload()
        ))
        .map_err(err)?
        .query_row([id], |r| r.get(0))
        .map_err(err)
    }
    pub fn matches(&self, db: &Connection, id: &str, payload: &str) -> Result<bool> {
        let stored = self.value(db, id, false)?;
        if stored == payload {
            return Ok(true);
        }
        if self.raw() {
            return Ok(false);
        }
        // Normalize an API retry through the same SQLite affinities and defaults.
        self.insert(db, id, payload, true)?;
        let equal = self.value(db, id, true)? == stored;
        self.remove(db, id, true)?;
        Ok(equal)
    }
    pub fn insert(&self, db: &Connection, id: &str, payload: &str, deleted: bool) -> Result<()> {
        let table = if deleted { &self.tomb } else { &self.table };
        let mut names = vec![ident("id")];
        let mut values = vec![Value::Text(id.into())];
        if self.raw() {
            names.push(ident("value"));
            values.push(Value::Text(payload.into()));
        } else if !payload.is_empty() {
            let fields: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(payload).map_err(err)?;
            for (name, value) in fields {
                if name == "id" || !self.names.contains(&name) {
                    return Err(err(format!("unexpected stray column {name}")));
                }
                names.push(ident(&name));
                values.push(match value {
                    serde_json::Value::Null => Value::Null,
                    serde_json::Value::Bool(b) => Value::Integer(b.into()),
                    serde_json::Value::Number(n) => n
                        .as_i64()
                        .map(Value::Integer)
                        .unwrap_or_else(|| Value::Real(n.as_f64().unwrap())),
                    serde_json::Value::String(s) => Value::Text(s),
                    _ => return Err(err("expected a scalar stray column")),
                });
            }
        }
        let markers = vec!["?"; names.len()].join(",");
        db.prepare_cached(&format!(
            "INSERT INTO {table}({}) VALUES({markers})",
            names.join(",")
        ))
        .map_err(err)?
        .execute(params_from_iter(values))
        .map_err(err)?;
        Ok(())
    }
    pub fn remove(&self, db: &Connection, id: &str, deleted: bool) -> Result<()> {
        let table = if deleted { &self.tomb } else { &self.table };
        db.execute(&format!("DELETE FROM {table} WHERE id=?"), [id])
            .map_err(err)?;
        Ok(())
    }
    pub fn columns(&self, db: &Connection, id: &str) -> Result<Vec<(String, Value)>> {
        db.query_row(
            &format!("SELECT * FROM {} WHERE id=?", self.table),
            [id],
            |r| {
                self.names
                    .iter()
                    .enumerate()
                    .map(|(i, k)| Ok((k.clone(), r.get(i)?)))
                    .collect()
            },
        )
        .map_err(err)
    }
}
