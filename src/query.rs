use crate::relation::{Relation, literal};
use crate::{Result, Row, Value, err, value::Bound};
use rusqlite::{Connection, params_from_iter};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Query {
    pub table: String,
    pub predicate: String,
    pub params: Vec<Bound>,
    pub order: String,
    pub take: i64,
}
pub(crate) const PAGE_LIMIT: i64 = 4096;

#[derive(Serialize, Deserialize)]
pub(crate) struct Hit {
    pub id: String,
    pub value: String,
    pub file: bool,
    pub deleted: Option<i64>,
}
impl Hit {
    pub fn row(self) -> Row {
        Row {
            id: self.id,
            value: self.value,
            blob: None,
        }
    }
}
fn hit(r: &rusqlite::Row<'_>) -> rusqlite::Result<Hit> {
    Ok(Hit {
        id: r.get(0)?,
        value: r.get(1)?,
        file: r.get(2)?,
        deleted: r.get(3)?,
    })
}

impl Query {
    pub fn visit(&self, db: &Connection, mut emit: impl FnMut(Hit) -> Result<()>) -> Result<()> {
        db.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DQS_DML, false)
            .map_err(err)?;
        let Self {
            table,
            predicate,
            params,
            order,
            take,
        } = self;
        if *take < 0 {
            return Err(err("invalid stray page size"));
        }
        let relation = Relation::load(db, table)?;
        let prefix = format!("{}||char(0)||", literal(table));
        // Keep the application table on the outer side of each metadata lookup,
        // so SQLite can start at the application's predicate/order index.
        for deleted in [true, false] {
            let source = if deleted {
                &relation.tomb
            } else {
                &relation.table
            };
            let payload = if deleted {
                "''".into()
            } else {
                relation.payload()
            };
            let (order, limit) = if deleted {
                ("id", PAGE_LIMIT)
            } else {
                (order.as_str(), *take)
            };
            let sql = format!(
                "SELECT {prefix}id,{payload},
                (SELECT blob FROM records WHERE records.id={prefix}{alias}.id),
                (SELECT deleted FROM records WHERE records.id={prefix}{alias}.id)
                FROM {source} AS {alias} WHERE ({predicate}) ORDER BY {order}, id LIMIT ? OFFSET ?",
                alias = relation.table
            );
            let mut stmt = db.prepare(&sql).map_err(err)?;
            let mut offset = 0;
            loop {
                let page = (limit - offset).min(PAGE_LIMIT);
                let bounds = [Value::Integer(page), Value::Integer(offset)];
                let bindings = params.iter().map(|p| &p.0).chain(&bounds);
                let mut count = 0;
                for r in stmt
                    .query_map(params_from_iter(bindings), hit)
                    .map_err(err)?
                {
                    emit(r.map_err(err)?)?;
                    count += 1;
                }
                offset += count;
                if count < page || offset == limit {
                    break;
                }
            }
        }
        Ok(())
    }
    pub fn pages(
        &self,
        path: &std::path::Path,
        mut send: impl FnMut(Vec<Hit>) -> Result<()>,
    ) -> Result<()> {
        let mut db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(err)?;
        db.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(err)?;
        let snapshot = db.transaction().map_err(err)?;
        const PAGE: usize = 900 * 1024;
        let mut batch = Vec::new();
        let mut size = 0;
        self.visit(&snapshot, |row| {
            let bytes = row.id.len() + row.value.len() + 32;
            if !batch.is_empty() && size + bytes >= PAGE {
                send(std::mem::take(&mut batch))?;
                size = 0;
            }
            size += bytes;
            batch.push(row);
            Ok(())
        })?;
        if !batch.is_empty() {
            send(batch)?;
        }
        Ok(())
    }
}

fn id_parameter(term: &str) -> Option<&str> {
    let (col, test) = term.trim().split_once('=')?;
    let rhs = test.strip_prefix('=').unwrap_or(test).trim();
    let index = rhs.strip_prefix('?')?;
    (col.trim().eq_ignore_ascii_case("id") && index.bytes().all(|b| b.is_ascii_digit()))
        .then_some(index)
}
pub(crate) fn exact_id(predicate: &str) -> bool {
    matches!(id_parameter(predicate), Some("" | "1"))
}
#[test]
fn sends_only_tombstones_matching_the_predicate() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE records(id TEXT PRIMARY KEY, blob INTEGER,deleted INTEGER)")
        .unwrap();
    Relation::init(
        &db,
        "mail",
        Some("CREATE TABLE mail(id TEXT PRIMARY KEY,recipient TEXT COLLATE NOCASE)"),
    )
    .unwrap();
    for (id, name) in [("a", "Alice"), ("b", "Bob")] {
        db.execute("INSERT INTO __murm_deleted_mail VALUES(?,?)", [id, name])
            .unwrap();
        db.execute("INSERT INTO records VALUES(?,0,1)", [format!("mail\0{id}")])
            .unwrap();
    }
    let query = Query {
        table: "mail".into(),
        predicate: "recipient = ?".into(),
        params: vec![Bound(Value::Text("alice".into()))],
        order: "id".into(),
        take: 1,
    };
    let mut ids = Vec::new();
    query
        .visit(&db, |hit| {
            ids.push(hit.id);
            Ok(())
        })
        .unwrap();
    assert_eq!(ids, ["mail\0a"]);
}

#[test]
fn requested_rows_can_span_multiple_bounded_pages() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE records(id TEXT PRIMARY KEY,blob INTEGER,deleted INTEGER)")
        .unwrap();
    Relation::init(&db, "mail", None).unwrap();
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4100)
        INSERT INTO mail SELECT printf('%05d',i),'message' FROM n;
        INSERT INTO records SELECT 'mail'||char(0)||id,0,NULL FROM mail;",
    )
    .unwrap();
    let query = Query {
        table: "mail".into(),
        predicate: "1".into(),
        params: vec![],
        order: "id".into(),
        take: 4100,
    };
    let mut ids = Vec::new();
    query
        .visit(&db, |hit| {
            ids.push(hit.id);
            Ok(())
        })
        .unwrap();
    assert_eq!(ids.len(), 4100);
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
}
