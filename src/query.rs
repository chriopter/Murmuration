use crate::relation::{Relation, literal};
use crate::{Result, Row, Value, err, value::Bound};
use rusqlite::{Connection, params_from_iter};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) enum Query {
    Key(String),
    Exact(String),
    Sql {
        table: String,
        predicate: String,
        params: Vec<Bound>,
        order: String,
        take: i64,
    },
}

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
        let Self::Sql {
            table,
            predicate,
            params,
            order,
            take,
        } = self
        else {
            let (key, sql) = match self {
                Self::Key(key) => (
                    key,
                    "SELECT id,value,blob,deleted FROM records WHERE id=?1 OR addr=?1 OR slot IN (SELECT slot FROM aliases WHERE addr=?1) ORDER BY id",
                ),
                Self::Exact(id) => (id, "SELECT id,value,blob,deleted FROM records WHERE id=?"),
                Self::Sql { .. } => unreachable!(),
            };
            let mut stmt = db.prepare(sql).map_err(err)?;
            for r in stmt.query_map([key], hit).map_err(err)? {
                let mut h = r.map_err(err)?;
                if let Some((table, id)) = h.id.split_once('\0')
                    && h.deleted.is_none()
                {
                    h.value = Relation::load(db, table)?.value(db, id, false)?;
                }
                emit(h)?;
            }
            return Ok(());
        };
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
            let tail = if deleted {
                String::new()
            } else {
                format!("ORDER BY {order}, id LIMIT {take}")
            };
            let sql = format!(
                "SELECT {prefix}id,{payload},
                (SELECT blob FROM records WHERE records.id={prefix}{alias}.id),
                (SELECT deleted FROM records WHERE records.id={prefix}{alias}.id)
                FROM {source} AS {alias} WHERE ({predicate}) {tail}",
                alias = relation.table
            );
            let mut stmt = db.prepare(&sql).map_err(err)?;
            for r in stmt
                .query_map(params_from_iter(params.iter().map(|p| &p.0)), hit)
                .map_err(err)?
            {
                emit(r.map_err(err)?)?;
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

// A sole id equality can finish at the first holder with a matching row.
pub(crate) fn exact_id(predicate: &str, params: &[Value]) -> bool {
    let Some((left, right)) = predicate.split_once('=') else {
        return false;
    };
    params.len() == 1
        && left.trim().eq_ignore_ascii_case("id")
        && matches!(right.trim_start_matches('=').trim(), "?" | "?1")
}

// True when a conjunctive predicate (no OR) constrains `id = ?`.
pub(crate) fn has_exact_id(predicate: &str) -> bool {
    let sql = predicate
        .split_ascii_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    if sql.contains(" or ") {
        return false;
    }
    sql.split(" and ").any(|term| {
        let term = term
            .strip_prefix('(')
            .and_then(|s| s.strip_suffix(')'))
            .unwrap_or(term)
            .trim();
        let Some((left, right)) = term.split_once('=') else {
            return false;
        };
        let rhs = right.trim_start_matches('=').trim();
        left.trim() == "id"
            && rhs
                .strip_prefix('?')
                .is_some_and(|d| d.is_empty() || d.chars().all(|c| c.is_ascii_digit()))
    })
}

// Route simple bound comparisons and IN lists. For an OR every alternative
// needs a known home. Leave more complex expressions to SQLite on all live nodes.
pub(crate) fn pinned(
    predicate: &str,
    params: &[Value],
    preferred: &[String],
    peers: &[crate::Peer],
) -> Vec<u64> {
    if preferred.is_empty() {
        return Vec::new();
    }
    let mut next = 1usize;
    let mut bind = |marker: &str| -> Option<&Value> {
        let digits = marker.trim().strip_prefix('?')?;
        let index = if digits.is_empty() {
            next
        } else {
            digits.parse().ok()?
        };
        next = next.max(index.checked_add(1)?);
        params.get(index.checked_sub(1)?)
    };
    let sql = predicate
        .split_ascii_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    let mut holders = std::collections::BTreeSet::new();
    for alternative in sql.split(" or ") {
        let mut routed = false;
        for term in alternative.split(" and ") {
            let term = term
                .strip_prefix('(')
                .and_then(|s| s.strip_suffix(')'))
                .unwrap_or(term)
                .trim();
            let end = term
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(term.len());
            let (col, test) = term.split_at(end);
            let test = test.trim_start();
            let is_home = preferred.iter().any(|s| s.eq_ignore_ascii_case(col));
            let (values, equality) = if let Some(list) = test
                .strip_prefix("in")
                .and_then(|s| s.trim().strip_prefix('('))
                .and_then(|s| s.strip_suffix(')'))
            {
                (list, true)
            } else if let Some(op) = ["==", "!=", "<>", ">=", "<=", "=", ">", "<"]
                .into_iter()
                .find(|op| test.starts_with(op))
            {
                let rhs = &test[op.len()..];
                if rhs.contains(',') {
                    return Vec::new();
                }
                (rhs, op == "=" || op == "==")
            } else {
                return Vec::new();
            };
            let mut all_known = true;
            for marker in values.split(',') {
                let marker = marker.trim();
                if marker.parse::<f64>().is_ok()
                    || marker == "null"
                    || marker
                        .strip_prefix('\'')
                        .and_then(|s| s.strip_suffix('\''))
                        .is_some_and(|s| !s.contains('\''))
                {
                    all_known = false;
                    continue;
                }
                let Some(value) = bind(marker) else {
                    return Vec::new();
                };
                if is_home && equality {
                    if let Value::Text(name) = value
                        && let Some(peer) = peers.iter().find(|p| &p.name == name)
                    {
                        holders.insert(peer.id);
                    } else {
                        all_known = false;
                    }
                }
            }
            routed |= is_home && equality && all_known;
        }
        if !routed {
            return Vec::new();
        }
    }
    holders.into_iter().collect()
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
    let query = Query::Sql {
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
