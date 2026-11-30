use rusqlite::types::Value;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(remote = "Value")]
enum SqliteValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(#[serde(with = "crate::codec::bytes")] Vec<u8>),
}
#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct Bound(#[serde(with = "SqliteValue")] pub Value);
pub(crate) type Statements = Vec<(String, Vec<Bound>)>;
pub(crate) type Results = Vec<(u64, Vec<Vec<Bound>>)>;
#[derive(Debug, PartialEq)]
pub struct WriteResult {
    pub changes: u64,
    pub rows: Vec<Vec<Value>>,
}
