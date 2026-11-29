use rusqlite::types::Value;
use serde::{Deserialize, Serialize};

// Preserve SQLite's type tag and the full floating-point range on JSON RPCs.
#[derive(Serialize, Deserialize)]
#[serde(remote = "Value")]
enum SqliteValue {
    Null,
    Integer(i64),
    Real(#[serde(with = "bits")] f64),
    Text(String),
    Blob(Vec<u8>),
}
mod bits {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(n: &f64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(n.to_bits())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        Ok(f64::from_bits(u64::deserialize(d)?))
    }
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
