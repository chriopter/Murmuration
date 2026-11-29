//! Full-mesh SQLite nodes. See the README for durability and placement semantics.
mod auth;
mod config;
mod events;
mod relation;
pub use events::{RowEvent, RowEventKind};
mod mesh;
mod node;
mod query;
pub mod stray;
mod synchronized;
mod value;
pub use config::{ClusterConfig, Config, NodeConfig, Parity, Peer, Table};
pub use node::{Member, Node, StrayQueryResult};
pub use rusqlite::types::Value;
pub use stray::Row;
pub use value::WriteResult;
pub type Result<T> = std::io::Result<T>;
pub(crate) fn err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
