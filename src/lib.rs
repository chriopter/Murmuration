//! Full-mesh SQLite nodes. See the README for durability and placement semantics.
mod auth;
mod config;
mod mesh;
mod node;
pub mod roaming;
mod synchronized;
pub use config::{ClusterConfig, Config, NodeConfig, Parity, Peer, Table};
pub use node::Node;
pub use roaming::Row;
pub type Result<T> = std::io::Result<T>;
pub(crate) fn err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
