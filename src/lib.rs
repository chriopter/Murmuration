//! Full-mesh SQLite nodes. See the README for durability and placement semantics.
mod auth;
mod codec;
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
pub(crate) fn not_connected(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::NotConnected, e.to_string())
}
pub(crate) fn timed_out(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, e.to_string())
}
pub(crate) fn not_found(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::NotFound, e.to_string())
}
pub(crate) fn is_transport_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::BrokenPipe
    )
}
pub(crate) fn status_err(status: tonic::Status) -> std::io::Error {
    use std::io::ErrorKind;
    use tonic::Code;
    let msg = status.message().to_string();
    let lower = msg.to_ascii_lowercase();
    let kind = match status.code() {
        Code::NotFound => ErrorKind::NotFound,
        Code::DeadlineExceeded => ErrorKind::TimedOut,
        Code::Unavailable | Code::Cancelled | Code::Aborted | Code::ResourceExhausted => {
            if lower.contains("timed out") || lower.contains("timeout") {
                ErrorKind::TimedOut
            } else {
                ErrorKind::NotConnected
            }
        }
        Code::Unknown => {
            if lower.contains("timeout") || lower.contains("timed out") {
                ErrorKind::TimedOut
            } else if lower.contains("broken pipe") {
                ErrorKind::BrokenPipe
            } else if lower.contains("connection reset") {
                ErrorKind::ConnectionReset
            } else if lower.contains("transport error")
                || lower.contains("h2 protocol error")
                || lower.contains("error trying to connect")
                || lower.contains("reconnect backoff")
                || lower.contains("connection refused")
            {
                ErrorKind::NotConnected
            } else {
                ErrorKind::Other
            }
        }
        _ => ErrorKind::Other,
    };
    std::io::Error::new(kind, status.to_string())
}
pub(crate) fn io_to_status(e: std::io::Error) -> tonic::Status {
    match e.kind() {
        std::io::ErrorKind::NotFound => tonic::Status::not_found(e.to_string()),
        std::io::ErrorKind::TimedOut => tonic::Status::deadline_exceeded(e.to_string()),
        std::io::ErrorKind::NotConnected
        | std::io::ErrorKind::ConnectionRefused
        | std::io::ErrorKind::ConnectionReset
        | std::io::ErrorKind::BrokenPipe => tonic::Status::unavailable(e.to_string()),
        _ => tonic::Status::failed_precondition(e.to_string()),
    }
}
