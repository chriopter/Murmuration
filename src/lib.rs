//! Full-mesh SQLite nodes. See the README for durability and placement semantics.
mod auth;
mod checkpoint;
mod codec;
mod config;
mod events;
mod relation;
pub use events::{RowEvent, RowEventKind, RowEvents};
mod marks;
mod mesh;
mod node;
mod query;
pub mod stray;
mod synchronized;
mod value;
pub use auth::{
    Authorization, Contact, Grant, OperatorKey, from_hex, key_id_hex, new_node_key, new_operator_key,
    node_key_id,
};
pub use config::{ClusterConfig, Config, NodeConfig, Parity, Peer, Role, Table, check_markers};
pub use node::{
    Member, Node, SERVING_BEHIND, STALE_AFTER, SeatMap, Serving, StrayQueryResult, SyncProgress,
};
pub use rusqlite::types::Value;
pub use stray::Row;
pub use value::WriteResult;
pub type Result<T> = std::io::Result<T>;
pub(crate) fn err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
/// Refused for good: trying again with the same data dir, key and token cannot succeed.
pub(crate) fn refused(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::PermissionDenied, e.to_string())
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
    let kind = match status.code() {
        Code::NotFound => ErrorKind::NotFound,
        Code::DeadlineExceeded => ErrorKind::TimedOut,
        Code::Unavailable | Code::Cancelled => ErrorKind::NotConnected,
        Code::Aborted => ErrorKind::WouldBlock,
        Code::ResourceExhausted => ErrorKind::ResourceBusy,
        Code::PermissionDenied => ErrorKind::PermissionDenied,
        _ => ErrorKind::Other,
    };
    std::io::Error::new(kind, status.to_string())
}
pub(crate) fn io_to_status(e: std::io::Error) -> tonic::Status {
    match e.kind() {
        std::io::ErrorKind::WouldBlock => tonic::Status::aborted(e.to_string()),
        std::io::ErrorKind::ResourceBusy => tonic::Status::resource_exhausted(e.to_string()),
        std::io::ErrorKind::NotFound => tonic::Status::not_found(e.to_string()),
        std::io::ErrorKind::TimedOut => tonic::Status::deadline_exceeded(e.to_string()),
        std::io::ErrorKind::PermissionDenied => tonic::Status::permission_denied(e.to_string()),
        std::io::ErrorKind::NotConnected
        | std::io::ErrorKind::ConnectionRefused
        | std::io::ErrorKind::ConnectionReset
        | std::io::ErrorKind::BrokenPipe => tonic::Status::unavailable(e.to_string()),
        _ => tonic::Status::failed_precondition(e.to_string()),
    }
}
