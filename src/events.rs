use crate::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::broadcast;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowEventKind {
    Inserted,
    Deleted,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RowEvent {
    pub table: String,
    /// Text and integer keys use their string representation. Composite keys
    /// use a JSON array of typed values in primary-key order.
    pub id: String,
    pub kind: RowEventKind,
    /// The locally committed row for an insertion or synced update. Empty on deletion.
    pub columns: Vec<(String, Value)>,
}

#[derive(Clone, Default)]
pub(crate) struct Events {
    senders: Arc<Mutex<HashMap<String, broadcast::Sender<RowEvent>>>>,
    registration: Arc<std::sync::RwLock<()>>,
}
impl Events {
    // A subscriber registering during a batch can read its committed state on return.
    pub fn writing(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.registration.read().unwrap()
    }
    pub fn subscribe(&self, table: &str) -> broadcast::Receiver<RowEvent> {
        let _registration = self.registration.write().unwrap();
        self.senders
            .lock()
            .unwrap()
            .entry(table.to_owned())
            .or_insert_with(|| broadcast::channel(64).0)
            .subscribe()
    }
    pub fn watched_tables(&self) -> Vec<String> {
        self.senders
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| s.receiver_count() > 0)
            .map(|(name, _)| name.clone())
            .collect()
    }
    pub fn listening(&self, table: &str) -> bool {
        self.senders
            .lock()
            .unwrap()
            .get(table)
            .is_some_and(|s| s.receiver_count() > 0)
    }
    pub fn send(&self, event: RowEvent) {
        if let Some(s) = self.senders.lock().unwrap().get(&event.table) {
            let _ = s.send(event);
        }
    }
}
