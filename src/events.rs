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
    senders: Arc<Mutex<HashMap<String, broadcast::Sender<Option<RowEvent>>>>>,
    registration: Arc<std::sync::RwLock<()>>,
}

/// A subscription to committed rows. `Lagged` means the table must be re-read;
/// a failed snapshot diff counts as one missed batch.
pub struct RowEvents(broadcast::Receiver<Option<RowEvent>>);

impl RowEvents {
    pub async fn recv(&mut self) -> Result<RowEvent, broadcast::error::RecvError> {
        self.0
            .recv()
            .await?
            .ok_or(broadcast::error::RecvError::Lagged(1))
    }

    pub fn try_recv(&mut self) -> Result<RowEvent, broadcast::error::TryRecvError> {
        self.0
            .try_recv()?
            .ok_or(broadcast::error::TryRecvError::Lagged(1))
    }
}
impl Events {
    // A subscriber registering during a batch can read its committed state on return.
    pub fn writing(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.registration.read().unwrap()
    }
    pub fn subscribe(&self, table: &str) -> RowEvents {
        let _registration = self.registration.write().unwrap();
        RowEvents(
            self.senders
                .lock()
                .unwrap()
                .entry(table.to_owned())
                .or_insert_with(|| broadcast::channel(64).0)
                .subscribe(),
        )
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
            let _ = s.send(Some(event));
        }
    }
    pub fn resync(&self) {
        for sender in self.senders.lock().unwrap().values() {
            let _ = sender.send(None);
        }
    }
}
