use crate::{Result, err};
use rusqlite::{Connection, OpenFlags};
use std::{path::Path, sync::mpsc, thread, time::Duration};

pub(crate) struct Checkpoint {
    stop: mpsc::Sender<()>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Checkpoint {
    pub fn start(path: &Path) -> Result<Self> {
        let db =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(err)?;
        // If a reader pins the WAL, retry next tick instead of waiting on the writer lock.
        db.busy_timeout(Duration::ZERO).map_err(err)?;
        let wal = path.with_extension("db-wal");
        let (stop, rx) = mpsc::channel();
        let thread = thread::Builder::new()
            .name("wal-checkpoint".into())
            .spawn(move || {
                while let Err(mpsc::RecvTimeoutError::Timeout) =
                    rx.recv_timeout(Duration::from_millis(100))
                {
                    let sql = if wal.metadata().is_ok_and(|m| m.len() > 256 << 20) {
                        "PRAGMA wal_checkpoint(TRUNCATE)"
                    } else {
                        "PRAGMA wal_checkpoint(PASSIVE)"
                    };
                    if let Err(e) = db.execute_batch(sql) {
                        tracing::warn!(path=%wal.display(), error=%e, "WAL checkpoint failed");
                    }
                }
            })?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

impl Drop for Checkpoint {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[test]
fn background_checkpoint_publishes_commits_with_the_writer_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stray.db");
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         PRAGMA wal_autocheckpoint=0;
         CREATE TABLE mail(id);
         PRAGMA wal_checkpoint(TRUNCATE);
         INSERT INTO mail VALUES(1)",
        )
        .unwrap();
    // An immutable reader sees only the main file, so it cannot perform the checkpoint itself.
    let count = || {
        Connection::open(format!("file:{}?immutable=1", path.display()))
            .unwrap()
            .query_row("SELECT count(*) FROM mail", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(count(), 0);
    let _checkpoint = Checkpoint::start(&path).unwrap();
    let start = std::time::Instant::now();
    while count() == 0 {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::sleep(Duration::from_millis(20));
    }
}
