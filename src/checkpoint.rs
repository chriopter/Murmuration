use crate::{Result, err};
use rusqlite::{Connection, OpenFlags};
use std::{path::Path, sync::mpsc, thread, time::Duration};

pub(crate) struct Checkpoint {
    stop: mpsc::Sender<()>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Checkpoint {
    pub fn start(path: &Path) -> Result<Self> {
        Self::with_limit(path, 64 << 20)
    }
    fn with_limit(path: &Path, limit: u64) -> Result<Self> {
        let mut db =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(err)?;
        // If a reader pins the WAL, retry next tick instead of waiting on the writer lock.
        db.busy_timeout(Duration::ZERO).map_err(err)?;
        let page_size: u64 = db
            .query_row("PRAGMA page_size", [], |r| r.get::<_, u32>(0))
            .map_err(err)?
            .into();
        let path = path.to_owned();
        let mut wal = path.as_os_str().to_os_string();
        wal.push("-wal");
        let wal = std::path::PathBuf::from(wal);
        let (stop, rx) = mpsc::channel();
        let thread = thread::Builder::new()
            .name("wal-checkpoint".into())
            .spawn(move || {
                let mut small_wal = None;
                let mut quiet_since = std::time::Instant::now();
                let mut caught_up = false;
                let mut blocked_at = None;
                let mut warned = false;
                while let Err(mpsc::RecvTimeoutError::Timeout) =
                    rx.recv_timeout(Duration::from_millis(100))
                {
                    let Ok(meta) = wal.metadata() else { continue };
                    let size = meta.len();
                    // A second checkpoint cannot wait on the checkpointer lock.
                    // Leave small, active WALs to their writer (including startup
                    // and explicit checkpoints); flush a small quiet WAL once.
                    let stamp = (size, meta.modified().ok());
                    if small_wal != Some(stamp) {
                        small_wal = Some(stamp);
                        quiet_since = std::time::Instant::now();
                        caught_up = false;
                    }
                    let quiet = quiet_since.elapsed() >= Duration::from_secs(1);
                    if size == 0
                        || (caught_up && size <= limit)
                        || (size < limit.min(8 << 20) && !quiet)
                    {
                        continue;
                    }
                    // PASSIVE copies committed frames even during a write transaction.
                    // SQLite reuses the checkpointed WAL on a subsequent write.
                    let mut checkpoint = || -> rusqlite::Result<()> {
                        // The file can retain a previous high-water mark. Inspect live
                        // frames before doing any checkpoint I/O: a slow PASSIVE fsync
                        // would let writers keep growing an already oversized log.
                        if size > 2 * limit {
                            let (log, copied) = db.query_row("PRAGMA wal_checkpoint(NOOP)", [], |r| {
                                Ok((r.get::<_, i64>(1)?, r.get::<_, i64>(2)?))
                            })?;
                            let live_bytes = log.max(0) as u64 * (page_size + 24);
                            if live_bytes <= 2 * limit {
                                warned = false;
                                blocked_at = None;
                            } else if copied < log {
                                // If the same snapshot still pins backfill, keep doing
                                // PASSIVE work; retry RESTART when the read mark moves.
                                if blocked_at != Some(copied) {
                                    let (busy, backfilled) = restart(&mut db)?;
                                    blocked_at = busy.then_some(backfilled);
                                }
                                if blocked_at.is_some() && live_bytes >= 8 * limit && !warned {
                                    tracing::warn!(path=%path.display(), live_bytes,
                                        "WAL recycling blocked; a pinned reader can allow unbounded growth");
                                    warned = true;
                                }
                                if blocked_at.is_none() {
                                    return Ok(());
                                }
                            }
                        } else {
                            blocked_at = None;
                            warned = false;
                        }
                        let (log, copied): (i64, i64) =
                            db.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                                Ok((r.get(1)?, r.get(2)?))
                            })?;
                        caught_up = log >= 0 && log == copied;
                        if quiet && size > limit && caught_up {
                            db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
                        }
                        Ok(())
                    };
                    if let Err(e) = checkpoint() {
                        tracing::warn!(path=%path.display(), error=%e, "WAL checkpoint failed");
                    }
                }
            })?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

// RESTART first backfills, then waits for readers still using the WAL. One
// deadline covers both lock waits; SQLite may reset the callback's retry count.
fn restart(db: &mut Connection) -> rusqlite::Result<(bool, i64)> {
    let deadline = std::time::Instant::now() + Duration::from_millis(75);
    db.busy_handler(Some(move |_| {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(1));
        true
    }))?;
    let result = db.query_row("PRAGMA wal_checkpoint(RESTART)", [], |r| {
        Ok((r.get(0)?, r.get(2)?))
    });
    db.busy_timeout(Duration::ZERO)?;
    result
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
fn overlapping_short_readers_allow_wal_recycling_without_long_writer_stalls() {
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mail.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=0;
        CREATE TABLE mail(body); INSERT INTO mail VALUES(NULL)",
    )
    .unwrap();
    const LIMIT: u64 = 512 << 10;
    let _checkpoint = Checkpoint::with_limit(&path, LIMIT).unwrap();
    let until = Instant::now() + Duration::from_secs(2);
    let mut peak = 0;
    let mut longest = Duration::ZERO;
    thread::scope(|scope| {
        for delay in [0, 10] {
            let path = &path;
            scope.spawn(move || {
                let reader = Connection::open(path).unwrap();
                thread::sleep(Duration::from_millis(delay));
                while Instant::now() < until {
                    reader
                        .execute_batch("BEGIN; SELECT length(body) FROM mail")
                        .unwrap();
                    thread::sleep(Duration::from_millis(20));
                    reader.execute_batch("COMMIT").unwrap();
                }
            });
        }
        while Instant::now() < until {
            let start = Instant::now();
            db.execute_batch("UPDATE mail SET body=randomblob(16384)")
                .unwrap();
            longest = longest.max(start.elapsed());
            peak = peak.max(path.with_extension("db-wal").metadata().unwrap().len());
            thread::sleep(Duration::from_millis(2));
        }
    });
    assert!(
        longest < Duration::from_secs(1),
        "writer stalled for {longest:?}"
    );
    assert!(peak < 16 * LIMIT, "WAL reached {peak} bytes");
    let start = Instant::now();
    while path.with_extension("db-wal").metadata().unwrap().len() > LIMIT {
        assert!(start.elapsed() < Duration::from_secs(2));
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn large_wal_checkpoints_during_an_open_write_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stray.db");
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL;
         PRAGMA wal_autocheckpoint=0;
         CREATE TABLE mail(id);
         PRAGMA wal_checkpoint(TRUNCATE);
         INSERT INTO mail VALUES(1); BEGIN IMMEDIATE; INSERT INTO mail VALUES(2)",
        )
        .unwrap();
    // A recycled WAL can be large on disk even with few live frames.
    std::fs::OpenOptions::new()
        .write(true)
        .open(path.with_extension("db-wal"))
        .unwrap()
        .set_len((256 << 20) + 1)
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
    writer.execute_batch("COMMIT").unwrap();
    while path.with_extension("db-wal").metadata().unwrap().len() > 64 << 20 {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "idle WAL not reclaimed"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn active_recycled_wal_is_not_truncated_for_its_physical_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("active.db");
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=0;
        CREATE TABLE t(x); INSERT INTO t VALUES(1);",
        )
        .unwrap();
    const LIMIT: u64 = 512 << 10;
    let wal = path.with_extension("db-wal");
    let high_water = 8 * LIMIT;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&wal)
        .unwrap()
        .set_len(high_water)
        .unwrap();
    let _worker = Checkpoint::with_limit(&path, LIMIT).unwrap();
    // Writer reuses the already allocated file. Only a handful of frames
    // are active, even though its on-disk length looks like an emergency.
    for _ in 0..50 {
        writer.execute("UPDATE t SET x=x+1", []).unwrap();
        thread::sleep(Duration::from_millis(10));
        assert!(
            wal.metadata().unwrap().len() >= high_water,
            "active recycled WAL was truncated"
        );
    }
    let idle = std::time::Instant::now();
    while wal.metadata().unwrap().len() > LIMIT {
        assert!(
            idle.elapsed() < Duration::from_secs(3),
            "idle WAL not reclaimed"
        );
        thread::sleep(Duration::from_millis(20));
    }
}
