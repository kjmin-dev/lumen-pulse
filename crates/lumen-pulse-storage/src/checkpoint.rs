//! WAL checkpoints on a background thread.
//!
//! SQLite's automatic checkpoint runs inside the commit that crosses its threshold: that commit
//! copies the WAL into the database and waits for two `fsync`s while the caller holds the store
//! lock, so on a slow disk one ingest request in a few dozen stalls every other request (and the
//! live tail) for tens to hundreds of milliseconds. A `PASSIVE` checkpoint never blocks a writer,
//! so [`Checkpointer`] runs it on its own connection instead.
//!
//! Writing on one connection while another checkpoints needs SQLite 3.51.3 or newer: earlier
//! versions could corrupt the database in a race between the two (the "WAL-reset bug",
//! <https://sqlite.org/wal.html#walresetbug>). A test pins the bundled version.

use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use rusqlite::{Connection, OpenFlags};

/// Checkpoint once this many WAL frames (4 KiB pages) are not yet in the database file.
const TRIGGER_FRAMES: i64 = 1_000;
/// Backstop: at this WAL length (32 MiB) SQLite checkpoints inside the commit after all. A writer
/// that commits during every background checkpoint would otherwise never let the WAL restart.
pub(crate) const BACKSTOP_FRAMES: i64 = 8_192;
/// Passive passes in a row before waiting for the next commit. Each pass only copies what was
/// committed during the previous one, so they quickly catch up with the writer.
const CATCH_UP_PASSES: usize = 4;

#[derive(Default)]
struct Signal {
    committed: bool,
    stop: bool,
}

#[derive(Default)]
struct Shared {
    signal: Mutex<Signal>,
    wake: Condvar,
}

impl Shared {
    fn update(&self, change: impl FnOnce(&mut Signal)) {
        change(&mut self.signal.lock().unwrap_or_else(PoisonError::into_inner));
        self.wake.notify_one();
    }

    /// Blocks until a commit (`true`) or a stop request (`false`).
    fn wait(&self) -> bool {
        let mut signal = self
            .wake
            .wait_while(
                self.signal.lock().unwrap_or_else(PoisonError::into_inner),
                |s| !s.committed && !s.stop,
            )
            .unwrap_or_else(PoisonError::into_inner);
        signal.committed = false;
        !signal.stop
    }
}

/// Owns the checkpoint thread; dropping it stops and joins the thread.
pub(crate) struct Checkpointer {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl Checkpointer {
    /// Starts checkpointing the WAL database at `path`.
    pub(crate) fn spawn(path: &Path) -> std::io::Result<Self> {
        let conn = connect(path).map_err(std::io::Error::other)?;
        let shared = Arc::new(Shared::default());
        let thread = std::thread::Builder::new()
            .name("lumen-pulse-checkpoint".to_owned())
            .spawn({
                let shared = Arc::clone(&shared);
                move || {
                    while shared.wait() {
                        // A failed pass is retried after the next commit, and the backstop
                        // covers a connection that keeps failing.
                        let _ = catch_up(&conn);
                    }
                }
            })?;
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    /// Tells the thread that the WAL grew.
    pub(crate) fn committed(&self) {
        self.shared.update(|s| s.committed = true);
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        self.shared.update(|s| s.stop = true);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn connect(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    // A connection only opens the WAL when it first reads the database.
    conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?;
    Ok(conn)
}

/// WAL length and how much of it is already in the database, in frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalFrames {
    pub(crate) total: i64,
    pub(crate) checkpointed: i64,
}

impl WalFrames {
    pub(crate) const fn pending(self) -> i64 {
        self.total - self.checkpointed
    }
}

/// Runs `PRAGMA wal_checkpoint(<mode>)`; `NOOP` only reports.
pub(crate) fn wal_checkpoint(conn: &Connection, mode: &str) -> rusqlite::Result<WalFrames> {
    conn.query_row(&format!("PRAGMA wal_checkpoint({mode})"), [], |r| {
        Ok(WalFrames {
            total: r.get(1)?,
            checkpointed: r.get(2)?,
        })
    })
}

fn catch_up(conn: &Connection) -> rusqlite::Result<()> {
    if wal_checkpoint(conn, "NOOP")?.pending() < TRIGGER_FRAMES {
        return Ok(());
    }
    for _ in 0..CATCH_UP_PASSES {
        wal_checkpoint(conn, "PASSIVE")?;
        if wal_checkpoint(conn, "NOOP")?.pending() <= 0 {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    const FRAME_BYTES: u64 = 4_096 + 24;

    /// A WAL database on its own connection, set up as `PulseStore` does.
    fn wal_database(path: &Path) -> (Checkpointer, Connection) {
        let conn = Connection::open(path).expect("open");
        conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
             CREATE TABLE junk (bytes BLOB NOT NULL);",
        )
        .expect("schema");
        let checkpointer = Checkpointer::spawn(path).expect("spawn");
        conn.pragma_update(None, "wal_autocheckpoint", BACKSTOP_FRAMES)
            .expect("backstop");
        (checkpointer, conn)
    }

    fn write(checkpointer: &Checkpointer, conn: &Connection, bytes: i64) {
        conn.execute("INSERT INTO junk VALUES (randomblob(?1))", [bytes])
            .expect("insert");
        checkpointer.committed();
    }

    #[test]
    fn bundled_sqlite_has_the_wal_reset_fix() {
        assert!(
            rusqlite::version_number() >= 3_051_003,
            "SQLite {} can corrupt a database that is written and checkpointed at once",
            rusqlite::version()
        );
    }

    #[test]
    fn checkpoints_in_the_background_once_the_trigger_is_reached() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (checkpointer, conn) = wal_database(&dir.path().join("t.db"));

        write(&checkpointer, &conn, 64 * 1024);
        std::thread::sleep(Duration::from_millis(100));
        let small = wal_checkpoint(&conn, "NOOP").expect("noop");
        assert_eq!(small.checkpointed, 0, "below the trigger: {small:?}");

        // 8 MiB: past the trigger, far from the backstop, so no commit checkpoints by itself.
        for _ in 0..8 {
            write(&checkpointer, &conn, 1 << 20);
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let frames = wal_checkpoint(&conn, "NOOP").expect("noop");
            assert!(frames.total < BACKSTOP_FRAMES, "{frames:?}");
            if frames.checkpointed > 0 && frames.pending() < TRIGGER_FRAMES {
                break;
            }
            assert!(Instant::now() < deadline, "never checkpointed: {frames:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_writer_that_never_pauses_cannot_grow_the_wal_past_the_backstop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.db");
        let (checkpointer, conn) = wal_database(&path);
        // Four times the backstop's 32 MiB.
        for _ in 0..128 {
            write(&checkpointer, &conn, 1 << 20);
        }
        let wal = std::fs::metadata(dir.path().join("t.db-wal"))
            .expect("wal")
            .len();
        // The backstop needs the checkpoint lock, so it can lose a few commits to the thread.
        let bound = 2 * u64::try_from(BACKSTOP_FRAMES).expect("frames") * FRAME_BYTES;
        assert!(wal <= bound, "WAL is {wal} bytes, bound {bound}");
    }

    #[test]
    fn closing_leaves_one_intact_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.db");
        let (checkpointer, conn) = wal_database(&path);
        for _ in 0..16 {
            write(&checkpointer, &conn, 1 << 20);
        }
        drop(checkpointer);
        drop(conn);
        assert!(!dir.path().join("t.db-wal").exists());
        let conn = Connection::open(&path).expect("reopen");
        let check: String = conn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .expect("integrity");
        let rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM junk", [], |r| r.get(0))
            .expect("count");
        assert_eq!((check.as_str(), rows), ("ok", 16));
    }
}
