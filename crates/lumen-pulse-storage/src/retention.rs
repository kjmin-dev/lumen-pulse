//! The telemetry ring: deletes the oldest spans, logs, and RUM beacons by age, and by size once
//! the database reaches [`PulseStore::set_max_disk_bytes`].
//!
//! Deleting rows leaves free pages that later inserts reuse, so a database whose *live* pages stay
//! under the limit never grows its file past it. Work happens in small transactions
//! ([`PulseStore::prune_batch`]) so that callers can release the store lock in between.

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde::Serialize;

use super::{PruneReport, PulseStore, StorageError};
use crate::checkpoint::{BACKSTOP_FRAMES, wal_checkpoint};
use crate::segment::rotate_database_id;

/// Smallest accepted disk limit: below it one ingest transaction is a large share of the disk.
pub const MIN_DISK_BYTES: u64 = 100_000_000;
/// Rows per table and transaction when pruning without a caller-chosen batch size.
const PRUNE_ROWS: u32 = 1_000;
/// Pruning for space never deletes more than one row in this many per table at once, so that a
/// few huge rows do not take everything else with them.
const MAX_BATCH_SHARE: i64 = 50;
/// FTS5 index pages merged after each batch pruned for space, and per step of a full merge.
/// Deleted logs only leave the index when a merge meets their entries. FTS5's own schedule waits
/// for more segments than this; meanwhile the garbage took the place of up to half of the logs.
const MERGE_PAGES: i32 = 256;
const FULL_MERGE_PAGES: i32 = 2_000;

/// How `--max-disk-gb` is split between the database file and its WAL, in pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiskLimit {
    max_bytes: u64,
    /// Live pages the database may hold, which is also how far its file grows.
    file_pages: i64,
    /// Background pruning starts above this many live pages, 2% earlier, so that writes rarely
    /// have to make room themselves.
    target_pages: i64,
    pub(crate) wal_frames: i64,
    page_bytes: i64,
    /// Pages source maps take beyond their half, as of the last time space ran out.
    sourcemap_overrun: i64,
}

impl DiskLimit {
    fn new(max_bytes: u64, page_bytes: i64) -> Self {
        let pages = i64::try_from(max_bytes).unwrap_or(i64::MAX) / page_bytes;
        // Commits checkpoint once the WAL holds 1/40 of the limit, and the transaction that gets
        // it there comes on top: together they get 1/25 (at most 48 MiB) of the limit.
        let wal_frames = (pages / 40).clamp(1, BACKSTOP_FRAMES);
        let file_pages = pages - (pages / 25).min(BACKSTOP_FRAMES * 3 / 2);
        Self {
            max_bytes,
            file_pages,
            target_pages: file_pages - file_pages / 50,
            wal_frames,
            page_bytes,
            sourcemap_overrun: 0,
        }
    }

    /// Source maps may take at most half of the file, so telemetry always keeps the other half.
    pub(crate) fn sourcemap_bytes(self) -> i64 {
        self.file_pages / 2 * self.page_bytes
    }

    /// [`Self::file_pages`], or more if source maps already take more than their half: deleting
    /// telemetry cannot make up for them.
    const fn max_live(self) -> i64 {
        self.file_pages + self.sourcemap_overrun
    }

    const fn background_live(self) -> i64 {
        self.target_pages + self.sourcemap_overrun
    }
}

#[derive(Debug, Clone, Copy)]
struct Pages {
    total: i64,
    free: i64,
}

impl Pages {
    const fn live(self) -> i64 {
        self.total - self.free
    }
}

/// What the database occupies on disk, and the configured limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskUsage {
    /// Database file, WAL, and shared-memory index together.
    pub used_bytes: u64,
    /// The part of `used_bytes` that is free pages waiting to be reused.
    pub free_bytes: u64,
    pub max_bytes: Option<u64>,
}

/// Bytes `path`, its `-wal`, and its `-shm` occupy (missing files count as 0).
pub fn database_disk_bytes(path: &Path) -> u64 {
    ["", "-wal", "-shm"]
        .iter()
        .map(|suffix| {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            std::fs::metadata(PathBuf::from(name)).map_or(0, |m| m.len())
        })
        .sum()
}

impl PulseStore {
    /// Limits the database file plus WAL to `max_bytes`, from now on kept by every write of every
    /// process, and makes the database fit: this deletes the oldest telemetry, and rebuilds a
    /// file that is larger than the limit, which takes a while and temporarily up to twice the
    /// limit in disk space. Source maps count towards the limit but are never deleted. `None`
    /// lifts the limit.
    pub fn set_max_disk_bytes(
        &mut self,
        max_bytes: Option<u64>,
    ) -> Result<PruneReport, StorageError> {
        match max_bytes {
            Some(max_bytes) if max_bytes < MIN_DISK_BYTES => {
                Err(StorageError::DiskLimitTooSmall { max_bytes })
            }
            Some(max_bytes) => self.limit_disk(max_bytes),
            None => {
                self.conn
                    .execute("DELETE FROM meta WHERE key = 'max_disk_bytes'", [])?;
                self.disk_limit = None;
                Ok(PruneReport::default())
            }
        }
    }

    /// Applies the limit that a server set for this database.
    pub(crate) fn load_disk_limit(&mut self) -> Result<(), StorageError> {
        let max_bytes: Option<i64> = self
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'max_disk_bytes'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(max_bytes) = max_bytes {
            self.apply_disk_limit(max_bytes.unsigned_abs())?;
        }
        Ok(())
    }

    fn apply_disk_limit(&mut self, max_bytes: u64) -> Result<DiskLimit, StorageError> {
        let page_bytes: i64 = self.conn.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        let limit = DiskLimit::new(max_bytes, page_bytes);
        if let Some(checkpointer) = &self.checkpointer {
            checkpointer.set_backstop(limit.wal_frames);
        }
        // One large transaction can still stretch the WAL file; cut it back when it restarts.
        self.conn
            .pragma_update(None, "journal_size_limit", limit.wal_frames * page_bytes)?;
        self.disk_limit = Some(limit);
        Ok(limit)
    }

    fn limit_disk(&mut self, max_bytes: u64) -> Result<PruneReport, StorageError> {
        let limit = self.apply_disk_limit(max_bytes)?;
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES ('max_disk_bytes', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [i64::try_from(max_bytes).unwrap_or(i64::MAX)],
        )?;
        self.conn.execute(
            "INSERT INTO logs_fts (logs_fts, rank) VALUES ('usermerge', 2)",
            [],
        )?;

        let mut report = PruneReport::default();
        while self.is_over(DiskLimit::max_live)? {
            let round = self.prune_to_target()?;
            if round.total() == 0 {
                break;
            }
            report += round;
            // What the deleted logs left in the index would count as used in the next round.
            self.merge_log_index_fully()?;
        }
        // Deleting only frees pages inside the file. Below the limit they are reused; above it
        // (a new or lowered limit) the file has to be rebuilt.
        let pages = self.pages()?;
        if pages.total > limit.file_pages + limit.file_pages / 25 && pages.free > 0 {
            // SQLite may renumber `spans` rowids here, so backups start over under a new id.
            self.conn.execute_batch("VACUUM")?;
            rotate_database_id(&self.conn)?;
            // The file itself shrinks when a checkpoint has seen the smaller database.
            wal_checkpoint(&self.conn, "TRUNCATE")?;
        }
        Ok(report)
    }

    /// Deletes as large a share of the telemetry as the share of its space that is too much. The
    /// pages freed so far cannot tell when to stop, because deleted logs stay in the FTS5 index
    /// until it is merged.
    fn prune_to_target(&mut self) -> Result<PruneReport, StorageError> {
        let Some(limit) = self.disk_limit else {
            return Ok(PruneReport::default());
        };
        let maps = self.sourcemap_bytes()? / limit.page_bytes;
        let live = self.pages()?.live();
        let excess = (live - limit.background_live()).max(0);
        let share = excess as f64 / (live - maps).max(1) as f64;
        let (spans, logs, rum_events) = self.counts()?;
        let rows = (spans + logs + rum_events) as f64 * share.min(1.0);
        let mut report = PruneReport::default();
        while (report.total() as f64) < rows && self.is_over(DiskLimit::background_live)? {
            let batch = self.prune_batch(None, PRUNE_ROWS)?;
            if batch.total() == 0 {
                break;
            }
            report += batch;
        }
        Ok(report)
    }

    /// Merges the whole FTS5 index into one segment, in steps that keep the WAL small.
    fn merge_log_index_fully(&mut self) -> Result<(), StorageError> {
        // A negative count starts a merge of everything; positive ones continue it. SQLite
        // documents a change count below 2 as "nothing left to merge".
        let mut pages = -FULL_MERGE_PAGES;
        loop {
            let before = self.conn.total_changes();
            self.conn.execute(
                "INSERT INTO logs_fts (logs_fts, rank) VALUES ('merge', ?1)",
                [pages],
            )?;
            self.committed();
            if self.conn.total_changes() - before < 2 {
                return Ok(());
            }
            pages = FULL_MERGE_PAGES;
        }
    }

    fn sourcemap_bytes(&self) -> Result<i64, StorageError> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(SUM(length(map_deflate)), 0) FROM sourcemaps",
            [],
            |r| r.get(0),
        )?)
    }

    /// Whether more pages are live than `bound` allows. Looks at the source maps again only when
    /// that seems to be so, since it reads every one of their rows.
    fn is_over(&mut self, bound: impl Fn(DiskLimit) -> i64) -> Result<bool, StorageError> {
        let Some(limit) = self.disk_limit else {
            return Ok(false);
        };
        let live = self.pages()?.live();
        if live <= bound(limit) {
            return Ok(false);
        }
        let maps = self.sourcemap_bytes()?;
        let limit = DiskLimit {
            sourcemap_overrun: ((maps - limit.sourcemap_bytes()) / limit.page_bytes).max(0),
            ..limit
        };
        self.disk_limit = Some(limit);
        Ok(live > bound(limit))
    }

    /// Bytes by which source maps alone push the database over its limit.
    pub fn sourcemap_overrun_bytes(&self) -> u64 {
        self.disk_limit.map_or(0, |limit| {
            (limit.sourcemap_overrun * limit.page_bytes).unsigned_abs()
        })
    }

    fn pages(&self) -> Result<Pages, StorageError> {
        Ok(Pages {
            total: self.conn.query_row("PRAGMA page_count", [], |r| r.get(0))?,
            free: self
                .conn
                .query_row("PRAGMA freelist_count", [], |r| r.get(0))?,
        })
    }

    /// Whether [`Self::prune_batch`] should run to stay under the disk limit.
    pub fn over_disk_target(&mut self) -> Result<bool, StorageError> {
        self.is_over(DiskLimit::background_live)
    }

    pub fn disk_usage(&self) -> Result<DiskUsage, StorageError> {
        let page_bytes: u64 = self
            .conn
            .query_row("PRAGMA page_size", [], |r| r.get::<_, i64>(0))?
            .unsigned_abs();
        let pages = self.pages()?;
        let used_bytes = match self.conn.path().filter(|p| !p.is_empty()) {
            Some(path) => database_disk_bytes(Path::new(path)),
            None => pages.total.unsigned_abs() * page_bytes,
        };
        Ok(DiskUsage {
            used_bytes,
            free_bytes: pages.free.unsigned_abs() * page_bytes,
            max_bytes: self.disk_limit.map(|limit| limit.max_bytes),
        })
    }

    /// Called before a write that stores about `payload_bytes` in `rows` rows: deletes the oldest
    /// telemetry until the write fits into the limit. Background pruning usually got there first.
    /// The write goes ahead even if this fails; the background pass retries and reports errors.
    pub(crate) fn make_room(&mut self, rows: usize, payload_bytes: usize) {
        // Keys and entries in the indexes come on top of the payload.
        let bytes = i64::try_from(payload_bytes + 512 * rows).unwrap_or(i64::MAX);
        while let Ok(true) = self.is_over(|limit| limit.max_live() - bytes / limit.page_bytes) {
            match self.prune_batch(None, PRUNE_ROWS) {
                Ok(batch) if batch.total() > 0 => {}
                _ => return,
            }
        }
    }

    /// Deletes telemetry older than `cutoff_ms`, in transactions of [`PRUNE_ROWS`] rows per table.
    pub fn prune_older_than(&mut self, cutoff_ms: i64) -> Result<PruneReport, StorageError> {
        let mut report = PruneReport::default();
        loop {
            let batch = self.prune_batch(Some(cutoff_ms), PRUNE_ROWS)?;
            if batch.total() == 0 {
                return Ok(report);
            }
            report += batch;
        }
    }

    /// Deletes up to `rows` of the oldest rows of each table in one transaction: those older than
    /// `cutoff_ms`, or without a cutoff the oldest there are, but at most 2% of each table. Without
    /// a cutoff all three tables lose the same time range, so the spans and logs that remain still
    /// belong together.
    pub fn prune_batch(
        &mut self,
        cutoff_ms: Option<i64>,
        rows: u32,
    ) -> Result<PruneReport, StorageError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let for_space = cutoff_ms.is_none();
        let (cutoff_ms, [span_rows, log_rows, rum_rows]) = match cutoff_ms {
            Some(cutoff_ms) => (cutoff_ms, [i64::from(rows); 3]),
            None => oldest_range(&tx, rows)?,
        };
        let last_span = last_span_rowid(&tx)?;
        let spans = tx
            .prepare_cached(
                "DELETE FROM spans WHERE rowid IN (
                     SELECT rowid FROM spans WHERE started_at_ms < ?1
                     ORDER BY started_at_ms LIMIT ?2)",
            )?
            .execute(params![cutoff_ms, span_rows])?;
        if spans > 0 {
            keep_span_rowid(&tx, last_span)?;
        }
        // `logs_fts` is an external-content table: remove index entries with the FTS5
        // 'delete' command (which needs the original body) before deleting the rows.
        // `id DESC` is the order `idx_logs_time` yields, so both statements pick the same rows.
        tx.prepare_cached(
            "INSERT INTO logs_fts (logs_fts, rowid, body)
             SELECT 'delete', id, body FROM logs WHERE id IN (
                 SELECT id FROM logs WHERE timestamp_ms < ?1
                 ORDER BY timestamp_ms, id DESC LIMIT ?2)",
        )?
        .execute(params![cutoff_ms, log_rows])?;
        let logs = tx
            .prepare_cached(
                "DELETE FROM logs WHERE id IN (
                     SELECT id FROM logs WHERE timestamp_ms < ?1
                     ORDER BY timestamp_ms, id DESC LIMIT ?2)",
            )?
            .execute(params![cutoff_ms, log_rows])?;
        let rum_events = tx
            .prepare_cached(
                "DELETE FROM rum_events WHERE id IN (
                     SELECT id FROM rum_events WHERE timestamp_ms < ?1
                     ORDER BY timestamp_ms LIMIT ?2)",
            )?
            .execute(params![cutoff_ms, rum_rows])?;
        if for_space && logs > 0 {
            tx.prepare_cached("INSERT INTO logs_fts (logs_fts, rank) VALUES ('merge', ?1)")?
                .execute([MERGE_PAGES])?;
        }
        tx.commit()?;
        self.committed();
        Ok(PruneReport {
            spans,
            logs,
            rum_events,
        })
    }
}

/// The end of the oldest time range that holds at most about `rows` rows, and at most 1 in
/// [`MAX_BATCH_SHARE`], of every table; and those row counts for `spans`, `logs`, and `rum_events`.
fn oldest_range(tx: &Transaction<'_>, rows: u32) -> Result<(i64, [i64; 3]), StorageError> {
    let mut end = i64::MAX;
    let mut counts = [0; 3];
    for (count, (table, column)) in counts.iter_mut().zip([
        ("spans", "started_at_ms"),
        ("logs", "timestamp_ms"),
        ("rum_events", "timestamp_ms"),
    ]) {
        // The span of rowids stands in for the row count, which would take a full scan.
        let stored: i64 = tx
            .prepare_cached(&format!(
                "SELECT COALESCE((SELECT MAX(rowid) FROM {table})
                               - (SELECT MIN(rowid) FROM {table}) + 1, 0)"
            ))?
            .query_row([], |r| r.get(0))?;
        *count = i64::from(rows).min(stored / MAX_BATCH_SHARE).max(1);
        let nth: Option<i64> = tx
            .prepare_cached(&format!(
                "SELECT {column} FROM {table} ORDER BY {column} LIMIT 1 OFFSET ?1"
            ))?
            .query_row([*count - 1], |r| r.get(0))
            .optional()?;
        if let Some(nth) = nth {
            end = end.min(nth.saturating_add(1));
        }
    }
    Ok((end, counts))
}

/// The largest `spans` rowid ever used. `spans` has no `AUTOINCREMENT` key, so SQLite hands out
/// `MAX(rowid) + 1`, which after pruning can be the rowid of a span that a live tail or backup
/// cursor has already passed.
pub(crate) fn last_span_rowid(conn: &Connection) -> rusqlite::Result<i64> {
    let kept = conn
        .prepare_cached("SELECT value FROM meta WHERE key = 'last_span_rowid'")?
        .query_row([], |r| r.get(0))
        .optional()?
        .unwrap_or(0);
    Ok(max_span_rowid(conn)?.max(kept))
}

pub(crate) fn max_span_rowid(conn: &Connection) -> rusqlite::Result<i64> {
    conn.prepare_cached("SELECT COALESCE(MAX(rowid), 0) FROM spans")?
        .query_row([], |r| r.get(0))
}

/// Remembers `last` if the span that had it is gone.
fn keep_span_rowid(tx: &Transaction<'_>, last: i64) -> rusqlite::Result<()> {
    if max_span_rowid(tx)? < last {
        tx.prepare_cached(
            "INSERT INTO meta (key, value) VALUES ('last_span_rowid', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )?
        .execute([last])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{LogRecord, RumBeacon, SpanRecord};

    const LIMIT: u64 = 8_000_000;

    /// 100 spans, 100 logs, and 10 beacons of minute `minute`, about 200 KB on disk.
    fn ingest_minute(store: &mut PulseStore, minute: i64) {
        let at = |i: i64| minute * 60_000 + i;
        // Attributes that do not compress to nothing.
        let noise = |i: i64| -> Vec<u64> {
            let mut state = (minute * 1_000 + i + 1).unsigned_abs();
            (0..32)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state
                })
                .collect()
        };
        let spans: Vec<SpanRecord> = (0..100)
            .map(|i| SpanRecord {
                trace_id: format!("{minute:016x}{:016x}", i / 4),
                span_id: format!("{i:016x}"),
                parent_span_id: None,
                service: "checkout".to_owned(),
                name: "POST /charge".to_owned(),
                status: "ok".to_owned(),
                started_at_ms: at(i),
                duration_ms: 1.0,
                attributes: json!({ "noise": noise(i) }),
            })
            .collect();
        let logs: Vec<LogRecord> = (0..100)
            .map(|i| LogRecord {
                timestamp_ms: at(i),
                service: "checkout".to_owned(),
                severity: "INFO".to_owned(),
                trace_id: None,
                body: format!("minute{minute} charge accepted"),
                attributes: json!({ "noise": noise(i + 100) }),
            })
            .collect();
        let rum: Vec<RumBeacon> = (0..10)
            .map(|i| {
                serde_json::from_value(json!({
                    "timestampMs": at(i), "route": "/cart", "metric": "LCP", "value": 1.0,
                }))
                .expect("beacon")
            })
            .collect();
        store.ingest_spans(&spans).expect("spans");
        store.ingest_logs(&logs).expect("logs");
        store.ingest_rum(&rum).expect("rum");
    }

    fn time_range(store: &PulseStore, table: &str, column: &str) -> (i64, i64) {
        store
            .conn
            .query_row(
                &format!("SELECT MIN({column}), MAX({column}) FROM {table}"),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("range")
    }

    fn assert_fts_matches_logs(store: &PulseStore) {
        store
            .conn
            .execute(
                "INSERT INTO logs_fts (logs_fts, rank) VALUES ('integrity-check', 1)",
                [],
            )
            .expect("FTS index matches the logs");
    }

    #[test]
    fn splits_the_limit_between_file_and_wal() {
        let small = DiskLimit::new(100_000_000, 4_096);
        assert_eq!((small.file_pages, small.wal_frames), (23_438, 610));
        assert!(small.target_pages < small.file_pages);
        let large = DiskLimit::new(100_000_000_000, 4_096);
        assert_eq!(large.wal_frames, BACKSTOP_FRAMES);
        assert_eq!(large.file_pages, 24_414_062 - 12_288);
    }

    #[test]
    fn writes_keep_the_newest_telemetry_within_the_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("ring.db");
        let mut store = PulseStore::open(&path).expect("open");
        store.limit_disk(LIMIT).expect("limit");
        let minutes = 120;
        for minute in 0..minutes {
            ingest_minute(&mut store, minute);
            let pages = store.pages().expect("pages");
            let limit = store.disk_limit.expect("limited").file_pages;
            assert!(pages.total <= limit, "minute {minute}: {pages:?} > {limit}");
        }
        // Nothing but the oldest telemetry is gone, over the same time range in every table.
        let last_minute = (minutes - 1) * 60_000;
        for (table, column) in [
            ("spans", "started_at_ms"),
            ("logs", "timestamp_ms"),
            ("rum_events", "timestamp_ms"),
        ] {
            let (oldest, newest) = time_range(&store, table, column);
            assert!(newest >= last_minute, "{table}: newest is {newest}");
            assert!(oldest > 10 * 60_000, "{table}: nothing was pruned");
        }
        let (span, _) = time_range(&store, "spans", "started_at_ms");
        let (log, _) = time_range(&store, "logs", "timestamp_ms");
        assert!(
            (span - log).abs() <= 2 * 60_000,
            "spans from {span}, logs from {log}"
        );
        assert_fts_matches_logs(&store);
        assert_eq!(
            store.query_logs_dsl("minute119").expect("search").len(),
            100
        );
        assert_eq!(store.query_logs_dsl("minute0").expect("search").len(), 0);

        let usage = store.disk_usage().expect("usage");
        assert_eq!(usage.max_bytes, Some(LIMIT));
        assert_eq!(usage.used_bytes, database_disk_bytes(&path));
    }

    #[test]
    fn a_new_limit_shrinks_an_existing_database() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("big.db");
        let mut store = PulseStore::open(&path).expect("open");
        for minute in 0..100 {
            ingest_minute(&mut store, minute);
        }
        let before = database_disk_bytes(&path);
        assert!(before > LIMIT * 3 / 2, "{before}");
        let id = store.database_id().expect("id");

        let pruned = store.limit_disk(LIMIT).expect("limit");
        assert!(pruned.spans > 0 && pruned.logs > 0 && pruned.rum_events > 0);
        let after = database_disk_bytes(&path);
        assert!(after <= LIMIT, "{after}");
        assert_ne!(
            store.database_id().expect("id"),
            id,
            "backups must start over"
        );
        assert_fts_matches_logs(&store);
        assert_eq!(
            time_range(&store, "logs", "timestamp_ms").1,
            99 * 60_000 + 99
        );

        // Reopening with the same limit neither prunes nor rebuilds.
        let id = store.database_id().expect("id");
        drop(store);
        let mut store = PulseStore::open(&path).expect("reopen");
        assert_eq!(store.limit_disk(LIMIT).expect("limit").total(), 0);
        assert_eq!(store.database_id().expect("id"), id);
    }

    #[test]
    fn refuses_limits_too_small_to_work() {
        let mut store = PulseStore::open_in_memory().expect("open");
        assert!(matches!(
            store.set_max_disk_bytes(Some(MIN_DISK_BYTES - 1)),
            Err(StorageError::DiskLimitTooSmall { .. })
        ));
        assert!(!store.over_disk_target().expect("unlimited"));
    }

    #[test]
    fn source_maps_may_fill_half_of_the_limit() {
        let mut store = PulseStore::open_in_memory().expect("open");
        store.limit_disk(LIMIT).expect("limit");
        // Incompressible, so stored at full size.
        let mut state = 1_u64;
        let map: Vec<u8> = (0..1_500_000)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        let mut upload = |path: &str| store.upsert_sourcemap("r", path, path, None, 0, &map);
        upload("/a.js").expect("first");
        upload("/b.js").expect("second");
        assert!(matches!(
            upload("/c.js"),
            Err(StorageError::SourcemapsFull { .. })
        ));
        upload("/a.js").expect("replacing needs no extra room");
    }

    #[test]
    fn a_batch_ends_at_the_same_time_in_every_table() {
        let mut store = PulseStore::open_in_memory().expect("open");
        for minute in 0..100 {
            ingest_minute(&mut store, minute);
        }
        // The 150th oldest span and log are at minute 1, 2% of the beacons end at its 10th.
        let batch = store.prune_batch(None, 150).expect("prune");
        assert_eq!((batch.spans, batch.logs, batch.rum_events), (110, 110, 20));
        assert_eq!(time_range(&store, "spans", "started_at_ms").0, 60_010);
        assert_eq!(time_range(&store, "logs", "timestamp_ms").0, 60_010);
        // An age cutoff applies as is, still in batches.
        let batch = store.prune_batch(Some(120_000), 30).expect("prune");
        assert_eq!((batch.spans, batch.logs, batch.rum_events), (30, 30, 0));
    }

    fn many_logs(store: &mut PulseStore, count: i64, words: i64) {
        let logs: Vec<LogRecord> = (0..count)
            .map(|i| LogRecord {
                timestamp_ms: i,
                service: "checkout".to_owned(),
                severity: "INFO".to_owned(),
                trace_id: None,
                body: (0..words).fold(format!("line{i}"), |body, word| {
                    format!("{body} w{}", (i * 31 + word * word * 7) % 5_000)
                }),
                attributes: json!({}),
            })
            .collect();
        for chunk in logs.chunks(500) {
            store.ingest_logs(chunk).expect("logs");
        }
    }

    #[test]
    fn a_lower_limit_keeps_a_proportional_share_of_long_logs() {
        let mut store = PulseStore::open_in_memory().expect("open");
        many_logs(&mut store, 20_000, 40);
        store.merge_log_index_fully().expect("merge");
        let live = store.pages().expect("pages").live();
        store
            .limit_disk(live.unsigned_abs() * 4_096 / 3)
            .expect("limit");
        assert!(!store.over_disk_target().expect("fits"));
        // A third fits, less what the WAL gets.
        let (_, logs, _) = store.counts().expect("counts");
        assert!((5_500..=6_700).contains(&logs), "{logs} of 20000 logs kept");
        assert_fts_matches_logs(&store);
    }

    #[test]
    fn a_full_ring_does_not_lose_logs_to_index_garbage() {
        let mut store = PulseStore::open_in_memory().expect("open");
        store.limit_disk(LIMIT).expect("limit");
        many_logs(&mut store, 30_000, 40);
        let (_, kept, _) = store.counts().expect("counts");
        store.merge_log_index_fully().expect("merge");
        let used = store.pages().expect("pages").live();
        let limit = store.disk_limit.expect("limited").file_pages;
        assert!(kept < 30_000, "nothing was pruned");
        assert!(
            used * 10 > limit * 6,
            "{kept} logs fill {used} of {limit} pages"
        );
    }

    #[test]
    fn a_few_huge_rows_go_one_at_a_time() {
        let mut store = PulseStore::open_in_memory().expect("open");
        store.limit_disk(LIMIT).expect("limit");
        for i in 0..200 {
            let prompt: Vec<u64> = (0..5_000_u64)
                .map(|word| (word + i * 5_000 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15))
                .collect();
            store
                .ingest_spans(&[SpanRecord {
                    trace_id: format!("{i}"),
                    span_id: "s".to_owned(),
                    parent_span_id: None,
                    service: "llm".to_owned(),
                    name: "chat".to_owned(),
                    status: "ok".to_owned(),
                    started_at_ms: i64::try_from(i).expect("small"),
                    duration_ms: 1.0,
                    attributes: json!({ "prompt": prompt }),
                }])
                .expect("span");
        }
        let used = store.pages().expect("pages").live();
        let limit = store.disk_limit.expect("limited").file_pages;
        assert!(
            used <= limit && used * 10 > limit * 9,
            "{used} of {limit} pages"
        );
    }

    #[test]
    fn oversized_source_maps_do_not_cost_all_telemetry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("maps.db");
        let mut store = PulseStore::open(&path).expect("open");
        // More than the limit's half, uploaded while there was no limit.
        let map = |seed: u64| -> Vec<u8> {
            let mut state = seed;
            (0..3_000_000)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state as u8
                })
                .collect()
        };
        for (name, seed) in [("/a.js", 1), ("/b.js", 2), ("/c.js", 3)] {
            store
                .upsert_sourcemap("r", name, name, None, 0, &map(seed))
                .expect("upload");
        }
        store.limit_disk(LIMIT).expect("limit");
        for minute in 0..60 {
            ingest_minute(&mut store, minute);
        }
        while store.over_disk_target().expect("check") {
            assert!(store.prune_batch(None, 100).expect("prune").total() > 0);
        }
        // Telemetry keeps its half, and the overrun is known.
        let (spans, _, _) = store.counts().expect("counts");
        assert!(spans > 1_000, "{spans} spans kept");
        assert!(store.sourcemap_overrun_bytes() > 4_000_000);

        // Another process on the same file has the same limit, until a server lifts it.
        let mut other = PulseStore::open(&path).expect("other process");
        assert!(matches!(
            other.upsert_sourcemap("r", "/d.js", "d.js", None, 0, &map(4)),
            Err(StorageError::SourcemapsFull { .. })
        ));
        other.set_max_disk_bytes(None).expect("lift");
        let mut other = PulseStore::open(&path).expect("reopen");
        other
            .upsert_sourcemap("r", "/d.js", "d.js", None, 0, &map(4))
            .expect("unlimited");
    }

    #[test]
    fn span_rowids_are_never_reused_after_pruning() {
        let mut store = PulseStore::open_in_memory().expect("open");
        ingest_minute(&mut store, 5);
        // Late spans: the newest rowids, but the oldest timestamps.
        ingest_minute(&mut store, 1);
        assert_eq!(store.max_rowids().expect("max"), (200, 200));
        store.prune_older_than(2 * 60_000).expect("prune");
        assert_eq!(store.max_rowids().expect("max"), (200, 200));

        let spans = [0, 1].map(|i| SpanRecord {
            trace_id: "t".to_owned(),
            span_id: format!("{i}"),
            parent_span_id: None,
            service: "checkout".to_owned(),
            name: "GET /".to_owned(),
            status: "ok".to_owned(),
            started_at_ms: 6 * 60_000,
            duration_ms: 1.0,
            attributes: json!({}),
        });
        assert_eq!(
            store.ingest_spans_with_rowids(&spans).expect("ingest"),
            [201, 202]
        );
        store.prune_older_than(i64::MAX).expect("prune");
        assert_eq!(store.counts().expect("counts"), (0, 0, 0));
        assert_eq!(
            store.ingest_spans_with_rowids(&spans).expect("ingest"),
            [203, 204]
        );
    }
}
