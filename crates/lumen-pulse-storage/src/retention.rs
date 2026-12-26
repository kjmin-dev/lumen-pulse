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
        }
    }

    /// Source maps may take at most half of the file, so telemetry always keeps the other half.
    pub(crate) fn sourcemap_bytes(self) -> i64 {
        self.file_pages / 2 * self.page_bytes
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
    /// Limits the database file plus WAL to `max_bytes`, from now on kept by every write, and
    /// makes the database fit: this deletes the oldest telemetry, and rebuilds a file that is
    /// larger than the limit, which takes a while and temporarily up to twice the limit in disk
    /// space. Source maps count towards the limit but are never deleted.
    pub fn set_max_disk_bytes(&mut self, max_bytes: u64) -> Result<PruneReport, StorageError> {
        if max_bytes < MIN_DISK_BYTES {
            return Err(StorageError::DiskLimitTooSmall { max_bytes });
        }
        self.limit_disk(max_bytes)
    }

    fn limit_disk(&mut self, max_bytes: u64) -> Result<PruneReport, StorageError> {
        let page_bytes: i64 = self.conn.query_row("PRAGMA page_size", [], |r| r.get(0))?;
        let limit = DiskLimit::new(max_bytes, page_bytes);
        if let Some(checkpointer) = &self.checkpointer {
            checkpointer.set_backstop(limit.wal_frames);
        }
        // One large transaction can still stretch the WAL file; cut it back when it restarts.
        self.conn
            .pragma_update(None, "journal_size_limit", limit.wal_frames * page_bytes)?;
        self.disk_limit = Some(limit);

        let mut report = PruneReport::default();
        while self.over_disk_target()? {
            let batch = self.prune_batch(None, PRUNE_ROWS)?;
            if batch.total() == 0 {
                break;
            }
            report += batch;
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

    fn pages(&self) -> Result<Pages, StorageError> {
        Ok(Pages {
            total: self.conn.query_row("PRAGMA page_count", [], |r| r.get(0))?,
            free: self
                .conn
                .query_row("PRAGMA freelist_count", [], |r| r.get(0))?,
        })
    }

    /// Whether [`Self::prune_batch`] should run to stay under the disk limit.
    pub fn over_disk_target(&self) -> Result<bool, StorageError> {
        match self.disk_limit {
            Some(limit) => Ok(self.pages()?.live() > limit.target_pages),
            None => Ok(false),
        }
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
        let Some(limit) = self.disk_limit else {
            return;
        };
        // Every row is also in several indexes; this overestimates typical telemetry.
        let bytes = 2 * payload_bytes + 256 * rows;
        let incoming = i64::try_from(bytes).unwrap_or(i64::MAX) / limit.page_bytes;
        while self
            .pages()
            .is_ok_and(|pages| pages.live() + incoming > limit.file_pages)
        {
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
    /// `cutoff_ms`, or without a cutoff the oldest there are. Without a cutoff all three tables
    /// lose the same time range, so the spans and logs that remain still belong together.
    pub fn prune_batch(
        &mut self,
        cutoff_ms: Option<i64>,
        rows: u32,
    ) -> Result<PruneReport, StorageError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cutoff_ms = match cutoff_ms {
            Some(cutoff_ms) => cutoff_ms,
            None => oldest_range_end(&tx, rows)?,
        };
        let last_span = last_span_rowid(&tx)?;
        let spans = tx
            .prepare_cached(
                "DELETE FROM spans WHERE rowid IN (
                     SELECT rowid FROM spans WHERE started_at_ms < ?1
                     ORDER BY started_at_ms LIMIT ?2)",
            )?
            .execute(params![cutoff_ms, rows])?;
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
        .execute(params![cutoff_ms, rows])?;
        let logs = tx
            .prepare_cached(
                "DELETE FROM logs WHERE id IN (
                     SELECT id FROM logs WHERE timestamp_ms < ?1
                     ORDER BY timestamp_ms, id DESC LIMIT ?2)",
            )?
            .execute(params![cutoff_ms, rows])?;
        let rum_events = tx
            .prepare_cached(
                "DELETE FROM rum_events WHERE id IN (
                     SELECT id FROM rum_events WHERE timestamp_ms < ?1
                     ORDER BY timestamp_ms LIMIT ?2)",
            )?
            .execute(params![cutoff_ms, rows])?;
        tx.commit()?;
        self.committed();
        Ok(PruneReport {
            spans,
            logs,
            rum_events,
        })
    }
}

/// The end of the oldest time range that holds at most about `rows` rows of every table.
fn oldest_range_end(tx: &Transaction<'_>, rows: u32) -> Result<i64, StorageError> {
    let mut end = i64::MAX;
    for (table, column) in [
        ("spans", "started_at_ms"),
        ("logs", "timestamp_ms"),
        ("rum_events", "timestamp_ms"),
    ] {
        let nth: Option<i64> = tx
            .prepare_cached(&format!(
                "SELECT {column} FROM {table} ORDER BY {column} LIMIT 1 OFFSET ?1"
            ))?
            .query_row([rows.saturating_sub(1)], |r| r.get(0))
            .optional()?;
        if let Some(nth) = nth {
            end = end.min(nth.saturating_add(1));
        }
    }
    Ok(end)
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
            store.set_max_disk_bytes(MIN_DISK_BYTES - 1),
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
        for minute in 0..4 {
            ingest_minute(&mut store, minute);
        }
        // The 150th oldest span and log are at minute 1; fewer beacons do not narrow the range.
        let batch = store.prune_batch(None, 150).expect("prune");
        assert_eq!((batch.spans, batch.logs, batch.rum_events), (150, 150, 20));
        assert_eq!(time_range(&store, "spans", "started_at_ms").0, 60_050);
        assert_eq!(time_range(&store, "logs", "timestamp_ms").0, 60_050);
        // An age cutoff applies as is, still in batches.
        let batch = store.prune_batch(Some(120_000), 30).expect("prune");
        assert_eq!((batch.spans, batch.logs, batch.rum_events), (30, 30, 0));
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
