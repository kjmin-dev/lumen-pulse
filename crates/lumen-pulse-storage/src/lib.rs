use std::io::Read;
use std::path::Path;

use flate2::read::ZlibDecoder;
use flate2::{Compress, Compression, FlushCompress, Status};
use lumen_pulse_query::{ParsedQuery, QueryParseError, SqlParam};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, TransactionBehavior, params, params_from_iter};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::checkpoint::Checkpointer;
use crate::retention::{DiskLimit, last_span_rowid, max_span_rowid};

mod checkpoint;
mod heatmap;
mod retention;
mod segment;
pub use heatmap::{
    EXEMPLAR_CELLS_PER_COLUMN, HeatmapError, HeatmapExemplar, HeatmapWindow, HeatmapWindowError,
    LatencyHeatmap, MAX_HEATMAP_COLUMNS, MAX_HEATMAP_RANGE_MS, ROWS_PER_OCTAVE, latency_row,
    row_lower_us,
};
pub use retention::{DiskUsage, MIN_DISK_BYTES, database_disk_bytes};
pub use segment::{BackupCursor, ImportReport, Segment, SegmentReader, SourcemapVersion};

pub const ROLLUP_BUCKET_MS: i64 = 10_000;
/// `PRAGMA user_version` of the current schema. Version 0 is either a fresh database or the
/// pre-versioning layout (spans keyed by `span_id` alone, whole-millisecond durations), which
/// [`PulseStore::open`] migrates in place.
pub const SCHEMA_VERSION: i64 = 5;
/// Upper bound of the writer's page cache, filled on demand (SQLite's default is 2 MiB). A
/// 5,000-span batch dirties more pages than the default holds, so SQLite wrote pages to the WAL
/// mid-transaction, read them back, and wrote them again.
const PAGE_CACHE_KIB: i64 = 8 * 1024;
/// Service name reported by [`PulseStore::compute_combined_rollups`] buckets.
pub const ALL_SERVICES: &str = "*";

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("compression error: {0}")]
    Io(#[from] std::io::Error),
    #[error("query error: {0}")]
    Query(#[from] QueryParseError),
    #[error(
        "database schema version {found} is newer than this lumen-pulse supports ({SCHEMA_VERSION})"
    )]
    UnsupportedSchema { found: i64 },
    #[error("the database is in use by another connection")]
    InUse,
    #[error("not a backup segment this lumen-pulse can read (version {found})")]
    UnsupportedSegment { found: i64 },
    #[error("disk limit of {max_bytes} bytes is below the minimum of {MIN_DISK_BYTES}")]
    DiskLimitTooSmall { max_bytes: u64 },
    #[error("source maps may use at most {max_bytes} bytes, half of the disk limit")]
    SourcemapsFull { max_bytes: i64 },
}

/// Records a live tail missed, from [`PulseStore::spans_after`] / [`PulseStore::logs_after`].
#[derive(Debug, Clone, PartialEq)]
pub struct Replay<T> {
    /// `(rowid, record)`, oldest first.
    pub records: Vec<(i64, T)>,
    /// Matching records older than those returned (left out by the limit).
    pub skipped: u64,
}

/// Bounds `GET /api/spans` ANDs with the DSL: `started_at_ms` in `[from_ms, to_ms)` and
/// `duration_us` in `[min_duration_us, max_duration_us)`, each optional (a heatmap selection).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpanBounds {
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
    pub min_duration_us: Option<i64>,
    pub max_duration_us: Option<i64>,
    pub order: SpanOrder,
}

/// Order of `GET /api/spans` results.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SpanOrder {
    /// Newest first (the default).
    #[default]
    Newest,
    /// Slowest first, then newest.
    Slowest,
}

/// A stored span, identified by `(trace_id, span_id)`. Serialized as camelCase JSON (the
/// `/api/*` and `@lumen-pulse/web` contract); snake_case keys are still accepted on input for the
/// native `/v1/traces` array format.
///
/// `duration_ms` is fractional and stored with microsecond precision, so a 400 µs span reads
/// back as `0.4`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpanRecord {
    #[serde(alias = "trace_id")]
    pub trace_id: String,
    #[serde(alias = "span_id")]
    pub span_id: String,
    #[serde(default, alias = "parent_span_id")]
    pub parent_span_id: Option<String>,
    pub service: String,
    pub name: String,
    pub status: String,
    #[serde(alias = "started_at_ms")]
    pub started_at_ms: i64,
    #[serde(alias = "duration_ms")]
    pub duration_ms: f64,
    #[serde(default = "empty_object")]
    pub attributes: Value,
}

impl SpanRecord {
    /// The stored duration in whole microseconds (negative or non-finite durations count as 0).
    pub fn duration_us(&self) -> u64 {
        ms_to_us(self.duration_ms)
    }
}

/// Rounds fractional milliseconds to whole microseconds, clamping negatives and NaN to 0.
pub fn ms_to_us(ms: f64) -> u64 {
    if ms.is_finite() && ms > 0.0 {
        // Float-to-int `as` saturates, so absurdly large durations clamp to `u64::MAX`.
        (ms * 1_000.0).round() as u64
    } else {
        0
    }
}

/// Microseconds as fractional milliseconds.
pub fn us_to_ms(us: u64) -> f64 {
    us as f64 / 1_000.0
}

/// A stored log record whose `body` is indexed by the `logs_fts` FTS5 table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogRecord {
    #[serde(alias = "timestamp_ms")]
    pub timestamp_ms: i64,
    pub service: String,
    pub severity: String,
    #[serde(default, alias = "trace_id")]
    pub trace_id: Option<String>,
    pub body: String,
    #[serde(default = "empty_object")]
    pub attributes: Value,
}

/// A Web Vitals / JS error beacon in the exact shape `@lumen-pulse/web` `RumCollector` sends.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RumBeacon {
    #[serde(alias = "timestamp_ms")]
    pub timestamp_ms: i64,
    pub route: String,
    pub metric: String,
    pub value: f64,
    #[serde(default, alias = "error_message")]
    pub error_message: Option<String>,
    #[serde(default, alias = "error_stack")]
    pub error_stack: Option<String>,
    #[serde(default, alias = "trace_id")]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub release: Option<String>,
    #[serde(default)]
    pub service: Option<String>,
}

/// Metadata for a stored ECMA-426 Source Map v3 artifact (`sourcemaps` table, schema v4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceMapMeta {
    pub id: i64,
    pub release: String,
    pub url_path: String,
    pub debug_id: Option<String>,
    pub uploaded_at_ms: i64,
    pub raw_bytes: u64,
}

/// All spans of one trace plus the logs correlated to it by `trace_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceDetail {
    pub trace_id: String,
    pub spans: Vec<SpanRecord>,
    pub logs: Vec<LogRecord>,
}

/// Rows removed by one retention pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PruneReport {
    pub spans: usize,
    pub logs: usize,
    pub rum_events: usize,
}

impl PruneReport {
    pub const fn total(&self) -> usize {
        self.spans + self.logs + self.rum_events
    }
}

impl std::ops::AddAssign for PruneReport {
    fn add_assign(&mut self, other: Self) {
        self.spans += other.spans;
        self.logs += other.logs;
        self.rum_events += other.rum_events;
    }
}

/// Upper bound on spans returned for a single trace waterfall.
pub const MAX_TRACE_SPANS: u32 = 10_000;
/// Upper bound on correlated logs returned with a single trace.
pub const MAX_TRACE_LOGS: u32 = 1_000;

fn empty_object() -> Value {
    Value::Object(serde_json::Map::new())
}

/// One 10-second latency bucket. Percentiles are fractional milliseconds computed from
/// microsecond durations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LatencyRollupBucket {
    pub bucket_start_ms: i64,
    pub service: String,
    pub total_count: u64,
    pub error_count: u64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub max_ms: f64,
}

pub struct PulseStore {
    /// Runs WAL checkpoints off the commit path; `None` in memory, or when it could not start
    /// (SQLite then checkpoints inside commits). Declared before `conn` so that `conn` closes
    /// last, which checkpoints and removes the WAL.
    checkpointer: Option<Checkpointer>,
    conn: Connection,
    deflate: AttrCompressors,
    disk_limit: Option<DiskLimit>,
}

/// Spans are keyed by `(trace_id, span_id)`: span ids are only unique within a trace. The
/// primary key's `trace_id` prefix also serves `get_trace`.
const SPANS_DDL_V2: &str = "CREATE TABLE IF NOT EXISTS spans_v2 (
                 trace_id TEXT NOT NULL,
                 span_id TEXT NOT NULL,
                 parent_span_id TEXT,
                 service TEXT NOT NULL,
                 name TEXT NOT NULL,
                 status TEXT NOT NULL,
                 started_at_ms INTEGER NOT NULL,
                 duration_us INTEGER NOT NULL,
                 attrs_deflate BLOB NOT NULL,
                 PRIMARY KEY (trace_id, span_id)
             );";

/// A new database's id: creation time, so that ids sort by age, plus 64 random bits.
const NEW_DATABASE_ID: &str = "printf('%012x', CAST(unixepoch('subsec') * 1000 AS INTEGER))
                               || lower(hex(randomblob(8)))";

fn read_database_id(conn: &Connection) -> Result<String, StorageError> {
    Ok(conn.query_row(
        "SELECT value FROM meta WHERE key = 'database_id'",
        [],
        |r| r.get(0),
    )?)
}

const SPAN_COLUMNS: &str = "trace_id, span_id, parent_span_id, service, name, status,
                    started_at_ms, duration_us, attrs_deflate";
const LOG_COLUMNS: &str =
    "l.timestamp_ms, l.service, l.severity, l.trace_id, l.body, l.attrs_deflate";

impl PulseStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let conn = Connection::open(path)?;
        let mut store = Self {
            checkpointer: None,
            conn,
            deflate: AttrCompressors::default(),
            disk_limit: None,
        };
        store.init_schema()?;
        store.start_checkpointer();
        store.load_disk_limit()?;
        Ok(store)
    }

    /// Closes the database, leaving everything in its one file. Merely dropping the store does the
    /// same, but cannot report that it failed (a full disk, say) and the WAL is still needed.
    pub fn close(self) -> Result<(), StorageError> {
        let Self {
            checkpointer, conn, ..
        } = self;
        drop(checkpointer);
        let busy: bool = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        if busy {
            return Err(StorageError::InUse);
        }
        conn.close().map_err(|(_, err)| err)?;
        Ok(())
    }

    fn start_checkpointer(&mut self) {
        let Some(path) = self.conn.path().filter(|p| !p.is_empty()) else {
            return;
        };
        self.checkpointer = Checkpointer::spawn(Path::new(path), &self.conn).ok();
    }

    /// Every write calls this after its commit, so the WAL is checkpointed in the background.
    fn committed(&self) {
        if let Some(checkpointer) = &self.checkpointer {
            checkpointer.committed(&self.conn);
        }
    }

    pub fn open_in_memory() -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory()?;
        let mut store = Self {
            checkpointer: None,
            conn,
            deflate: AttrCompressors::default(),
            disk_limit: None,
        };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&mut self) -> Result<(), StorageError> {
        self.conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;",
        )?;
        self.conn
            .pragma_update(None, "cache_size", -PAGE_CACHE_KIB)?;
        // IMMEDIATE takes the write lock up front, so two processes opening the same v0
        // database cannot both decide to migrate it.
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version > SCHEMA_VERSION {
            return Err(StorageError::UnsupportedSchema { found: version });
        }
        let legacy_spans = version == 0
            && tx
                .prepare("SELECT 1 FROM pragma_table_info('spans') WHERE name = 'duration_ms'")?
                .exists([])?;
        if legacy_spans {
            // v0 keyed spans by `span_id` alone (so two traces reusing a span id overwrote each
            // other) and stored whole milliseconds. Rebuild under the composite key; legacy
            // durations keep their millisecond precision.
            tx.execute_batch(&format!(
                "{SPANS_DDL_V2}
                 INSERT INTO spans_v2 (trace_id, span_id, parent_span_id, service, name, status,
                                       started_at_ms, duration_us, attrs_deflate)
                 SELECT trace_id, span_id, parent_span_id, service, name, status,
                        started_at_ms, MAX(duration_ms, 0) * 1000, attrs_deflate
                 FROM spans;
                 DROP TABLE spans;
                 ALTER TABLE spans_v2 RENAME TO spans;"
            ))?;
        } else {
            tx.execute_batch(&SPANS_DDL_V2.replace("spans_v2", "spans"))?;
        }
        tx.execute_batch(
            // v3 replaced `idx_spans_time (started_at_ms DESC)` with indexes that also cover
            // `duration_us`, so latency heatmaps over a time range (all spans, or one service's)
            // read only the index. Newest-first listings scan the same index backwards.
            "DROP INDEX IF EXISTS idx_spans_trace;
             DROP INDEX IF EXISTS idx_spans_time;
             CREATE INDEX IF NOT EXISTS idx_spans_time_duration ON spans(started_at_ms, duration_us);
             CREATE INDEX IF NOT EXISTS idx_spans_service_time ON spans(service, started_at_ms, duration_us);
             CREATE INDEX IF NOT EXISTS idx_spans_service_status ON spans(service, status, duration_us);

             CREATE TABLE IF NOT EXISTS logs (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 timestamp_ms INTEGER NOT NULL,
                 service TEXT NOT NULL,
                 severity TEXT NOT NULL,
                 trace_id TEXT,
                 body TEXT NOT NULL,
                 attrs_deflate BLOB NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_logs_time ON logs(timestamp_ms DESC);
             CREATE INDEX IF NOT EXISTS idx_logs_trace ON logs(trace_id) WHERE trace_id IS NOT NULL;

             CREATE VIRTUAL TABLE IF NOT EXISTS logs_fts USING fts5(
                 body,
                 content='logs',
                 content_rowid='id'
             );

             CREATE TABLE IF NOT EXISTS rum_events (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 timestamp_ms INTEGER NOT NULL,
                 route TEXT NOT NULL,
                 metric TEXT NOT NULL,
                 value REAL NOT NULL,
                 error_message TEXT
             );
             CREATE INDEX IF NOT EXISTS idx_rum_time ON rum_events(timestamp_ms);

             CREATE TABLE IF NOT EXISTS sourcemaps (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 release TEXT NOT NULL,
                 url_path TEXT NOT NULL,
                 basename TEXT NOT NULL,
                 debug_id TEXT,
                 uploaded_at_ms INTEGER NOT NULL,
                 raw_bytes INTEGER NOT NULL,
                 map_deflate BLOB NOT NULL,
                 UNIQUE(release, url_path)
             );
             CREATE INDEX IF NOT EXISTS idx_sourcemaps_release_path ON sourcemaps(release, url_path);
             CREATE INDEX IF NOT EXISTS idx_sourcemaps_path ON sourcemaps(url_path, uploaded_at_ms DESC);
             CREATE INDEX IF NOT EXISTS idx_sourcemaps_basename ON sourcemaps(basename, release);
             CREATE INDEX IF NOT EXISTS idx_sourcemaps_debug_id ON sourcemaps(debug_id) WHERE debug_id IS NOT NULL;

             -- BLOB affinity stores every value as it is given.
             CREATE TABLE IF NOT EXISTS meta (
                 key TEXT PRIMARY KEY,
                 value BLOB NOT NULL
             ) WITHOUT ROWID;",
        )?;
        tx.execute(
            &format!(
                "INSERT OR IGNORE INTO meta (key, value) VALUES ('database_id', {NEW_DATABASE_ID})"
            ),
            [],
        )?;
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        tx.commit()?;
        Ok(())
    }

    /// The database's `PRAGMA user_version`.
    pub fn schema_version(&self) -> Result<i64, StorageError> {
        Ok(self
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?)
    }

    pub fn ingest_spans(&mut self, spans: &[SpanRecord]) -> Result<usize, StorageError> {
        self.ingest_spans_with_rowids(spans)
            .map(|rowids| rowids.len())
    }

    /// Stores spans in one transaction and returns each one's rowid, the live tail's resume
    /// cursor (see [`Self::spans_after`]).
    pub fn ingest_spans_with_rowids(
        &mut self,
        spans: &[SpanRecord],
    ) -> Result<Vec<i64>, StorageError> {
        let attributes = self.deflate.compress_all(spans, |span| &span.attributes)?;
        let payload = spans.iter().zip(&attributes).map(|(span, attributes)| {
            // The ids are in the primary key's index too.
            2 * (span.trace_id.len() + span.span_id.len()) + span.name.len() + attributes.len()
        });
        self.make_room(spans.len(), payload.sum());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Only after pruning took the newest rowids; an explicit rowid makes inserts much slower.
        let last_rowid = last_span_rowid(&tx)?;
        let mut first_rowid = (max_span_rowid(&tx)? < last_rowid).then_some(last_rowid + 1);
        let mut rowids = Vec::with_capacity(spans.len());
        {
            let mut stmt = tx.prepare_cached(&format!(
                "INSERT OR REPLACE INTO spans ({SPAN_COLUMNS})
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)"
            ))?;
            for (span, compressed) in spans.iter().zip(&attributes) {
                let duration_us = i64::try_from(span.duration_us()).unwrap_or(i64::MAX);
                let values = params![
                    span.trace_id,
                    span.span_id,
                    span.parent_span_id,
                    span.service,
                    span.name,
                    span.status,
                    span.started_at_ms,
                    duration_us,
                    compressed,
                ];
                rowids.push(match first_rowid.take() {
                    Some(rowid) => tx
                        .prepare(&format!(
                            "INSERT OR REPLACE INTO spans ({SPAN_COLUMNS}, rowid)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, {rowid})"
                        ))?
                        .insert(values)?,
                    None => stmt.insert(values)?,
                });
            }
        }
        tx.commit()?;
        self.committed();
        Ok(rowids)
    }

    pub fn ingest_logs(&mut self, logs: &[LogRecord]) -> Result<usize, StorageError> {
        self.ingest_logs_with_rowids(logs)
            .map(|rowids| rowids.len())
    }

    /// Stores logs in one transaction and returns each one's id (see [`Self::logs_after`]).
    pub fn ingest_logs_with_rowids(
        &mut self,
        logs: &[LogRecord],
    ) -> Result<Vec<i64>, StorageError> {
        let attributes = self.deflate.compress_all(logs, |log| &log.attributes)?;
        let payload = logs
            .iter()
            .zip(&attributes)
            // Twice for the FTS5 index.
            .map(|(log, attributes)| 2 * log.body.len() + attributes.len());
        self.make_room(logs.len(), payload.sum());
        let tx = self.conn.transaction()?;
        let mut rowids = Vec::with_capacity(logs.len());
        {
            let mut insert_log = tx.prepare_cached(
                "INSERT INTO logs (timestamp_ms, service, severity, trace_id, body, attrs_deflate)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            let mut insert_fts =
                tx.prepare_cached("INSERT INTO logs_fts (rowid, body) VALUES (?1, ?2)")?;
            for (log, compressed) in logs.iter().zip(&attributes) {
                let rowid = insert_log.insert(params![
                    log.timestamp_ms,
                    log.service,
                    log.severity.to_uppercase(),
                    log.trace_id,
                    log.body,
                    compressed,
                ])?;
                insert_fts.execute(params![rowid, log.body])?;
                rowids.push(rowid);
            }
        }
        tx.commit()?;
        self.committed();
        Ok(rowids)
    }

    /// The largest span rowid and log id ever used (0 if none), pruned rows included: where a
    /// live tail's cursor starts.
    pub fn max_rowids(&self) -> Result<(i64, i64), StorageError> {
        let log = self.conn.query_row(
            "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'logs'), 0)",
            [],
            |r| r.get(0),
        )?;
        Ok((last_span_rowid(&self.conn)?, log))
    }

    /// Identifies this database in backups. It changes when its rowids may have, and a copy of
    /// the file keeps it.
    pub fn database_id(&self) -> Result<String, StorageError> {
        read_database_id(&self.conn)
    }

    /// Spans `query` selects with rowids in `(after, upto]`, oldest first: the newest `limit`
    /// of them, plus how many older ones were left out. Its `| limit` does not apply.
    pub fn spans_after(
        &self,
        query: &ParsedQuery,
        after: i64,
        upto: i64,
        limit: u32,
    ) -> Result<Replay<SpanRecord>, StorageError> {
        let compiled = query.compile_span_sql();
        self.replay(
            &compiled,
            (
                "FROM spans WHERE",
                "rowid",
                &format!("rowid, {SPAN_COLUMNS}"),
            ),
            (after, upto, limit),
            |r| {
                let rowid: i64 = r.get(0)?;
                let row = SpanRow {
                    trace_id: r.get(1)?,
                    span_id: r.get(2)?,
                    parent_span_id: r.get(3)?,
                    service: r.get(4)?,
                    name: r.get(5)?,
                    status: r.get(6)?,
                    started_at_ms: r.get(7)?,
                    duration_us: r.get(8)?,
                    attrs: r.get(9)?,
                };
                Ok((rowid, row))
            },
            SpanRow::into_record,
        )
    }

    /// Logs `query` selects (FTS5 for text terms) with ids in `(after, upto]`, oldest first: the
    /// newest `limit` of them, plus how many older ones were left out.
    pub fn logs_after(
        &self,
        query: &ParsedQuery,
        after: i64,
        upto: i64,
        limit: u32,
    ) -> Result<Replay<LogRecord>, StorageError> {
        let compiled = query.compile_log_sql();
        self.replay(
            &compiled,
            ("FROM logs l WHERE", "l.id", &format!("l.id, {LOG_COLUMNS}")),
            (after, upto, limit),
            |r| {
                let rowid: i64 = r.get(0)?;
                let row = LogRow {
                    timestamp_ms: r.get(1)?,
                    service: r.get(2)?,
                    severity: r.get(3)?,
                    trace_id: r.get(4)?,
                    body: r.get(5)?,
                    attrs: r.get(6)?,
                };
                Ok((rowid, row))
            },
            LogRow::into_record,
        )
    }

    fn replay<R, T>(
        &self,
        compiled: &lumen_pulse_query::CompiledSql,
        (from, id, columns): (&str, &str, &str),
        (after, upto, limit): (i64, i64, u32),
        read: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<(i64, R)>,
        into: impl Fn(R) -> Result<T, StorageError>,
    ) -> Result<Replay<T>, StorageError> {
        let mut bound = to_rusqlite_values(&compiled.params);
        let first = bound.len() + 1;
        bound.push(SqlValue::Integer(after));
        bound.push(SqlValue::Integer(upto));
        let filter = format!(
            "{from} ({}) AND {id} > ?{first} AND {id} <= ?{}",
            compiled.where_clause,
            first + 1
        );
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {columns} {filter} ORDER BY {id} DESC LIMIT {limit}"
        ))?;
        let mut records = stmt
            .query_map(params_from_iter(bound.iter()), &read)?
            .map(|row| {
                let (rowid, raw) = row?;
                Ok((rowid, into(raw)?))
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        records.reverse();
        let skipped = if records.len() < limit as usize {
            0
        } else {
            let total: i64 = self.conn.query_row(
                &format!("SELECT COUNT(*) {filter}"),
                params_from_iter(bound.iter()),
                |r| r.get(0),
            )?;
            u64::try_from(total).unwrap_or(0) - records.len() as u64
        };
        Ok(Replay { records, skipped })
    }

    pub fn ingest_rum(&mut self, events: &[RumBeacon]) -> Result<usize, StorageError> {
        let payload = events
            .iter()
            .map(|ev| ev.route.len() + ev.error_message.as_ref().map_or(0, String::len));
        self.make_room(events.len(), payload.sum());
        let tx = self.conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO rum_events (timestamp_ms, route, metric, value, error_message)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for ev in events {
                stmt.execute(params![
                    ev.timestamp_ms,
                    ev.route,
                    ev.metric,
                    ev.value,
                    ev.error_message
                ])?;
            }
        }
        tx.commit()?;
        self.committed();
        Ok(events.len())
    }

    /// Parses a pipe-filter DSL string and returns matching spans, newest first.
    pub fn query_spans(&self, dsl: &str) -> Result<Vec<SpanRecord>, StorageError> {
        self.query_spans_within(dsl, &SpanBounds::default())
    }

    /// [`Self::query_spans`] narrowed to `bounds` (a latency-heatmap selection) and ordered as
    /// `bounds.order` says.
    pub fn query_spans_within(
        &self,
        dsl: &str,
        bounds: &SpanBounds,
    ) -> Result<Vec<SpanRecord>, StorageError> {
        let parsed = lumen_pulse_query::parse_query(dsl)?;
        let compiled = parsed.compile_span_sql();
        let mut bound = to_rusqlite_values(&compiled.params);
        let mut clauses = vec![format!("({})", compiled.where_clause)];
        for (column, op, value) in [
            ("started_at_ms", ">=", bounds.from_ms),
            ("started_at_ms", "<", bounds.to_ms),
            ("duration_us", ">=", bounds.min_duration_us),
            ("duration_us", "<", bounds.max_duration_us),
        ] {
            if let Some(value) = value {
                bound.push(SqlValue::Integer(value));
                clauses.push(format!("{column} {op} ?{}", bound.len()));
            }
        }
        let order = match bounds.order {
            SpanOrder::Newest => "started_at_ms DESC",
            SpanOrder::Slowest => "duration_us DESC, started_at_ms DESC",
        };
        let sql = format!(
            "SELECT {SPAN_COLUMNS}
             FROM spans
             WHERE {}
             ORDER BY {order}
             LIMIT {}",
            clauses.join(" AND "),
            compiled.limit
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(bound), read_span_row)?;
        rows.map(|row| row?.into_record()).collect()
    }

    /// Parses a pipe-filter DSL string and returns matching logs (FTS5 for text terms), newest first.
    pub fn query_logs_dsl(&self, dsl: &str) -> Result<Vec<LogRecord>, StorageError> {
        let parsed = lumen_pulse_query::parse_query(dsl)?;
        self.query_logs(&parsed)
    }

    pub fn query_logs(&self, query: &ParsedQuery) -> Result<Vec<LogRecord>, StorageError> {
        let compiled = query.compile_log_sql();
        let sql = format!(
            "SELECT {LOG_COLUMNS}
             FROM logs l
             WHERE {}
             ORDER BY l.timestamp_ms DESC
             LIMIT {}",
            compiled.where_clause, compiled.limit
        );
        let bound = to_rusqlite_values(&compiled.params);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(bound), read_log_row)?;
        rows.map(|row| row?.into_record()).collect()
    }

    /// Loads every span of `trace_id` (ordered by start time) and its correlated logs.
    pub fn get_trace(&self, trace_id: &str) -> Result<TraceDetail, StorageError> {
        let mut span_stmt = self.conn.prepare_cached(&format!(
            "SELECT {SPAN_COLUMNS}
             FROM spans
             WHERE trace_id = ?1
             ORDER BY started_at_ms ASC, span_id ASC
             LIMIT {MAX_TRACE_SPANS}"
        ))?;
        let spans = span_stmt
            .query_map(params![trace_id], read_span_row)?
            .map(|row| row?.into_record())
            .collect::<Result<Vec<_>, _>>()?;

        let mut log_stmt = self.conn.prepare_cached(&format!(
            "SELECT {LOG_COLUMNS}
             FROM logs l
             WHERE l.trace_id = ?1
             ORDER BY l.timestamp_ms ASC, l.id ASC
             LIMIT {MAX_TRACE_LOGS}"
        ))?;
        let logs = log_stmt
            .query_map(params![trace_id], read_log_row)?
            .map(|row| row?.into_record())
            .collect::<Result<Vec<_>, _>>()?;

        Ok(TraceDetail {
            trace_id: trace_id.to_owned(),
            spans,
            logs,
        })
    }

    /// Computes exact 10-second p50/p95/max latency buckets per service for `@lumen-ticks/core` charts.
    ///
    /// Percentiles use the nearest-rank method over every span in the bucket, so `p95` of
    /// `1..=100` is exactly `95` and `p95` of two spans is the slower one. `since_ms` limits the
    /// scan to spans that started at or after that epoch millisecond.
    pub fn compute_latency_rollups(
        &self,
        service_filter: Option<&str>,
        since_ms: Option<i64>,
    ) -> Result<Vec<LatencyRollupBucket>, StorageError> {
        self.rollups(service_filter, since_ms, false)
    }

    /// Like [`Self::compute_latency_rollups`] with no service filter, but merges every service
    /// into one exact series per bucket (reported as service [`ALL_SERVICES`]), so each bucket
    /// start appears once and the series can be charted directly.
    pub fn compute_combined_rollups(
        &self,
        since_ms: Option<i64>,
    ) -> Result<Vec<LatencyRollupBucket>, StorageError> {
        self.rollups(None, since_ms, true)
    }

    fn rollups(
        &self,
        service_filter: Option<&str>,
        since_ms: Option<i64>,
        combined: bool,
    ) -> Result<Vec<LatencyRollupBucket>, StorageError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT (started_at_ms / ?1) * ?1 AS bucket,
                    CASE WHEN ?4 THEN ?5 ELSE service END AS svc,
                    status, duration_us
             FROM spans
             WHERE (?2 IS NULL OR service = ?2)
               AND (?3 IS NULL OR started_at_ms >= ?3)
             ORDER BY bucket ASC, svc ASC, duration_us ASC",
        )?;
        let rows = stmt.query_map(
            params![
                ROLLUP_BUCKET_MS,
                service_filter,
                since_ms,
                combined,
                ALL_SERVICES
            ],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            },
        )?;

        let mut buckets: Vec<LatencyRollupBucket> = Vec::new();
        let mut current_key: Option<(i64, String)> = None;
        let mut durations: Vec<u64> = Vec::new();
        let mut errors = 0_u64;

        for row in rows {
            let (bucket, service, status, duration_us) = row?;
            let key = (bucket, service);
            if current_key.as_ref() != Some(&key) {
                if let Some((prev_bucket, prev_service)) = current_key.take() {
                    buckets.push(summarize_bucket(
                        prev_bucket,
                        prev_service,
                        &durations,
                        errors,
                    ));
                }
                durations.clear();
                errors = 0;
                current_key = Some(key);
            }
            if status == "error" {
                errors += 1;
            }
            durations.push(u64::try_from(duration_us).unwrap_or(0));
        }
        if let Some((prev_bucket, prev_service)) = current_key {
            buckets.push(summarize_bucket(
                prev_bucket,
                prev_service,
                &durations,
                errors,
            ));
        }
        Ok(buckets)
    }

    /// Row counts for spans, logs, and RUM beacons, in that order.
    pub fn counts(&self) -> Result<(i64, i64, i64), StorageError> {
        Ok(self.conn.query_row(
            "SELECT (SELECT COUNT(*) FROM spans),
                    (SELECT COUNT(*) FROM logs),
                    (SELECT COUNT(*) FROM rum_events)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?)
    }

    /// Number of uploaded source maps.
    pub fn sourcemap_count(&self) -> Result<i64, StorageError> {
        Ok(self
            .conn
            .query_row("SELECT COUNT(*) FROM sourcemaps", [], |r| r.get(0))?)
    }

    /// Inserts or replaces a zlib-compressed Source Map v3 artifact keyed by `(release, url_path)`.
    pub fn upsert_sourcemap(
        &mut self,
        release: &str,
        url_path: &str,
        basename: &str,
        debug_id: Option<&str>,
        uploaded_at_ms: i64,
        raw_json: &[u8],
    ) -> Result<SourceMapMeta, StorageError> {
        let compressed = self.deflate.first().compress_bytes(raw_json)?;
        if let Some(max_bytes) = self.disk_limit.map(DiskLimit::sourcemap_bytes) {
            let others: i64 = self.conn.query_row(
                "SELECT COALESCE(SUM(length(map_deflate)), 0) FROM sourcemaps
                 WHERE NOT (release = ?1 AND url_path = ?2)",
                [release, url_path],
                |r| r.get(0),
            )?;
            if others + i64::try_from(compressed.len()).unwrap_or(i64::MAX) > max_bytes {
                return Err(StorageError::SourcemapsFull { max_bytes });
            }
        }
        self.make_room(1, compressed.len());
        let raw_bytes = i64::try_from(raw_json.len()).unwrap_or(i64::MAX);
        let clean_debug_id = debug_id.map(str::trim).filter(|s| !s.is_empty());
        let id: i64 = self.conn.query_row(
            "INSERT INTO sourcemaps (release, url_path, basename, debug_id, uploaded_at_ms, raw_bytes, map_deflate)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(release, url_path) DO UPDATE SET
                 basename = excluded.basename,
                 debug_id = excluded.debug_id,
                 uploaded_at_ms = excluded.uploaded_at_ms,
                 raw_bytes = excluded.raw_bytes,
                 map_deflate = excluded.map_deflate
             RETURNING id",
            params![
                release,
                url_path,
                basename,
                clean_debug_id,
                uploaded_at_ms,
                raw_bytes,
                compressed
            ],
            |r| r.get(0),
        )?;
        self.committed();
        Ok(SourceMapMeta {
            id,
            release: release.to_owned(),
            url_path: url_path.to_owned(),
            debug_id: clean_debug_id.map(str::to_owned),
            uploaded_at_ms,
            raw_bytes: raw_json.len() as u64,
        })
    }

    /// Lists uploaded source map metadata, newest first (optionally filtered by `release`).
    pub fn list_sourcemaps(
        &self,
        release: Option<&str>,
    ) -> Result<Vec<SourceMapMeta>, StorageError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT id, release, url_path, debug_id, uploaded_at_ms, raw_bytes
             FROM sourcemaps
             WHERE (?1 IS NULL OR release = ?1)
             ORDER BY uploaded_at_ms DESC, id DESC",
        )?;
        let rows = stmt.query_map(params![release], read_sourcemap_meta)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Deletes one uploaded source map by id; returns `true` if a row was removed.
    pub fn delete_sourcemap(&mut self, id: i64) -> Result<bool, StorageError> {
        let changed = self
            .conn
            .execute("DELETE FROM sourcemaps WHERE id = ?1", params![id])?;
        Ok(changed > 0)
    }

    /// Resolves the best matching source map for a runtime frame, returning its metadata and
    /// decompressed JSON bytes:
    /// 1. Exact `debug_id` match (unambiguous across releases and CDNs).
    /// 2. Exact `(release, url_path)` match when `release` is present.
    /// 3. Exact `url_path` match (preferring release-less `""`, then newest upload).
    /// 4. Unambiguous `basename` fallback (matches only when a single artifact shares that basename
    ///    in the release, or globally when `release` is omitted).
    pub fn find_sourcemap(
        &self,
        release: Option<&str>,
        url_path: &str,
        basename: &str,
        debug_id: Option<&str>,
    ) -> Result<Option<(SourceMapMeta, Vec<u8>)>, StorageError> {
        let release = release.map(str::trim).filter(|s| !s.is_empty());
        if let Some(did) = debug_id.map(str::trim).filter(|s| !s.is_empty())
            && let Some(found) = self.query_one_sourcemap(
                "SELECT id, release, url_path, debug_id, uploaded_at_ms, raw_bytes, map_deflate
                 FROM sourcemaps
                 WHERE debug_id = ?1
                 ORDER BY uploaded_at_ms DESC, id DESC
                 LIMIT 1",
                params![did],
            )?
        {
            return Ok(Some(found));
        }
        if let Some(rel) = release
            && let Some(found) = self.query_one_sourcemap(
                "SELECT id, release, url_path, debug_id, uploaded_at_ms, raw_bytes, map_deflate
                 FROM sourcemaps
                 WHERE release = ?1 AND url_path = ?2
                 LIMIT 1",
                params![rel, url_path],
            )?
        {
            return Ok(Some(found));
        }
        if let Some(found) = self.query_one_sourcemap(
            "SELECT id, release, url_path, debug_id, uploaded_at_ms, raw_bytes, map_deflate
             FROM sourcemaps
             WHERE url_path = ?1
             ORDER BY (release = '') DESC, uploaded_at_ms DESC, id DESC
             LIMIT 1",
            params![url_path],
        )? {
            return Ok(Some(found));
        }
        if !basename.is_empty() {
            let mut candidates = if let Some(rel) = release {
                self.query_sourcemaps_limit2(
                    "SELECT id, release, url_path, debug_id, uploaded_at_ms, raw_bytes, map_deflate
                     FROM sourcemaps
                     WHERE release = ?1 AND basename = ?2
                     ORDER BY uploaded_at_ms DESC, id DESC
                     LIMIT 2",
                    params![rel, basename],
                )?
            } else {
                self.query_sourcemaps_limit2(
                    "SELECT id, release, url_path, debug_id, uploaded_at_ms, raw_bytes, map_deflate
                     FROM sourcemaps
                     WHERE basename = ?1
                     ORDER BY uploaded_at_ms DESC, id DESC
                     LIMIT 2",
                    params![basename],
                )?
            };
            if candidates.len() == 1 {
                return Ok(candidates.pop());
            }
        }
        Ok(None)
    }

    fn query_one_sourcemap(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
    ) -> Result<Option<(SourceMapMeta, Vec<u8>)>, StorageError> {
        let mut rows = self.query_sourcemaps_limit2(sql, params)?;
        Ok(rows.drain(..).next())
    }

    fn query_sourcemaps_limit2(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
    ) -> Result<Vec<(SourceMapMeta, Vec<u8>)>, StorageError> {
        let mut stmt = self.conn.prepare_cached(sql)?;
        let rows = stmt
            .query_map(params, |r| {
                let meta = read_sourcemap_meta(r)?;
                let blob: Vec<u8> = r.get(6)?;
                Ok((meta, blob))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(meta, blob)| Ok((meta, decompress_bytes(&blob)?)))
            .collect()
    }
}

struct SpanRow {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    service: String,
    name: String,
    status: String,
    started_at_ms: i64,
    duration_us: i64,
    attrs: Vec<u8>,
}

impl SpanRow {
    fn into_record(self) -> Result<SpanRecord, StorageError> {
        Ok(SpanRecord {
            trace_id: self.trace_id,
            span_id: self.span_id,
            parent_span_id: self.parent_span_id,
            service: self.service,
            name: self.name,
            status: self.status,
            started_at_ms: self.started_at_ms,
            duration_ms: us_to_ms(u64::try_from(self.duration_us).unwrap_or(0)),
            attributes: decompress_json(&self.attrs)?,
        })
    }
}

fn read_span_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<SpanRow> {
    Ok(SpanRow {
        trace_id: r.get(0)?,
        span_id: r.get(1)?,
        parent_span_id: r.get(2)?,
        service: r.get(3)?,
        name: r.get(4)?,
        status: r.get(5)?,
        started_at_ms: r.get(6)?,
        duration_us: r.get(7)?,
        attrs: r.get(8)?,
    })
}

struct LogRow {
    timestamp_ms: i64,
    service: String,
    severity: String,
    trace_id: Option<String>,
    body: String,
    attrs: Vec<u8>,
}

impl LogRow {
    fn into_record(self) -> Result<LogRecord, StorageError> {
        Ok(LogRecord {
            timestamp_ms: self.timestamp_ms,
            service: self.service,
            severity: self.severity,
            trace_id: self.trace_id,
            body: self.body,
            attributes: decompress_json(&self.attrs)?,
        })
    }
}

fn read_log_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<LogRow> {
    Ok(LogRow {
        timestamp_ms: r.get(0)?,
        service: r.get(1)?,
        severity: r.get(2)?,
        trace_id: r.get(3)?,
        body: r.get(4)?,
        attrs: r.get(5)?,
    })
}

/// Nearest-rank percentile: the smallest value with at least `pct`% of samples at or below it.
fn nearest_rank(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (pct * sorted.len()).div_ceil(100).max(1);
    sorted[rank.min(sorted.len()) - 1]
}

fn summarize_bucket(
    bucket_start_ms: i64,
    service: String,
    sorted_durations_us: &[u64],
    error_count: u64,
) -> LatencyRollupBucket {
    LatencyRollupBucket {
        bucket_start_ms,
        service,
        total_count: sorted_durations_us.len() as u64,
        error_count,
        p50_ms: us_to_ms(nearest_rank(sorted_durations_us, 50)),
        p95_ms: us_to_ms(nearest_rank(sorted_durations_us, 95)),
        max_ms: us_to_ms(sorted_durations_us.last().copied().unwrap_or(0)),
    }
}

fn to_rusqlite_values(params: &[SqlParam]) -> Vec<SqlValue> {
    params
        .iter()
        .map(|p| match p {
            SqlParam::Text(s) => SqlValue::Text(s.clone()),
            SqlParam::Int(i) => SqlValue::Integer(*i),
        })
        .collect()
}

/// Tokenizes text exactly as the `logs_fts` table does (FTS5's default `unicode61` tokenizer:
/// case folding, diacritic removal, Unicode categories) by letting SQLite do it: the text is
/// inserted into a scratch FTS5 table inside a transaction that is rolled back, and its token
/// instances are read back through `fts5vocab`. The live tail uses this so its in-memory phrase
/// matching selects exactly what FTS5 `MATCH` selects.
pub struct FtsTokenizer {
    conn: Connection,
}

impl FtsTokenizer {
    pub fn new() -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory()?;
        // Same tokenizer configuration as `logs_fts` (the FTS5 default).
        conn.execute_batch(
            "CREATE VIRTUAL TABLE scratch USING fts5(body);
             CREATE VIRTUAL TABLE scratch_tokens USING fts5vocab(scratch, 'instance');",
        )?;
        Ok(Self { conn })
    }

    /// The token sequence FTS5 indexes for `text` (and searches for, as a phrase).
    pub fn tokenize(&mut self, text: &str) -> Result<Vec<String>, StorageError> {
        let tx = self.conn.transaction()?;
        tx.execute("INSERT INTO scratch (rowid, body) VALUES (1, ?1)", [text])?;
        let tokens = tx
            .prepare_cached("SELECT term FROM scratch_tokens ORDER BY offset")?
            .query_map([], |r| r.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        // Dropping the transaction rolls the insert back, so the table stays empty.
        drop(tx);
        Ok(tokens)
    }
}

/// zlib (RFC 1950) attribute codec with a reusable deflate state and scratch buffer.
/// Batches with at least this many records per thread are compressed in parallel: below it,
/// starting a thread costs more than it saves.
const RECORDS_PER_COMPRESSOR: usize = 512;
const MAX_COMPRESSORS: usize = 4;

/// Reused zlib states, one per compression thread: allocating a fresh deflate window per
/// attribute blob dominated ingestion cost. Small batches only ever create the first.
#[derive(Default)]
struct AttrCompressors(Vec<AttrCompressor>);

impl AttrCompressors {
    fn first(&mut self) -> &mut AttrCompressor {
        if self.0.is_empty() {
            self.0.push(AttrCompressor::new());
        }
        &mut self.0[0]
    }

    /// Compresses every record's attributes, in order. Deflate is about a quarter of the cost of
    /// storing a span, so large batches split it across threads before their transaction opens.
    fn compress_all<T: Sync>(
        &mut self,
        records: &[T],
        attributes: impl Fn(&T) -> &Value + Copy + Send,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        let threads = (records.len() / RECORDS_PER_COMPRESSOR)
            .min(MAX_COMPRESSORS)
            .min(std::thread::available_parallelism().map_or(1, usize::from));
        if threads <= 1 {
            return self.first().compress_chunk(records, attributes);
        }
        if self.0.len() < threads {
            self.0.resize_with(threads, AttrCompressor::new);
        }
        std::thread::scope(|scope| {
            let workers: Vec<_> = records
                .chunks(records.len().div_ceil(threads))
                .zip(&mut self.0)
                .map(|(chunk, compressor)| {
                    scope.spawn(move || compressor.compress_chunk(chunk, attributes))
                })
                .collect();
            let mut blobs = Vec::with_capacity(records.len());
            for worker in workers {
                let chunk = worker
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
                blobs.extend(chunk);
            }
            Ok(blobs)
        })
    }
}

struct AttrCompressor {
    state: Compress,
    json: Vec<u8>,
}

impl AttrCompressor {
    fn new() -> Self {
        Self {
            state: Compress::new(Compression::fast(), true),
            json: Vec::with_capacity(1024),
        }
    }

    fn compress_chunk<T>(
        &mut self,
        records: &[T],
        attributes: impl Fn(&T) -> &Value,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        records
            .iter()
            .map(|record| self.compress_json(attributes(record)))
            .collect()
    }

    fn compress_json(&mut self, value: &Value) -> Result<Vec<u8>, StorageError> {
        self.json.clear();
        serde_json::to_writer(&mut self.json, value)?;
        compress_with(&mut self.state, &self.json)
    }

    fn compress_bytes(&mut self, input: &[u8]) -> Result<Vec<u8>, StorageError> {
        compress_with(&mut self.state, input)
    }
}

fn compress_with(state: &mut Compress, input: &[u8]) -> Result<Vec<u8>, StorageError> {
    state.reset();
    // Deflate output never exceeds input by more than a few bytes per 16 KiB block.
    let mut out = Vec::with_capacity(input.len() + input.len() / 1000 + 64);
    loop {
        let consumed = usize::try_from(state.total_in()).unwrap_or(usize::MAX);
        let status = state
            .compress_vec(&input[consumed..], &mut out, FlushCompress::Finish)
            .map_err(std::io::Error::other)?;
        match status {
            Status::StreamEnd => return Ok(out),
            Status::Ok | Status::BufError => out.reserve(out.capacity().max(64)),
        }
    }
}

fn read_sourcemap_meta(r: &rusqlite::Row<'_>) -> rusqlite::Result<SourceMapMeta> {
    let raw_bytes: i64 = r.get(5)?;
    Ok(SourceMapMeta {
        id: r.get(0)?,
        release: r.get(1)?,
        url_path: r.get(2)?,
        debug_id: r.get(3)?,
        uploaded_at_ms: r.get(4)?,
        raw_bytes: u64::try_from(raw_bytes).unwrap_or(0),
    })
}

fn decompress_bytes(blob: &[u8]) -> Result<Vec<u8>, StorageError> {
    let mut decoder = ZlibDecoder::new(blob);
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw)?;
    Ok(raw)
}

fn decompress_json(blob: &[u8]) -> Result<Value, StorageError> {
    let raw = decompress_bytes(blob)?;
    Ok(serde_json::from_slice(&raw)?)
}

#[cfg(test)]
mod tests;
