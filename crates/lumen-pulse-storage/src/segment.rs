//! Backup segments: small SQLite databases holding the rows added since the previous segment.
//!
//! Telemetry is append-only (a re-sent span gets a new rowid) and rowids are never reused, so
//! "everything after this [`BackupCursor`]" is a complete increment. Reading one takes a short read
//! transaction on its own connection: uploads never hold back the writer or the WAL.

use std::path::Path;
use std::time::Duration;

use rusqlite::types::ValueRef;
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Statement, Transaction, TransactionBehavior, params,
};
use serde::Serialize;

use super::{NEW_DATABASE_ID, PulseStore, StorageError};
use crate::retention::last_span_rowid;

/// `PRAGMA user_version` of a segment.
const SEGMENT_VERSION: i64 = 1;

const SEGMENT_DDL: &str = "
    CREATE TABLE spans (
        id INTEGER PRIMARY KEY, trace_id TEXT NOT NULL, span_id TEXT NOT NULL,
        parent_span_id TEXT, service TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL,
        started_at_ms INTEGER NOT NULL, duration_us INTEGER NOT NULL, attrs_deflate BLOB NOT NULL
    );
    CREATE TABLE logs (
        id INTEGER PRIMARY KEY, timestamp_ms INTEGER NOT NULL, service TEXT NOT NULL,
        severity TEXT NOT NULL, trace_id TEXT, body TEXT NOT NULL, attrs_deflate BLOB NOT NULL
    );
    CREATE TABLE rum_events (
        id INTEGER PRIMARY KEY, timestamp_ms INTEGER NOT NULL, route TEXT NOT NULL,
        metric TEXT NOT NULL, value REAL NOT NULL, error_message TEXT
    );
    CREATE TABLE sourcemaps (
        id INTEGER PRIMARY KEY, release TEXT NOT NULL, url_path TEXT NOT NULL,
        basename TEXT NOT NULL, debug_id TEXT, uploaded_at_ms INTEGER NOT NULL,
        raw_bytes INTEGER NOT NULL, map_deflate BLOB NOT NULL
    );";

/// A table as segments store it: its key column in the main database, and the other columns.
struct Table {
    name: &'static str,
    key: &'static str,
    columns: &'static str,
    column_count: usize,
}

const SPANS: Table = Table {
    name: "spans",
    key: "rowid",
    columns: "trace_id, span_id, parent_span_id, service, name, status, started_at_ms,
              duration_us, attrs_deflate",
    column_count: 9,
};
const LOGS: Table = Table {
    name: "logs",
    key: "id",
    columns: "timestamp_ms, service, severity, trace_id, body, attrs_deflate",
    column_count: 6,
};
const RUM_EVENTS: Table = Table {
    name: "rum_events",
    key: "id",
    columns: "timestamp_ms, route, metric, value, error_message",
    column_count: 5,
};
const SOURCEMAPS: Table = Table {
    name: "sourcemaps",
    key: "id",
    columns: "release, url_path, basename, debug_id, uploaded_at_ms, raw_bytes, map_deflate",
    column_count: 7,
};

/// The last row of each table that a backup holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct BackupCursor {
    pub span: i64,
    pub log: i64,
    pub rum: i64,
}

impl BackupCursor {
    /// Whether `self` lies past `other` in any table.
    pub const fn is_past(self, other: Self) -> bool {
        self.span > other.span || self.log > other.log || self.rum > other.rum
    }
}

/// One serialized segment and the cursor after it.
pub struct Segment {
    pub database: Vec<u8>,
    pub end: BackupCursor,
}

/// A stored source map's identity: re-uploading one changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourcemapVersion {
    pub id: i64,
    pub uploaded_at_ms: i64,
    pub raw_bytes: i64,
}

/// Reads segments from a database file that another connection may be writing.
pub struct SegmentReader {
    conn: Connection,
}

impl SegmentReader {
    /// Opens a database that [`PulseStore::open`] has created or migrated.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(Duration::from_secs(5))?;
        // The few writes here must not `fsync` while the store waits for the write lock.
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "wal_autocheckpoint", 0)?;
        Ok(Self { conn })
    }

    /// See [`PulseStore::database_id`].
    pub fn database_id(&self) -> Result<String, StorageError> {
        super::read_database_id(&self.conn)
    }

    /// Gives the database a new id, so that its next backup starts from scratch.
    pub fn rotate_database_id(&self) -> Result<(), StorageError> {
        rotate_database_id(&self.conn)
    }

    /// The upload ids kept by [`Self::record_upload`].
    pub fn recorded_uploads(&self) -> Result<Vec<String>, StorageError> {
        recorded_uploads(&self.conn)
    }

    /// Records in the database that upload `next` is about to follow `last` (empty for the first).
    /// A backup that ends with an upload this file does not know was not made from it: it belongs
    /// to a newer version of the file, or to a copy that went its own way.
    ///
    /// Keeps `last` and the most recent uploads, which other processes backing up the same file
    /// may have started.
    pub fn record_upload(&self, last: &str, next: &str) -> Result<(), StorageError> {
        const RECENT: usize = 8;
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let mut ids = recorded_uploads(&tx)?;
        ids.retain(|id| id != last);
        ids.drain(..ids.len().saturating_sub(RECENT));
        ids.insert(0, last.to_owned());
        ids.push(next.to_owned());
        tx.execute(
            "INSERT INTO meta (key, value) VALUES ('backup_uploads', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [ids.join(" ")],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// The cursor after everything committed so far, pruned rows included.
    pub fn end(&self) -> Result<BackupCursor, StorageError> {
        let tx = self.conn.unchecked_transaction()?;
        let last_id = |table: &str| -> rusqlite::Result<i64> {
            tx.query_row(
                "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name = ?1), 0)",
                [table],
                |r| r.get(0),
            )
        };
        Ok(BackupCursor {
            span: last_span_rowid(&tx)?,
            log: last_id("logs")?,
            rum: last_id("rum_events")?,
        })
    }

    /// The rows after `from`, up to `end`, as a segment of about `max_bytes` of data (at least one
    /// row). Rows pruned in the meantime are skipped. Call it again from the returned cursor until
    /// that reaches `end`.
    pub fn read(
        &self,
        from: BackupCursor,
        end: BackupCursor,
        max_bytes: usize,
    ) -> Result<Segment, StorageError> {
        let mut segment = new_segment()?;
        let mut cursor = from;
        {
            // One read transaction, so that a segment never holds a log without the span that
            // was committed before it.
            let source = self.conn.unchecked_transaction()?;
            let target = segment.transaction()?;
            let mut left = max_bytes;
            for (table, at, end) in [
                (&SPANS, &mut cursor.span, end.span),
                (&LOGS, &mut cursor.log, end.log),
                (&RUM_EVENTS, &mut cursor.rum, end.rum),
            ] {
                *at = copy_range(&source, &target, table, *at, end, &mut left)?;
            }
            target.commit()?;
        }
        Ok(Segment {
            database: serialize(&mut segment)?,
            end: cursor,
        })
    }

    pub fn sourcemaps(&self) -> Result<Vec<SourcemapVersion>, StorageError> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, uploaded_at_ms, raw_bytes FROM sourcemaps ORDER BY id")?;
        let versions = stmt.query_map([], |r| {
            Ok(SourcemapVersion {
                id: r.get(0)?,
                uploaded_at_ms: r.get(1)?,
                raw_bytes: r.get(2)?,
            })
        })?;
        Ok(versions.collect::<Result<_, _>>()?)
    }

    /// Source map `id` as a segment of its own.
    pub fn read_sourcemap(&self, id: i64) -> Result<Vec<u8>, StorageError> {
        let mut segment = new_segment()?;
        let mut left = usize::MAX;
        copy_range(&self.conn, &segment, &SOURCEMAPS, id - 1, id, &mut left)?;
        serialize(&mut segment)
    }
}

fn recorded_uploads(conn: &Connection) -> Result<Vec<String>, StorageError> {
    let recorded: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'backup_uploads'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(recorded
        .unwrap_or_default()
        .split_whitespace()
        .map(str::to_owned)
        .collect())
}

pub(crate) fn rotate_database_id(conn: &Connection) -> Result<(), StorageError> {
    conn.execute(
        &format!("UPDATE meta SET value = {NEW_DATABASE_ID} WHERE key = 'database_id'"),
        [],
    )?;
    Ok(())
}

fn new_segment() -> Result<Connection, StorageError> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch(SEGMENT_DDL)?;
    conn.pragma_update(None, "user_version", SEGMENT_VERSION)?;
    Ok(conn)
}

fn serialize(segment: &mut Connection) -> Result<Vec<u8>, StorageError> {
    Ok(segment.serialize("main")?.to_vec())
}

/// Copies rows with keys in `(after, end]`, oldest first, until `left` bytes are used up; returns
/// the key up to which the range is copied.
fn copy_range(
    source: &Connection,
    target: &Connection,
    table: &Table,
    after: i64,
    end: i64,
    left: &mut usize,
) -> Result<i64, StorageError> {
    if *left == 0 {
        return Ok(after);
    }
    let Table {
        name, key, columns, ..
    } = table;
    let mut select = source.prepare_cached(&format!(
        "SELECT {columns}, {key} FROM {name} WHERE {key} > ?1 AND {key} <= ?2 ORDER BY {key}"
    ))?;
    let mut insert = target.prepare(&format!(
        "INSERT INTO {name} ({columns}, id) VALUES ({})",
        placeholders(table.column_count + 1)
    ))?;
    let mut rows = select.query(params![after, end])?;
    while let Some(row) = rows.next()? {
        let bytes = copy_row(row, &mut insert, table.column_count + 1)?;
        *left = left.saturating_sub(bytes);
        if *left == 0 {
            return Ok(row.get(table.column_count)?);
        }
    }
    Ok(end.max(after))
}

fn placeholders(count: usize) -> String {
    vec!["?"; count].join(", ")
}

/// Inserts the first `count` columns of `row` and returns their size.
fn copy_row(
    row: &rusqlite::Row<'_>,
    insert: &mut Statement<'_>,
    count: usize,
) -> Result<usize, StorageError> {
    let mut bytes = 0;
    for i in 0..count {
        let value = row.get_ref(i)?;
        bytes += match value {
            ValueRef::Text(data) | ValueRef::Blob(data) => data.len(),
            _ => 8,
        };
        insert.raw_bind_parameter(i + 1, value)?;
    }
    insert.raw_execute()?;
    Ok(bytes)
}

/// Rows added by [`PulseStore::import_segment`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportReport {
    pub spans: usize,
    pub logs: usize,
    pub rum_events: usize,
    pub sourcemaps: usize,
}

impl std::ops::AddAssign for ImportReport {
    fn add_assign(&mut self, other: Self) {
        self.spans += other.spans;
        self.logs += other.logs;
        self.rum_events += other.rum_events;
        self.sourcemaps += other.sourcemaps;
    }
}

impl PulseStore {
    /// Adds a segment's rows in one transaction, rebuilding indexes and FTS5 entries. Segments of
    /// one backup must be imported in order: a span that was sent again replaces the earlier one.
    pub fn import_segment(&mut self, database: &[u8]) -> Result<ImportReport, StorageError> {
        let mut segment = Connection::open_in_memory()?;
        segment.deserialize_read_exact("main", database, database.len(), true)?;
        segment.pragma_update(None, "trusted_schema", false)?;
        let version: i64 = segment.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != SEGMENT_VERSION {
            return Err(StorageError::UnsupportedSegment { found: version });
        }

        let tx = self.conn.transaction()?;
        let import = |table: &Table, insert: &str| -> Result<usize, StorageError> {
            let mut select = segment.prepare(&format!(
                "SELECT {} FROM {} ORDER BY id",
                table.columns, table.name
            ))?;
            let mut insert = tx.prepare(&format!(
                "{insert} INTO {} ({}) VALUES ({})",
                table.name,
                table.columns,
                placeholders(table.column_count)
            ))?;
            let mut insert_fts =
                tx.prepare("INSERT INTO logs_fts (rowid, body) VALUES (last_insert_rowid(), ?1)")?;
            let mut rows = select.query([])?;
            let mut imported = 0;
            while let Some(row) = rows.next()? {
                copy_row(row, &mut insert, table.column_count)?;
                if table.name == LOGS.name {
                    insert_fts.execute([row.get_ref("body")?])?;
                }
                imported += 1;
            }
            Ok(imported)
        };
        let report = ImportReport {
            spans: import(&SPANS, "INSERT OR REPLACE")?,
            logs: import(&LOGS, "INSERT")?,
            rum_events: import(&RUM_EVENTS, "INSERT")?,
            sourcemaps: import(&SOURCEMAPS, "INSERT OR REPLACE")?,
        };
        tx.commit()?;
        self.committed();
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{LogRecord, RumBeacon, SpanRecord};

    fn span(span_id: &str, started_at_ms: i64, name: &str) -> SpanRecord {
        SpanRecord {
            trace_id: "t1".to_owned(),
            span_id: span_id.to_owned(),
            parent_span_id: None,
            service: "checkout".to_owned(),
            name: name.to_owned(),
            status: "ok".to_owned(),
            started_at_ms,
            duration_ms: 0.4,
            attributes: json!({ "k": started_at_ms }),
        }
    }

    fn log(timestamp_ms: i64, body: &str) -> LogRecord {
        LogRecord {
            timestamp_ms,
            service: "checkout".to_owned(),
            severity: "ERROR".to_owned(),
            trace_id: Some("t1".to_owned()),
            body: body.to_owned(),
            attributes: json!({ "k": timestamp_ms }),
        }
    }

    fn beacon(timestamp_ms: i64) -> RumBeacon {
        serde_json::from_value(json!({
            "timestampMs": timestamp_ms, "route": "/cart", "metric": "LCP", "value": 2.5,
        }))
        .expect("beacon")
    }

    #[test]
    fn segments_rebuild_an_equal_database() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("source.db");
        let mut source = PulseStore::open(&path).expect("open");
        let reader = SegmentReader::open(&path).expect("reader");
        let mut restored = PulseStore::open_in_memory().expect("restored");
        let mut cursor = BackupCursor::default();
        assert_eq!(reader.end().expect("end"), cursor);

        for round in 0..3 {
            let spans: Vec<_> = (0..50)
                .map(|i| span(&format!("{round}-{i}"), round * 100 + i, "GET /"))
                .collect();
            source.ingest_spans(&spans).expect("spans");
            // The exporter sends one span again with a new name.
            source
                .ingest_spans(&[span("0-0", 0, &format!("GET /{round}"))])
                .expect("again");
            let logs: Vec<_> = (0..50)
                .map(|i| log(round * 100 + i, "card declined"))
                .collect();
            source.ingest_logs(&logs).expect("logs");
            source.ingest_rum(&[beacon(round)]).expect("rum");

            // Tiny segments: every row still arrives exactly once.
            let end = reader.end().expect("end");
            assert!(end.is_past(cursor));
            let mut segments = 0;
            while end.is_past(cursor) {
                let segment = reader.read(cursor, end, 500).expect("read");
                assert!(segment.end.is_past(cursor), "no progress at {cursor:?}");
                cursor = segment.end;
                restored.import_segment(&segment.database).expect("import");
                segments += 1;
            }
            assert!(segments > 5, "{segments}");
            assert_eq!(cursor, end);
        }

        assert_eq!(
            restored.counts().expect("counts"),
            source.counts().expect("counts")
        );
        let by_id = |store: &PulseStore| {
            let mut spans = store.query_spans("| limit 10000").expect("spans");
            spans.sort_by(|a, b| a.span_id.cmp(&b.span_id));
            spans
        };
        assert_eq!(by_id(&restored), by_id(&source));
        assert_eq!(
            restored.query_spans("\"GET /2\"").expect("replaced").len(),
            1
        );
        let phrase = "\"card declined\" | limit 10000";
        assert_eq!(
            restored.query_logs_dsl(phrase).expect("logs"),
            source.query_logs_dsl(phrase).expect("logs")
        );
    }

    #[test]
    fn pruned_rows_leave_no_gap_in_the_cursor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("source.db");
        let mut source = PulseStore::open(&path).expect("open");
        let reader = SegmentReader::open(&path).expect("reader");
        source
            .ingest_spans(&[span("a", 900, "late"), span("b", 1, "early")])
            .expect("spans");
        source.prune_older_than(500).expect("prune");
        let end = reader.end().expect("end");
        assert_eq!(end.span, 2, "the pruned span keeps its rowid");
        let segment = reader
            .read(BackupCursor::default(), end, usize::MAX)
            .expect("read");
        assert_eq!(segment.end, end);
        let mut restored = PulseStore::open_in_memory().expect("restored");
        let report = restored.import_segment(&segment.database).expect("import");
        assert_eq!(report.spans, 1);
    }

    #[test]
    fn remembers_the_last_upload_and_recent_attempts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("source.db");
        let _store = PulseStore::open(&path).expect("open");
        let reader = SegmentReader::open(&path).expect("reader");
        assert_eq!(reader.recorded_uploads().expect("none").len(), 0);
        // Ids that look like numbers stay text.
        reader.record_upload("", "0012").expect("first");
        assert_eq!(reader.recorded_uploads().expect("first"), ["0012"]);
        for attempt in 100..120 {
            reader
                .record_upload("0012", &attempt.to_string())
                .expect("retry");
        }
        let ids = reader.recorded_uploads().expect("many");
        assert_eq!(ids.first().map(String::as_str), Some("0012"));
        assert_eq!(ids.last().map(String::as_str), Some("119"));
        assert_eq!(ids.len(), 10);
    }

    #[test]
    fn source_maps_travel_one_per_segment() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("source.db");
        let mut source = PulseStore::open(&path).expect("open");
        let map = br#"{"version":3,"sources":["a.ts"],"mappings":"AAAA"}"#;
        for name in ["a.js", "b.js"] {
            source
                .upsert_sourcemap("1.0", &format!("/{name}"), name, Some("dbg"), 7, map)
                .expect("upsert");
        }
        let reader = SegmentReader::open(&path).expect("reader");
        let versions = reader.sourcemaps().expect("list");
        assert_eq!(versions.len(), 2);
        let segment = reader.read_sourcemap(versions[1].id).expect("read");
        let mut restored = PulseStore::open_in_memory().expect("restored");
        let report = restored.import_segment(&segment).expect("import");
        assert_eq!(report.sourcemaps, 1);
        let maps = restored.list_sourcemaps(None).expect("maps");
        assert_eq!(maps.len(), 1);
        assert_eq!(maps[0].url_path, "/b.js");
    }

    #[test]
    fn refuses_foreign_databases() {
        let mut store = PulseStore::open_in_memory().expect("open");
        let mut other = Connection::open_in_memory().expect("other");
        other.execute_batch("CREATE TABLE t (x);").expect("ddl");
        let bytes = serialize(&mut other).expect("serialize");
        assert!(matches!(
            store.import_segment(&bytes),
            Err(StorageError::UnsupportedSegment { found: 0 })
        ));
        assert!(store.import_segment(b"not a database").is_err());
    }
}
