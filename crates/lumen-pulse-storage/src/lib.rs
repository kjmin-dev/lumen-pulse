use std::io::{Read, Write};
use std::path::Path;

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use lumen_pulse_query::{ParsedQuery, QueryParseError, SqlParam};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, params, params_from_iter};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub const ROLLUP_BUCKET_MS: i64 = 10_000;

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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanRecord {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub service: String,
    pub name: String,
    pub status: String,
    pub started_at_ms: i64,
    pub duration_ms: u32,
    pub attributes: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogRecord {
    pub timestamp_ms: i64,
    pub service: String,
    pub severity: String,
    pub trace_id: Option<String>,
    pub body: String,
    pub attributes: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RumBeacon {
    pub timestamp_ms: i64,
    pub route: String,
    pub metric: String,
    pub value: f64,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencyRollupBucket {
    pub bucket_start_ms: i64,
    pub service: String,
    pub total_count: u64,
    pub error_count: u64,
    pub p50_ms: u32,
    pub p95_ms: u32,
    pub max_ms: u32,
}

pub struct PulseStore {
    conn: Connection,
}

impl PulseStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let conn = Connection::open(path)?;
        let store = Self { conn };
        store.init_schema()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self, StorageError> {
        let conn = Connection::open_in_memory()?;
        let store = Self { conn };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<(), StorageError> {
        self.conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;

             CREATE TABLE IF NOT EXISTS spans (
                 span_id TEXT PRIMARY KEY,
                 trace_id TEXT NOT NULL,
                 parent_span_id TEXT,
                 service TEXT NOT NULL,
                 name TEXT NOT NULL,
                 status TEXT NOT NULL,
                 started_at_ms INTEGER NOT NULL,
                 duration_ms INTEGER NOT NULL,
                 attrs_deflate BLOB NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_spans_time ON spans(started_at_ms DESC);
             CREATE INDEX IF NOT EXISTS idx_spans_service_status ON spans(service, status, duration_ms);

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
             );",
        )?;
        Ok(())
    }

    pub fn ingest_spans(&mut self, spans: &[SpanRecord]) -> Result<usize, StorageError> {
        let tx = self.conn.transaction()?;
        for span in spans {
            let compressed = compress_json(&span.attributes)?;
            tx.execute(
                "INSERT OR REPLACE INTO spans (
                    span_id, trace_id, parent_span_id, service, name, status,
                    started_at_ms, duration_ms, attrs_deflate
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    span.span_id,
                    span.trace_id,
                    span.parent_span_id,
                    span.service,
                    span.name,
                    span.status,
                    span.started_at_ms,
                    span.duration_ms,
                    compressed,
                ],
            )?;
        }
        tx.commit()?;
        Ok(spans.len())
    }

    pub fn ingest_logs(&mut self, logs: &[LogRecord]) -> Result<usize, StorageError> {
        let tx = self.conn.transaction()?;
        for log in logs {
            let compressed = compress_json(&log.attributes)?;
            tx.execute(
                "INSERT INTO logs (timestamp_ms, service, severity, trace_id, body, attrs_deflate)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    log.timestamp_ms,
                    log.service,
                    log.severity.to_uppercase(),
                    log.trace_id,
                    log.body,
                    compressed,
                ],
            )?;
            let rowid = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO logs_fts (rowid, body) VALUES (?1, ?2)",
                params![rowid, log.body],
            )?;
        }
        tx.commit()?;
        Ok(logs.len())
    }

    pub fn ingest_rum(&mut self, events: &[RumBeacon]) -> Result<usize, StorageError> {
        let tx = self.conn.transaction()?;
        for ev in events {
            tx.execute(
                "INSERT INTO rum_events (timestamp_ms, route, metric, value, error_message)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    ev.timestamp_ms,
                    ev.route,
                    ev.metric,
                    ev.value,
                    ev.error_message
                ],
            )?;
        }
        tx.commit()?;
        Ok(events.len())
    }

    pub fn query_spans(&self, dsl: &str) -> Result<Vec<SpanRecord>, StorageError> {
        let parsed = lumen_pulse_query::parse_query(dsl)?;
        let compiled = parsed.compile_span_sql();
        let sql = format!(
            "SELECT trace_id, span_id, parent_span_id, service, name, status,
                    started_at_ms, duration_ms, attrs_deflate
             FROM spans
             WHERE {}
             ORDER BY started_at_ms DESC
             LIMIT {}",
            compiled.where_clause, compiled.limit
        );
        let bound = to_rusqlite_values(&compiled.params);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(bound), |r| {
            let blob: Vec<u8> = r.get(8)?;
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, u32>(7)?,
                blob,
            ))
        })?;

        let mut out = Vec::new();
        for row in rows {
            let (
                trace_id,
                span_id,
                parent_span_id,
                service,
                name,
                status,
                started_at_ms,
                duration_ms,
                blob,
            ) = row?;
            out.push(SpanRecord {
                trace_id,
                span_id,
                parent_span_id,
                service,
                name,
                status,
                started_at_ms,
                duration_ms,
                attributes: decompress_json(&blob)?,
            });
        }
        Ok(out)
    }

    pub fn query_logs(&self, query: &ParsedQuery) -> Result<Vec<LogRecord>, StorageError> {
        let compiled = query.compile_log_sql();
        let sql = format!(
            "SELECT l.timestamp_ms, l.service, l.severity, l.trace_id, l.body, l.attrs_deflate
             FROM logs l
             WHERE {}
             ORDER BY l.timestamp_ms DESC
             LIMIT {}",
            compiled.where_clause, compiled.limit
        );
        let bound = to_rusqlite_values(&compiled.params);
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(bound), |r| {
            let blob: Vec<u8> = r.get(5)?;
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
                blob,
            ))
        })?;

        let mut out = Vec::new();
        for row in rows {
            let (timestamp_ms, service, severity, trace_id, body, blob) = row?;
            out.push(LogRecord {
                timestamp_ms,
                service,
                severity,
                trace_id,
                body,
                attributes: decompress_json(&blob)?,
            });
        }
        Ok(out)
    }

    /// Computes exact 10-second p50/p95/max latency buckets per service for `@lumen-ticks/core` charts.
    pub fn compute_latency_rollups(
        &self,
        service_filter: Option<&str>,
    ) -> Result<Vec<LatencyRollupBucket>, StorageError> {
        let mut stmt = self.conn.prepare(
            "SELECT (started_at_ms / ?1) * ?1 AS bucket, service, status, duration_ms
             FROM spans
             WHERE (?2 IS NULL OR service = ?2)
             ORDER BY bucket ASC, service ASC, duration_ms ASC",
        )?;
        let rows = stmt.query_map(params![ROLLUP_BUCKET_MS, service_filter], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, u32>(3)?,
            ))
        })?;

        let mut buckets: Vec<LatencyRollupBucket> = Vec::new();
        let mut current_key: Option<(i64, String)> = None;
        let mut durations: Vec<u32> = Vec::new();
        let mut errors = 0_u64;

        for row in rows {
            let (bucket, service, status, duration_ms) = row?;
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
            durations.push(duration_ms);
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

    pub fn prune_older_than(&mut self, cutoff_ms: i64) -> Result<usize, StorageError> {
        let deleted = self.conn.execute(
            "DELETE FROM spans WHERE started_at_ms < ?1",
            params![cutoff_ms],
        )?;
        Ok(deleted)
    }
}

fn summarize_bucket(
    bucket_start_ms: i64,
    service: String,
    sorted_durations: &[u32],
    error_count: u64,
) -> LatencyRollupBucket {
    let total = sorted_durations.len();
    let percentile = |pct: usize| -> u32 {
        if total == 0 {
            return 0;
        }
        let idx = ((total - 1) * pct) / 100;
        sorted_durations[idx]
    };
    LatencyRollupBucket {
        bucket_start_ms,
        service,
        total_count: total as u64,
        error_count,
        p50_ms: percentile(50),
        p95_ms: percentile(95),
        max_ms: sorted_durations.last().copied().unwrap_or(0),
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

fn compress_json(value: &Value) -> Result<Vec<u8>, StorageError> {
    let raw = serde_json::to_vec(value)?;
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(&raw)?;
    Ok(encoder.finish()?)
}

fn decompress_json(blob: &[u8]) -> Result<Value, StorageError> {
    let mut decoder = ZlibDecoder::new(blob);
    let mut raw = Vec::new();
    decoder.read_to_end(&mut raw)?;
    Ok(serde_json::from_slice(&raw)?)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn stores_spans_fts5_logs_and_computes_percentiles() {
        let mut store = PulseStore::open_in_memory().expect("open");
        store
            .ingest_spans(&[
                SpanRecord {
                    trace_id: "t1".to_owned(),
                    span_id: "s1".to_owned(),
                    parent_span_id: None,
                    service: "checkout".to_owned(),
                    name: "POST /charge".to_owned(),
                    status: "ok".to_owned(),
                    started_at_ms: 1_764_590_001_000,
                    duration_ms: 45,
                    attributes: json!({"http.status_code": 200}),
                },
                SpanRecord {
                    trace_id: "t2".to_owned(),
                    span_id: "s2".to_owned(),
                    parent_span_id: None,
                    service: "checkout".to_owned(),
                    name: "POST /charge".to_owned(),
                    status: "error".to_owned(),
                    started_at_ms: 1_764_590_004_000,
                    duration_ms: 380,
                    attributes: json!({"http.status_code": 504}),
                },
            ])
            .expect("ingest spans");

        let slow = store
            .query_spans("service:checkout status:error duration:>200ms")
            .expect("query spans");
        assert_eq!(slow.len(), 1);
        assert_eq!(slow[0].span_id, "s2");
        assert_eq!(slow[0].attributes["http.status_code"], 504);

        store
            .ingest_logs(&[
                LogRecord {
                    timestamp_ms: 1_764_590_004_010,
                    service: "checkout".to_owned(),
                    severity: "error".to_owned(),
                    trace_id: Some("t2".to_owned()),
                    body: "upstream gateway deadline exceeded on stripe".to_owned(),
                    attributes: json!({"attempt": 3}),
                },
                LogRecord {
                    timestamp_ms: 1_764_590_004_020,
                    service: "auth".to_owned(),
                    severity: "info".to_owned(),
                    trace_id: None,
                    body: "session token refreshed".to_owned(),
                    attributes: json!({}),
                },
            ])
            .expect("ingest logs");

        let log_q = lumen_pulse_query::parse_query(r#"service:checkout "deadline exceeded""#)
            .expect("parse log q");
        let matched_logs = store.query_logs(&log_q).expect("query logs");
        assert_eq!(matched_logs.len(), 1);
        assert_eq!(matched_logs[0].trace_id.as_deref(), Some("t2"));

        let rollups = store
            .compute_latency_rollups(Some("checkout"))
            .expect("rollups");
        assert_eq!(rollups.len(), 1);
        assert_eq!(rollups[0].total_count, 2);
        assert_eq!(rollups[0].error_count, 1);
        assert_eq!(rollups[0].max_ms, 380);
    }
}
