use serde_json::json;

use super::*;

fn span(trace_id: &str, span_id: &str, parent: Option<&str>, started_at_ms: i64) -> SpanRecord {
    SpanRecord {
        trace_id: trace_id.to_owned(),
        span_id: span_id.to_owned(),
        parent_span_id: parent.map(str::to_owned),
        service: "checkout".to_owned(),
        name: "POST /charge".to_owned(),
        status: "ok".to_owned(),
        started_at_ms,
        duration_ms: 10.0,
        attributes: json!({}),
    }
}

fn log(timestamp_ms: i64, trace_id: Option<&str>, body: &str) -> LogRecord {
    LogRecord {
        timestamp_ms,
        service: "checkout".to_owned(),
        severity: "info".to_owned(),
        trace_id: trace_id.map(str::to_owned),
        body: body.to_owned(),
        attributes: json!({}),
    }
}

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
                duration_ms: 45.0,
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
                duration_ms: 380.0,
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
    assert_eq!(matched_logs[0].attributes["attempt"], 3);

    let rollups = store
        .compute_latency_rollups(Some("checkout"), None)
        .expect("rollups");
    assert_eq!(rollups.len(), 1);
    assert_eq!(rollups[0].total_count, 2);
    assert_eq!(rollups[0].error_count, 1);
    assert_eq!(rollups[0].p50_ms, 45.0);
    assert_eq!(
        rollups[0].p95_ms, 380.0,
        "p95 of two spans is the slower one"
    );
    assert_eq!(rollups[0].max_ms, 380.0);
}

#[test]
fn rollup_percentiles_use_nearest_rank_per_bucket_and_service() {
    let mut store = PulseStore::open_in_memory().expect("open");
    let base = 1_764_590_000_000_i64;
    // Shuffled 1..=100 ms durations inside one 10s bucket, plus a second service and bucket.
    let mut spans: Vec<SpanRecord> = (1..=100_u32)
        .map(|d| {
            let mut s = span(
                "t",
                &format!("a{d}"),
                None,
                base + i64::from((d * 37) % 100) * 10,
            );
            s.duration_ms = f64::from((d * 61) % 100 + 1);
            s
        })
        .collect();
    let mut other = span("t", "b1", None, base + 500);
    other.service = "catalog".to_owned();
    other.duration_ms = 7.0;
    spans.push(other);
    let mut next_bucket = span("t", "c1", None, base + ROLLUP_BUCKET_MS);
    next_bucket.duration_ms = 3.0;
    next_bucket.status = "error".to_owned();
    spans.push(next_bucket);
    store.ingest_spans(&spans).expect("ingest");

    let rollups = store.compute_latency_rollups(None, None).expect("rollups");
    assert_eq!(rollups.len(), 3);

    let first = &rollups[0];
    assert_eq!(
        (first.bucket_start_ms, first.service.as_str()),
        (base, "catalog")
    );
    assert_eq!((first.p50_ms, first.p95_ms, first.max_ms), (7.0, 7.0, 7.0));

    let checkout = &rollups[1];
    assert_eq!(checkout.service, "checkout");
    assert_eq!(checkout.total_count, 100);
    assert_eq!(checkout.error_count, 0);
    assert_eq!(
        (checkout.p50_ms, checkout.p95_ms, checkout.max_ms),
        (50.0, 95.0, 100.0)
    );

    let later = &rollups[2];
    assert_eq!(later.bucket_start_ms, base + ROLLUP_BUCKET_MS);
    assert_eq!((later.total_count, later.error_count), (1, 1));

    let combined = store.compute_combined_rollups(None).expect("combined");
    assert_eq!(
        combined.len(),
        2,
        "one bucket per start time across services"
    );
    assert_eq!(combined[0].service, ALL_SERVICES);
    assert_eq!(combined[0].total_count, 101);
    assert_eq!(
        (combined[0].p50_ms, combined[0].p95_ms, combined[0].max_ms),
        (50.0, 95.0, 100.0)
    );
    assert_eq!(combined[1].error_count, 1);

    let windowed = store
        .compute_latency_rollups(Some("checkout"), Some(base + ROLLUP_BUCKET_MS))
        .expect("windowed");
    assert_eq!(windowed.len(), 1);
    assert_eq!(windowed[0].bucket_start_ms, base + ROLLUP_BUCKET_MS);
}

#[test]
fn nearest_rank_edges() {
    assert_eq!(nearest_rank(&[], 95), 0);
    assert_eq!(nearest_rank(&[9], 50), 9);
    assert_eq!(nearest_rank(&[1, 2], 50), 1);
    assert_eq!(nearest_rank(&[1, 2], 95), 2);
    let twenty: Vec<u64> = (1..=20).collect();
    assert_eq!(nearest_rank(&twenty, 95), 19);
    assert_eq!(nearest_rank(&twenty, 100), 20);
}

#[test]
fn get_trace_returns_ordered_spans_and_correlated_logs() {
    let mut store = PulseStore::open_in_memory().expect("open");
    store
        .ingest_spans(&[
            span("trace-a", "child", Some("root"), 1_010),
            span("trace-a", "root", None, 1_000),
            span("trace-b", "other", None, 1_005),
        ])
        .expect("ingest spans");
    store
        .ingest_logs(&[
            log(1_020, Some("trace-a"), "second"),
            log(1_015, Some("trace-a"), "first"),
            log(1_016, Some("trace-b"), "unrelated"),
            log(1_017, None, "orphan"),
        ])
        .expect("ingest logs");

    let detail = store.get_trace("trace-a").expect("trace");
    let span_ids: Vec<_> = detail.spans.iter().map(|s| s.span_id.as_str()).collect();
    assert_eq!(span_ids, ["root", "child"]);
    let bodies: Vec<_> = detail.logs.iter().map(|l| l.body.as_str()).collect();
    assert_eq!(bodies, ["first", "second"]);

    let missing = store.get_trace("nope").expect("missing trace");
    assert!(missing.spans.is_empty() && missing.logs.is_empty());
}

#[test]
fn prune_removes_old_spans_logs_fts_entries_and_rum() {
    let mut store = PulseStore::open_in_memory().expect("open");
    store
        .ingest_spans(&[span("t", "old", None, 100), span("t", "new", None, 5_000)])
        .expect("spans");
    store
        .ingest_logs(&[
            log(100, None, "stale needle"),
            log(5_000, None, "fresh needle"),
        ])
        .expect("logs");
    store
        .ingest_rum(&[
            RumBeacon {
                timestamp_ms: 100,
                route: "/".to_owned(),
                metric: "LCP".to_owned(),
                value: 1.0,
                error_message: None,
                error_stack: None,
                trace_id: None,
                release: None,
                service: None,
            },
            RumBeacon {
                timestamp_ms: 5_000,
                route: "/".to_owned(),
                metric: "LCP".to_owned(),
                value: 2.0,
                error_message: None,
                error_stack: None,
                trace_id: None,
                release: None,
                service: None,
            },
        ])
        .expect("rum");

    let report = store.prune_older_than(1_000).expect("prune");
    assert_eq!(
        report,
        PruneReport {
            spans: 1,
            logs: 1,
            rum_events: 1
        }
    );
    assert_eq!(report.total(), 3);
    assert_eq!(store.counts().expect("counts"), (1, 1, 1));

    let hits = store.query_logs_dsl("needle").expect("fts");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].body, "fresh needle");
    // FTS5 index must stay consistent with its external content table after the delete.
    store
        .conn
        .execute(
            "INSERT INTO logs_fts (logs_fts, rank) VALUES ('integrity-check', 1)",
            [],
        )
        .expect("fts integrity-check");

    assert_eq!(
        store.prune_older_than(1_000).expect("idempotent").total(),
        0
    );
}

#[test]
fn json_contract_is_camel_case_and_accepts_snake_case_input() {
    let record = span("t", "s", Some("p"), 42);
    let encoded = serde_json::to_value(&record).expect("encode");
    assert_eq!(encoded["traceId"], "t");
    assert_eq!(encoded["parentSpanId"], "p");
    assert_eq!(encoded["startedAtMs"], 42);
    assert!(encoded.get("trace_id").is_none());

    let legacy: SpanRecord = serde_json::from_value(json!({
        "trace_id": "t", "span_id": "s", "parent_span_id": "p", "service": "checkout",
        "name": "POST /charge", "status": "ok", "started_at_ms": 42, "duration_ms": 10,
        "attributes": {}
    }))
    .expect("snake_case input");
    assert_eq!(legacy, record);

    // Exactly what `@lumen-pulse/web` `RumCollector` posts.
    let beacons: Vec<RumBeacon> = serde_json::from_str(
        r#"[{"timestampMs":1000,"route":"/checkout","metric":"LCP","value":1420,"errorMessage":null},
            {"timestampMs":1100,"route":"/checkout","metric":"JS_ERROR","value":1,"errorMessage":"boom"}]"#,
    )
    .expect("rum beacons");
    assert_eq!(beacons[1].error_message.as_deref(), Some("boom"));

    let rollup = serde_json::to_value(summarize_bucket(0, "s".to_owned(), &[1_000, 2_000], 0))
        .expect("rollup json");
    for key in [
        "bucketStartMs",
        "service",
        "totalCount",
        "errorCount",
        "p50Ms",
        "p95Ms",
        "maxMs",
    ] {
        assert!(rollup.get(key).is_some(), "missing {key}");
    }
}

#[test]
fn malicious_dsl_values_are_bound_not_executed() {
    let mut store = PulseStore::open_in_memory().expect("open");
    store
        .ingest_spans(&[span("t", "s", None, 1)])
        .expect("ingest");
    store
        .ingest_logs(&[log(1, None, "hello world")])
        .expect("logs");
    for dsl in [
        "service:x';DROP TABLE spans;--",
        r#""a"" OR 1=1 --""#,
        "' OR '1'='1",
    ] {
        assert_eq!(store.query_spans(dsl).expect("span query"), Vec::new());
        let _ = store.query_logs_dsl(dsl);
    }
    assert_eq!(store.counts().expect("counts"), (1, 1, 0));
}

#[test]
fn attribute_codec_round_trips_and_reuses_state() {
    let mut codec = AttrCompressor::new();
    let large: serde_json::Map<String, Value> = (0..5_000)
        .map(|i| (format!("key.{i}"), json!(format!("value-{}", i * 7919))))
        .collect();
    for value in [
        json!({}),
        json!({"http.status_code": 504, "nested": {"a": [1, 2, 3]}, "s": "ünïcødé"}),
        Value::Object(large),
        json!(null),
    ] {
        let blob = codec.compress_json(&value).expect("compress");
        assert_eq!(&blob[..1], &[0x78], "zlib header");
        assert_eq!(decompress_json(&blob).expect("decompress"), value);
    }
}

#[test]
fn spans_are_keyed_by_trace_and_span_id() {
    let mut store = PulseStore::open_in_memory().expect("open");
    // Span ids are only unique within a trace: the same id in two traces is two spans.
    store
        .ingest_spans(&[
            span("trace-a", "s1", None, 1),
            span("trace-b", "s1", None, 2),
        ])
        .expect("ingest");
    assert_eq!(store.counts().expect("counts").0, 2);
    assert_eq!(store.get_trace("trace-a").expect("a").spans.len(), 1);
    assert_eq!(store.get_trace("trace-b").expect("b").spans.len(), 1);

    // Re-sending a span (e.g. an exporter retry) replaces it instead of duplicating it.
    let mut retried = span("trace-a", "s1", None, 1);
    retried.status = "error".to_owned();
    store.ingest_spans(&[retried]).expect("retry");
    assert_eq!(store.counts().expect("counts").0, 2);
    assert_eq!(
        store.get_trace("trace-a").expect("a").spans[0].status,
        "error"
    );
}

#[test]
fn durations_keep_microsecond_precision() {
    let mut store = PulseStore::open_in_memory().expect("open");
    let mut fast = span("t", "fast", None, 1_000);
    fast.duration_ms = 0.4;
    let mut odd = span("t", "odd", None, 1_001);
    odd.duration_ms = 12.345_6; // rounds to 12.346 ms (12_346 µs)
    let mut negative = span("t", "neg", None, 1_002);
    negative.duration_ms = -5.0;
    store.ingest_spans(&[fast, odd, negative]).expect("ingest");

    let by_id = |id: &str| {
        store
            .get_trace("t")
            .expect("trace")
            .spans
            .into_iter()
            .find(|s| s.span_id == id)
            .expect("span")
            .duration_ms
    };
    assert!((by_id("fast") - 0.4).abs() < f64::EPSILON);
    assert!((by_id("odd") - 12.346).abs() < 1e-9);
    assert!(by_id("neg").abs() < f64::EPSILON);

    let sub_ms: Vec<_> = store
        .query_spans("duration:<1ms")
        .expect("query")
        .into_iter()
        .map(|s| s.span_id)
        .collect();
    assert_eq!(sub_ms, ["neg", "fast"]);

    let rollup = &store.compute_latency_rollups(None, None).expect("rollups")[0];
    assert!((rollup.p50_ms - 0.4).abs() < f64::EPSILON);
    assert!((rollup.max_ms - 12.346).abs() < 1e-9);
    assert_eq!(serde_json::to_value(rollup).expect("json")["p50Ms"], 0.4);
}

#[test]
fn span_name_terms_match_like_wildcards_literally() {
    let mut store = PulseStore::open_in_memory().expect("open");
    let mut literal = span("t", "literal", None, 1);
    literal.name = "cache 50% full".to_owned();
    let mut wildcard_bait = span("t", "bait", None, 2);
    wildcard_bait.name = "cache 500 full".to_owned();
    store
        .ingest_spans(&[literal, wildcard_bait])
        .expect("ingest");
    let hits = store.query_spans("50%").expect("query");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].span_id, "literal");
}

#[test]
fn migrates_v0_databases_in_place() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("legacy.db");
    {
        let conn = Connection::open(&path).expect("legacy db");
        conn.execute_batch(
            "CREATE TABLE spans (
                 span_id TEXT PRIMARY KEY, trace_id TEXT NOT NULL, parent_span_id TEXT,
                 service TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL,
                 started_at_ms INTEGER NOT NULL, duration_ms INTEGER NOT NULL,
                 attrs_deflate BLOB NOT NULL);
             CREATE INDEX idx_spans_time ON spans(started_at_ms DESC);
             CREATE INDEX idx_spans_service_status ON spans(service, status, duration_ms);
             CREATE INDEX idx_spans_trace ON spans(trace_id, started_at_ms);
             CREATE TABLE logs (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp_ms INTEGER NOT NULL,
                 service TEXT NOT NULL, severity TEXT NOT NULL, trace_id TEXT, body TEXT NOT NULL,
                 attrs_deflate BLOB NOT NULL);
             CREATE VIRTUAL TABLE logs_fts USING fts5(body, content='logs', content_rowid='id');",
        )
        .expect("legacy schema");
        let attrs = AttrCompressor::new()
            .compress_json(&json!({"http.status_code": 504}))
            .expect("attrs");
        conn.execute(
            "INSERT INTO spans VALUES ('s1', 't1', NULL, 'checkout', 'POST /charge', 'error', 5, 412, ?1)",
            params![attrs],
        )
        .expect("legacy span");
        conn.execute(
            "INSERT INTO logs VALUES (1, 6, 'checkout', 'ERROR', 't1', 'legacy needle', ?1)",
            params![attrs],
        )
        .expect("legacy log");
        conn.execute(
            "INSERT INTO logs_fts (rowid, body) VALUES (1, 'legacy needle')",
            [],
        )
        .expect("legacy fts");
    }

    let mut store = PulseStore::open(&path).expect("migrate");
    assert_eq!(store.schema_version().expect("version"), SCHEMA_VERSION);
    let trace = store.get_trace("t1").expect("trace");
    assert_eq!(trace.spans.len(), 1);
    assert!((trace.spans[0].duration_ms - 412.0).abs() < f64::EPSILON);
    assert_eq!(trace.spans[0].attributes["http.status_code"], 504);
    assert_eq!(store.query_spans("duration:>=412ms").expect("dsl").len(), 1);
    assert_eq!(store.query_logs_dsl("needle").expect("fts").len(), 1);

    // The composite key is in force after migration.
    store
        .ingest_spans(&[span("t2", "s1", None, 7)])
        .expect("same span id, other trace");
    assert_eq!(store.counts().expect("counts").0, 2);
    drop(store);

    // Reopening a migrated database is a no-op.
    let reopened = PulseStore::open(&path).expect("reopen");
    assert_eq!(reopened.counts().expect("counts"), (2, 1, 0));
}

fn span_indexes(path: &Path) -> Vec<String> {
    let conn = Connection::open(path).expect("db");
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'spans' AND sql IS NOT NULL ORDER BY name")
        .expect("indexes");
    stmt.query_map([], |r| r.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("names")
}

/// v2 had `idx_spans_time (started_at_ms DESC)`; v3 swaps it for indexes covering durations.
#[test]
fn migrates_v2_databases_to_covering_heatmap_indexes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("v2.db");
    {
        let mut store = PulseStore::open(&path).expect("open");
        store
            .ingest_spans(&[span("t1", "s1", None, 5)])
            .expect("ingest");
    }
    {
        let conn = Connection::open(&path).expect("db");
        conn.execute_batch(
            "DROP INDEX idx_spans_time_duration;
             DROP INDEX idx_spans_service_time;
             CREATE INDEX idx_spans_time ON spans(started_at_ms DESC);
             PRAGMA user_version = 2;",
        )
        .expect("v2 layout");
    }
    assert!(span_indexes(&path).contains(&"idx_spans_time".to_owned()));

    let store = PulseStore::open(&path).expect("migrate");
    assert_eq!(store.schema_version().expect("version"), SCHEMA_VERSION);
    assert_eq!(
        span_indexes(&path),
        [
            "idx_spans_service_status",
            "idx_spans_service_time",
            "idx_spans_time_duration"
        ]
    );
    assert_eq!(store.query_spans("service:checkout").expect("dsl").len(), 1);

    // The heatmap scans read only the covering indexes.
    let plan = |sql: &str| -> String {
        let mut stmt = store
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .expect("plan");
        stmt.query_map([], |r| r.get::<_, String>(3))
            .expect("rows")
            .collect::<Result<Vec<_>, _>>()
            .expect("plan")
            .join("; ")
    };
    let all = plan(
        "SELECT rowid, started_at_ms, duration_us FROM spans WHERE (1 = 1) AND started_at_ms >= 0 AND started_at_ms < 9",
    );
    assert!(
        all.contains("COVERING INDEX idx_spans_time_duration"),
        "{all}"
    );
    let one = plan(
        "SELECT rowid, started_at_ms, duration_us FROM spans WHERE (service = 'a') AND started_at_ms >= 0 AND started_at_ms < 9",
    );
    assert!(
        one.contains("COVERING INDEX idx_spans_service_time"),
        "{one}"
    );
}

#[test]
fn refuses_databases_from_a_newer_schema() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("future.db");
    Connection::open(&path)
        .expect("db")
        .pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .expect("version");
    assert!(matches!(
        PulseStore::open(&path),
        Err(StorageError::UnsupportedSchema { found }) if found == SCHEMA_VERSION + 1
    ));
}

/// The live tail evaluates log predicates in memory with [`FtsTokenizer`]; they must select
/// exactly the rows the FTS5-backed `/api/logs` query returns, including Unicode edge cases.
#[test]
fn in_memory_log_matching_agrees_with_fts5() {
    let bodies = [
        "upstream gateway deadline exceeded on stripe",
        "Deadline-Exceeded: retrying",
        "deadline_exceeded",
        "the deadline was exceeded",
        "Café au lait served",
        "CAFE closed",
        "Ørsted wind farm",
        "straße gesperrt",
        "결제 실패 deadline",
        "결제실패",
        "user 42 logged in",
        "user42 logged in",
        "100% done",
        "!!! alert !!!",
        "naïve résumé",
        "Dvořák symphony",
        "ę ǫ ŀ",
        "İstanbul office",
        "ΣΟΦΟΣ wisdom",
        "a\u{301}b combining",
        "\u{E000}x private use",
        "",
    ];
    let severities = ["INFO", "WARN", "ERROR"];
    let mut store = PulseStore::open_in_memory().expect("open");
    let logs: Vec<LogRecord> = bodies
        .iter()
        .enumerate()
        .map(|(i, body)| LogRecord {
            timestamp_ms: i as i64,
            service: if i % 2 == 0 { "checkout" } else { "auth" }.to_owned(),
            severity: severities[i % severities.len()].to_owned(),
            trace_id: None,
            body: (*body).to_owned(),
            attributes: json!({}),
        })
        .collect();
    store.ingest_logs(&logs).expect("ingest");
    let mut tokenizer = FtsTokenizer::new().expect("tokenizer");
    let mut tokenize = |text: &str| tokenizer.tokenize(text).expect("tokenize");
    let body_tokens: Vec<Vec<String>> = logs.iter().map(|l| tokenize(&l.body)).collect();

    let queries = [
        "deadline",
        r#""deadline exceeded""#,
        "DEADLINE exceeded",
        r#""exceeded deadline""#,
        "cafe",
        "café",
        "orsted",
        "ørsted",
        "strasse",
        "straße",
        "결제",
        "결제실패",
        "42",
        "user",
        "100",
        r#""!!!""#,
        "alert",
        "naive resume",
        "dvorak",
        "e",
        "o",
        "istanbul",
        "σοφος",
        "ςοφοσ",
        "ab",
        "a",
        "x",
        "service:checkout deadline",
        "level:warn",
        "level:error service:auth",
        "",
    ];
    for dsl in queries {
        let parsed = lumen_pulse_query::parse_query(dsl).expect("parse");
        let mut via_fts: Vec<String> = store
            .query_logs(&parsed)
            .expect("fts query")
            .into_iter()
            .map(|l| l.body)
            .collect();
        via_fts.sort();
        let phrases = parsed.log_phrases(&mut tokenize);
        let mut in_memory: Vec<String> = logs
            .iter()
            .zip(&body_tokens)
            .filter(|(l, tokens)| {
                parsed.matches_log_fields(&l.service, &l.severity) && phrases.matches(tokens)
            })
            .map(|(l, _)| l.body.clone())
            .collect();
        in_memory.sort();
        assert_eq!(in_memory, via_fts, "query `{dsl}`");
    }
}

#[test]
fn fts_tokenizer_matches_unicode61_and_leaves_no_rows_behind() {
    let mut tokenizer = FtsTokenizer::new().expect("tokenizer");
    assert_eq!(
        tokenizer
            .tokenize("Über-Café, Dvořák_x 42")
            .expect("tokens"),
        ["uber", "cafe", "dvorak", "x", "42"]
    );
    assert_eq!(
        tokenizer.tokenize(" !!! ").expect("tokens"),
        Vec::<String>::new()
    );
    assert_eq!(tokenizer.tokenize("a a").expect("tokens"), ["a", "a"]);
    let rows: i64 = tokenizer
        .conn
        .query_row("SELECT COUNT(*) FROM scratch", [], |r| r.get(0))
        .expect("count");
    assert_eq!(rows, 0);
}

/// Same agreement for span predicates (exact fields, µs durations, `LIKE` name terms).
#[test]
fn in_memory_span_matching_agrees_with_sql() {
    let mut store = PulseStore::open_in_memory().expect("open");
    let names = [
        "POST /charge",
        "GET /Cart",
        "cache 50% full",
        "cache_500",
        "Ünïcode",
    ];
    let durations = [0.4, 1.0, 150.0, 150.001, 999.5, 2_000.0];
    let mut spans = Vec::new();
    for (i, name) in names.iter().enumerate() {
        for (j, duration_ms) in durations.iter().enumerate() {
            let mut s = span("t", &format!("s{i}-{j}"), None, (i * 10 + j) as i64);
            s.name = (*name).to_owned();
            s.duration_ms = *duration_ms;
            s.service = if j % 2 == 0 { "checkout" } else { "auth" }.to_owned();
            s.status = if i % 2 == 0 { "ok" } else { "error" }.to_owned();
            spans.push(s);
        }
    }
    store.ingest_spans(&spans).expect("ingest");
    for dsl in [
        "charge",
        "CHARGE",
        "cart",
        "50%",
        "_500",
        "ünïcode",
        "duration:>150ms",
        "duration:>=150ms",
        "duration:<1ms",
        "duration:<=1ms",
        "duration:>1s",
        "service:auth status:error",
        "status:ok duration:<1s cache",
        "",
    ] {
        let parsed =
            lumen_pulse_query::parse_query(&format!("{dsl} | limit 10000")).expect("parse");
        let mut via_sql: Vec<String> = store
            .query_spans(&format!("{dsl} | limit 10000"))
            .expect("query")
            .into_iter()
            .map(|s| s.span_id)
            .collect();
        via_sql.sort();
        let mut in_memory: Vec<String> = spans
            .iter()
            .filter(|s| parsed.matches_span(&s.service, &s.status, s.duration_us(), &s.name))
            .map(|s| s.span_id.clone())
            .collect();
        in_memory.sort();
        assert_eq!(in_memory, via_sql, "query `{dsl}`");
    }
}

#[test]
fn latency_rows_are_eighths_of_a_doubling() {
    assert_eq!(latency_row(0), 0, "sub-microsecond spans count as 1 µs");
    assert_eq!(latency_row(1), 0);
    assert_eq!(latency_row(2), 8);
    assert_eq!(latency_row(1_024), 80);
    assert_eq!(latency_row(1_000), 79, "1 ms");
    assert_eq!(latency_row(u64::MAX), 63 * 8 + 7);
    // Every duration lies in its row: [lower(row), lower(row + 1)).
    let mut previous = 0;
    for us in (1..200_000_u64).chain([1 << 20, (1 << 20) + 1, 999_999_999, 1 << 40]) {
        let row = latency_row(us);
        assert!(row >= previous, "monotonic at {us}");
        previous = row;
        #[allow(clippy::cast_precision_loss)]
        let d = us as f64;
        assert!(
            row_lower_us(row) <= d * (1.0 + 1e-12),
            "{us} below row {row}"
        );
        assert!(d < row_lower_us(row + 1), "{us} above row {row}");
    }
}

#[test]
fn heatmap_windows_snap_to_round_columns() {
    let window = |from_ms, to_ms, columns| HeatmapWindow {
        from_ms,
        to_ms,
        columns,
    };
    // 15 minutes in ~120 columns: 7.5 s wanted, 10 s columns aligned to a multiple of 10 s.
    assert_eq!(
        window(1_000_003, 1_000_003 + 900_000, 120).layout(),
        Ok((10_000, 1_000_000, 91))
    );
    assert_eq!(window(0, 3_600_000, 60).layout(), Ok((60_000, 0, 60)));
    assert_eq!(window(0, 1, 720).layout(), Ok((1_000, 0, 1)));
    assert_eq!(window(5, 5, 10).layout(), Err(HeatmapWindowError::Empty));
    assert_eq!(
        window(0, MAX_HEATMAP_RANGE_MS + 1, 10).layout(),
        Err(HeatmapWindowError::TooLong)
    );
    assert_eq!(window(0, 10, 0).layout(), Err(HeatmapWindowError::Columns));
    assert_eq!(
        window(0, 10, MAX_HEATMAP_COLUMNS + 1).layout(),
        Err(HeatmapWindowError::Columns)
    );
    // A 31-day range at the coarsest step stays within the column cap.
    let (_, _, count) = window(0, MAX_HEATMAP_RANGE_MS, 1).layout().expect("layout");
    assert!(count <= MAX_HEATMAP_COLUMNS + 1);
}

#[test]
fn heatmap_counts_spans_per_column_and_latency_row_with_slowest_exemplars() {
    let mut store = PulseStore::open_in_memory().expect("open");
    let t0 = 1_764_590_000_000;
    let at = |trace: &str, service: &str, started_at_ms: i64, duration_ms: f64| SpanRecord {
        trace_id: trace.to_owned(),
        span_id: "s".to_owned(),
        parent_span_id: None,
        service: service.to_owned(),
        name: format!("GET /{trace}"),
        status: if duration_ms > 100.0 { "error" } else { "ok" }.to_owned(),
        started_at_ms,
        duration_ms,
        attributes: json!({}),
    };
    store
        .ingest_spans(&[
            at("fast-a", "checkout", t0, 1.024),
            at("fast-b", "checkout", t0 + 1_000, 1.024),
            at("fast-c", "checkout", t0 + 2_000, 1.05), // same row as 1.024 ms
            at("slow", "checkout", t0 + 3_000, 512.0),
            at("next", "checkout", t0 + 10_000, 0.002),
            at("other", "auth", t0 + 4_000, 2048.0),
            at("before", "checkout", t0 - 1, 9.0),
            at("after", "checkout", t0 + 20_000, 9.0), // `to` is exclusive
        ])
        .expect("ingest");

    let window = HeatmapWindow {
        from_ms: t0,
        to_ms: t0 + 20_000,
        columns: 2,
    };
    let q = lumen_pulse_query::parse_query("service:checkout | limit 1").expect("parse");
    let heat = store.latency_heatmap(&q, window).expect("heatmap");
    assert_eq!(
        (heat.start_ms, heat.column_ms, heat.columns),
        (t0, 10_000, 2)
    );
    assert_eq!(heat.rows_per_octave, 8);
    assert_eq!(
        heat.total, 5,
        "`| limit` does not apply; auth and out-of-window spans excluded"
    );
    // Fastest 2 µs (row 8), slowest 512 ms = 2^19 µs... rows from 8 to latency_row(512_000).
    assert_eq!(heat.row_min, 8);
    let slow_row = latency_row(512_000);
    assert_eq!(heat.rows, u32::try_from(slow_row - 8 + 1).expect("rows"));
    assert_eq!(heat.counts.len(), 2 * heat.rows as usize);
    assert_eq!(
        heat.counts.iter().map(|&c| u64::from(c)).sum::<u64>(),
        heat.total
    );
    let cell = |column: u32, us: u64| {
        heat.counts[column as usize * heat.rows as usize
            + usize::try_from(latency_row(us) - heat.row_min).expect("row")]
    };
    assert_eq!(cell(0, 1_024), 3);
    assert_eq!(cell(0, 512_000), 1);
    assert_eq!(cell(1, 2), 1);

    // One exemplar per non-empty cell, column-major and fastest row first; the slowest span of
    // the cell (`fast-c`, 1.05 ms) wins.
    let summary: Vec<(u32, &str, f64)> = heat
        .exemplars
        .iter()
        .map(|e| (e.column, e.trace_id.as_str(), e.duration_ms))
        .collect();
    assert_eq!(
        summary,
        [(0, "fast-c", 1.05), (0, "slow", 512.0), (1, "next", 0.002)]
    );
    let slow = &heat.exemplars[1];
    assert_eq!(
        (
            slow.row,
            slow.status.as_str(),
            slow.name.as_str(),
            slow.started_at_ms
        ),
        (
            u32::try_from(slow_row - 8).expect("row"),
            "error",
            "GET /slow",
            t0 + 3_000
        )
    );

    // Ties keep the latest span; an empty selection has no rows.
    store
        .ingest_spans(&[at("fast-d", "checkout", t0 + 5_000, 1.05)])
        .expect("ingest");
    let heat = store.latency_heatmap(&q, window).expect("heatmap");
    assert_eq!(heat.exemplars[0].trace_id, "fast-d");
    let none = lumen_pulse_query::parse_query("service:nobody").expect("parse");
    let empty = store.latency_heatmap(&none, window).expect("heatmap");
    assert_eq!((empty.rows, empty.row_min, empty.total), (0, 0, 0));
    assert_eq!((empty.counts.len(), empty.exemplars.len()), (0, 0));

    // DSL predicates narrow the matrix exactly like `/api/spans`.
    let errors = lumen_pulse_query::parse_query("status:error duration:>100ms").expect("parse");
    let heat = store.latency_heatmap(&errors, window).expect("heatmap");
    assert_eq!(heat.total, 2, "slow checkout + auth");
}

#[test]
fn heatmap_exemplars_cover_the_slowest_cells_of_each_column() {
    let mut store = PulseStore::open_in_memory().expect("open");
    // 14 spans in one column, each a doubling slower (14 rows 8 apart).
    let spans: Vec<SpanRecord> = (0..14_u32)
        .map(|i| SpanRecord {
            trace_id: format!("t{i}"),
            duration_ms: f64::from(1_u32 << i) / 1_000.0,
            ..span("x", "s", None, 1_000)
        })
        .collect();
    store.ingest_spans(&spans).expect("ingest");
    let window = HeatmapWindow {
        from_ms: 0,
        to_ms: 2_000,
        columns: 1,
    };
    let heat = store
        .latency_heatmap(&lumen_pulse_query::parse_query("").expect("parse"), window)
        .expect("heatmap");
    assert_eq!((heat.total, heat.rows), (14, 13 * 8 + 1));
    let traces: Vec<&str> = heat.exemplars.iter().map(|e| e.trace_id.as_str()).collect();
    assert_eq!(traces.len(), EXEMPLAR_CELLS_PER_COLUMN);
    assert_eq!(
        traces,
        [
            "t4", "t5", "t6", "t7", "t8", "t9", "t10", "t11", "t12", "t13"
        ]
    );
    assert_eq!(heat.exemplars[9].row, heat.rows - 1);
}

/// A live tail that reconnects replays what it missed from these cursors.
#[test]
fn replays_matching_records_after_a_cursor() {
    let mut store = PulseStore::open_in_memory().expect("open");
    assert_eq!(store.max_rowids().expect("max"), (0, 0));
    let spans: Vec<SpanRecord> = (0..6)
        .map(|i| SpanRecord {
            service: if i % 2 == 0 { "checkout" } else { "auth" }.to_owned(),
            ..span(&format!("t{i}"), "s", None, i)
        })
        .collect();
    let span_ids = store.ingest_spans_with_rowids(&spans).expect("ingest");
    assert_eq!(span_ids, [1, 2, 3, 4, 5, 6]);
    let log_ids = store
        .ingest_logs_with_rowids(&[
            log(1, None, "deadline exceeded"),
            log(2, None, "all good"),
            log(3, None, "Deadline-Exceeded again"),
        ])
        .expect("ingest");
    assert_eq!(log_ids, [1, 2, 3]);
    assert_eq!(store.max_rowids().expect("max"), (6, 3));

    let checkout = lumen_pulse_query::parse_query("service:checkout | limit 1").expect("parse");
    let replay = store.spans_after(&checkout, 1, 6, 10).expect("replay");
    let got: Vec<(i64, &str)> = replay
        .records
        .iter()
        .map(|(id, s)| (*id, s.trace_id.as_str()))
        .collect();
    assert_eq!(
        got,
        [(3, "t2"), (5, "t4")],
        "after 1, up to 6, oldest first; | limit ignored"
    );
    assert_eq!(replay.skipped, 0);
    // Only the newest `limit`, with the rest counted.
    let replay = store.spans_after(&checkout, 0, 6, 2).expect("replay");
    assert_eq!(
        replay.records.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [3, 5]
    );
    assert_eq!(replay.skipped, 1);
    // `upto` bounds the replay (records past it stream live).
    let replay = store.spans_after(&checkout, 0, 4, 10).expect("replay");
    assert_eq!(
        replay.records.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [1, 3]
    );

    let phrase = lumen_pulse_query::parse_query(r#""deadline exceeded""#).expect("parse");
    let replay = store.logs_after(&phrase, 0, 3, 10).expect("replay");
    let bodies: Vec<(i64, &str)> = replay
        .records
        .iter()
        .map(|(id, l)| (*id, l.body.as_str()))
        .collect();
    assert_eq!(
        bodies,
        [(1, "deadline exceeded"), (3, "Deadline-Exceeded again")]
    );
    assert_eq!(replay.records[0].1.severity, "INFO");
    assert_eq!(
        store.logs_after(&phrase, 3, 3, 10).expect("replay").records,
        []
    );
}

#[test]
fn migrates_v3_databases_to_v4_with_sourcemaps() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("v3.db");
    {
        let mut store = PulseStore::open(&path).expect("open");
        store
            .ingest_spans(&[span("t1", "s1", None, 5)])
            .expect("ingest span");
        store
            .ingest_logs(&[log(6, Some("t1"), "existing v3 log")])
            .expect("ingest log");
    }
    {
        let conn = Connection::open(&path).expect("db");
        conn.execute_batch("DROP TABLE sourcemaps; PRAGMA user_version = 3;")
            .expect("downgrade to v3");
    }

    let mut store = PulseStore::open(&path).expect("migrate v3 -> v4");
    assert_eq!(store.schema_version().expect("version"), SCHEMA_VERSION);
    assert_eq!(store.counts().expect("counts"), (1, 1, 0));
    assert_eq!(store.sourcemap_count().expect("sm count"), 0);

    let map_v1 = br#"{"version":3,"sources":["a.ts"],"mappings":"AAAA"}"#;
    let map_v2 = br#"{"version":3,"sources":["b.ts"],"mappings":"AAAA"}"#;
    let m1 = store
        .upsert_sourcemap(
            "1.0.0",
            "/assets/app-1.js",
            "app-1.js",
            Some("dbg-1"),
            1_000,
            map_v1,
        )
        .expect("upsert 1");
    let m2 = store
        .upsert_sourcemap(
            "2.0.0",
            "/assets/app-1.js",
            "app-1.js",
            Some("dbg-2"),
            2_000,
            map_v2,
        )
        .expect("upsert 2");
    assert_eq!(store.sourcemap_count().expect("count"), 2);
    assert_eq!(store.list_sourcemaps(None).expect("list all").len(), 2);
    assert_eq!(
        store.list_sourcemaps(Some("1.0.0")).expect("list r1").len(),
        1
    );

    // 1. debug_id wins even if release/path differs.
    let (found, bytes) = store
        .find_sourcemap(Some("2.0.0"), "/other.js", "other.js", Some("dbg-1"))
        .expect("find by debug_id")
        .expect("some");
    assert_eq!(found.id, m1.id);
    assert_eq!(bytes, map_v1);

    // 2. Exact (release, url_path).
    let (found, bytes) = store
        .find_sourcemap(Some("1.0.0"), "/assets/app-1.js", "app-1.js", None)
        .expect("find exact")
        .expect("some");
    assert_eq!(found.id, m1.id);
    assert_eq!(bytes, map_v1);

    // 3. Unambiguous basename fallback inside a release (e.g. deployed under /subpath).
    let (found, bytes) = store
        .find_sourcemap(Some("2.0.0"), "/subpath/assets/app-1.js", "app-1.js", None)
        .expect("find basename")
        .expect("some");
    assert_eq!(found.id, m2.id);
    assert_eq!(bytes, map_v2);

    // 4. Ambiguous global basename (2 releases share app-1.js, no release given) returns None.
    assert!(
        store
            .find_sourcemap(None, "/subpath/assets/app-1.js", "app-1.js", None)
            .expect("ambiguous")
            .is_none()
    );

    // Upsert replaces in place without duplicating.
    let m1_updated = store
        .upsert_sourcemap("1.0.0", "/assets/app-1.js", "app-1.js", None, 3_000, map_v2)
        .expect("replace");
    assert_eq!(m1_updated.id, m1.id);
    assert_eq!(store.sourcemap_count().expect("count"), 2);

    // Retention pruning does NOT remove source maps.
    store.prune_older_than(i64::MAX).expect("prune");
    assert_eq!(store.sourcemap_count().expect("preserved"), 2);

    // Delete works and returns false on second attempt.
    assert!(store.delete_sourcemap(m1.id).expect("delete"));
    assert!(!store.delete_sourcemap(m1.id).expect("delete again"));
    assert_eq!(store.sourcemap_count().expect("count after del"), 1);
}

#[test]
fn large_batches_keep_each_records_own_attributes() {
    // Enough records for every compression thread, in uneven chunks.
    let count = MAX_COMPRESSORS * RECORDS_PER_COMPRESSOR + 7;
    let spans: Vec<SpanRecord> = (0..count)
        .map(|i| SpanRecord {
            attributes: json!({ "seq": i, "path": format!("/items/{}", i * 31) }),
            ..span("t", &format!("{i:016x}"), None, i as i64)
        })
        .collect();
    let logs: Vec<LogRecord> = (0..count)
        .map(|i| LogRecord {
            attributes: json!({ "seq": i }),
            ..log(i as i64, None, "bulk")
        })
        .collect();
    let mut store = PulseStore::open_in_memory().expect("open");
    store.ingest_spans(&spans).expect("spans");
    store.ingest_logs(&logs).expect("logs");

    let mut stored = store.query_spans("| limit 10000").expect("query spans");
    stored.reverse();
    assert_eq!(stored, spans);
    let stored = store.query_logs_dsl("| limit 10000").expect("query logs");
    let seqs: Vec<i64> = stored
        .iter()
        .rev()
        .filter_map(|l| l.attributes["seq"].as_i64())
        .collect();
    assert_eq!(seqs, (0..count as i64).collect::<Vec<_>>());
}

#[test]
fn a_file_backed_store_checkpoints_in_the_background_and_reopens_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("pulse.db");
    let mut store = PulseStore::open(&path).expect("open");
    assert!(store.checkpointer.is_some());
    for batch in 0..20 {
        let spans: Vec<SpanRecord> = (0..500)
            .map(|i| span(&format!("t{batch}"), &format!("{i:016x}"), None, i))
            .collect();
        store.ingest_spans(&spans).expect("ingest");
    }
    drop(store);
    assert!(!dir.path().join("pulse.db-wal").exists());
    let store = PulseStore::open(&path).expect("reopen");
    assert_eq!(store.counts().expect("counts"), (10_000, 0, 0));
    let memory = PulseStore::open_in_memory().expect("memory");
    assert!(memory.checkpointer.is_none());
}

#[test]
fn migrates_v4_databases_to_v5_with_a_stable_database_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("v4.db");
    {
        let mut store = PulseStore::open(&path).expect("open");
        store
            .ingest_spans(&[span("t1", "s1", None, 5)])
            .expect("ingest span");
        store
            .ingest_logs(&[log(6, Some("t1"), "existing v4 log")])
            .expect("ingest log");
    }
    Connection::open(&path)
        .expect("db")
        .execute_batch("DROP TABLE meta; PRAGMA user_version = 4;")
        .expect("downgrade to v4");

    let mut store = PulseStore::open(&path).expect("migrate v4 -> v5");
    assert_eq!(store.schema_version().expect("version"), SCHEMA_VERSION);
    assert_eq!(store.counts().expect("counts"), (1, 1, 0));
    assert_eq!(store.max_rowids().expect("max"), (1, 1));
    let rowids = store
        .ingest_spans_with_rowids(&[span("t1", "s2", Some("s1"), 7)])
        .expect("ingest");
    assert_eq!(rowids, [2]);

    let id = store.database_id().expect("id");
    assert_eq!(id.len(), 28);
    assert!(id.bytes().all(|b| b.is_ascii_hexdigit()), "{id}");
    drop(store);
    let store = PulseStore::open(&path).expect("reopen");
    assert_eq!(store.database_id().expect("id"), id);
    let other = PulseStore::open_in_memory().expect("other");
    assert_ne!(other.database_id().expect("id"), id);
}

#[test]
fn latency_rows_equal_the_logarithm() {
    let by_logarithm = |us: u64| (8.0 * (us as f64).log2()).floor() as i32;
    for us in 1..=200_000 {
        assert_eq!(latency_row(us), by_logarithm(us), "{us}");
    }
    // Both sides of every row edge, up to 13 days.
    for row in 0..320 {
        let edge = row_lower_us(row).ceil() as u64;
        for us in edge.saturating_sub(1).max(1)..=edge + 1 {
            assert_eq!(latency_row(us), by_logarithm(us), "{us}");
        }
    }
}
