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
        duration_ms: 10,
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
    assert_eq!(matched_logs[0].attributes["attempt"], 3);

    let rollups = store
        .compute_latency_rollups(Some("checkout"), None)
        .expect("rollups");
    assert_eq!(rollups.len(), 1);
    assert_eq!(rollups[0].total_count, 2);
    assert_eq!(rollups[0].error_count, 1);
    assert_eq!(rollups[0].p50_ms, 45);
    assert_eq!(rollups[0].p95_ms, 380, "p95 of two spans is the slower one");
    assert_eq!(rollups[0].max_ms, 380);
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
            s.duration_ms = (d * 61) % 100 + 1;
            s
        })
        .collect();
    let mut other = span("t", "b1", None, base + 500);
    other.service = "catalog".to_owned();
    other.duration_ms = 7;
    spans.push(other);
    let mut next_bucket = span("t", "c1", None, base + ROLLUP_BUCKET_MS);
    next_bucket.duration_ms = 3;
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
    assert_eq!((first.p50_ms, first.p95_ms, first.max_ms), (7, 7, 7));

    let checkout = &rollups[1];
    assert_eq!(checkout.service, "checkout");
    assert_eq!(checkout.total_count, 100);
    assert_eq!(checkout.error_count, 0);
    assert_eq!(
        (checkout.p50_ms, checkout.p95_ms, checkout.max_ms),
        (50, 95, 100)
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
        (50, 95, 100)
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
    let twenty: Vec<u32> = (1..=20).collect();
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
            },
            RumBeacon {
                timestamp_ms: 5_000,
                route: "/".to_owned(),
                metric: "LCP".to_owned(),
                value: 2.0,
                error_message: None,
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

    let rollup =
        serde_json::to_value(summarize_bucket(0, "s".to_owned(), &[1, 2], 0)).expect("rollup json");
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
