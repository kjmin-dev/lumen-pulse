//! Deterministic synthetic telemetry for `lumen-pulse seed` and the console demo.

use std::fmt::Write as _;

use lumen_pulse_storage::{LogRecord, PulseStore, RumBeacon, SpanRecord, StorageError};
use serde_json::json;

/// How far back seeded traces reach, so they land inside the console's default time window.
pub const SEED_WINDOW_MS: i64 = 15 * 60 * 1_000;
const TRACE_COUNT: u32 = 240;

/// Rows written by [`seed_demo_data`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeedSummary {
    pub spans: usize,
    pub logs: usize,
    pub rum_events: usize,
}

/// Small deterministic PRNG (SplitMix64) so seeded data is identical on every run.
struct SplitMix(u64);

impl SplitMix {
    const fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn hex(&mut self, bytes: usize) -> String {
        let mut out = String::with_capacity(bytes * 2);
        while out.len() < bytes * 2 {
            let _ = write!(out, "{:016x}", self.next());
        }
        out.truncate(bytes * 2);
        out
    }
}

struct Route {
    service: &'static str,
    name: &'static str,
    base_ms: u64,
    error_per_mille: u64,
    downstream: &'static [(&'static str, &'static str, u64)],
}

const ROUTES: [Route; 4] = [
    Route {
        service: "checkout",
        name: "POST /api/orders",
        base_ms: 60,
        error_per_mille: 80,
        downstream: &[
            ("catalog", "GET /internal/stock", 12),
            ("payments", "POST /v1/charges", 35),
        ],
    },
    Route {
        service: "checkout",
        name: "POST /api/coupons/verify",
        base_ms: 20,
        error_per_mille: 10,
        downstream: &[("catalog", "SELECT coupons", 4)],
    },
    Route {
        service: "catalog",
        name: "GET /api/items",
        base_ms: 15,
        error_per_mille: 5,
        downstream: &[("catalog", "SELECT items", 3)],
    },
    Route {
        service: "frontend",
        name: "GET /checkout",
        base_ms: 30,
        error_per_mille: 15,
        downstream: &[("checkout", "POST /api/orders", 60)],
    },
];

/// Seeds parent/child traces across four services over the last 15 minutes, error logs
/// correlated by `trace_id`, uncorrelated background logs, and Web Vitals beacons.
pub fn seed_demo_data(store: &mut PulseStore, now_ms: i64) -> Result<SeedSummary, StorageError> {
    let mut rng = SplitMix(0x0005_eed1_u64);
    let mut spans = Vec::new();
    let mut logs = Vec::new();
    let start_ms = now_ms - SEED_WINDOW_MS;

    for i in 0..TRACE_COUNT {
        let route = &ROUTES[rng.below(ROUTES.len() as u64) as usize];
        let trace_id = rng.hex(16);
        let root_id = rng.hex(8);
        let started_at_ms = start_ms
            + i64::from(i) * SEED_WINDOW_MS / i64::from(TRACE_COUNT)
            + rng.below(2_000) as i64;
        let is_error = rng.below(1_000) < route.error_per_mille;
        // Long-tail latency: most requests near base, ~5% 5-10x slower, errors slowest.
        let tail = if is_error {
            6 + rng.below(6)
        } else if rng.below(100) < 5 {
            4 + rng.below(6)
        } else {
            1
        };
        let mut cursor_ms = started_at_ms + 1 + rng.below(3) as i64;
        let mut child_total = 0_u64;

        for (child_index, (service, name, base)) in route.downstream.iter().enumerate() {
            let child_ms = base + rng.below(base / 2 + 1) * tail;
            let child_error = is_error && child_index + 1 == route.downstream.len();
            spans.push(SpanRecord {
                trace_id: trace_id.clone(),
                span_id: rng.hex(8),
                parent_span_id: Some(root_id.clone()),
                service: (*service).to_owned(),
                name: (*name).to_owned(),
                status: if child_error { "error" } else { "ok" }.to_owned(),
                started_at_ms: cursor_ms,
                duration_ms: child_ms as f64,
                attributes: json!({ "otel.span.kind": "client" }),
            });
            cursor_ms += child_ms as i64 + rng.below(3) as i64;
            child_total += child_ms;
        }

        let children_end_ms = (cursor_ms - started_at_ms) as u64;
        let duration_ms = (route.base_ms + rng.below(route.base_ms) * tail)
            .max(child_total.max(children_end_ms) + 1);
        spans.push(SpanRecord {
            trace_id: trace_id.clone(),
            span_id: root_id.clone(),
            parent_span_id: None,
            service: route.service.to_owned(),
            name: route.name.to_owned(),
            status: if is_error { "error" } else { "ok" }.to_owned(),
            started_at_ms,
            duration_ms: duration_ms as f64,
            attributes: json!({
                "http.response.status_code": if is_error { 504 } else { 200 },
                "http.route": route.name.split_once(' ').map_or(route.name, |(_, r)| r),
                "otel.span.kind": "server",
            }),
        });

        if is_error {
            logs.push(LogRecord {
                timestamp_ms: started_at_ms + duration_ms as i64 - 1,
                service: route.service.to_owned(),
                severity: "ERROR".to_owned(),
                trace_id: Some(trace_id.clone()),
                body: format!(
                    "upstream deadline exceeded after {duration_ms}ms on {}",
                    route.name
                ),
                attributes: json!({ "attempt": 1 + rng.below(3), "otel.span_id": root_id }),
            });
        }
        if i % 4 == 0 {
            logs.push(LogRecord {
                timestamp_ms: started_at_ms + 1,
                service: route.service.to_owned(),
                severity: "INFO".to_owned(),
                trace_id: Some(trace_id),
                body: format!("handled {} in {duration_ms}ms", route.name),
                attributes: json!({}),
            });
        }
        if i % 30 == 0 {
            logs.push(LogRecord {
                timestamp_ms: started_at_ms,
                service: "catalog".to_owned(),
                severity: "WARN".to_owned(),
                trace_id: None,
                body: "sqlite wal checkpoint took longer than expected".to_owned(),
                attributes: json!({ "pages": 512 + rng.below(512) }),
            });
        }
    }

    let rum: Vec<RumBeacon> = (0..60_i64)
        .map(|i| {
            let (metric, value) = match i % 4 {
                0 => ("LCP", 900.0 + rng.below(1_800) as f64),
                1 => ("INP", 40.0 + rng.below(220) as f64),
                2 => ("CLS", rng.below(30) as f64 / 100.0),
                _ => ("TTFB", 80.0 + rng.below(400) as f64),
            };
            RumBeacon {
                timestamp_ms: start_ms + i * SEED_WINDOW_MS / 60,
                route: if i % 3 == 0 { "/checkout" } else { "/" }.to_owned(),
                metric: metric.to_owned(),
                value,
                error_message: None,
                error_stack: None,
                trace_id: None,
                release: None,
                service: None,
            }
        })
        .collect();

    Ok(SeedSummary {
        spans: store.ingest_spans(&spans)?,
        logs: store.ingest_logs(&logs)?,
        rum_events: store.ingest_rum(&rum)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_764_590_000_000;

    #[test]
    fn seed_is_deterministic_and_queryable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut store = PulseStore::open(dir.path().join("pulse.db")).expect("open");
        let summary = seed_demo_data(&mut store, NOW).expect("seed");
        assert!(summary.spans > 500 && summary.logs > 60 && summary.rum_events == 60);

        let mut again = PulseStore::open_in_memory().expect("open");
        assert_eq!(seed_demo_data(&mut again, NOW).expect("reseed"), summary);

        let slow_errors = store
            .query_spans("service:checkout status:error duration:>200ms")
            .expect("query");
        assert_ne!(slow_errors.len(), 0);
        assert!(
            slow_errors
                .iter()
                .all(|s| s.status == "error" && s.duration_ms > 200.0)
        );

        // Every error root has a correlated ERROR log reachable through its trace.
        let root = slow_errors
            .iter()
            .find(|s| s.parent_span_id.is_none())
            .expect("error root span");
        let trace = store.get_trace(&root.trace_id).expect("trace");
        assert!(trace.spans.len() >= 2);
        assert!(trace.logs.iter().any(|l| l.severity == "ERROR"));
        assert!(
            trace
                .spans
                .iter()
                .filter(|s| s.span_id != root.span_id)
                .all(|s| s.parent_span_id.as_deref() == Some(root.span_id.as_str()))
        );

        let fts = store
            .query_logs_dsl(r#"level:error "deadline exceeded""#)
            .expect("fts");
        assert_ne!(fts.len(), 0);

        let rollups = store
            .compute_latency_rollups(None, Some(NOW - SEED_WINDOW_MS))
            .expect("rollups");
        assert!(rollups.len() > 50);
        assert!(
            rollups
                .iter()
                .all(|b| b.p50_ms <= b.p95_ms && b.p95_ms <= b.max_ms)
        );
    }
}
