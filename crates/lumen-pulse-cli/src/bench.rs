//! `lumen-pulse bench`: measures the `docs/design.md` §5 server gates and fails if any is missed.
//!
//! Run it from a release build (`cargo run --release -p lumen-pulse -- bench`); debug builds are
//! an order of magnitude slower and will not meet the targets.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use lumen_pulse_storage::{LogRecord, PulseStore, SpanRecord, StorageError};
use serde_json::json;

pub const SPAN_BATCH: usize = 5_000;
pub const SPAN_GATE_PER_SEC: f64 = 50_000.0;
pub const FTS_GATE_P95_MS: f64 = 8.0;
pub const RSS_GATE_KIB: u64 = 25 * 1024;

#[derive(Debug, Clone)]
pub struct BenchOptions {
    pub span_batches: usize,
    pub log_rows: usize,
    pub fts_queries: usize,
    pub measure_rss: bool,
}

struct Gate {
    name: &'static str,
    workload: String,
    measured: String,
    target: String,
    passed: bool,
}

/// Runs every gate in a fresh temporary directory and prints a Markdown table.
/// Returns `Ok(true)` when all gates pass.
pub fn run(options: &BenchOptions) -> Result<bool, Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut gates = vec![span_ingestion(
        &dir.path().join("spans.db"),
        options.span_batches,
    )?];
    gates.push(fts_log_filter(
        &dir.path().join("logs.db"),
        options.log_rows,
        options.fts_queries,
    )?);
    if options.measure_rss {
        gates.push(idle_rss(&dir.path().join("idle.db"))?);
    }

    println!("| Gate | Workload | Measured | Target | Result |");
    println!("| --- | --- | --- | --- | --- |");
    for gate in &gates {
        println!(
            "| {} | {} | {} | {} | {} |",
            gate.name,
            gate.workload,
            gate.measured,
            gate.target,
            if gate.passed { "PASS" } else { "FAIL" }
        );
    }
    Ok(gates.iter().all(|g| g.passed))
}

fn span_ingestion(db: &Path, batches: usize) -> Result<Gate, StorageError> {
    let mut store = PulseStore::open(db)?;
    let services = ["checkout", "catalog", "payments", "frontend", "auth"];
    let make_batch = |batch: usize| -> Vec<SpanRecord> {
        (0..SPAN_BATCH)
            .map(|i| {
                let n = batch * SPAN_BATCH + i;
                SpanRecord {
                    trace_id: format!("{:032x}", n / 4),
                    span_id: format!("{n:016x}"),
                    parent_span_id: (!n.is_multiple_of(4)).then(|| format!("{:016x}", n - n % 4)),
                    service: services[n % services.len()].to_owned(),
                    name: format!("GET /api/items/{}", n % 50),
                    status: if n.is_multiple_of(97) { "error" } else { "ok" }.to_owned(),
                    started_at_ms: 1_764_590_000_000 + n as i64,
                    duration_ms: (n % 400) as u32,
                    attributes: json!({
                        "http.response.status_code": 200,
                        "http.route": "/api/items/{id}",
                        "net.peer.name": "catalog.internal",
                        "otel.span.kind": "server",
                    }),
                }
            })
            .collect()
    };
    // Warm-up batch (schema pages, statement cache) is excluded from the measurement.
    store.ingest_spans(&make_batch(batches))?;
    let prepared: Vec<Vec<SpanRecord>> = (0..batches).map(make_batch).collect();
    let started = Instant::now();
    for batch in &prepared {
        store.ingest_spans(batch)?;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let rate = (batches * SPAN_BATCH) as f64 / elapsed;
    Ok(Gate {
        name: "Batch span ingestion",
        workload: format!("{batches} x {SPAN_BATCH}-span transactions, file-backed WAL"),
        measured: format!("{rate:.0} spans/sec"),
        target: format!(">= {SPAN_GATE_PER_SEC:.0} spans/sec"),
        passed: rate >= SPAN_GATE_PER_SEC,
    })
}

const WORDS: [&str; 24] = [
    "request",
    "handled",
    "cache",
    "miss",
    "hit",
    "user",
    "session",
    "refreshed",
    "order",
    "created",
    "inventory",
    "reserved",
    "query",
    "planner",
    "index",
    "scan",
    "worker",
    "queue",
    "retry",
    "scheduled",
    "connection",
    "pool",
    "acquired",
    "released",
];
const SERVICES: [&str; 8] = [
    "checkout", "catalog", "payments", "frontend", "auth", "search", "email", "billing",
];
/// Selective phrases planted in ~0.02% of rows each, across every service.
const NEEDLES: [&str; 4] = [
    "deadline exceeded",
    "card declined",
    "replica lag",
    "token expired",
];

fn fts_log_filter(db: &Path, rows: usize, queries: usize) -> Result<Gate, StorageError> {
    const CHUNK: usize = 50_000;
    let mut store = PulseStore::open(db)?;
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut written = 0;
    while written < rows {
        let n = CHUNK.min(rows - written);
        let chunk: Vec<LogRecord> = (0..n)
            .map(|i| {
                let id = written + i;
                let mut body = String::with_capacity(64);
                for w in 0..8 {
                    if w > 0 {
                        body.push(' ');
                    }
                    body.push_str(WORDS[(next() % WORDS.len() as u64) as usize]);
                }
                if next() % 5_000 == 0 {
                    body.push(' ');
                    body.push_str(NEEDLES[(next() % NEEDLES.len() as u64) as usize]);
                }
                LogRecord {
                    timestamp_ms: 1_764_590_000_000 + id as i64,
                    service: SERVICES[id % SERVICES.len()].to_owned(),
                    severity: if id % 50 == 0 { "ERROR" } else { "INFO" }.to_owned(),
                    trace_id: None,
                    body,
                    attributes: json!({ "seq": id }),
                }
            })
            .collect();
        store.ingest_logs(&chunk)?;
        written += n;
    }

    let mut timings = Vec::with_capacity(queries);
    let mut matched = 0_usize;
    for q in 0..queries {
        let dsl = format!(
            "service:{} \"{}\"",
            SERVICES[q % SERVICES.len()],
            NEEDLES[q % NEEDLES.len()]
        );
        let started = Instant::now();
        matched += store.query_logs_dsl(&dsl)?.len();
        timings.push(started.elapsed().as_secs_f64() * 1_000.0);
    }
    timings.sort_by(f64::total_cmp);
    let p95 = percentile(&timings, 95);
    Ok(Gate {
        name: "FTS5 + service log filter",
        workload: format!(
            "{rows} log rows, {queries} selective 2-word phrase queries ({matched} hits)"
        ),
        measured: format!("p95 {p95:.2} ms (p50 {:.2} ms)", percentile(&timings, 50)),
        target: format!("p95 <= {FTS_GATE_P95_MS} ms"),
        passed: p95 <= FTS_GATE_P95_MS && matched > 0,
    })
}

fn percentile(sorted: &[f64], pct: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (pct * sorted.len()).div_ceil(100).max(1);
    sorted[rank.min(sorted.len()) - 1]
}

/// Kills the child server even when the measurement bails out early.
struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn idle_rss(db: &Path) -> Result<Gate, Box<dyn std::error::Error>> {
    let exe = std::env::current_exe()?;
    let mut child = ChildGuard(
        Command::new(exe)
            .args(["serve", "--listen", "127.0.0.1:0", "--db"])
            .arg(db)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?,
    );
    let stdout = child.0.stdout.take().ok_or("server stdout unavailable")?;
    let mut line = String::new();
    BufReader::new(stdout).read_line(&mut line)?;
    let addr = line
        .trim()
        .rsplit("http://")
        .next()
        .filter(|a| !a.is_empty())
        .ok_or_else(|| format!("unexpected server banner `{}`", line.trim()))?
        .to_owned();

    // One request warms the WAL connection and the HTTP stack before measuring idle RSS.
    let mut stream = TcpStream::connect(&addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.write_all(b"GET /healthz HTTP/1.1\r\nHost: bench\r\nConnection: close\r\n\r\n")?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    if !response.starts_with("HTTP/1.1 200") {
        return Err(format!("healthz failed: {response}").into());
    }
    std::thread::sleep(Duration::from_secs(2));

    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &child.0.id().to_string()])
        .output()?;
    let rss_kib: u64 = String::from_utf8_lossy(&output.stdout).trim().parse()?;
    Ok(Gate {
        name: "Idle memory footprint",
        workload: "`lumen-pulse serve` after one request, warm WAL connection".to_owned(),
        measured: format!("{:.1} MiB RSS", rss_kib as f64 / 1024.0),
        target: format!("<= {} MiB RSS", RSS_GATE_KIB / 1024),
        passed: rss_kib <= RSS_GATE_KIB,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gates_run_end_to_end_on_a_tiny_workload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spans = span_ingestion(&dir.path().join("s.db"), 1).expect("spans");
        assert!(spans.measured.ends_with("spans/sec"));
        let logs = fts_log_filter(&dir.path().join("l.db"), 40_000, 8).expect("logs");
        assert!(logs.workload.contains("40000 log rows"));
        assert!(
            !logs.workload.contains("(0 hits)"),
            "needles must be planted"
        );
    }

    #[test]
    fn percentile_is_nearest_rank() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert!((percentile(&v, 95) - 95.0).abs() < f64::EPSILON);
        assert!((percentile(&[], 95)).abs() < f64::EPSILON);
    }
}
