//! `lumen-pulse bench`: measures the `docs/design.md` §5 server gates and fails if any is missed.
//!
//! Run it from a release build (`cargo run --release -p lumen-pulse -- bench`); debug builds are
//! an order of magnitude slower and will not meet the targets.

use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use lumen_pulse_storage::{
    HeatmapWindow, LogRecord, PulseStore, SpanRecord, StorageError, database_disk_bytes,
};
use serde_json::json;

pub const SPAN_BATCH: usize = 5_000;
pub const SPAN_GATE_PER_SEC: f64 = 50_000.0;
pub const FTS_GATE_P95_MS: f64 = 8.0;
pub const RSS_GATE_KIB: u64 = 25 * 1024;
/// Live-tail load: total ingested events per second (spans + logs, half of them matching).
pub const TAIL_LOAD_PER_SEC: usize = 2_000;
/// Live-tail gate: p99 ingest-to-stream latency.
pub const TAIL_GATE_P99_MS: f64 = 25.0;
/// Latency-heatmap gate: p95 of `GET /api/heatmap`'s computation over an hour of spans.
pub const HEATMAP_GATE_P95_MS: f64 = 250.0;
/// Disk-ring gate: `--max-disk-gb` in bytes, and how far disk use may go past it.
pub const RING_MAX_BYTES: u64 = 150_000_000;
pub const RING_GATE_OVERSHOOT_PCT: f64 = 5.0;
/// Heatmap computations timed (half unfiltered, half `service:` filtered).
const HEATMAP_RUNS: usize = 20;

#[derive(Debug, Clone)]
pub struct BenchOptions {
    pub span_batches: usize,
    pub log_rows: usize,
    pub fts_queries: usize,
    pub measure_rss: bool,
    /// Seconds of live-tail load; 0 skips the gate.
    pub tail_seconds: u64,
    /// Spans over one hour for the latency-heatmap gate; 0 skips it.
    pub heatmap_spans: usize,
    /// Events over seven days for the disk-ring gate; 0 skips it.
    pub ring_events: usize,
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
    let path = |name: &str| dir.path().join(name);
    // The gates that write are timed first, on an otherwise idle machine and disk.
    let mut gates = vec![span_ingestion(&path("spans.db"), options.span_batches)?];
    if options.tail_seconds > 0 {
        gates.push(live_tail(
            &path("tail.db"),
            Duration::from_secs(options.tail_seconds),
        )?);
    }
    // Loading the query gates' million-row databases is not measured, so they load side by side,
    // next to the gates that measure disk and memory use rather than speed. Queries are then
    // timed one gate after the other.
    let (logs_db, heatmap_db, idle_db) = (path("logs.db"), path("heatmap.db"), path("idle.db"));
    let ring_db = path("ring.db");
    let (logs, heatmap, ring, idle) = std::thread::scope(|scope| {
        let logs = scope.spawn(|| load_logs(&logs_db, options.log_rows));
        let heatmap = scope.spawn(|| {
            (options.heatmap_spans > 0)
                .then(|| load_heatmap_spans(&heatmap_db, options.heatmap_spans))
                .transpose()
        });
        let ring = scope.spawn(|| {
            (options.ring_events > 0)
                .then(|| disk_ring(&ring_db, options.ring_events))
                .transpose()
                .map_err(|err| err.to_string())
        });
        let idle = options
            .measure_rss
            .then(|| idle_rss(&idle_db))
            .transpose()
            .map_err(|err| err.to_string());
        (logs.join(), heatmap.join(), ring.join(), idle)
    });
    let logs = logs.map_err(|_| "loading logs panicked")??;
    gates.push(fts_log_filter(
        &logs,
        options.log_rows,
        options.fts_queries,
    )?);
    drop(logs);
    if let Some(spans) = heatmap.map_err(|_| "loading heatmap spans panicked")?? {
        gates.push(latency_heatmap(&spans, options.heatmap_spans)?);
    }
    gates.extend(ring.map_err(|_| "the disk ring panicked")??);
    gates.extend(idle?);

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
                    duration_ms: (n % 400) as f64,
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

fn load_logs(db: &Path, rows: usize) -> Result<PulseStore, StorageError> {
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
    Ok(store)
}

fn fts_log_filter(store: &PulseStore, rows: usize, queries: usize) -> Result<Gate, StorageError> {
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

const HOUR_MS: i64 = 3_600_000;
const T0: i64 = 1_764_590_000_000;

/// One hour of `spans` spans across five services for [`latency_heatmap`].
fn load_heatmap_spans(db: &Path, spans: usize) -> Result<PulseStore, StorageError> {
    let mut store = PulseStore::open(db)?;
    let services = ["checkout", "catalog", "payments", "frontend", "auth"];
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for chunk in 0..spans.div_ceil(SPAN_BATCH) {
        let batch: Vec<SpanRecord> = (chunk * SPAN_BATCH..((chunk + 1) * SPAN_BATCH).min(spans))
            .map(|n| {
                // Log-uniform latencies from 50 µs to ~3 s, plus a slow tail on one route.
                let r = next();
                let exponent = 4.0 + (r % 10_000) as f64 / 10_000.0 * 7.0;
                let mut duration_ms = 10_f64.powf(exponent) / 200_000.0;
                if n % 1_000 == 0 {
                    duration_ms *= 20.0;
                }
                SpanRecord {
                    trace_id: format!("{:032x}", n / 4),
                    span_id: format!("{n:016x}"),
                    parent_span_id: None,
                    service: services[n % services.len()].to_owned(),
                    name: format!("GET /api/items/{}", n % 50),
                    status: if n.is_multiple_of(97) { "error" } else { "ok" }.to_owned(),
                    started_at_ms: T0 + (n as i64 * HOUR_MS) / spans as i64,
                    duration_ms,
                    attributes: json!({}),
                }
            })
            .collect();
        store.ingest_spans(&batch)?;
    }
    Ok(store)
}

/// `GET /api/heatmap` over one hour of spans (120 columns of 30 s): the whole hour, and one of
/// five services, timed on the storage call the route makes.
fn latency_heatmap(store: &PulseStore, spans: usize) -> Result<Gate, Box<dyn std::error::Error>> {
    let window = HeatmapWindow {
        from_ms: T0,
        to_ms: T0 + HOUR_MS,
        columns: 120,
    };
    let all = lumen_pulse_query::parse_query("")?;
    let one = lumen_pulse_query::parse_query("service:payments")?;
    // Warm-up (page cache, statement cache) is excluded.
    let warm = store.latency_heatmap(&all, window)?;
    let mut timings = Vec::with_capacity(HEATMAP_RUNS);
    let mut cells = 0;
    for run in 0..HEATMAP_RUNS {
        let query = if run % 2 == 0 { &all } else { &one };
        let started = Instant::now();
        let heat = store.latency_heatmap(query, window)?;
        timings.push(started.elapsed().as_secs_f64() * 1_000.0);
        cells = cells.max(heat.exemplars.len());
    }
    timings.sort_by(f64::total_cmp);
    let p95 = percentile(&timings, 95);
    Ok(Gate {
        name: "Latency heatmap",
        workload: format!(
            "{} spans over 1h, file-backed WAL; 120 columns x {} rows ({cells} exemplars), all and one service",
            warm.total, warm.rows
        ),
        measured: format!("p95 {p95:.1} ms (p50 {:.1} ms)", percentile(&timings, 50)),
        target: format!("p95 <= {HEATMAP_GATE_P95_MS} ms"),
        passed: warm.total == spans as u64 && p95 <= HEATMAP_GATE_P95_MS,
    })
}

/// 1 KiB of hex digits: the attributes of a typical instrumented request, which deflate to half.
fn random_hex(next: &mut impl FnMut() -> u64) -> String {
    let mut hex = String::with_capacity(1_024);
    for _ in 0..64 {
        let _ = write!(hex, "{:016x}", next());
    }
    hex
}

/// Seven days of telemetry (one batch of spans and one of logs per step, timestamps spread evenly)
/// into a store limited to [`RING_MAX_BYTES`], with `serve`'s retention running next to it. Disk
/// use is measured from the outside after every step.
fn disk_ring(db: &Path, events: usize) -> Result<Gate, Box<dyn std::error::Error>> {
    const DAYS: i64 = 7;
    const STEP_EVENTS: usize = 200;
    let steps = events.div_ceil(STEP_EVENTS * 2).max(1);
    let started = Instant::now();
    let step_ms = DAYS * 24 * HOUR_MS / steps as i64;
    let mut store = PulseStore::open(db)?;
    store.set_max_disk_bytes(Some(RING_MAX_BYTES))?;
    let store = std::sync::Mutex::new(store);
    let done = std::sync::atomic::AtomicBool::new(false);
    let lock = || store.lock().map_err(|_| "store lock poisoned".to_owned());

    let ingest = || -> Result<(u64, u64), String> {
        let (mut peak, mut low) = (0, u64::MAX);
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for step in 0..steps {
            let at = |i: usize| T0 + step as i64 * step_ms + i as i64;
            let trace = |n: u64| format!("{n:016x}{:016x}", n.rotate_left(17));
            let traces: Vec<u64> = (0..STEP_EVENTS.div_ceil(4)).map(|_| next()).collect();
            let spans: Vec<SpanRecord> = (0..STEP_EVENTS)
                .map(|i| SpanRecord {
                    trace_id: trace(traces[i / 4]),
                    span_id: format!("{:016x}", next()),
                    parent_span_id: None,
                    service: SERVICES[i % SERVICES.len()].to_owned(),
                    name: format!("GET /api/items/{}", i % 50),
                    status: "ok".to_owned(),
                    started_at_ms: at(i),
                    duration_ms: (next() % 400) as f64,
                    attributes: json!({ "http.route": "/api/items/{id}", "payload": random_hex(&mut next) }),
                })
                .collect();
            let logs: Vec<LogRecord> = (0..STEP_EVENTS)
                .map(|i| LogRecord {
                    timestamp_ms: at(i),
                    service: SERVICES[i % SERVICES.len()].to_owned(),
                    severity: "INFO".to_owned(),
                    trace_id: Some(trace(traces[i / 4])),
                    body: (0..8)
                        .map(|_| WORDS[(next() % WORDS.len() as u64) as usize])
                        .collect::<Vec<_>>()
                        .join(" "),
                    attributes: json!({ "payload": random_hex(&mut next) }),
                })
                .collect();
            lock()?.ingest_spans(&spans).map_err(|e| e.to_string())?;
            lock()?.ingest_logs(&logs).map_err(|e| e.to_string())?;
            let used = database_disk_bytes(db);
            peak = peak.max(used);
            // The ring has filled up once the first half is written.
            if step > steps / 2 {
                low = low.min(used);
            }
        }
        Ok((peak, low))
    };
    let (outcome, retention) = std::thread::scope(|scope| {
        let retention = scope.spawn(|| -> Result<(), String> {
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                crate::maintenance::prune(&store, None)?;
                std::thread::sleep(crate::maintenance::DISK_CHECK_EVERY);
            }
            Ok(())
        });
        let outcome = ingest();
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        (outcome, retention.join())
    });
    retention.map_err(|_| "retention panicked")??;
    let (peak, low) = outcome?;
    let (spans, logs, _) = lock()?.counts()?;
    let pct = |bytes: u64| bytes as f64 / RING_MAX_BYTES as f64 * 100.0;
    let written = steps * STEP_EVENTS;
    Ok(Gate {
        name: "Disk ring",
        workload: format!(
            "7 days of synthetic telemetry in {steps} steps ({written} spans, {written} logs) with a {} MB limit",
            RING_MAX_BYTES / 1_000_000
        ),
        measured: format!(
            "peak {:.1}%, never below {:.1}% once full; newest {spans} spans and {logs} logs kept ({:.0} s)",
            pct(peak),
            pct(low),
            started.elapsed().as_secs_f64()
        ),
        target: format!(
            "peak <= {:.0}% of the limit",
            100.0 + RING_GATE_OVERSHOOT_PCT
        ),
        // The limit must have been reached, and must not cost more telemetry than needed.
        passed: pct(peak) <= 100.0 + RING_GATE_OVERSHOOT_PCT
            && pct(low) >= 90.0
            && (spans as usize) < written,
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

/// Batches per second per signal; each batch carries `BATCH_RECORDS` records.
const TAIL_TICKS_PER_SEC: usize = 100;
const TAIL_BATCH_RECORDS: usize = TAIL_LOAD_PER_SEC / 2 / TAIL_TICKS_PER_SEC;
const TAIL_SERVICE: &str = "tail-bench";

/// Ingest-to-stream latency of `/api/tail` under `TAIL_LOAD_PER_SEC` events/sec: a subscriber
/// for `service:tail-bench tail` receives every matching span and log (half the load; the other
/// half is filtered out; the text term puts every matching log body through the FTS5 tokenizer) while the same server writes everything to a file-backed WAL store. Latency
/// runs from just before a batch's `POST` is written to when its SSE frame is parsed.
fn live_tail(db: &Path, load_for: Duration) -> Result<Gate, Box<dyn std::error::Error>> {
    let store = std::sync::Arc::new(std::sync::Mutex::new(PulseStore::open(db)?));
    // Same runtime shape as `lumen-pulse serve`.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .enable_all()
        .build()?;
    let outcome = runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(crate::server::serve(listener, store, async {
            let _ = stopped.await;
        }));
        let result = drive_tail_load(addr, load_for).await;
        let _ = stop.send(());
        let _ = server.await;
        result
    });
    let outcome = outcome.map_err(|err| err.to_string())?;

    let TailOutcome {
        mut latencies_ms,
        expected,
        posted,
        elapsed,
    } = outcome;
    latencies_ms.sort_by(f64::total_cmp);
    let delivered = latencies_ms.len();
    let p99 = percentile(&latencies_ms, 99);
    let rate = posted as f64 / elapsed.as_secs_f64();
    Ok(Gate {
        name: "Live tail latency",
        workload: format!(
            "{rate:.0} events/sec for {:.0}s (spans + logs, file-backed WAL), {delivered}/{expected} matching delivered",
            elapsed.as_secs_f64()
        ),
        measured: format!(
            "p99 {p99:.2} ms (p50 {:.2}, p95 {:.2}, max {:.2})",
            percentile(&latencies_ms, 50),
            percentile(&latencies_ms, 95),
            latencies_ms.last().copied().unwrap_or(0.0)
        ),
        target: format!("p99 <= {TAIL_GATE_P99_MS} ms, nothing dropped"),
        passed: delivered == expected
            && expected > 0
            && p99 <= TAIL_GATE_P99_MS
            && rate >= TAIL_LOAD_PER_SEC as f64 * 0.95,
    })
}

struct TailOutcome {
    latencies_ms: Vec<f64>,
    expected: usize,
    posted: usize,
    elapsed: Duration,
}

async fn drive_tail_load(
    addr: std::net::SocketAddr,
    load_for: Duration,
) -> Result<TailOutcome, Box<dyn std::error::Error + Send + Sync>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let epoch = Instant::now();
    let mut tail = tokio::net::TcpStream::connect(addr).await?;
    tail.set_nodelay(true)?;
    tail.write_all(
        format!("GET /api/tail?q=service%3A{TAIL_SERVICE}%20tail HTTP/1.1\r\nHost: bench\r\n\r\n")
            .as_bytes(),
    )
    .await?;
    // Wait for the preamble so the subscription exists before load starts.
    let mut pending = Vec::new();
    while !pending.windows(5).any(|w| w == b"tail\n") {
        let mut chunk = [0_u8; 1024];
        let n = tail.read(&mut chunk).await?;
        if n == 0 {
            return Err("live tail closed before its preamble".into());
        }
        pending.extend_from_slice(&chunk[..n]);
    }

    let ticks = (load_for.as_secs_f64() * TAIL_TICKS_PER_SEC as f64).round() as usize;
    let matching_per_batch = TAIL_BATCH_RECORDS / 2;
    let expected = ticks * matching_per_batch * 2;
    let reader = tokio::spawn(async move {
        let mut latencies = Vec::with_capacity(expected);
        let mut buf = Vec::new();
        let deadline = tokio::time::sleep(load_for + Duration::from_secs(5));
        tokio::pin!(deadline);
        while latencies.len() < expected {
            let mut chunk = [0_u8; 16 * 1024];
            let n = tokio::select! {
                read = tail.read(&mut chunk) => read?,
                () = &mut deadline => break,
            };
            if n == 0 {
                break;
            }
            let received_us = epoch.elapsed().as_micros() as f64;
            buf.extend_from_slice(&chunk[..n]);
            let complete = buf.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
            for line in buf[..complete].split(|&b| b == b'\n') {
                let Some(data) = line.strip_prefix(b"data: ") else {
                    continue;
                };
                let event: serde_json::Value = serde_json::from_slice(data)?;
                let sent_us = event["attributes"]["bench.sent_us"]
                    .as_f64()
                    .ok_or("tail event without bench.sent_us")?;
                latencies.push((received_us - sent_us) / 1_000.0);
            }
            buf.drain(..complete);
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(latencies)
    });

    let started = Instant::now();
    let spans = tokio::spawn(post_tail_batches(addr, "/v1/traces", ticks, epoch));
    let logs = tokio::spawn(post_tail_batches(addr, "/v1/logs", ticks, epoch));
    let posted = spans.await?? + logs.await??;
    let elapsed = started.elapsed();
    let latencies_ms = reader.await??;
    Ok(TailOutcome {
        latencies_ms,
        expected,
        posted,
        elapsed,
    })
}

/// Posts `ticks` native-JSON batches at `TAIL_TICKS_PER_SEC` over one keep-alive connection.
async fn post_tail_batches(
    addr: std::net::SocketAddr,
    path: &'static str,
    ticks: usize,
    epoch: Instant,
) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut conn = tokio::net::TcpStream::connect(addr).await?;
    conn.set_nodelay(true)?;
    let mut interval = tokio::time::interval(Duration::from_secs(1) / TAIL_TICKS_PER_SEC as u32);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let mut posted = 0;
    let mut response = Vec::new();
    for tick in 0..ticks {
        interval.tick().await;
        let sent_us = epoch.elapsed().as_micros() as u64;
        let records: Vec<serde_json::Value> = (0..TAIL_BATCH_RECORDS)
            .map(|i| {
                let service = if i % 2 == 0 { TAIL_SERVICE } else { "noise" };
                let seq = tick * TAIL_BATCH_RECORDS + i;
                let attributes = json!({ "bench.sent_us": sent_us, "seq": seq });
                if path == "/v1/traces" {
                    json!({
                        "traceId": format!("{:032x}", seq + 1),
                        "spanId": format!("{:016x}", seq + 1),
                        "service": service, "name": "GET /tail", "status": "ok",
                        "startedAtMs": 1_764_590_000_000_u64 + seq as u64,
                        "durationMs": 1.5, "attributes": attributes,
                    })
                } else {
                    json!({
                        "timestampMs": 1_764_590_000_000_u64 + seq as u64,
                        "service": service, "severity": "info",
                        "body": format!("tail bench line {seq}"), "attributes": attributes,
                    })
                }
            })
            .collect();
        let body = serde_json::to_vec(&records)?;
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: bench\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        conn.write_all(head.as_bytes()).await?;
        conn.write_all(&body).await?;

        // Read one response: head, then `Content-Length` body bytes.
        response.clear();
        let head_end = loop {
            if let Some(pos) = response.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            let mut chunk = [0_u8; 1024];
            let n = conn.read(&mut chunk).await?;
            if n == 0 {
                return Err(format!("{path}: connection closed").into());
            }
            response.extend_from_slice(&chunk[..n]);
        };
        let head = String::from_utf8_lossy(&response[..head_end]).to_ascii_lowercase();
        if !head.starts_with("http/1.1 202") {
            return Err(format!("{path}: unexpected response {head}").into());
        }
        let length: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length:"))
            .and_then(|v| v.trim().parse().ok())
            .ok_or("response without content-length")?;
        while response.len() < head_end + length {
            let mut chunk = [0_u8; 1024];
            let n = conn.read(&mut chunk).await?;
            if n == 0 {
                return Err(format!("{path}: truncated response").into());
            }
            response.extend_from_slice(&chunk[..n]);
        }
        posted += TAIL_BATCH_RECORDS;
    }
    Ok(posted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gates_run_end_to_end_on_a_tiny_workload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spans = span_ingestion(&dir.path().join("s.db"), 1).expect("spans");
        assert!(spans.measured.ends_with("spans/sec"));
        let store = load_logs(&dir.path().join("l.db"), 40_000).expect("load logs");
        let logs = fts_log_filter(&store, 40_000, 8).expect("logs");
        assert!(logs.workload.contains("40000 log rows"));
        assert!(
            !logs.workload.contains("(0 hits)"),
            "needles must be planted"
        );
    }

    #[test]
    fn live_tail_gate_delivers_every_matching_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let gate = live_tail(&dir.path().join("t.db"), Duration::from_millis(300)).expect("tail");
        // Latency is not asserted in debug builds; delivery is.
        assert!(
            gate.workload.contains("300/300 matching delivered"),
            "{}",
            gate.workload
        );
    }

    #[test]
    fn percentile_is_nearest_rank() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert!((percentile(&v, 95) - 95.0).abs() < f64::EPSILON);
        assert!((percentile(&[], 95)).abs() < f64::EPSILON);
    }
}
