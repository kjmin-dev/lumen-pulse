mod auth;
mod bench;
mod seed;
mod server;
mod tail;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::{Parser, Subcommand};
use lumen_pulse_storage::PulseStore;
use tokio::net::TcpListener;

use crate::auth::{Auth, AuthConfig};

#[derive(Debug, Parser)]
#[command(
    name = "lumen-pulse",
    version,
    about = "Single-binary OpenTelemetry micro-APM for traces, FTS5 logs, and Web Vitals."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Seed a SQLite WAL database with 15 minutes of synthetic traces, FTS5 logs, and Web Vitals.
    Seed {
        /// Path to the SQLite database file.
        db: PathBuf,
    },
    /// Execute a pipe-filter DSL query against stored spans (or logs with `--logs`).
    Query {
        /// Path to the SQLite database file.
        db: PathBuf,
        /// Pipe-filter query expression (e.g. `service:checkout status:error duration:>100ms`).
        dsl: String,
        /// Search logs (FTS5 for text terms) instead of spans.
        #[arg(long)]
        logs: bool,
    },
    /// Serve OTLP/HTTP ingestion (`/v1/traces`, `/v1/logs`: Protobuf or JSON, gzip), RUM
    /// beacons (`/v1/rum`), and the console query API (`/api/*`).
    Serve {
        /// Path to the SQLite database file (`:memory:` for ephemeral mode).
        #[arg(long, default_value = "lumen-pulse.db")]
        db: PathBuf,
        /// HTTP listen address (port 0 picks a free port).
        #[arg(long, default_value = "127.0.0.1:4318")]
        listen: SocketAddr,
        /// Delete spans, logs, and RUM beacons older than this many hours (0 keeps everything).
        #[arg(long, default_value_t = 72)]
        retention_hours: u64,
        /// Seconds between retention passes.
        #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(1..))]
        prune_interval_secs: u64,
        /// Require `Authorization: Bearer <token>` on OTLP `/v1/traces` and `/v1/logs`
        /// (`/v1/rum` beacons stay open).
        #[arg(long, env = "LUMEN_PULSE_INGEST_TOKEN", hide_env_values = true,
              value_parser = clap::builder::NonEmptyStringValueParser::new())]
        ingest_token: Option<String>,
        /// Require this token (bearer header, or the console's sign-in session) on `/api/*`.
        #[arg(long, env = "LUMEN_PULSE_READ_TOKEN", hide_env_values = true,
              value_parser = clap::builder::NonEmptyStringValueParser::new())]
        read_token: Option<String>,
    },
    /// Measure the `docs/design.md` performance gates; exits non-zero if any gate fails.
    Bench {
        /// Number of 5,000-span ingestion transactions to time.
        #[arg(long, default_value_t = 20)]
        span_batches: usize,
        /// Log rows to load before timing FTS5 + service queries.
        #[arg(long, default_value_t = 1_000_000)]
        log_rows: usize,
        /// FTS5 + service queries to time.
        #[arg(long, default_value_t = 400)]
        fts_queries: usize,
        /// Skip the idle-RSS gate (which spawns `lumen-pulse serve`).
        #[arg(long)]
        skip_rss: bool,
        /// Seconds of 2,000 events/sec live-tail load (0 skips the live-tail gate).
        #[arg(long, default_value_t = 5)]
        tail_seconds: u64,
        /// Spans spread over one hour for the latency-heatmap gate (0 skips it).
        #[arg(long, default_value_t = 1_000_000)]
        heatmap_spans: usize,
    },
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("lumen-pulse: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> Result<ExitCode, Box<dyn std::error::Error>> {
    match cli.command {
        Command::Seed { db } => {
            let mut store = PulseStore::open(&db)?;
            let summary = seed::seed_demo_data(&mut store, server::now_ms())?;
            println!(
                "Seeded {} spans, {} logs, and {} RUM beacons into {}",
                summary.spans,
                summary.logs,
                summary.rum_events,
                db.display()
            );
        }
        Command::Query { db, dsl, logs } => {
            let store = PulseStore::open(&db)?;
            let out = if logs {
                serde_json::to_string_pretty(&store.query_logs_dsl(&dsl)?)?
            } else {
                serde_json::to_string_pretty(&store.query_spans(&dsl)?)?
            };
            println!("{out}");
        }
        Command::Serve {
            db,
            listen,
            retention_hours,
            prune_interval_secs,
            ingest_token,
            read_token,
        } => {
            let auth = Auth::new(AuthConfig {
                ingest_token,
                read_token,
            })?;
            let store = if db.as_os_str() == ":memory:" {
                PulseStore::open_in_memory()?
            } else {
                PulseStore::open(&db)?
            };
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(8)
                .enable_all()
                .build()?;
            runtime.block_on(serve(
                store,
                auth,
                listen,
                retention_hours,
                Duration::from_secs(prune_interval_secs),
            ))?;
        }
        Command::Bench {
            span_batches,
            log_rows,
            fts_queries,
            skip_rss,
            tail_seconds,
            heatmap_spans,
        } => {
            if cfg!(debug_assertions) {
                eprintln!(
                    "warning: debug build; run `cargo run --release -p lumen-pulse -- bench` for meaningful numbers"
                );
            }
            let passed = bench::run(&bench::BenchOptions {
                span_batches: span_batches.max(1),
                log_rows: log_rows.max(1),
                fts_queries: fts_queries.max(1),
                measure_rss: !skip_rss,
                tail_seconds,
                heatmap_spans,
            })?;
            if !passed {
                return Ok(ExitCode::FAILURE);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn serve(
    store: PulseStore,
    auth: Auth,
    listen: SocketAddr,
    retention_hours: u64,
    prune_every: Duration,
) -> std::io::Result<()> {
    let shared = Arc::new(Mutex::new(store));
    let listener = TcpListener::bind(listen).await?;
    // The bench harness and scripts parse this banner for the bound address.
    println!("lumen-pulse listening on http://{}", listener.local_addr()?);
    if retention_hours > 0 {
        tokio::spawn(server::retention_loop(
            Arc::clone(&shared),
            Duration::from_secs(retention_hours.saturating_mul(3_600)),
            prune_every,
        ));
    }
    server::serve_with_auth(listener, shared, auth, async {
        let _ = tokio::signal::ctrl_c().await;
        eprintln!("lumen-pulse: shutting down");
    })
    .await
}
