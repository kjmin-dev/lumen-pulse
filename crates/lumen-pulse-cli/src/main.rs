mod auth;
mod backup;
mod bench;
mod maintenance;
mod seed;
mod server;
mod symbolicate;
mod tail;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::{Parser, Subcommand};
use lumen_pulse_backup::Backup;
use lumen_pulse_storage::PulseStore;
use tokio::net::TcpListener;

use crate::auth::{Auth, AuthConfig};
use crate::backup::{ServiceArgs, SharedBackupStatus};
use crate::maintenance::Retention;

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
        /// Keep the database file and its WAL within this many gigabytes (10^9 bytes) by deleting
        /// the oldest telemetry, whatever its age. Unlimited by default.
        #[arg(long, env = "LUMEN_PULSE_MAX_DISK_GB", value_parser = parse_disk_gb)]
        max_disk_gb: Option<u64>,
        /// Require `Authorization: Bearer <token>` on OTLP `/v1/traces` and `/v1/logs`
        /// (`/v1/rum` beacons stay open).
        #[arg(long, env = "LUMEN_PULSE_INGEST_TOKEN", hide_env_values = true,
              value_parser = clap::builder::NonEmptyStringValueParser::new())]
        ingest_token: Option<String>,
        /// Require this token (bearer header, or the console's sign-in session) on `/api/*`.
        #[arg(long, env = "LUMEN_PULSE_READ_TOKEN", hide_env_values = true,
              value_parser = clap::builder::NonEmptyStringValueParser::new())]
        read_token: Option<String>,
        /// Require this Sentry DSN public key (`X-Sentry-Auth` or `?sentry_key=`) on
        /// `/api/{project}/envelope/` and `/api/{project}/store/`.
        #[arg(long, env = "LUMEN_PULSE_SENTRY_KEY", hide_env_values = true,
              value_parser = clap::builder::NonEmptyStringValueParser::new())]
        sentry_key: Option<String>,
        /// Back the database up to `s3://bucket/prefix`, incrementally, at startup and then
        /// every `--backup-interval-secs`.
        #[arg(long, env = "LUMEN_PULSE_BACKUP_URL")]
        backup_url: Option<String>,
        #[command(flatten)]
        backup_service: ServiceArgs,
        /// Seconds between backups.
        #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
        backup_interval_secs: u64,
        /// Delete backup segments uploaded more than this many hours ago (0 keeps everything).
        #[arg(long, default_value_t = 0)]
        backup_retention_hours: u64,
    },
    /// Back a database up once, continuing its previous backup.
    Backup {
        /// Path to the SQLite database file; a server may be using it.
        db: PathBuf,
        /// `s3://bucket/prefix`
        url: String,
        #[command(flatten)]
        service: ServiceArgs,
    },
    /// Download a backup into a new database file.
    Restore {
        /// `s3://bucket/prefix`
        url: String,
        /// Path of the database file to create.
        db: PathBuf,
        /// Which database to restore, if several were backed up to the same place.
        #[arg(long)]
        database_id: Option<String>,
        #[command(flatten)]
        service: ServiceArgs,
    },
    /// Upload, list, or apply ECMA-426 source maps stored in a database.
    Sourcemaps {
        #[command(subcommand)]
        action: SourcemapCommand,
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
        /// Events (half spans, half logs) spread over seven days for the disk-ring gate (0 skips it).
        #[arg(long, default_value_t = 300_000)]
        ring_events: usize,
    },
}

#[derive(Debug, Subcommand)]
enum SourcemapCommand {
    /// Upload one `.map` file or recursively scan a Vite `dist/` directory into the database.
    Upload {
        /// Path to the SQLite database file.
        db: PathBuf,
        /// Release identifier (e.g. `web@1.2.3`).
        #[arg(long, default_value = "")]
        release: String,
        /// URL path prefix prepended to each discovered asset path (e.g. `/` or `/app/`).
        #[arg(long, default_value = "/")]
        url_prefix: String,
        /// Path to a single `.map` file or build output directory (e.g. `dist/`).
        path: PathBuf,
    },
    /// List source maps stored in the database as JSON.
    List {
        /// Path to the SQLite database file.
        db: PathBuf,
        /// Filter by release identifier.
        #[arg(long)]
        release: Option<String>,
    },
    /// Symbolicate a minified JS stack trace locally against source maps in the database.
    Symbolicate {
        /// Path to the SQLite database file.
        db: PathBuf,
        /// Release identifier to prefer when resolving source maps.
        #[arg(long)]
        release: Option<String>,
        /// Raw JS `Error.stack` text.
        stack: String,
    },
}

/// `--max-disk-gb` in bytes.
fn parse_disk_gb(value: &str) -> Result<u64, String> {
    let gb: f64 = value.parse().map_err(|_| "expected a number".to_owned())?;
    let min = lumen_pulse_storage::MIN_DISK_BYTES;
    // Float-to-int `as` saturates; NaN becomes 0 and is refused with everything too small.
    let bytes = (gb * 1e9) as u64;
    if bytes < min {
        return Err(format!("must be at least {}", min as f64 / 1e9));
    }
    Ok(bytes)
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
            max_disk_gb: max_disk_bytes,
            ingest_token,
            read_token,
            sentry_key,
            backup_url,
            backup_service,
            backup_interval_secs,
            backup_retention_hours,
        } => {
            let auth = Auth::new(AuthConfig {
                ingest_token,
                read_token,
                sentry_key,
            })?;
            let mut store = if db.as_os_str() == ":memory:" {
                PulseStore::open_in_memory()?
            } else {
                PulseStore::open(&db)?
            };
            if let Some(max_bytes) = max_disk_bytes {
                let pruned = store.set_max_disk_bytes(max_bytes)?;
                if pruned.total() > 0 {
                    eprintln!(
                        "lumen-pulse retention: pruned {} spans, {} logs, {} RUM events to fit --max-disk-gb",
                        pruned.spans, pruned.logs, pruned.rum_events
                    );
                }
            }
            let backup = match backup_url {
                Some(_) if db.as_os_str() == ":memory:" => {
                    return Err("--backup-url needs a database file".into());
                }
                Some(url) => Some(backup::spawn(
                    backup_service.target(url)?,
                    &db,
                    Duration::from_secs(backup_interval_secs),
                    (backup_retention_hours > 0)
                        .then(|| Duration::from_secs(backup_retention_hours.saturating_mul(3_600))),
                )?),
                None => None,
            };
            let retention = Retention {
                max_age: (retention_hours > 0)
                    .then(|| Duration::from_secs(retention_hours.saturating_mul(3_600))),
                every: Duration::from_secs(prune_interval_secs),
                disk_limited: max_disk_bytes.is_some(),
            };
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .max_blocking_threads(8)
                .enable_all()
                .build()?;
            runtime.block_on(serve(store, auth, listen, retention, backup))?;
        }
        Command::Backup { db, url, service } => {
            if !db.try_exists()? {
                return Err(format!("`{}` does not exist", db.display()).into());
            }
            // Creates or migrates the schema that backups read.
            let _store = PulseStore::open(&db)?;
            let report = Backup::new(service.target(url)?, &db)?.run(server::now_ms(), None)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::Restore {
            url,
            db,
            database_id,
            service,
        } => {
            let target = service.target(url)?;
            let report = lumen_pulse_backup::restore(target, database_id.as_deref(), &db)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::Sourcemaps { action } => run_sourcemaps(action)?,
        Command::Bench {
            span_batches,
            log_rows,
            fts_queries,
            skip_rss,
            tail_seconds,
            heatmap_spans,
            ring_events,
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
                ring_events,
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
    retention: Retention,
    backup: Option<SharedBackupStatus>,
) -> std::io::Result<()> {
    let shared = Arc::new(Mutex::new(store));
    let listener = TcpListener::bind(listen).await?;
    // The bench harness and scripts parse this banner for the bound address.
    println!("lumen-pulse listening on http://{}", listener.local_addr()?);
    if retention.max_age.is_some() || retention.disk_limited {
        tokio::spawn(maintenance::run(Arc::clone(&shared), retention));
    }
    server::serve_with(listener, shared, auth, backup, async {
        let _ = tokio::signal::ctrl_c().await;
        eprintln!("lumen-pulse: shutting down");
    })
    .await
}

fn run_sourcemaps(action: SourcemapCommand) -> Result<(), Box<dyn std::error::Error>> {
    match action {
        SourcemapCommand::Upload {
            db,
            release,
            url_prefix,
            path,
        } => {
            let mut store = PulseStore::open(&db)?;
            let mut files = Vec::new();
            let base_dir = if path.is_dir() {
                collect_map_files(&path, &mut files)?;
                path.as_path()
            } else {
                files.push(path.clone());
                path.parent().unwrap_or_else(|| std::path::Path::new(""))
            };
            let now = server::now_ms();
            let prefix = url_prefix.trim_end_matches('/');
            let mut uploaded = 0_usize;
            for file in files {
                let raw = std::fs::read(&file)?;
                let parsed = lumen_pulse_sourcemap::SourceMap::parse(&raw)?;
                let rel = file.strip_prefix(base_dir).unwrap_or(&file);
                let rel_slash = rel.to_string_lossy().replace('\\', "/");
                let combined = format!("{prefix}/{}", rel_slash.trim_start_matches('/'));
                let url_path = lumen_pulse_sourcemap::normalize_map_url_path(&combined);
                let basename = lumen_pulse_sourcemap::asset_basename(&url_path);
                store.upsert_sourcemap(
                    release.trim(),
                    &url_path,
                    &basename,
                    parsed.debug_id(),
                    now,
                    &raw,
                )?;
                uploaded += 1;
            }
            println!(
                "Uploaded {uploaded} source map(s) into {} (release={})",
                db.display(),
                if release.is_empty() {
                    "<none>"
                } else {
                    release.as_str()
                }
            );
        }
        SourcemapCommand::List { db, release } => {
            let store = PulseStore::open(&db)?;
            let maps = store.list_sourcemaps(release.as_deref())?;
            println!("{}", serde_json::to_string_pretty(&maps)?);
        }
        SourcemapCommand::Symbolicate { db, release, stack } => {
            let store = Mutex::new(PulseStore::open(&db)?);
            let cache = symbolicate::SourceMapCache::new();
            let raw_frames = lumen_pulse_sourcemap::parse_js_stack(&stack);
            let frames = symbolicate::resolve_and_symbolicate(
                &store,
                &cache,
                release.as_deref(),
                &raw_frames,
            );
            println!(
                "{}",
                lumen_pulse_sourcemap::format_symbolicated_stack(&frames)
            );
        }
    }
    Ok(())
}

fn collect_map_files(dir: &std::path::Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_map_files(&path, out)?;
        } else if path.extension().is_some_and(|e| e == "map") {
            out.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_limits_are_decimal_gigabytes() {
        assert_eq!(parse_disk_gb("20"), Ok(20_000_000_000));
        assert_eq!(parse_disk_gb("0.1"), Ok(100_000_000));
        for bad in ["0", "0.05", "-1", "NaN", "10GB", ""] {
            assert!(parse_disk_gb(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn command_line_is_consistent() {
        use clap::CommandFactory as _;
        Cli::command().debug_assert();
    }
}
