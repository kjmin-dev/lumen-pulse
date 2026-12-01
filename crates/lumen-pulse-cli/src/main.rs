use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use clap::{Parser, Subcommand};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use lumen_pulse_storage::{LogRecord, PulseStore, RumBeacon, SpanRecord, StorageError};
use serde_json::json;
use tokio::net::TcpListener;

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
    /// Seed a SQLite WAL database with synthetic spans, FTS5 logs, and Web Vitals beacons.
    Seed {
        /// Path to the SQLite database file.
        db: PathBuf,
    },
    /// Execute a pipe-filter DSL query against stored spans.
    Query {
        /// Path to the SQLite database file.
        db: PathBuf,
        /// Pipe-filter query expression (e.g. `service:checkout status:error duration:>100ms`).
        dsl: String,
    },
    /// Serve OTLP JSON ingestion (`/v1/traces`, `/v1/logs`, `/v1/rum`) and query APIs.
    Serve {
        /// Path to the SQLite database file (`:memory:` for ephemeral mode).
        #[arg(long, default_value = "lumen-pulse.db")]
        db: PathBuf,
        /// HTTP listen address.
        #[arg(long, default_value = "127.0.0.1:4318")]
        listen: SocketAddr,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    match cli.command {
        Command::Seed { db } => {
            let mut store = PulseStore::open(&db)?;
            seed_demo_data(&mut store)?;
            println!("Seeded telemetry database at {}", db.display());
        }
        Command::Query { db, dsl } => {
            let store = PulseStore::open(&db)?;
            let spans = store.query_spans(&dsl)?;
            println!("{}", serde_json::to_string_pretty(&spans)?);
        }
        Command::Serve { db, listen } => {
            let store = if db.as_os_str() == ":memory:" {
                PulseStore::open_in_memory()?
            } else {
                PulseStore::open(&db)?
            };
            let shared = Arc::new(Mutex::new(store));
            let listener = TcpListener::bind(listen).await?;
            println!("lumen-pulse listening on http://{listen}");
            loop {
                let (stream, _) = listener.accept().await?;
                let state = Arc::clone(&shared);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| {
                        let state = Arc::clone(&state);
                        async move { handle_http(req, state).await }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        }
    }
    Ok(())
}

async fn handle_http(
    req: Request<Incoming>,
    state: Arc<Mutex<PulseStore>>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let query_str = req.uri().query().unwrap_or("").to_owned();

    if method == Method::GET && path == "/healthz" {
        return Ok(json_reply(StatusCode::OK, &json!({"ok": true})));
    }
    if method == Method::GET && path == "/api/rollups" {
        let Ok(store) = state.lock() else {
            return Ok(json_reply(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "lock"}),
            ));
        };
        return match store.compute_latency_rollups(None) {
            Ok(rollups) => Ok(json_reply(StatusCode::OK, &json!({ "buckets": rollups }))),
            Err(err) => Ok(json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": err.to_string() }),
            )),
        };
    }
    if method == Method::GET && path == "/api/spans" {
        let dsl = query_str.strip_prefix("q=").unwrap_or("");
        let Ok(store) = state.lock() else {
            return Ok(json_reply(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({"error": "lock"}),
            ));
        };
        return match store.query_spans(dsl) {
            Ok(spans) => Ok(json_reply(StatusCode::OK, &json!({ "spans": spans }))),
            Err(err) => Ok(json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": err.to_string() }),
            )),
        };
    }

    let body = match req.into_body().collect().await {
        Ok(c) => c.to_bytes(),
        Err(_) => {
            return Ok(json_reply(
                StatusCode::BAD_REQUEST,
                &json!({"error": "bad_body"}),
            ));
        }
    };

    let Ok(mut store) = state.lock() else {
        return Ok(json_reply(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({"error": "lock"}),
        ));
    };

    match (method, path.as_str()) {
        (Method::POST, "/v1/traces") => match serde_json::from_slice::<Vec<SpanRecord>>(&body) {
            Ok(spans) => match store.ingest_spans(&spans) {
                Ok(ingested) => Ok(json_reply(
                    StatusCode::ACCEPTED,
                    &json!({ "ingested": ingested }),
                )),
                Err(err) => Ok(json_reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({ "error": err.to_string() }),
                )),
            },
            Err(err) => Ok(json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": err.to_string() }),
            )),
        },
        (Method::POST, "/v1/logs") => match serde_json::from_slice::<Vec<LogRecord>>(&body) {
            Ok(logs) => match store.ingest_logs(&logs) {
                Ok(ingested) => Ok(json_reply(
                    StatusCode::ACCEPTED,
                    &json!({ "ingested": ingested }),
                )),
                Err(err) => Ok(json_reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({ "error": err.to_string() }),
                )),
            },
            Err(err) => Ok(json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": err.to_string() }),
            )),
        },
        (Method::POST, "/v1/rum") => match serde_json::from_slice::<Vec<RumBeacon>>(&body) {
            Ok(events) => match store.ingest_rum(&events) {
                Ok(ingested) => Ok(json_reply(
                    StatusCode::ACCEPTED,
                    &json!({ "ingested": ingested }),
                )),
                Err(err) => Ok(json_reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &json!({ "error": err.to_string() }),
                )),
            },
            Err(err) => Ok(json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": err.to_string() }),
            )),
        },
        _ => Ok(json_reply(
            StatusCode::NOT_FOUND,
            &json!({ "error": "not_found" }),
        )),
    }
}

fn seed_demo_data(store: &mut PulseStore) -> Result<(), StorageError> {
    store.ingest_spans(&[
        SpanRecord {
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_owned(),
            span_id: "00f067aa0ba902b7".to_owned(),
            parent_span_id: None,
            service: "checkout".to_owned(),
            name: "POST /api/orders".to_owned(),
            status: "error".to_owned(),
            started_at_ms: 1_764_590_000_000,
            duration_ms: 412,
            attributes: json!({"http.status_code": 504, "region": "ap-northeast-2"}),
        },
        SpanRecord {
            trace_id: "7a119f3577b34da6a3ce929d0e0e9911".to_owned(),
            span_id: "11f067aa0ba902c8".to_owned(),
            parent_span_id: None,
            service: "catalog".to_owned(),
            name: "GET /api/items".to_owned(),
            status: "ok".to_owned(),
            started_at_ms: 1_764_590_002_000,
            duration_ms: 18,
            attributes: json!({"http.status_code": 200}),
        },
    ])?;
    store.ingest_logs(&[LogRecord {
        timestamp_ms: 1_764_590_000_390,
        service: "checkout".to_owned(),
        severity: "ERROR".to_owned(),
        trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".to_owned()),
        body: "payment gateway timeout after 400ms".to_owned(),
        attributes: json!({"provider": "stripe"}),
    }])?;
    Ok(())
}

fn json_reply(status: StatusCode, payload: &serde_json::Value) -> Response<Full<Bytes>> {
    let bytes = serde_json::to_vec(payload).unwrap_or_default();
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(bytes)))
        .unwrap_or_else(|_| Response::new(Full::new(Bytes::new())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_and_dsl_query_round_trip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("pulse.db");
        let mut store = PulseStore::open(&db).expect("open");
        seed_demo_data(&mut store).expect("seed");

        let hits = store
            .query_spans("service:checkout status:error duration:>200ms")
            .expect("query");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].duration_ms, 412);
    }
}
