//! HTTP surface of `lumen-pulse serve`: OTLP/HTTP + RUM ingestion and the console query API.
//!
//! | Route                       | Purpose                                                          |
//! | --------------------------- | ---------------------------------------------------------------- |
//! | `POST /v1/traces`           | OTLP traces (Protobuf or JSON; gzip/zstd/deflate) or JSON array  |
//! | `POST /v1/logs`             | OTLP logs (Protobuf or JSON; gzip/zstd/deflate) or JSON array    |
//! | `POST /v1/rum`              | `@lumen-pulse/web` `RumCollector` beacon batches                  |
//! | `GET /api/spans?q=`         | Pipe-filter DSL span search                                      |
//! | `GET /api/logs?q=`          | Pipe-filter DSL log search (FTS5 for text terms)                 |
//! | `GET /api/traces/{traceId}` | One trace's spans plus correlated logs                           |
//! | `GET /api/rollups`          | 10s p50/p95/max buckets (`service`, `sinceMs`, `combined=true`)   |
//! | `GET /api/tail?q=&kind=`    | Server-Sent Events live tail of matching spans/logs ([`crate::tail`]) |
//! | `GET /api/stats`            | Stored row counts                                                |
//! | `GET /healthz`              | Liveness                                                         |
//!
//! Ingestion routes answer CORS preflights with `Access-Control-Allow-Origin: *` so browser SDKs
//! can export cross-origin; `/api/*` stays same-origin (the console dev server proxies it).

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_MAX_AGE, ALLOW, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap,
    HeaderName, HeaderValue, RETRY_AFTER,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Either, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use lumen_pulse_otlp::{
    Encoding, OtlpError, RPC_INTERNAL, RPC_INVALID_ARGUMENT, RPC_UNIMPLEMENTED,
};
use lumen_pulse_storage::{LogRecord, PulseStore, RumBeacon, SpanRecord, StorageError};
use percent_encoding::percent_decode_str;
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;

use crate::tail::{SseBody, SubscribeError, TailHub, TailKind};

/// Largest request body accepted on the wire (before `Content-Encoding` is undone).
pub const MAX_BODY_BYTES: usize = 16 << 20;
/// Largest request body accepted after gzip/deflate inflation.
pub const MAX_DECODED_BYTES: usize = 64 << 20;

pub type SharedStore = Arc<Mutex<PulseStore>>;

/// Everything a request handler needs: the store and the live-tail fan-out.
pub struct AppState {
    pub store: SharedStore,
    pub tail: TailHub,
}

impl AppState {
    pub fn new(store: SharedStore) -> Self {
        Self {
            store,
            tail: TailHub::new(),
        }
    }
}

/// A fully-read HTTP request, decoupled from hyper so routing is a plain synchronous function.
#[derive(Debug, Clone)]
pub struct ApiRequest {
    pub method: Method,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub body: Bytes,
    pub received_at_ms: i64,
}

impl ApiRequest {
    fn query_param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

pub type HttpResponse = Response<Full<Bytes>>;
/// Body of every response: buffered, or a live-tail event stream.
pub type ResponseBody = Either<Full<Bytes>, SseBody>;

/// Accepts connections until `shutdown` resolves, then ends every live-tail stream.
pub async fn serve(
    listener: TcpListener,
    store: SharedStore,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    let state = Arc::new(AppState::new(store));
    tokio::pin!(shutdown);
    loop {
        let (stream, _) = tokio::select! {
            accepted = listener.accept() => accepted?,
            () = &mut shutdown => {
                state.tail.shutdown();
                return Ok(());
            }
        };
        // Small SSE frames and OTLP responses must not wait for Nagle's algorithm.
        let _ = stream.set_nodelay(true);
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let svc = service_fn(move |req| handle(req, Arc::clone(&state)));
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        });
    }
}

/// Runs a retention pass every `every`, deleting telemetry older than `retention`.
pub async fn retention_loop(store: SharedStore, retention: Duration, every: Duration) {
    let mut ticker = tokio::time::interval(every);
    loop {
        ticker.tick().await;
        let store = Arc::clone(&store);
        let cutoff_ms =
            now_ms().saturating_sub(i64::try_from(retention.as_millis()).unwrap_or(i64::MAX));
        let outcome = tokio::task::spawn_blocking(move || {
            let mut guard = store.lock().map_err(|_| "store lock poisoned".to_owned())?;
            guard.prune_older_than(cutoff_ms).map_err(|e| e.to_string())
        })
        .await;
        match outcome {
            Ok(Ok(report)) if report.total() > 0 => eprintln!(
                "lumen-pulse retention: pruned {} spans, {} logs, {} RUM events older than {cutoff_ms}",
                report.spans, report.logs, report.rum_events
            ),
            Ok(Ok(_)) => {}
            Ok(Err(err)) => eprintln!("lumen-pulse retention: prune failed: {err}"),
            Err(err) => eprintln!("lumen-pulse retention: prune task failed: {err}"),
        }
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

async fn handle(
    req: Request<Incoming>,
    state: Arc<AppState>,
) -> Result<Response<ResponseBody>, Infallible> {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_owned();
    if path == "/api/tail" {
        let query = parse_query_string(parts.uri.query().unwrap_or(""));
        return Ok(tail(&state.tail, &parts.method, &query));
    }
    let body = match Limited::new(body, MAX_BODY_BYTES).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            let too_large = err
                .downcast_ref::<http_body_util::LengthLimitError>()
                .is_some();
            let (status, message) = if too_large {
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    format!("request body exceeds {MAX_BODY_BYTES} bytes"),
                )
            } else {
                (
                    StatusCode::BAD_REQUEST,
                    "failed to read request body".to_owned(),
                )
            };
            let mut response = json_reply(status, &json!({ "error": message }));
            if path.starts_with("/v1/") {
                add_cors(response.headers_mut());
            }
            return Ok(response.map(Either::Left));
        }
    };
    let request = ApiRequest {
        method: parts.method,
        path,
        query: parse_query_string(parts.uri.query().unwrap_or("")),
        content_type: header_string(&parts.headers, &CONTENT_TYPE),
        content_encoding: header_string(&parts.headers, &CONTENT_ENCODING),
        body,
        received_at_ms: now_ms(),
    };
    // SQLite work is blocking: keep it off the async worker threads.
    let response = tokio::task::spawn_blocking(move || route(&state, &request))
        .await
        .unwrap_or_else(|_| {
            json_reply(
                StatusCode::INTERNAL_SERVER_ERROR,
                &json!({ "error": "request handler panicked" }),
            )
        });
    Ok(response.map(Either::Left))
}

/// `GET /api/tail?q=<dsl>&kind=all|spans|logs`: opens a live-tail event stream.
pub fn tail(hub: &TailHub, method: &Method, query: &[(String, String)]) -> Response<ResponseBody> {
    let param = |name: &str| {
        query
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    };
    let refuse = |response: HttpResponse| response.map(Either::Left);
    if method != Method::GET {
        return refuse(method_not_allowed("GET"));
    }
    let Some(kind) = TailKind::parse(param("kind")) else {
        return refuse(json_reply(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "invalid kind (expected all, spans, or logs)" }),
        ));
    };
    let parsed = match lumen_pulse_query::parse_query(param("q").unwrap_or("")) {
        Ok(parsed) => parsed,
        Err(err) => {
            return refuse(json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": format!("query error: {err}") }),
            ));
        }
    };
    match hub.subscribe(parsed, kind) {
        Ok(body) => {
            let mut response = Response::new(Either::Right(body));
            let headers = response.headers_mut();
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
            headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            // Tells nginx-style reverse proxies not to buffer the stream.
            headers.insert(
                HeaderName::from_static("x-accel-buffering"),
                HeaderValue::from_static("no"),
            );
            response
        }
        Err(err) => {
            let message = match err {
                SubscribeError::TooManySubscribers => "too many live-tail streams are open",
                SubscribeError::ShuttingDown => "server is shutting down",
                SubscribeError::Tokenizer(_) => "live tail is unavailable",
            };
            let mut response = json_reply(
                StatusCode::SERVICE_UNAVAILABLE,
                &json!({ "error": message }),
            );
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("5"));
            refuse(response)
        }
    }
}

fn header_string(headers: &HeaderMap, name: &HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

/// Decodes `application/x-www-form-urlencoded` query pairs (`+` is a space, `%XX` escapes).
pub fn parse_query_string(raw: &str) -> Vec<(String, String)> {
    raw.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (form_decode(k), form_decode(v))
        })
        .collect()
}

fn form_decode(raw: &str) -> String {
    let spaced = raw.replace('+', " ");
    percent_decode_str(&spaced).decode_utf8_lossy().into_owned()
}

/// Routes one buffered request (everything except `/api/tail`). Synchronous; its only side
/// effects are store writes and live-tail publication.
pub fn route(state: &AppState, req: &ApiRequest) -> HttpResponse {
    let store: &Mutex<PulseStore> = &state.store;
    let path = req.path.as_str();
    if let Some(signal) = path.strip_prefix("/v1/") {
        let mut response = match (signal, &req.method) {
            (_, &Method::OPTIONS) => preflight(),
            ("traces", &Method::POST) => ingest_traces(state, req),
            ("logs", &Method::POST) => ingest_logs(state, req),
            ("rum", &Method::POST) => ingest_rum(store, req),
            ("traces" | "logs" | "rum", _) => method_not_allowed("POST, OPTIONS"),
            _ => not_found(),
        };
        add_cors(response.headers_mut());
        return response;
    }

    if req.method != Method::GET && req.method != Method::HEAD {
        return match path {
            "/healthz" | "/api/spans" | "/api/logs" | "/api/rollups" | "/api/stats" => {
                method_not_allowed("GET, HEAD")
            }
            p if p.starts_with("/api/traces/") => method_not_allowed("GET, HEAD"),
            _ => not_found(),
        };
    }

    match path {
        "/healthz" => json_reply(StatusCode::OK, &json!({ "ok": true })),
        "/api/spans" => with_store(store, |s| {
            s.query_spans(req.query_param("q").unwrap_or(""))
                .map(|spans| json!({ "spans": spans }))
        }),
        "/api/logs" => with_store(store, |s| {
            s.query_logs_dsl(req.query_param("q").unwrap_or(""))
                .map(|logs| json!({ "logs": logs }))
        }),
        "/api/rollups" => {
            let service = req.query_param("service").filter(|s| !s.is_empty());
            let since_ms = match req.query_param("sinceMs").filter(|s| !s.is_empty()) {
                None => None,
                Some(raw) => match raw.parse::<i64>() {
                    Ok(v) => Some(v),
                    Err(_) => {
                        return json_reply(
                            StatusCode::BAD_REQUEST,
                            &json!({ "error": format!("invalid sinceMs `{raw}`") }),
                        );
                    }
                },
            };
            let combined = req.query_param("combined") == Some("true");
            with_store(store, |s| {
                if combined && service.is_none() {
                    s.compute_combined_rollups(since_ms)
                } else {
                    s.compute_latency_rollups(service, since_ms)
                }
                .map(|buckets| json!({ "buckets": buckets }))
            })
        }
        "/api/stats" => with_store(store, |s| {
            s.counts().map(|(spans, logs, rum_events)| {
                json!({
                    "spans": spans,
                    "logs": logs,
                    "rumEvents": rum_events,
                    "tailSubscribers": state.tail.subscriber_count(),
                })
            })
        }),
        p => match p.strip_prefix("/api/traces/") {
            Some(raw_id) => {
                let trace_id = percent_decode_str(raw_id).decode_utf8_lossy();
                if trace_id.is_empty() || trace_id.len() > 128 || trace_id.contains('/') {
                    return json_reply(
                        StatusCode::BAD_REQUEST,
                        &json!({ "error": "invalid trace id" }),
                    );
                }
                let Ok(guard) = store.lock() else {
                    return lock_poisoned();
                };
                match guard.get_trace(&trace_id) {
                    Ok(detail) if detail.spans.is_empty() && detail.logs.is_empty() => json_reply(
                        StatusCode::NOT_FOUND,
                        &json!({ "error": format!("trace `{trace_id}` not found") }),
                    ),
                    Ok(detail) => json_reply(StatusCode::OK, &detail),
                    Err(err) => storage_error(&err),
                }
            }
            None => not_found(),
        },
    }
}

fn with_store(
    store: &Mutex<PulseStore>,
    f: impl FnOnce(&PulseStore) -> Result<serde_json::Value, StorageError>,
) -> HttpResponse {
    let Ok(guard) = store.lock() else {
        return lock_poisoned();
    };
    match f(&guard) {
        Ok(value) => json_reply(StatusCode::OK, &value),
        Err(err) => storage_error(&err),
    }
}

fn storage_error(err: &StorageError) -> HttpResponse {
    // Only DSL parse errors are the caller's fault: every value reaches SQLite as a bound
    // parameter (FTS5 terms as escaped phrases), so SQLite errors are server-side.
    let status = match err {
        StorageError::Query(_) => StatusCode::BAD_REQUEST,
        StorageError::Sqlite(_)
        | StorageError::Json(_)
        | StorageError::Io(_)
        | StorageError::UnsupportedSchema { .. } => StatusCode::INTERNAL_SERVER_ERROR,
    };
    json_reply(status, &json!({ "error": err.to_string() }))
}

fn lock_poisoned() -> HttpResponse {
    json_reply(
        StatusCode::INTERNAL_SERVER_ERROR,
        &json!({ "error": "store lock poisoned" }),
    )
}

/// How an ingestion body is framed.
enum Payload {
    Otlp(Encoding),
    NativeJson,
}

/// Picks the payload framing from `Content-Type`; JSON arrays are the native record format.
fn classify(req: &ApiRequest, decoded: &[u8]) -> Option<Payload> {
    let encoding = Encoding::from_content_type(req.content_type.as_deref()?)?;
    if encoding == Encoding::Json
        && decoded
            .iter()
            .find(|b| !b.is_ascii_whitespace())
            .is_some_and(|&b| b == b'[')
    {
        return Some(Payload::NativeJson);
    }
    Some(Payload::Otlp(encoding))
}

/// The encoding OTLP error bodies should use: the request's own, defaulting to JSON.
fn reply_encoding(req: &ApiRequest) -> Encoding {
    req.content_type
        .as_deref()
        .and_then(Encoding::from_content_type)
        .unwrap_or(Encoding::Json)
}

fn otlp_error(req: &ApiRequest, err: &OtlpError) -> HttpResponse {
    let status = match err {
        OtlpError::UnsupportedContentEncoding(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
        OtlpError::PayloadTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        OtlpError::Decompress { .. } | OtlpError::Protobuf(_) | OtlpError::Json(_) => {
            StatusCode::BAD_REQUEST
        }
    };
    status_reply(req, status, err.rpc_code(), &err.to_string())
}

fn status_reply(req: &ApiRequest, status: StatusCode, code: i32, message: &str) -> HttpResponse {
    let encoding = reply_encoding(req);
    bytes_reply(
        status,
        encoding.content_type(),
        lumen_pulse_otlp::encode_status(encoding, code, message),
    )
}

fn unsupported_media_type(req: &ApiRequest) -> HttpResponse {
    status_reply(
        req,
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        RPC_UNIMPLEMENTED,
        &format!(
            "unsupported content-type `{}` (expected application/x-protobuf or application/json)",
            req.content_type.as_deref().unwrap_or("")
        ),
    )
}

fn store_failure(req: &ApiRequest, message: &str) -> HttpResponse {
    status_reply(
        req,
        StatusCode::INTERNAL_SERVER_ERROR,
        RPC_INTERNAL,
        message,
    )
}

fn ingest_traces(state: &AppState, req: &ApiRequest) -> HttpResponse {
    let store: &Mutex<PulseStore> = &state.store;
    let decoded = match lumen_pulse_otlp::decompress(
        &req.body,
        req.content_encoding.as_deref(),
        MAX_DECODED_BYTES,
    ) {
        Ok(decoded) => decoded,
        Err(err) => return otlp_error(req, &err),
    };
    match classify(req, &decoded) {
        None => unsupported_media_type(req),
        Some(Payload::NativeJson) => match serde_json::from_slice::<Vec<SpanRecord>>(&decoded) {
            Ok(spans) => native_ingest(
                store,
                |s| s.ingest_spans(&spans),
                || {
                    state.tail.publish_spans(&spans);
                },
            ),
            Err(err) => native_bad_request(&err),
        },
        Some(Payload::Otlp(encoding)) => {
            let request = match lumen_pulse_otlp::decode_trace_request(&decoded, encoding) {
                Ok(request) => request,
                Err(err) => return otlp_error(req, &err),
            };
            let batch = lumen_pulse_otlp::spans_from_request(request);
            if let Err(message) = commit(store, |s| s.ingest_spans(&batch.spans)) {
                return store_failure(req, &message);
            }
            // Live tails see a batch once it is committed, so they never show (or, on exporter
            // retries, repeat) records the query API will not return.
            state.tail.publish_spans(&batch.spans);
            bytes_reply(
                StatusCode::OK,
                encoding.content_type(),
                lumen_pulse_otlp::encode_trace_response(
                    encoding,
                    batch.rejected,
                    batch.first_error.as_deref(),
                ),
            )
        }
    }
}

fn ingest_logs(state: &AppState, req: &ApiRequest) -> HttpResponse {
    let store: &Mutex<PulseStore> = &state.store;
    let decoded = match lumen_pulse_otlp::decompress(
        &req.body,
        req.content_encoding.as_deref(),
        MAX_DECODED_BYTES,
    ) {
        Ok(decoded) => decoded,
        Err(err) => return otlp_error(req, &err),
    };
    match classify(req, &decoded) {
        None => unsupported_media_type(req),
        Some(Payload::NativeJson) => match serde_json::from_slice::<Vec<LogRecord>>(&decoded) {
            Ok(logs) => native_ingest(
                store,
                |s| s.ingest_logs(&logs),
                || {
                    state.tail.publish_logs(&logs);
                },
            ),
            Err(err) => native_bad_request(&err),
        },
        Some(Payload::Otlp(encoding)) => {
            let request = match lumen_pulse_otlp::decode_log_request(&decoded, encoding) {
                Ok(request) => request,
                Err(err) => return otlp_error(req, &err),
            };
            let batch = lumen_pulse_otlp::logs_from_request(request, req.received_at_ms);
            if let Err(message) = commit(store, |s| s.ingest_logs(&batch.logs)) {
                return store_failure(req, &message);
            }
            state.tail.publish_logs(&batch.logs);
            bytes_reply(
                StatusCode::OK,
                encoding.content_type(),
                lumen_pulse_otlp::encode_logs_response(
                    encoding,
                    batch.rejected,
                    batch.first_error.as_deref(),
                ),
            )
        }
    }
}

/// RUM beacons arrive as a JSON array. `navigator.sendBeacon` cannot set `application/json`
/// without a CORS preflight, so any content type is accepted as long as the body is JSON.
fn ingest_rum(store: &Mutex<PulseStore>, req: &ApiRequest) -> HttpResponse {
    let decoded = match lumen_pulse_otlp::decompress(
        &req.body,
        req.content_encoding.as_deref(),
        MAX_DECODED_BYTES,
    ) {
        Ok(decoded) => decoded,
        Err(err) => {
            let status = match err {
                OtlpError::UnsupportedContentEncoding(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
                OtlpError::PayloadTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
                _ => StatusCode::BAD_REQUEST,
            };
            return json_reply(status, &json!({ "error": err.to_string() }));
        }
    };
    match serde_json::from_slice::<Vec<RumBeacon>>(&decoded) {
        Ok(events) => native_ingest(store, |s| s.ingest_rum(&events), || {}),
        Err(err) => native_bad_request(&err),
    }
}

/// Runs one ingest transaction under the store lock, which is released before returning so
/// live-tail fan-out never holds it.
fn commit(
    store: &Mutex<PulseStore>,
    f: impl FnOnce(&mut PulseStore) -> Result<usize, StorageError>,
) -> Result<usize, String> {
    let Ok(mut guard) = store.lock() else {
        return Err("store lock poisoned".to_owned());
    };
    f(&mut guard).map_err(|err| err.to_string())
}

/// Native JSON ingestion; `publish` runs only after the batch committed.
fn native_ingest(
    store: &Mutex<PulseStore>,
    f: impl FnOnce(&mut PulseStore) -> Result<usize, StorageError>,
    publish: impl FnOnce(),
) -> HttpResponse {
    match commit(store, f) {
        Ok(ingested) => {
            publish();
            json_reply(StatusCode::ACCEPTED, &json!({ "ingested": ingested }))
        }
        Err(error) => json_reply(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({ "error": error }),
        ),
    }
}

fn native_bad_request(err: &serde_json::Error) -> HttpResponse {
    json_reply(
        StatusCode::BAD_REQUEST,
        &json!({ "error": err.to_string(), "code": RPC_INVALID_ARGUMENT }),
    )
}

fn preflight() -> HttpResponse {
    let mut response = bytes_reply(StatusCode::NO_CONTENT, "text/plain", Vec::new());
    let headers = response.headers_mut();
    headers.insert(
        ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("POST, OPTIONS"),
    );
    headers.insert(
        ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("content-type, content-encoding"),
    );
    headers.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("86400"));
    response
}

fn add_cors(headers: &mut HeaderMap) {
    headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
}

fn method_not_allowed(allow: &'static str) -> HttpResponse {
    let mut response = json_reply(
        StatusCode::METHOD_NOT_ALLOWED,
        &json!({ "error": "method_not_allowed" }),
    );
    response
        .headers_mut()
        .insert(ALLOW, HeaderValue::from_static(allow));
    response
}

fn not_found() -> HttpResponse {
    json_reply(StatusCode::NOT_FOUND, &json!({ "error": "not_found" }))
}

pub fn json_reply(status: StatusCode, payload: &impl Serialize) -> HttpResponse {
    let bytes = serde_json::to_vec(payload).unwrap_or_default();
    bytes_reply(status, "application/json", bytes)
}

fn bytes_reply(status: StatusCode, content_type: &'static str, body: Vec<u8>) -> HttpResponse {
    let mut response = Response::new(Full::new(Bytes::from(body)));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

#[cfg(test)]
mod tests;
