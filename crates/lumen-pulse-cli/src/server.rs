//! HTTP surface of `lumen-pulse serve`: OTLP/HTTP + RUM ingestion and the console query API.
//!
//! | Route                       | Purpose                                                          |
//! | --------------------------- | ---------------------------------------------------------------- |
//! | `POST /v1/traces`           | OTLP traces (Protobuf or JSON; gzip/zstd/deflate) or JSON array  |
//! | `POST /v1/logs`             | OTLP logs (Protobuf or JSON; gzip/zstd/deflate) or JSON array    |
//! | `POST /v1/rum`              | `@lumen-pulse/web` `RumCollector` beacon batches                  |
//! | `GET /api/spans?q=`         | Pipe-filter DSL span search (`from`/`to`/`minUs`/`maxUs`/`sort`)   |
//! | `GET /api/logs?q=`          | Pipe-filter DSL log search (FTS5 for text terms)                 |
//! | `GET /api/traces/{traceId}` | One trace's spans plus correlated logs                           |
//! | `GET /api/rollups`          | 10s p50/p95/max buckets (`service`, `sinceMs`, `combined=true`)   |
//! | `GET /api/heatmap?q=`       | Span counts per time column × log latency row, with exemplars    |
//! | `GET /api/tail?q=&kind=`    | Server-Sent Events live tail of matching spans/logs ([`crate::tail`]) |
//! | `GET /api/stats`            | Stored row counts                                                |
//! | `/api/session`              | `GET` whether a sign-in is needed; `POST {token}` signs in; `DELETE` |
//! | `GET /healthz`              | Liveness                                                         |
//!
//! Ingestion routes answer CORS preflights with `Access-Control-Allow-Origin: *` so browser SDKs
//! can export cross-origin; `/api/*` stays same-origin (the console dev server proxies it).
//! `--ingest-token` and `--read-token` put OTLP ingestion and `/api/*` behind tokens
//! ([`crate::auth`]).

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_MAX_AGE, ALLOW, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap,
    HeaderName, HeaderValue, RETRY_AFTER, SET_COOKIE, WWW_AUTHENTICATE,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Either, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use lumen_pulse_otlp::{
    Encoding, OtlpError, RPC_INTERNAL, RPC_INVALID_ARGUMENT, RPC_UNIMPLEMENTED,
};
use lumen_pulse_storage::{
    HeatmapError, HeatmapWindow, LogRecord, PulseStore, RumBeacon, SpanBounds, SpanOrder,
    SpanRecord, StorageError,
};
use percent_encoding::percent_decode_str;
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;

use crate::auth::{Access, Auth, SentryEndpoint, cleared_session_cookie, parse_sentry_route};
use crate::symbolicate::{
    SourceMapCache, exception_log_from_rum, exception_log_from_sentry, resolve_and_symbolicate,
};
use crate::tail::{
    Cursor, REPLAY_LIMIT, Sequencer, SseBody, SubscribeError, TailHub, TailKind, replay_frames,
    replay_from,
};

/// Largest request body accepted on the wire (before `Content-Encoding` is undone).
pub const MAX_BODY_BYTES: usize = 16 << 20;
/// Largest request body accepted after gzip/deflate inflation.
pub const MAX_DECODED_BYTES: usize = 64 << 20;

pub type SharedStore = Arc<Mutex<PulseStore>>;

/// Everything a request handler needs: the store, live-tail fan-out, access control, and
/// parsed source-map cache.
pub struct AppState {
    pub store: SharedStore,
    pub tail: TailHub,
    pub auth: Auth,
    pub sourcemaps: SourceMapCache,
}

impl AppState {
    /// State over `store` with every route open (tests).
    #[cfg(test)]
    pub fn new(store: SharedStore) -> Self {
        Self::with_auth(store, Auth::disabled())
    }

    /// State over `store`; live-tail cursors continue from the rows it already holds.
    pub fn with_auth(store: SharedStore, auth: Auth) -> Self {
        let start = store
            .lock()
            .ok()
            .and_then(|guard| guard.max_rowids().ok())
            .map_or_else(Cursor::default, |(span, log)| Cursor { span, log });
        Self {
            store,
            tail: TailHub::starting_at(start),
            auth,
            sourcemaps: SourceMapCache::new(),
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

/// Accepts connections until `shutdown` resolves, then ends every live-tail stream. Every
/// route is open.
pub async fn serve(
    listener: TcpListener,
    store: SharedStore,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    serve_with_auth(listener, store, Auth::disabled(), shutdown).await
}

/// [`serve`] with access control.
pub async fn serve_with_auth(
    listener: TcpListener,
    store: SharedStore,
    auth: Auth,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    let state = Arc::new(AppState::with_auth(store, auth));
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
    // Before the body is read: unauthenticated uploads are not buffered.
    let access = state
        .auth
        .check(&parts.method, &path, parts.uri.query(), &parts.headers);
    if access != Access::Allowed {
        return Ok(unauthorized(access).map(Either::Left));
    }
    if path == "/api/tail" {
        let query = parse_query_string(parts.uri.query().unwrap_or(""));
        let last_event_id = parts
            .headers
            .get(HeaderName::from_static("last-event-id"))
            .and_then(|v| v.to_str().ok())
            .and_then(Cursor::parse);
        return Ok(tail(&state, &parts.method, &query, last_event_id).await);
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
            if path.starts_with("/v1/") || parse_sentry_route(&path).is_some() {
                add_cors(response.headers_mut());
            }
            return Ok(response.map(Either::Left));
        }
    };
    if path == "/api/session" {
        return Ok(session(&state.auth, &parts.method, &parts.headers, &body).map(Either::Left));
    }
    let mut query = Vec::new();
    if path == "/api/sourcemaps" {
        for (header, param_name) in [
            ("x-lumen-release", "release"),
            ("x-lumen-url-path", "urlPath"),
            ("x-lumen-debug-id", "debugId"),
        ] {
            if let Some(val) = header_string(&parts.headers, &HeaderName::from_static(header)) {
                query.push((param_name.to_owned(), val));
            }
        }
    }
    query.extend(parse_query_string(parts.uri.query().unwrap_or("")));
    let request = ApiRequest {
        method: parts.method,
        path,
        query,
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

/// `GET /api/tail?q=<dsl>&kind=all|spans|logs`: opens a live-tail event stream. With a
/// `Last-Event-ID` cursor (an `EventSource` reconnecting), the stream first replays the matching
/// records stored after it.
pub async fn tail(
    state: &Arc<AppState>,
    method: &Method,
    query: &[(String, String)],
    last_event_id: Option<Cursor>,
) -> Response<ResponseBody> {
    let hub = &state.tail;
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
    let replay_query = last_event_id.map(|_| parsed.clone());
    match hub.subscribe(parsed, kind) {
        Ok((mut body, start)) => {
            if let (Some(last), Some(parsed)) = (last_event_id, replay_query) {
                let store = Arc::clone(&state.store);
                let replay = tokio::task::spawn_blocking(move || {
                    replay(&store, &parsed, kind, replay_from(last, start), start)
                })
                .await;
                // On a storage failure the stream still goes live, with a gap.
                if let Ok(Ok(frames)) = replay {
                    body.replay(frames);
                }
            }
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

/// `401` for a request without the token its route needs.
fn unauthorized(access: Access) -> HttpResponse {
    let (scheme, realm, message) = match access {
        Access::IngestDenied => ("Bearer", "ingest", "missing or invalid ingest token"),
        Access::SentryDenied => ("Sentry", "sentry", "missing or invalid sentry key"),
        _ => ("Bearer", "read", "sign in with the read token"),
    };
    let mut response = json_reply(StatusCode::UNAUTHORIZED, &json!({ "error": message }));
    let headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(&format!("{scheme} realm=\"lumen-pulse {realm}\"")) {
        headers.insert(WWW_AUTHENTICATE, value);
    }
    if matches!(access, Access::IngestDenied | Access::SentryDenied) {
        add_cors(headers);
    }
    response
}

#[derive(serde::Deserialize)]
struct SignIn {
    token: String,
}

/// `/api/session`: `GET` reports whether a sign-in is needed and present, `POST {"token":…}`
/// exchanges the read token for the session cookie, `DELETE` clears it.
fn session(auth: &Auth, method: &Method, headers: &HeaderMap, body: &Bytes) -> HttpResponse {
    let status = |authenticated: bool| json!({ "required": auth.read_required(), "authenticated": authenticated });
    let mut response = match *method {
        Method::GET | Method::HEAD => {
            json_reply(StatusCode::OK, &status(auth.read_allowed(headers)))
        }
        Method::POST => match serde_json::from_slice::<SignIn>(body) {
            Err(err) => json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": format!("expected {{\"token\": \"…\"}}: {err}") }),
            ),
            Ok(_) if !auth.read_required() => json_reply(StatusCode::OK, &status(true)),
            Ok(sign_in) if auth.read_token_matches(&sign_in.token) => {
                let mut ok = json_reply(StatusCode::OK, &status(true));
                if let Ok(cookie) = HeaderValue::from_str(&auth.session_cookie()) {
                    ok.headers_mut().insert(SET_COOKIE, cookie);
                }
                ok
            }
            Ok(_) => json_reply(
                StatusCode::UNAUTHORIZED,
                &json!({ "error": "invalid read token" }),
            ),
        },
        Method::DELETE => {
            let mut ok = json_reply(StatusCode::OK, &status(false));
            if let Ok(cookie) = HeaderValue::from_str(&cleared_session_cookie()) {
                ok.headers_mut().insert(SET_COOKIE, cookie);
            }
            ok
        }
        _ => method_not_allowed("GET, HEAD, POST, DELETE"),
    };
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// Replay frames of what `query` selects between `from` and `upto` ([`replay_frames`]).
fn replay(
    store: &Mutex<PulseStore>,
    query: &lumen_pulse_query::ParsedQuery,
    kind: TailKind,
    from: Cursor,
    upto: Cursor,
) -> Result<Vec<Bytes>, String> {
    let guard = store.lock().map_err(|_| "store lock poisoned".to_owned())?;
    let spans = if kind == TailKind::Logs || from.span >= upto.span {
        None
    } else {
        Some(
            guard
                .spans_after(query, from.span, upto.span, REPLAY_LIMIT)
                .map_err(|e| e.to_string())?,
        )
    };
    let logs = if kind == TailKind::Spans || from.log >= upto.log {
        None
    } else {
        Some(
            guard
                .logs_after(query, from.log, upto.log, REPLAY_LIMIT)
                .map_err(|e| e.to_string())?,
        )
    };
    drop(guard);
    Ok(replay_frames(from, upto, spans, logs))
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
            ("rum", &Method::POST) => ingest_rum(state, req),
            ("traces" | "logs" | "rum", _) => method_not_allowed("POST, OPTIONS"),
            _ => not_found(),
        };
        add_cors(response.headers_mut());
        return response;
    }

    if let Some((project, endpoint)) = parse_sentry_route(path) {
        let mut response = match req.method {
            Method::OPTIONS => preflight(),
            Method::POST => ingest_sentry(state, req, project, endpoint),
            _ => method_not_allowed("POST, OPTIONS"),
        };
        add_cors(response.headers_mut());
        return response;
    }

    if path == "/api/sourcemaps" {
        return match req.method {
            Method::GET | Method::HEAD => list_sourcemaps(store, req),
            Method::POST => upload_sourcemap(store, req),
            _ => method_not_allowed("GET, HEAD, POST"),
        };
    }

    if let Some(raw_id) = path.strip_prefix("/api/sourcemaps/") {
        return match req.method {
            Method::DELETE => delete_sourcemap(store, raw_id),
            _ => method_not_allowed("DELETE"),
        };
    }

    if path == "/api/symbolicate" {
        return match req.method {
            Method::POST => symbolicate_request(state, req),
            _ => method_not_allowed("POST"),
        };
    }

    if req.method != Method::GET && req.method != Method::HEAD {
        return match path {
            "/healthz" | "/api/spans" | "/api/logs" | "/api/rollups" | "/api/heatmap"
            | "/api/stats" => method_not_allowed("GET, HEAD"),
            p if p.starts_with("/api/traces/") => method_not_allowed("GET, HEAD"),
            _ => not_found(),
        };
    }

    match path {
        "/healthz" => json_reply(StatusCode::OK, &json!({ "ok": true })),
        "/api/spans" => {
            let bounds = match span_bounds(req) {
                Ok(bounds) => bounds,
                Err(error) => {
                    return json_reply(StatusCode::BAD_REQUEST, &json!({ "error": error }));
                }
            };
            with_store(store, |s| {
                s.query_spans_within(req.query_param("q").unwrap_or(""), &bounds)
                    .map(|spans| json!({ "spans": spans }))
            })
        }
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
        "/api/heatmap" => heatmap(store, req),
        "/api/stats" => with_store(store, |s| {
            let (spans, logs, rum_events) = s.counts()?;
            let sourcemaps = s.sourcemap_count()?;
            Ok(json!({
                "spans": spans,
                "logs": logs,
                "rumEvents": rum_events,
                "sourcemaps": sourcemaps,
                "tailSubscribers": state.tail.subscriber_count(),
            }))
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

/// Default `GET /api/heatmap` window and resolution.
const HEATMAP_DEFAULT_RANGE_MS: i64 = 15 * 60_000;
const HEATMAP_DEFAULT_COLUMNS: u32 = 120;

/// `GET /api/heatmap?q=&from=&to=&columns=`: `from`/`to` are UTC milliseconds (default: the last
/// 15 minutes), `columns` the wanted resolution (default 120, at most 720).
/// An optional, typed query parameter; an empty value counts as absent.
fn param<T: std::str::FromStr>(req: &ApiRequest, name: &str) -> Result<Option<T>, String> {
    match req.query_param(name).filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(raw) => raw
            .parse()
            .map(Some)
            .map_err(|_| format!("invalid {name} `{raw}`")),
    }
}

/// `/api/spans` bounds: `from`/`to` (UTC ms, `[from, to)`), `minUs`/`maxUs` (duration in µs,
/// `[minUs, maxUs)`), and `sort=slowest` (default: newest first).
fn span_bounds(req: &ApiRequest) -> Result<SpanBounds, String> {
    Ok(SpanBounds {
        from_ms: param(req, "from")?,
        to_ms: param(req, "to")?,
        min_duration_us: param(req, "minUs")?,
        max_duration_us: param(req, "maxUs")?,
        order: match req.query_param("sort").unwrap_or("") {
            "" | "newest" => SpanOrder::Newest,
            "slowest" => SpanOrder::Slowest,
            other => return Err(format!("invalid sort `{other}` (newest or slowest)")),
        },
    })
}

fn heatmap(store: &Mutex<PulseStore>, req: &ApiRequest) -> HttpResponse {
    let window = (|| {
        let to_ms = param::<i64>(req, "to")?.unwrap_or_else(now_ms);
        let from_ms =
            param::<i64>(req, "from")?.unwrap_or(to_ms.saturating_sub(HEATMAP_DEFAULT_RANGE_MS));
        let columns = param::<u32>(req, "columns")?.unwrap_or(HEATMAP_DEFAULT_COLUMNS);
        Ok::<_, String>(HeatmapWindow {
            from_ms,
            to_ms,
            columns,
        })
    })();
    let window = match window {
        Ok(window) => window,
        Err(error) => return json_reply(StatusCode::BAD_REQUEST, &json!({ "error": error })),
    };
    let query = match lumen_pulse_query::parse_query(req.query_param("q").unwrap_or("")) {
        Ok(query) => query,
        Err(err) => return storage_error(&StorageError::from(err)),
    };
    let Ok(guard) = store.lock() else {
        return lock_poisoned();
    };
    match guard.latency_heatmap(&query, window) {
        Ok(heatmap) => json_reply(StatusCode::OK, &heatmap),
        Err(HeatmapError::Window(err)) => json_reply(
            StatusCode::BAD_REQUEST,
            &json!({ "error": err.to_string() }),
        ),
        Err(HeatmapError::Storage(err)) => storage_error(&err),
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
                store_batch(store, &state.tail, |s| s.ingest_spans_with_rowids(&spans)).map(
                    |(rowids, mut sequencer)| {
                        sequencer.publish_spans(&spans, &rowids);
                        rowids.len()
                    },
                ),
            ),
            Err(err) => native_bad_request(&err),
        },
        Some(Payload::Otlp(encoding)) => {
            let request = match lumen_pulse_otlp::decode_trace_request(&decoded, encoding) {
                Ok(request) => request,
                Err(err) => return otlp_error(req, &err),
            };
            let batch = lumen_pulse_otlp::spans_from_request(request);
            match store_batch(store, &state.tail, |s| {
                s.ingest_spans_with_rowids(&batch.spans)
            }) {
                // Live tails see a batch once it is committed, so they never show (or, on
                // exporter retries, repeat) records the query API will not return.
                Ok((rowids, mut sequencer)) => sequencer.publish_spans(&batch.spans, &rowids),
                Err(message) => return store_failure(req, &message),
            }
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
                store_batch(store, &state.tail, |s| s.ingest_logs_with_rowids(&logs)).map(
                    |(rowids, mut sequencer)| {
                        sequencer.publish_logs(&logs, &rowids);
                        rowids.len()
                    },
                ),
            ),
            Err(err) => native_bad_request(&err),
        },
        Some(Payload::Otlp(encoding)) => {
            let request = match lumen_pulse_otlp::decode_log_request(&decoded, encoding) {
                Ok(request) => request,
                Err(err) => return otlp_error(req, &err),
            };
            let batch = lumen_pulse_otlp::logs_from_request(request, req.received_at_ms);
            match store_batch(store, &state.tail, |s| {
                s.ingest_logs_with_rowids(&batch.logs)
            }) {
                Ok((rowids, mut sequencer)) => sequencer.publish_logs(&batch.logs, &rowids),
                Err(message) => return store_failure(req, &message),
            }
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
///
/// Beacons with `metric == "JS_ERROR"` (or an `errorStack`) are also symbolicated locally against
/// stored source maps, written to `logs` (+ `logs_fts`), and published to `/api/tail`.
fn ingest_rum(state: &AppState, req: &ApiRequest) -> HttpResponse {
    let store: &Mutex<PulseStore> = &state.store;
    let decoded = match lumen_pulse_otlp::decompress(
        &req.body,
        req.content_encoding.as_deref(),
        MAX_DECODED_BYTES,
    ) {
        Ok(decoded) => decoded,
        Err(err) => return decompress_json_error(&err),
    };
    let events = match serde_json::from_slice::<Vec<RumBeacon>>(&decoded) {
        Ok(events) => events,
        Err(err) => return native_bad_request(&err),
    };

    let exception_logs: Vec<LogRecord> = events
        .iter()
        .filter(|ev| ev.metric.eq_ignore_ascii_case("JS_ERROR") || ev.error_stack.is_some())
        .map(|ev| {
            let raw_frames = ev
                .error_stack
                .as_deref()
                .map_or_default(lumen_pulse_sourcemap::parse_js_stack);
            let frames = resolve_and_symbolicate(
                store,
                &state.sourcemaps,
                ev.release.as_deref(),
                &raw_frames,
            );
            exception_log_from_rum(ev, &frames)
        })
        .collect();

    let outcome = (|| -> Result<usize, String> {
        let mut guard = store.lock().map_err(|_| "store lock poisoned".to_owned())?;
        let ingested = guard.ingest_rum(&events).map_err(|e| e.to_string())?;
        if exception_logs.is_empty() {
            return Ok(ingested);
        }
        let rowids = guard
            .ingest_logs_with_rowids(&exception_logs)
            .map_err(|e| e.to_string())?;
        let mut sequencer = state.tail.sequencer();
        drop(guard);
        sequencer.publish_logs(&exception_logs, &rowids);
        Ok(ingested)
    })();
    native_ingest(outcome)
}

/// Sentry-compatible DSN bridge: `POST /api/{project}/envelope/` and `/api/{project}/store/`.
fn ingest_sentry(
    state: &AppState,
    req: &ApiRequest,
    project: &str,
    endpoint: SentryEndpoint,
) -> HttpResponse {
    let decoded = match lumen_pulse_otlp::decompress(
        &req.body,
        req.content_encoding.as_deref(),
        MAX_DECODED_BYTES,
    ) {
        Ok(decoded) => decoded,
        Err(err) => return decompress_json_error(&err),
    };
    let (event_id, events) = match endpoint {
        SentryEndpoint::Envelope => {
            match lumen_pulse_sourcemap::decode_envelope(&decoded, project, req.received_at_ms) {
                Ok(env) => {
                    let id = env
                        .event_id
                        .or_else(|| env.events.first().map(|e| e.event_id.clone()))
                        .unwrap_or_default();
                    (id, env.events)
                }
                Err(err) => {
                    return json_reply(
                        StatusCode::BAD_REQUEST,
                        &json!({ "error": err.to_string() }),
                    );
                }
            }
        }
        SentryEndpoint::Store => {
            match lumen_pulse_sourcemap::decode_store_event(&decoded, project, req.received_at_ms) {
                Ok(ev) => (ev.event_id.clone(), vec![ev]),
                Err(err) => {
                    return json_reply(
                        StatusCode::BAD_REQUEST,
                        &json!({ "error": err.to_string() }),
                    );
                }
            }
        }
    };

    if events.is_empty() {
        return json_reply(StatusCode::OK, &json!({ "id": event_id }));
    }

    let logs: Vec<LogRecord> = events
        .iter()
        .map(|ev| {
            let frames = resolve_and_symbolicate(
                &state.store,
                &state.sourcemaps,
                ev.release.as_deref(),
                &ev.frames,
            );
            exception_log_from_sentry(ev, &frames)
        })
        .collect();

    match store_batch(&state.store, &state.tail, |s| {
        s.ingest_logs_with_rowids(&logs)
    }) {
        Ok((rowids, mut sequencer)) => {
            sequencer.publish_logs(&logs, &rowids);
            json_reply(StatusCode::OK, &json!({ "id": event_id }))
        }
        Err(error) => json_reply(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({ "error": error }),
        ),
    }
}

fn list_sourcemaps(store: &Mutex<PulseStore>, req: &ApiRequest) -> HttpResponse {
    let release = req.query_param("release").filter(|s| !s.is_empty());
    with_store(store, |s| {
        s.list_sourcemaps(release)
            .map(|sourcemaps| json!({ "sourcemaps": sourcemaps }))
    })
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SourceMapUploadEnvelope {
    #[serde(default)]
    release: Option<String>,
    url_path: String,
    #[serde(default)]
    debug_id: Option<String>,
    map: serde_json::Value,
}

fn upload_sourcemap(store: &Mutex<PulseStore>, req: &ApiRequest) -> HttpResponse {
    let decoded = match lumen_pulse_otlp::decompress(
        &req.body,
        req.content_encoding.as_deref(),
        MAX_DECODED_BYTES,
    ) {
        Ok(decoded) => decoded,
        Err(err) => return decompress_json_error(&err),
    };

    let (release, raw_url_path, explicit_debug_id, map_bytes) = if let Some(url_path) =
        req.query_param("urlPath").filter(|s| !s.trim().is_empty())
    {
        (
            req.query_param("release").unwrap_or("").trim().to_owned(),
            url_path.to_owned(),
            req.query_param("debugId")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            decoded.into_owned(),
        )
    } else {
        let wrapper: SourceMapUploadEnvelope = match serde_json::from_slice(&decoded) {
            Ok(w) => w,
            Err(err) => {
                return json_reply(
                    StatusCode::BAD_REQUEST,
                    &json!({
                        "error": format!("expected ?urlPath= query parameter with raw source map JSON, or {{\"urlPath\", \"map\"}} body: {err}")
                    }),
                );
            }
        };
        let bytes = match wrapper.map {
            serde_json::Value::String(s) => s.into_bytes(),
            other => match serde_json::to_vec(&other) {
                Ok(v) => v,
                Err(err) => {
                    return json_reply(
                        StatusCode::BAD_REQUEST,
                        &json!({ "error": err.to_string() }),
                    );
                }
            },
        };
        (
            wrapper.release.unwrap_or_default().trim().to_owned(),
            wrapper.url_path,
            wrapper
                .debug_id
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty()),
            bytes,
        )
    };

    let parsed = match lumen_pulse_sourcemap::SourceMap::parse(&map_bytes) {
        Ok(map) => map,
        Err(err) => {
            return json_reply(
                StatusCode::BAD_REQUEST,
                &json!({ "error": err.to_string() }),
            );
        }
    };
    let url_path = lumen_pulse_sourcemap::normalize_map_url_path(&raw_url_path);
    if url_path == "/" {
        return json_reply(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "urlPath must identify an asset file" }),
        );
    }
    let basename = lumen_pulse_sourcemap::asset_basename(&url_path);
    let debug_id = explicit_debug_id.or_else(|| parsed.debug_id().map(str::to_owned));

    let Ok(mut guard) = store.lock() else {
        return lock_poisoned();
    };
    match guard.upsert_sourcemap(
        &release,
        &url_path,
        &basename,
        debug_id.as_deref(),
        req.received_at_ms,
        &map_bytes,
    ) {
        Ok(meta) => json_reply(StatusCode::CREATED, &meta),
        Err(err) => storage_error(&err),
    }
}

fn delete_sourcemap(store: &Mutex<PulseStore>, raw_id: &str) -> HttpResponse {
    let Ok(id) = raw_id.parse::<i64>() else {
        return json_reply(
            StatusCode::BAD_REQUEST,
            &json!({ "error": format!("invalid sourcemap id `{raw_id}`") }),
        );
    };
    let Ok(mut guard) = store.lock() else {
        return lock_poisoned();
    };
    match guard.delete_sourcemap(id) {
        Ok(true) => json_reply(StatusCode::OK, &json!({ "deleted": true })),
        Ok(false) => json_reply(
            StatusCode::NOT_FOUND,
            &json!({ "error": format!("sourcemap `{id}` not found") }),
        ),
        Err(err) => storage_error(&err),
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SymbolicateBody {
    #[serde(default)]
    release: Option<String>,
    #[serde(default)]
    stack: Option<String>,
    #[serde(default)]
    frames: Option<Vec<lumen_pulse_sourcemap::StackFrame>>,
}

fn symbolicate_request(state: &AppState, req: &ApiRequest) -> HttpResponse {
    let body: SymbolicateBody = match serde_json::from_slice(&req.body) {
        Ok(body) => body,
        Err(err) => return native_bad_request(&err),
    };
    let raw_frames = if let Some(frames) = body.frames {
        frames
    } else if let Some(stack) = &body.stack {
        lumen_pulse_sourcemap::parse_js_stack(stack)
    } else {
        return json_reply(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "expected `stack` or `frames` field" }),
        );
    };
    let frames = resolve_and_symbolicate(
        &state.store,
        &state.sourcemaps,
        body.release.as_deref(),
        &raw_frames,
    );
    let formatted = lumen_pulse_sourcemap::format_symbolicated_stack(&frames);
    json_reply(
        StatusCode::OK,
        &json!({ "frames": frames, "formatted": formatted }),
    )
}

fn decompress_json_error(err: &OtlpError) -> HttpResponse {
    let status = match err {
        OtlpError::UnsupportedContentEncoding(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
        OtlpError::PayloadTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        _ => StatusCode::BAD_REQUEST,
    };
    json_reply(status, &json!({ "error": err.to_string() }))
}

/// Runs one ingest transaction under the store lock and returns its rowids with the live tail's
/// publish order, taken before the store lock is released: the next batch can commit while
/// this one is published, but not be published before it. Only committed batches publish.
fn store_batch<'h>(
    store: &Mutex<PulseStore>,
    hub: &'h TailHub,
    f: impl FnOnce(&mut PulseStore) -> Result<Vec<i64>, StorageError>,
) -> Result<(Vec<i64>, Sequencer<'h>), String> {
    let Ok(mut guard) = store.lock() else {
        return Err("store lock poisoned".to_owned());
    };
    let rowids = f(&mut guard).map_err(|err| err.to_string())?;
    let sequencer = hub.sequencer();
    drop(guard);
    Ok((rowids, sequencer))
}

/// The reply to a native JSON ingest.
fn native_ingest(outcome: Result<usize, String>) -> HttpResponse {
    match outcome {
        Ok(ingested) => json_reply(StatusCode::ACCEPTED, &json!({ "ingested": ingested })),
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
        HeaderValue::from_static("authorization, content-type, content-encoding, x-sentry-auth"),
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
