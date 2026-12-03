use std::io::Write as _;

use flate2::Compression;
use flate2::write::GzEncoder;
use lumen_pulse_otlp::proto::{
    AnyValue, ExportLogsServiceRequest, ExportTraceServiceRequest, ExportTraceServiceResponse,
    KeyValue, LogRecord as OtlpLog, Resource, ResourceLogs, ResourceSpans, RpcStatus, ScopeLogs,
    ScopeSpans, Span, Status, any_value,
};
use prost::Message;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

const TRACE_HEX: &str = "0af7651916cd43dd8448eb211c80319c";
const ROOT_HEX: &str = "b7ad6b7169203331";
const CHILD_HEX: &str = "c7ad6b7169203332";
const T0_NS: u64 = 1_764_590_000_000_000_000;

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn store() -> AppState {
    AppState::new(Arc::new(Mutex::new(
        PulseStore::open_in_memory().expect("store"),
    )))
}

fn request(method: Method, target: &str) -> ApiRequest {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    ApiRequest {
        method,
        path: path.to_owned(),
        query: parse_query_string(query),
        content_type: None,
        content_encoding: None,
        body: Bytes::new(),
        received_at_ms: 1_764_590_000_000,
    }
}

fn post(path: &str, content_type: &str, body: Vec<u8>) -> ApiRequest {
    ApiRequest {
        content_type: Some(content_type.to_owned()),
        body: Bytes::from(body),
        ..request(Method::POST, path)
    }
}

async fn body_bytes(response: HttpResponse) -> Vec<u8> {
    response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes()
        .to_vec()
}

async fn body_json(response: HttpResponse) -> Value {
    serde_json::from_slice(&body_bytes(response).await).expect("json body")
}

fn string_kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_owned())),
        }),
    }
}

fn otlp_traces() -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![string_kv("service.name", "checkout")],
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![
                    Span {
                        trace_id: hex(TRACE_HEX),
                        span_id: hex(ROOT_HEX),
                        name: "POST /api/orders".to_owned(),
                        kind: 2,
                        start_time_unix_nano: T0_NS,
                        end_time_unix_nano: T0_NS + 412_000_000,
                        status: Some(Status {
                            message: String::new(),
                            code: 2,
                        }),
                        ..Span::default()
                    },
                    Span {
                        trace_id: hex(TRACE_HEX),
                        span_id: hex(CHILD_HEX),
                        parent_span_id: hex(ROOT_HEX),
                        name: "POST /v1/charges".to_owned(),
                        kind: 3,
                        start_time_unix_nano: T0_NS + 10_000_000,
                        end_time_unix_nano: T0_NS + 400_000_000,
                        ..Span::default()
                    },
                ],
            }],
        }],
    }
}

fn otlp_logs() -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![string_kv("service.name", "checkout")],
            }),
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records: vec![OtlpLog {
                    time_unix_nano: T0_NS + 401_000_000,
                    severity_number: 17,
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(
                            "payment gateway deadline exceeded".to_owned(),
                        )),
                    }),
                    trace_id: hex(TRACE_HEX),
                    span_id: hex(CHILD_HEX),
                    ..OtlpLog::default()
                }],
            }],
        }],
    }
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(bytes).expect("gzip");
    encoder.finish().expect("gzip finish")
}

#[tokio::test]
async fn otlp_protobuf_traces_and_gzip_logs_build_a_correlated_trace() {
    let store = store();

    let response = route(
        &store,
        &post(
            "/v1/traces",
            "application/x-protobuf",
            otlp_traces().encode_to_vec(),
        ),
    );
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/x-protobuf");
    assert_eq!(response.headers()[ACCESS_CONTROL_ALLOW_ORIGIN], "*");
    let decoded = ExportTraceServiceResponse::decode(body_bytes(response).await.as_slice())
        .expect("ExportTraceServiceResponse");
    assert_eq!(decoded.partial_success, None);

    let mut logs = post(
        "/v1/logs",
        "application/x-protobuf",
        gzip(&otlp_logs().encode_to_vec()),
    );
    logs.content_encoding = Some("gzip".to_owned());
    assert_eq!(route(&store, &logs).status(), StatusCode::OK);

    let trace = body_json(route(
        &store,
        &request(Method::GET, &format!("/api/traces/{TRACE_HEX}")),
    ))
    .await;
    assert_eq!(trace["traceId"], TRACE_HEX);
    let spans = trace["spans"].as_array().expect("spans");
    assert_eq!(spans.len(), 2);
    assert_eq!(spans[0]["spanId"], ROOT_HEX);
    assert_eq!(spans[0]["parentSpanId"], Value::Null);
    assert_eq!(spans[0]["status"], "error");
    assert_eq!(spans[0]["durationMs"], 412.0);
    assert_eq!(spans[1]["parentSpanId"], ROOT_HEX);
    assert_eq!(spans[1]["service"], "checkout");
    assert_eq!(trace["logs"][0]["severity"], "ERROR");
    assert_eq!(trace["logs"][0]["attributes"]["otel.span_id"], CHILD_HEX);
}

#[tokio::test]
async fn otlp_json_ingest_replies_with_json_and_partial_success() {
    let store = store();
    let body = serde_json::json!({
        "resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "catalog"}}]},
            "scopeSpans": [{"spans": [
                {"traceId": TRACE_HEX, "spanId": ROOT_HEX, "name": "GET /api/items",
                 "startTimeUnixNano": "1764590000000000000", "endTimeUnixNano": "1764590000018000000"},
                {"traceId": TRACE_HEX, "spanId": "", "name": "missing span id"}
            ]}]
        }]
    });
    let response = route(
        &store,
        &post(
            "/v1/traces",
            "application/json; charset=utf-8",
            body.to_string().into_bytes(),
        ),
    );
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    let reply = body_json(response).await;
    assert_eq!(reply["partialSuccess"]["rejectedSpans"], "1");
    assert!(
        reply["partialSuccess"]["errorMessage"]
            .as_str()
            .is_some_and(|m| m.contains("missing span id"))
    );

    let spans = body_json(route(
        &store,
        &request(
            Method::GET,
            "/api/spans?q=service%3Acatalog+duration%3A%3E%3D18ms",
        ),
    ))
    .await;
    assert_eq!(spans["spans"].as_array().map(Vec::len), Some(1));
    assert_eq!(spans["spans"][0]["durationMs"], 18.0);
}

#[tokio::test]
async fn native_json_arrays_and_rum_beacons_are_accepted() {
    let store = store();
    let spans = r#"[{"trace_id":"t1","span_id":"s1","parent_span_id":null,"service":"checkout",
        "name":"POST /charge","status":"error","started_at_ms":1764590000000,"duration_ms":412,
        "attributes":{"http.status_code":504}}]"#;
    let response = route(
        &store,
        &post("/v1/traces", "application/json", spans.into()),
    );
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(body_json(response).await["ingested"], 1);

    let logs = r#"  [{"timestampMs":1764590000390,"service":"checkout","severity":"error",
        "traceId":"t1","body":"payment gateway timeout after 400ms","attributes":{}}]"#;
    let response = route(&store, &post("/v1/logs", "application/json", logs.into()));
    assert_eq!(response.status(), StatusCode::ACCEPTED);

    // `navigator.sendBeacon` posts a string body as text/plain to avoid a CORS preflight.
    let beacons = r#"[{"timestampMs":1000,"route":"/checkout","metric":"LCP","value":1420,"errorMessage":null}]"#;
    let response = route(
        &store,
        &post("/v1/rum", "text/plain;charset=UTF-8", beacons.into()),
    );
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(response.headers()[ACCESS_CONTROL_ALLOW_ORIGIN], "*");

    let stats = body_json(route(&store, &request(Method::GET, "/api/stats"))).await;
    assert_eq!(
        stats,
        serde_json::json!({"spans": 1, "logs": 1, "rumEvents": 1, "tailSubscribers": 0})
    );

    let bad = route(&store, &post("/v1/rum", "application/json", b"{}".to_vec()));
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
}

/// A batch the store did not commit never reaches the live tail (nor, on exporter retries, more
/// than once): tails show exactly what the query API returns.
#[tokio::test]
async fn failed_writes_are_not_streamed() {
    use http_body_util::BodyExt as _;

    let state = store();
    let mut tail = state
        .tail
        .subscribe(
            lumen_pulse_query::parse_query("").expect("parse"),
            TailKind::All,
        )
        .expect("subscribe");
    let preamble = tail.frame().await.expect("frame").expect("infallible");
    assert!(preamble.is_data());

    let poisoner = Arc::clone(&state.store);
    std::thread::spawn(move || {
        let _guard = poisoner.lock().expect("lock");
        panic!("poison the store lock");
    })
    .join()
    .expect_err("thread panicked");

    let logs = r#"[{"timestampMs":1,"service":"s","severity":"INFO","traceId":null,"body":"lost","attributes":{}}]"#;
    let response = route(&state, &post("/v1/logs", "application/json", logs.into()));
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let response = route(
        &state,
        &post(
            "/v1/traces",
            "application/x-protobuf",
            otlp_traces().encode_to_vec(),
        ),
    );
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let next = tokio::time::timeout(Duration::from_millis(200), tail.frame()).await;
    assert!(next.is_err(), "nothing was streamed: {next:?}");
}

#[tokio::test]
async fn ingest_errors_use_otlp_status_codes_and_bodies() {
    let store = store();

    let response = route(&store, &post("/v1/traces", "text/plain", b"hi".to_vec()));
    assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(body_json(response).await["code"], RPC_UNIMPLEMENTED);

    let mut missing = post("/v1/logs", "", Vec::new());
    missing.content_type = None;
    assert_eq!(
        route(&store, &missing).status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );

    let response = route(
        &store,
        &post(
            "/v1/traces",
            "application/x-protobuf",
            vec![0x0a, 0xff, 0x01],
        ),
    );
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/x-protobuf");
    let status = RpcStatus::decode(body_bytes(response).await.as_slice()).expect("rpc status");
    assert_eq!(status.code, RPC_INVALID_ARGUMENT);

    let mut brotli = post("/v1/traces", "application/x-protobuf", vec![1]);
    brotli.content_encoding = Some("br".to_owned());
    assert_eq!(
        route(&store, &brotli).status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );

    let mut bomb = post(
        "/v1/traces",
        "application/x-protobuf",
        gzip(&vec![0_u8; MAX_DECODED_BYTES + 1]),
    );
    bomb.content_encoding = Some("gzip".to_owned());
    assert_eq!(route(&store, &bomb).status(), StatusCode::PAYLOAD_TOO_LARGE);

    let response = route(&store, &request(Method::GET, "/v1/traces"));
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(response.headers()[ALLOW], "POST, OPTIONS");

    assert_eq!(
        store.store.lock().expect("lock").counts().expect("counts"),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn cors_preflight_is_limited_to_ingest_routes() {
    let store = store();
    let response = route(&store, &request(Method::OPTIONS, "/v1/traces"));
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let headers = response.headers();
    assert_eq!(headers[ACCESS_CONTROL_ALLOW_ORIGIN], "*");
    assert_eq!(headers[ACCESS_CONTROL_ALLOW_METHODS], "POST, OPTIONS");
    assert!(
        headers[ACCESS_CONTROL_ALLOW_HEADERS]
            .to_str()
            .is_ok_and(|h| h.contains("content-encoding"))
    );

    let api = route(&store, &request(Method::GET, "/api/stats"));
    assert!(api.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
    let api_preflight = route(&store, &request(Method::OPTIONS, "/api/spans"));
    assert_eq!(api_preflight.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert!(
        api_preflight
            .headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );
}

#[tokio::test]
async fn query_api_decodes_parameters_and_validates_input() {
    let store = store();
    crate::seed::seed_demo_data(&mut store.store.lock().expect("lock"), 1_764_590_000_000)
        .expect("seed");

    let spans = body_json(route(
        &store,
        &request(
            Method::GET,
            "/api/spans?q=service%3Acheckout+status%3Aerror+%7C+limit+3",
        ),
    ))
    .await;
    let spans = spans["spans"].as_array().expect("spans");
    assert!(!spans.is_empty() && spans.len() <= 3);
    assert!(
        spans
            .iter()
            .all(|s| s["service"] == "checkout" && s["status"] == "error")
    );

    let logs = body_json(route(
        &store,
        &request(
            Method::GET,
            "/api/logs?q=level:error+%22deadline+exceeded%22",
        ),
    ))
    .await;
    let logs = logs["logs"].as_array().expect("logs");
    assert_ne!(logs.len(), 0);
    assert!(logs.iter().all(|l| {
        l["severity"] == "ERROR"
            && l["body"]
                .as_str()
                .is_some_and(|b| b.contains("deadline exceeded"))
    }));

    let rollups = body_json(route(
        &store,
        &request(
            Method::GET,
            "/api/rollups?service=catalog&sinceMs=1764589500000",
        ),
    ))
    .await;
    let buckets = rollups["buckets"].as_array().expect("buckets");
    assert_ne!(buckets.len(), 0);
    assert!(buckets.iter().all(|b| {
        b["service"] == "catalog"
            && b["bucketStartMs"]
                .as_i64()
                .is_some_and(|t| t >= 1_764_589_500_000)
    }));

    let combined = body_json(route(
        &store,
        &request(Method::GET, "/api/rollups?combined=true"),
    ))
    .await;
    let combined = combined["buckets"].as_array().expect("combined buckets");
    assert!(combined.iter().all(|b| b["service"] == "*"));
    assert!(
        combined
            .windows(2)
            .all(|w| w[0]["bucketStartMs"].as_i64() < w[1]["bucketStartMs"].as_i64()),
        "combined buckets are strictly increasing in time"
    );

    for (target, status) in [
        ("/api/spans?q=duration%3A%3Efast", StatusCode::BAD_REQUEST),
        ("/api/logs?q=%22unterminated", StatusCode::BAD_REQUEST),
        ("/api/spans?q=%7C+limit+0", StatusCode::BAD_REQUEST),
        ("/api/rollups?sinceMs=yesterday", StatusCode::BAD_REQUEST),
        (&format!("/api/traces/{TRACE_HEX}"), StatusCode::NOT_FOUND),
        ("/api/traces/", StatusCode::BAD_REQUEST),
        ("/api/nope", StatusCode::NOT_FOUND),
        ("/healthz", StatusCode::OK),
    ] {
        assert_eq!(
            route(&store, &request(Method::GET, target)).status(),
            status,
            "{target}"
        );
    }
    // FTS5 operators and quotes inside terms stay literal phrases, never query syntax.
    for target in [
        "/api/logs?q=%22%2A%2A%2A%22",
        "/api/logs?q=NEAR%28a+b%29",
        "/api/logs?q=%22a%22%22+OR+b%22",
    ] {
        assert_eq!(
            route(&store, &request(Method::GET, target)).status(),
            StatusCode::OK,
            "{target}"
        );
    }
    assert_eq!(
        route(&store, &request(Method::DELETE, "/api/spans")).status(),
        StatusCode::METHOD_NOT_ALLOWED
    );
}

#[test]
fn query_string_decoding() {
    assert_eq!(
        parse_query_string("q=service%3Acheckout+%22a+b%22&empty=&flag&x=%E2%9C%93"),
        vec![
            ("q".to_owned(), r#"service:checkout "a b""#.to_owned()),
            ("empty".to_owned(), String::new()),
            ("flag".to_owned(), String::new()),
            ("x".to_owned(), "✓".to_owned()),
        ]
    );
    assert_eq!(parse_query_string(""), Vec::new());
}

async fn http_exchange(addr: std::net::SocketAddr, head: &str, body: &[u8]) -> (String, Vec<u8>) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stream.write_all(head.as_bytes()).await.expect("head");
    stream.write_all(body).await.expect("body");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("header terminator");
    (
        String::from_utf8_lossy(&raw[..split]).into_owned(),
        raw[split + 4..].to_vec(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serves_otlp_over_real_http_with_body_limits() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let shared: SharedStore = Arc::new(Mutex::new(PulseStore::open_in_memory().expect("store")));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, Arc::clone(&shared), async {
        let _ = stop_rx.await;
    }));

    let payload = gzip(&otlp_traces().encode_to_vec());
    let (head, body) = http_exchange(
        addr,
        &format!(
            "POST /v1/traces HTTP/1.1\r\nHost: t\r\nContent-Type: application/x-protobuf\r\n\
             Content-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        ),
        &payload,
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    assert!(
        head.to_ascii_lowercase()
            .contains("content-type: application/x-protobuf")
    );
    assert!(
        body.is_empty(),
        "full success is an empty ExportTraceServiceResponse"
    );

    let (head, body) = http_exchange(
        addr,
        "GET /api/spans?q=status%3Aerror HTTP/1.1
Host: t
Connection: close

",
        b"",
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let spans: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(spans["spans"][0]["spanId"], ROOT_HEX);

    // An oversized body is refused while the client is still sending; the server may reset the
    // connection afterwards, so read only the response head and ignore write errors.
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let (mut reader, mut writer) = stream.split();
    let head = format!(
        "POST /v1/traces HTTP/1.1\r\nHost: t\r\nContent-Type: application/x-protobuf\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        MAX_BODY_BYTES + 1
    );
    let oversized = vec![0_u8; MAX_BODY_BYTES + 1];
    let write = async {
        let _ = writer.write_all(head.as_bytes()).await;
        let _ = writer.write_all(&oversized).await;
    };
    let read = async {
        let mut raw = Vec::new();
        let mut chunk = [0_u8; 1024];
        while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => raw.extend_from_slice(&chunk[..n]),
            }
        }
        String::from_utf8_lossy(&raw).into_owned()
    };
    let ((), head) = tokio::join!(write, read);
    assert!(head.starts_with("HTTP/1.1 413"), "{head}");
    assert!(
        head.to_ascii_lowercase()
            .contains("access-control-allow-origin: *")
    );

    stop_tx.send(()).expect("stop");
    server.await.expect("join").expect("serve");
}

/// Reads from `stream` into `buf` until `needle` appears after `from`, returning its offset.
async fn read_until(
    stream: &mut tokio::net::TcpStream,
    buf: &mut Vec<u8>,
    from: usize,
    needle: &[u8],
) -> usize {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(pos) = buf[from..].windows(needle.len()).position(|w| w == needle) {
                return from + pos;
            }
            let mut chunk = [0_u8; 4096];
            let n = stream.read(&mut chunk).await.expect("read");
            assert!(
                n > 0,
                "stream closed before {:?}",
                String::from_utf8_lossy(needle)
            );
            buf.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .expect("timed out waiting for stream data")
}

/// The JSON payload of the SSE frame whose `event:` line starts at `at`.
fn sse_data(buf: &[u8], at: usize) -> Value {
    let frame = String::from_utf8_lossy(&buf[at..]);
    let data = frame
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("data line");
    serde_json::from_str(data).expect("frame json")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_tail_streams_matching_records_over_real_http() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let shared: SharedStore = Arc::new(Mutex::new(PulseStore::open_in_memory().expect("store")));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, Arc::clone(&shared), async {
        let _ = stop_rx.await;
    }));

    let mut tail = tokio::net::TcpStream::connect(addr).await.expect("connect");
    tail.write_all(
        b"GET /api/tail?q=service%3Acheckout+status%3Aerror HTTP/1.1\r\nHost: t\r\n\r\n",
    )
    .await
    .expect("subscribe");
    let mut buf = Vec::new();
    let preamble = read_until(&mut tail, &mut buf, 0, b": lumen-pulse live tail").await;
    let head = String::from_utf8_lossy(&buf[..preamble]).to_ascii_lowercase();
    assert!(head.starts_with("http/1.1 200"), "{head}");
    assert!(head.contains("content-type: text/event-stream"), "{head}");
    assert!(head.contains("cache-control: no-cache"), "{head}");
    assert!(head.contains("transfer-encoding: chunked"), "{head}");

    let (_, stats) = http_exchange(
        addr,
        "GET /api/stats HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n",
        b"",
    )
    .await;
    let stats: Value = serde_json::from_slice(&stats).expect("stats");
    assert_eq!(stats["tailSubscribers"], 1);

    // zstd-compressed OTLP protobuf: the error root span matches, the ok child does not.
    let payload = ruzstd::encoding::compress_to_vec(
        otlp_traces().encode_to_vec().as_slice(),
        ruzstd::encoding::CompressionLevel::Fastest,
    );
    let (head, _) = http_exchange(
        addr,
        &format!(
            "POST /v1/traces HTTP/1.1\r\nHost: t\r\nContent-Type: application/x-protobuf\r\n\
             Content-Encoding: zstd\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        ),
        &payload,
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    // Logs ignore span-only predicates (`status:`), exactly like `/api/logs`.
    let logs = br#"[{"timestampMs":1,"service":"checkout","severity":"warn","body":"marker"}]"#;
    let (head, _) = http_exchange(
        addr,
        &format!(
            "POST /v1/logs HTTP/1.1\r\nHost: t\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            logs.len()
        ),
        logs,
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 202"), "{head}");

    let span_at = read_until(&mut tail, &mut buf, preamble, b"event: span\n").await;
    let span = sse_data(&buf, span_at);
    assert_eq!(span["spanId"], ROOT_HEX);
    assert_eq!(span["status"], "error");
    let log_at = read_until(&mut tail, &mut buf, span_at, b"event: log\n").await;
    assert_eq!(sse_data(&buf, log_at)["severity"], "WARN");
    // Records are delivered in publish order, so the child span would precede the log.
    let between = String::from_utf8_lossy(&buf[span_at + 1..log_at]).into_owned();
    assert!(
        !between.contains("event: span"),
        "non-matching span leaked: {between}"
    );

    for (head, status) in [
        ("GET /api/tail?q=%22open HTTP/1.1", "400"),
        ("GET /api/tail?kind=metrics HTTP/1.1", "400"),
        ("POST /api/tail HTTP/1.1", "405"),
    ] {
        let (reply, _) = http_exchange(
            addr,
            &format!("{head}\r\nHost: t\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
            b"",
        )
        .await;
        assert!(
            reply.starts_with(&format!("HTTP/1.1 {status}")),
            "{head}: {reply}"
        );
    }

    // Shutting down completes the chunked stream instead of leaving it hanging.
    stop_tx.send(()).expect("stop");
    server.await.expect("join").expect("serve");
    read_until(&mut tail, &mut buf, log_at, b"\r\n0\r\n\r\n").await;
}
