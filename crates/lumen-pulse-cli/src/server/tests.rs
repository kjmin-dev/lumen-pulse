use std::io::Write as _;
use std::time::Duration;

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

    let mut stats = body_json(route(&store, &request(Method::GET, "/api/stats"))).await;
    let disk = stats["disk"].take();
    assert!(disk["usedBytes"].as_u64().is_some_and(|b| b > 0), "{disk}");
    assert_eq!(disk["maxBytes"], Value::Null);
    assert_eq!(
        stats,
        serde_json::json!({"spans": 1, "logs": 1, "rumEvents": 1, "sourcemaps": 0,
                           "tailSubscribers": 0, "disk": null, "backup": null})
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
        .expect("subscribe")
        .0;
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
async fn heatmap_api_buckets_spans_and_validates_its_window() {
    let state = store();
    let spans = r#"[
        {"traceId":"t1","spanId":"a","service":"checkout","name":"GET /a","status":"ok",
         "startedAtMs":1000,"durationMs":1.024,"attributes":{}},
        {"traceId":"t2","spanId":"b","service":"checkout","name":"GET /b","status":"error",
         "startedAtMs":12000,"durationMs":2.048,"attributes":{}},
        {"traceId":"t3","spanId":"c","service":"auth","name":"GET /c","status":"ok",
         "startedAtMs":13000,"durationMs":9.0,"attributes":{}}
    ]"#;
    let response = route(
        &state,
        &post("/v1/traces", "application/json", spans.into()),
    );
    assert_eq!(response.status(), StatusCode::ACCEPTED);

    let heat = body_json(route(
        &state,
        &request(
            Method::GET,
            "/api/heatmap?q=service%3Acheckout&from=0&to=20000&columns=2",
        ),
    ))
    .await;
    assert_eq!(heat["startMs"], 0);
    assert_eq!(heat["columnMs"], 10_000);
    assert_eq!(heat["columns"], 2);
    assert_eq!(heat["rowsPerOctave"], 8);
    assert_eq!(heat["rowMin"], 80, "1.024 ms = 2^10 µs");
    assert_eq!(heat["rows"], 9, "up to 2^11 µs");
    assert_eq!(heat["total"], 2);
    assert_eq!(
        heat["counts"],
        serde_json::json!([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
    );
    assert_eq!(heat["exemplars"][1]["traceId"], "t2");
    assert_eq!(heat["exemplars"][1]["column"], 1);
    assert_eq!(heat["exemplars"][1]["row"], 8);
    assert_eq!(heat["exemplars"][1]["durationMs"], 2.048);

    // Without a window the last 15 minutes are used (nothing here is that recent).
    let recent = body_json(route(&state, &request(Method::GET, "/api/heatmap"))).await;
    assert_eq!(
        (recent["total"].clone(), recent["rows"].clone()),
        (0.into(), 0.into())
    );

    for bad in [
        "/api/heatmap?from=x",
        "/api/heatmap?from=10&to=10",
        "/api/heatmap?from=0&to=10&columns=0",
        "/api/heatmap?from=0&to=10&columns=721",
        "/api/heatmap?from=0&to=99999999999",
        "/api/heatmap?q=duration%3A%3Eabc",
    ] {
        let response = route(&state, &request(Method::GET, bad));
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{bad}");
        assert!(body_json(response).await["error"].is_string(), "{bad}");
    }
    let response = route(
        &state,
        &post("/api/heatmap", "application/json", Vec::new()),
    );
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);

    // A heatmap selection lists its spans through `/api/spans` bounds, slowest first.
    let traces = |spans: &Value| -> Vec<String> {
        spans["spans"]
            .as_array()
            .expect("spans")
            .iter()
            .map(|s| s["traceId"].as_str().expect("id").to_owned())
            .collect()
    };
    let all = body_json(route(
        &state,
        &request(Method::GET, "/api/spans?q=&from=0&to=20000&sort=slowest"),
    ))
    .await;
    assert_eq!(traces(&all), ["t3", "t2", "t1"]);
    let cell = body_json(route(
        &state,
        &request(
            Method::GET,
            "/api/spans?q=service%3Acheckout&from=10000&to=20000&minUs=2000&maxUs=2049",
        ),
    ))
    .await;
    assert_eq!(traces(&cell), ["t2"]);
    let exclusive = body_json(route(
        &state,
        &request(Method::GET, "/api/spans?minUs=1024&maxUs=2048"),
    ))
    .await;
    assert_eq!(traces(&exclusive), ["t1"], "maxUs is exclusive");
    for bad in [
        "/api/spans?from=x",
        "/api/spans?maxUs=1.5",
        "/api/spans?sort=fastest",
    ] {
        let response = route(&state, &request(Method::GET, bad));
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{bad}");
    }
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
    match stream.read_to_end(&mut raw).await {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionReset && !raw.is_empty() => {}
        Err(err) => panic!("read: {err}"),
    }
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

/// A tail that reconnects with `Last-Event-ID` gets the matching records it missed from
/// storage, then the live ones, with no gap and no duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_tail_resumes_from_last_event_id() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let shared: SharedStore = Arc::new(Mutex::new(PulseStore::open_in_memory().expect("store")));
    // Stored before the server starts: cursors continue from the rows already there.
    shared
        .lock()
        .expect("lock")
        .ingest_logs(&[LogRecord {
            timestamp_ms: 1,
            service: "checkout".to_owned(),
            severity: "INFO".to_owned(),
            trace_id: None,
            body: "before the server".to_owned(),
            attributes: json!({}),
        }])
        .expect("seed");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve(listener, Arc::clone(&shared), async {
        let _ = stop_rx.await;
    }));
    let post_logs = |bodies: &[&str]| {
        let records: Vec<Value> = bodies
            .iter()
            .map(|body| {
                json!({ "timestampMs": 2, "service": "checkout", "severity": "warn", "body": body })
            })
            .collect();
        serde_json::to_vec(&records).expect("json")
    };
    let ingest = async |payload: Vec<u8>| {
        let (head, _) = http_exchange(
            addr,
            &format!(
                "POST /v1/logs HTTP/1.1\r\nHost: t\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n",
                payload.len()
            ),
            &payload,
        )
        .await;
        assert!(head.starts_with("HTTP/1.1 202"), "{head}");
    };
    let open = |last_event_id: Option<&str>| {
        let header = last_event_id.map_or(String::new(), |id| format!("Last-Event-ID: {id}\r\n"));
        async move {
            let mut tail = tokio::net::TcpStream::connect(addr).await.expect("connect");
            tail.write_all(
                format!("GET /api/tail?q=%22timeout%22 HTTP/1.1\r\nHost: t\r\n{header}\r\n")
                    .as_bytes(),
            )
            .await
            .expect("subscribe");
            tail
        }
    };

    let mut first = open(None).await;
    let mut buf = Vec::new();
    let preamble = read_until(&mut first, &mut buf, 0, b": lumen-pulse live tail").await;
    assert!(
        String::from_utf8_lossy(&buf[..preamble]).contains("\nid: 0:1\n"),
        "starts after the stored log"
    );
    ingest(post_logs(&["timeout one", "unrelated"])).await;
    let at = read_until(&mut first, &mut buf, preamble, b"event: log\n").await;
    let frame = String::from_utf8_lossy(&buf[..at]).into_owned();
    assert!(frame.ends_with("id: 0:2\n"), "{frame}");
    drop(first);

    // Missed while disconnected: two matching logs among others.
    ingest(post_logs(&["timeout two", "fine", "timeout three"])).await;

    let mut resumed = open(Some("0:2")).await;
    let mut buf = Vec::new();
    let preamble = read_until(&mut resumed, &mut buf, 0, b": lumen-pulse live tail").await;
    let two = read_until(&mut resumed, &mut buf, preamble, b"event: log\n").await;
    assert_eq!(sse_data(&buf, two)["body"], "timeout two");
    let three = read_until(&mut resumed, &mut buf, two + 1, b"event: log\n").await;
    assert_eq!(sse_data(&buf, three)["body"], "timeout three");
    let caught_up = read_until(&mut resumed, &mut buf, three, b"\nid: 0:6\n\n").await;
    ingest(post_logs(&["timeout four"])).await;
    let four = read_until(&mut resumed, &mut buf, caught_up, b"event: log\n").await;
    assert_eq!(sse_data(&buf, four)["body"], "timeout four");
    let text = String::from_utf8_lossy(&buf).into_owned();
    assert_eq!(text.matches("event: log\n").count(), 3, "{text}");
    assert!(!text.contains("lagged"), "{text}");

    // A malformed cursor is ignored: the stream just goes live.
    let mut fresh = open(Some("garbage")).await;
    let mut buf = Vec::new();
    let preamble = read_until(&mut fresh, &mut buf, 0, b": lumen-pulse live tail").await;
    assert!(String::from_utf8_lossy(&buf[..preamble]).contains("\nid: 0:7\n"));

    stop_tx.send(()).expect("stop");
    server.await.expect("join").expect("serve");
}

/// `--ingest-token` guards OTLP ingestion before its body is read; `--read-token` guards the
/// query API and live tail, which accept the bearer token or the console's session cookie.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokens_guard_ingestion_and_reads() {
    use crate::auth::{Auth, AuthConfig};

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let shared: SharedStore = Arc::new(Mutex::new(PulseStore::open_in_memory().expect("store")));
    let auth = Auth::new(AuthConfig {
        ingest_token: Some("ingest-123".to_owned()),
        read_token: Some("read-456".to_owned()),
        sentry_key: None,
    })
    .expect("auth");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_with(
        listener,
        Arc::clone(&shared),
        auth,
        None,
        async {
            let _ = stop_rx.await;
        },
    ));
    let exchange = async |head: String, body: &[u8]| {
        http_exchange(
            addr,
            &format!("{head}Host: t\r\nConnection: close\r\n\r\n"),
            body,
        )
        .await
    };
    let spans = br#"[{"traceId":"t","spanId":"s","service":"a","name":"n","status":"ok","startedAtMs":1,"durationMs":1}]"#;
    let post_spans = |auth: &str| {
        format!(
            "POST /v1/traces HTTP/1.1\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n{auth}",
            spans.len()
        )
    };

    let (head, body) = exchange(post_spans(""), spans).await;
    assert!(head.starts_with("HTTP/1.1 401"), "{head}");
    let lower = head.to_ascii_lowercase();
    assert!(
        lower.contains("www-authenticate: bearer realm=\"lumen-pulse ingest\""),
        "{head}"
    );
    assert!(lower.contains("access-control-allow-origin: *"), "{head}");
    assert!(String::from_utf8_lossy(&body).contains("ingest token"));
    let (head, _) = exchange(post_spans("Authorization: Bearer read-456\r\n"), spans).await;
    assert!(
        head.starts_with("HTTP/1.1 401"),
        "the read token does not ingest: {head}"
    );
    let (head, _) = exchange(post_spans("Authorization: Bearer ingest-123\r\n"), spans).await;
    assert!(head.starts_with("HTTP/1.1 202"), "{head}");
    // Preflights, beacons, and liveness stay open.
    let (head, _) = exchange("OPTIONS /v1/traces HTTP/1.1\r\n".to_owned(), b"").await;
    assert!(head.starts_with("HTTP/1.1 204"), "{head}");
    assert!(
        head.to_ascii_lowercase()
            .contains("authorization, content-type"),
        "{head}"
    );
    let beacon = br#"[{"timestampMs":1,"route":"/","metric":"LCP","value":1.0}]"#;
    let (head, _) = exchange(
        format!(
            "POST /v1/rum HTTP/1.1\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n",
            beacon.len()
        ),
        beacon,
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 202"), "{head}");
    let (head, _) = exchange("GET /healthz HTTP/1.1\r\n".to_owned(), b"").await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");

    // Reads: refused without credentials, allowed with the bearer token.
    for target in ["/api/spans", "/api/stats", "/api/tail", "/api/heatmap"] {
        let (head, _) = exchange(format!("GET {target} HTTP/1.1\r\n"), b"").await;
        assert!(head.starts_with("HTTP/1.1 401"), "{target}: {head}");
    }
    let (head, body) = exchange(
        "GET /api/spans HTTP/1.1\r\nAuthorization: Bearer read-456\r\n".to_owned(),
        b"",
    )
    .await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let spans: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(spans["spans"].as_array().map(Vec::len), Some(1));

    // The console's sign-in: status, a wrong token, then a session cookie.
    let (head, body) = exchange("GET /api/session HTTP/1.1\r\n".to_owned(), b"").await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let status: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(status, json!({ "required": true, "authenticated": false }));
    let sign_in = |token: &str| {
        let body = json!({ "token": token }).to_string();
        (
            format!(
                "POST /api/session HTTP/1.1\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\n",
                body.len()
            ),
            body,
        )
    };
    let (head, body) = sign_in("nope");
    let (head, _) = exchange(head, body.as_bytes()).await;
    assert!(head.starts_with("HTTP/1.1 401"), "{head}");
    assert!(!head.to_ascii_lowercase().contains("set-cookie"), "{head}");
    let (head, body) = sign_in("read-456");
    let (head, _) = exchange(head, body.as_bytes()).await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let cookie_line = head
        .lines()
        .find(|line| line.to_ascii_lowercase().starts_with("set-cookie:"))
        .expect("set-cookie");
    assert!(cookie_line.contains("HttpOnly"), "{cookie_line}");
    assert!(cookie_line.contains("SameSite=Strict"), "{cookie_line}");
    assert!(cookie_line.contains("Path=/api"), "{cookie_line}");
    let pair = cookie_line
        .split_once(':')
        .map(|(_, v)| v.trim())
        .and_then(|v| v.split(';').next())
        .expect("cookie pair")
        .to_owned();
    let with_cookie = |target: &str| format!("GET {target} HTTP/1.1\r\nCookie: {pair}\r\n");
    let (head, body) = exchange(with_cookie("/api/session"), b"").await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    let status: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(status["authenticated"], true);
    let (head, _) = exchange(with_cookie("/api/stats"), b"").await;
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    // The live tail accepts the cookie too (`EventSource` sends it).
    let mut tail = tokio::net::TcpStream::connect(addr).await.expect("connect");
    tail.write_all(
        with_cookie("/api/tail")
            .replace("\r\n", "\r\nHost: t\r\n")
            .as_bytes(),
    )
    .await
    .expect("subscribe");
    tail.write_all(b"\r\n").await.expect("end of head");
    let mut buf = Vec::new();
    read_until(&mut tail, &mut buf, 0, b": lumen-pulse live tail").await;
    assert!(buf.starts_with(b"HTTP/1.1 200"));
    drop(tail);
    // Signing out clears the cookie.
    let (head, _) = exchange("DELETE /api/session HTTP/1.1\r\n".to_owned(), b"").await;
    assert!(head.contains("Max-Age=0"), "{head}");

    stop_tx.send(()).expect("stop");
    server.await.expect("join").expect("serve");
}

fn sample_sourcemap_json() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "version": 3,
        "file": "index-abc123.js",
        "sourceRoot": "../src/",
        "sources": ["pricing.ts", "checkout.ts"],
        "sourcesContent": [
            "export function applyDiscount(price: number, pct: number) {\n  if (pct > 100) {\n    throw new RangeError('discount exceeds 100%');\n  }\n  return price * (1 - pct / 100);\n}\n",
            "import { applyDiscount } from './pricing';\nexport function submitOrder() {\n  return applyDiscount(50, 150);\n}\n"
        ],
        "names": ["applyDiscount", "total"],
        "debugId": "11111111-2222-3333-4444-555555555555",
        "mappings": "AAEIA,oBACEC;ACHN"
    }))
    .expect("sourcemap json")
}

#[tokio::test]
async fn sourcemap_crud_symbolicate_and_rum_exception_flow() {
    let state = store();

    // Invalid source map is rejected with 400.
    let bad = route(
        &state,
        &post(
            "/api/sourcemaps?release=1.0.0&urlPath=/assets/index-abc123.js",
            "application/json",
            br#"{"version":2,"mappings":""}"#.to_vec(),
        ),
    );
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    // Upload gzipped source map with `.map` suffix (normalized to `/assets/index-abc123.js`).
    let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
    gz.write_all(&sample_sourcemap_json()).expect("write gz");
    let compressed = gz.finish().expect("finish gz");
    let mut upload_req = post(
        "/api/sourcemaps?release=web@1.0.0&urlPath=/assets/index-abc123.js.map",
        "application/json",
        compressed,
    );
    upload_req.content_encoding = Some("gzip".to_owned());
    let uploaded = route(&state, &upload_req);
    assert_eq!(uploaded.status(), StatusCode::CREATED);
    let meta = body_json(uploaded).await;
    let map_id = meta["id"].as_i64().expect("id");
    assert_eq!(meta["release"], "web@1.0.0");
    assert_eq!(meta["urlPath"], "/assets/index-abc123.js");
    assert_eq!(meta["debugId"], "11111111-2222-3333-4444-555555555555");

    // List and stats reflect the uploaded map.
    let listed = body_json(route(&state, &request(Method::GET, "/api/sourcemaps"))).await;
    assert_eq!(listed["sourcemaps"].as_array().expect("arr").len(), 1);
    let stats = body_json(route(&state, &request(Method::GET, "/api/stats"))).await;
    assert_eq!(stats["sourcemaps"], 1);

    // Direct POST /api/symbolicate works.
    let sym_resp = route(
        &state,
        &post(
            "/api/symbolicate",
            "application/json",
            serde_json::to_vec(&json!({
                "release": "web@1.0.0",
                "stack": "RangeError: discount exceeds 100%\n    at r (https://shop.example.com/assets/index-abc123.js:1:5)\n    at c (https://shop.example.com/assets/index-abc123.js:2:1)"
            }))
            .expect("json"),
        ),
    );
    assert_eq!(sym_resp.status(), StatusCode::OK);
    let sym = body_json(sym_resp).await;
    assert_eq!(sym["frames"][0]["symbolicated"], true);
    assert_eq!(sym["frames"][0]["filename"], "src/pricing.ts");
    assert_eq!(sym["frames"][0]["lineno"], 3);
    assert_eq!(sym["frames"][0]["function"], "applyDiscount");
    assert_eq!(
        sym["frames"][0]["contextLine"],
        "    throw new RangeError('discount exceeds 100%');"
    );

    // RUM JS_ERROR beacon symbolicates into a correlated ERROR log searchable via FTS5.
    let rum_body = serde_json::to_vec(&json!([
        {
            "timestampMs": 1_764_590_005_000_i64,
            "route": "/checkout",
            "metric": "JS_ERROR",
            "value": 1,
            "errorMessage": "RangeError: discount exceeds 100%",
            "errorStack": "RangeError: discount exceeds 100%\n    at r (https://shop.example.com/assets/index-abc123.js:1:5)",
            "traceId": TRACE_HEX,
            "release": "web@1.0.0",
            "service": "web-checkout"
        }
    ]))
    .expect("rum");
    let rum_resp = route(&state, &post("/v1/rum", "text/plain", rum_body));
    assert_eq!(rum_resp.status(), StatusCode::ACCEPTED);

    // FTS5 search finds the exception by its original TypeScript file & function name!
    let logs = body_json(route(
        &state,
        &request(Method::GET, "/api/logs?q=service:web-checkout+pricing.ts"),
    ))
    .await;
    let list = logs["logs"].as_array().expect("logs");
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["severity"], "ERROR");
    assert_eq!(list[0]["traceId"], TRACE_HEX);
    assert_eq!(list[0]["attributes"]["lumen.kind"], "exception");
    assert_eq!(list[0]["attributes"]["exception.source"], "rum");
    assert_eq!(list[0]["attributes"]["exception.symbolicated"], true);
    assert_eq!(
        list[0]["attributes"]["exception.frames"][0]["filename"],
        "src/pricing.ts"
    );

    // Delete source map.
    let del = route(
        &state,
        &request(Method::DELETE, &format!("/api/sourcemaps/{map_id}")),
    );
    assert_eq!(del.status(), StatusCode::OK);
    let del_again = route(
        &state,
        &request(Method::DELETE, &format!("/api/sourcemaps/{map_id}")),
    );
    assert_eq!(del_again.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn sentry_envelope_and_store_bridge_symbolicate_and_correlate() {
    let state = store();
    // Upload source map via JSON wrapper body.
    let wrapper = serde_json::to_vec(&json!({
        "release": "web@2.0.0",
        "urlPath": "/assets/index-abc123.js",
        "map": serde_json::from_slice::<Value>(&sample_sourcemap_json()).expect("val")
    }))
    .expect("wrapper");
    assert_eq!(
        route(
            &state,
            &post("/api/sourcemaps", "application/json", wrapper)
        )
        .status(),
        StatusCode::CREATED
    );

    let event_json = serde_json::to_string(&json!({
        "event_id": "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4",
        "timestamp": 1_764_590_010.5,
        "level": "error",
        "platform": "javascript",
        "release": "web@2.0.0",
        "contexts": { "trace": { "trace_id": TRACE_HEX } },
        "exception": {
            "values": [{
                "type": "RangeError",
                "value": "discount exceeds 100%",
                "stacktrace": {
                    "frames": [
                        { "filename": "https://shop.example.com/assets/index-abc123.js", "function": "c", "lineno": 2, "colno": 1 },
                        { "filename": "https://shop.example.com/assets/index-abc123.js", "function": "r", "lineno": 1, "colno": 5 }
                    ]
                }
            }]
        }
    }))
    .expect("event");
    let envelope = format!(
        "{{\"event_id\":\"a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4\"}}\n\
         {{\"type\":\"session\"}}\n{{\"sid\":\"s1\"}}\n\
         {{\"type\":\"event\",\"length\":{}}}\n{}\n",
        event_json.len(),
        event_json
    );
    let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
    gz.write_all(envelope.as_bytes()).expect("gz");
    let mut env_req = post(
        "/api/shop-web/envelope/",
        "application/x-sentry-envelope",
        gz.finish().expect("finish"),
    );
    env_req.content_encoding = Some("gzip".to_owned());
    let resp = route(&state, &env_req);
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some("*")
    );
    let reply = body_json(resp).await;
    assert_eq!(reply["id"], "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4");

    // Stored as symbolicated ERROR log correlated to TRACE_HEX.
    let trace = body_json(route(
        &state,
        &request(Method::GET, &format!("/api/traces/{TRACE_HEX}")),
    ))
    .await;
    let logs = trace["logs"].as_array().expect("logs");
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0]["service"], "shop-web");
    assert_eq!(logs[0]["attributes"]["exception.source"], "sentry");
    assert_eq!(logs[0]["attributes"]["exception.symbolicated"], true);
    assert_eq!(
        logs[0]["attributes"]["exception.frames"][0]["filename"],
        "src/pricing.ts"
    );
    assert_eq!(
        logs[0]["attributes"]["exception.frames"][1]["filename"],
        "src/checkout.ts"
    );
}

#[tokio::test]
async fn sentry_key_is_checked_before_body_over_tcp() {
    use crate::auth::{Auth, AuthConfig};

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let shared: SharedStore = Arc::new(Mutex::new(PulseStore::open_in_memory().expect("store")));
    let auth = Auth::new(AuthConfig {
        ingest_token: None,
        read_token: Some("read-secret".to_owned()),
        sentry_key: Some("dsn-key-99".to_owned()),
    })
    .expect("auth");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_with(listener, shared, auth, None, async {
        let _ = stop_rx.await;
    }));

    // Unauthenticated oversized Sentry POST gets 401 before body is read (not 413).
    let oversized = format!(
        "POST /api/1/envelope/ HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        MAX_BODY_BYTES + 1024
    );
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stream.write_all(oversized.as_bytes()).await.expect("write");
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw).await;
    let head = String::from_utf8_lossy(&raw);
    assert!(head.starts_with("HTTP/1.1 401"), "{head}");

    // Valid `?sentry_key=dsn-key-99` succeeds even though `--read-token` is set on `/api/*`.
    let body = "{\"event_id\":\"1234\"}\n{\"type\":\"session\"}\n{\"sid\":\"1\"}\n";
    let ok_req = format!(
        "POST /api/1/envelope/?sentry_key=dsn-key-99 HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stream.write_all(ok_req.as_bytes()).await.expect("write");
    let mut raw = Vec::new();
    match stream.read_to_end(&mut raw).await {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionReset && !raw.is_empty() => {}
        Err(err) => panic!("read: {err}"),
    }
    let resp = String::from_utf8_lossy(&raw);
    assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
    assert!(resp.contains("\"id\":\"1234\""), "{resp}");

    stop_tx.send(()).expect("stop");
    server.await.expect("join").expect("serve");
}

#[tokio::test]
async fn stats_report_the_disk_limit_and_backup_health() {
    let mut store = PulseStore::open_in_memory().expect("open");
    store.set_max_disk_bytes(Some(200_000_000)).expect("limit");
    let status = SharedBackupStatus::default();
    let state = AppState {
        backup: Some(Arc::clone(&status)),
        ..AppState::new(Arc::new(Mutex::new(store)))
    };
    status.lock().expect("status").last_error = Some("refused".to_owned());
    let stats = body_json(route(&state, &request(Method::GET, "/api/stats"))).await;
    assert_eq!(stats["disk"]["maxBytes"], 200_000_000);
    assert_eq!(
        stats["backup"],
        serde_json::json!({"lastSuccessMs": null, "lastError": "refused", "segments": 0,
                           "uploadedBytes": 0})
    );
}
