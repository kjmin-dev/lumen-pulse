//! Decodes OTLP payloads encoded by the official `opentelemetry-proto` runtime
//! (see `fixtures/generate.py`), independently checking the hand-declared Protobuf field tags.

use lumen_pulse_otlp::{
    Encoding, decode_log_request, decode_trace_request, logs_from_request, spans_from_request,
};
use serde_json::json;

const TRACES: &[u8] = include_bytes!("fixtures/traces.binpb");
const LOGS: &[u8] = include_bytes!("fixtures/logs.binpb");
const TRACE_ID: &str = "5b8efff798038103d269b633813fc60c";
const T0_MS: i64 = 1_544_712_660_000;

#[test]
fn upstream_encoded_traces_decode_field_for_field() {
    let batch =
        spans_from_request(decode_trace_request(TRACES, Encoding::Protobuf).expect("decode"));
    assert_eq!(batch.rejected, 0);
    assert_eq!(batch.spans.len(), 2);

    let root = &batch.spans[0];
    assert_eq!(root.trace_id, TRACE_ID);
    assert_eq!(root.span_id, "eee19b7ec3c1b174");
    assert_eq!(root.parent_span_id, None);
    assert_eq!(root.service, "checkout");
    assert_eq!(root.name, "POST /api/orders");
    assert_eq!(root.status, "error");
    assert_eq!(root.started_at_ms, T0_MS);
    assert!((root.duration_ms - 412.0).abs() < f64::EPSILON);

    let attrs = &root.attributes;
    assert_eq!(attrs["http.response.status_code"], 504);
    assert_eq!(attrs["http.route"], "/api/orders");
    assert_eq!(attrs["retryable"], true);
    assert_eq!(attrs["load"], 0.75);
    assert_eq!(attrs["payload"], "AP9vaw==");
    assert_eq!(attrs["tags"], json!(["a", -7]));
    assert_eq!(attrs["nested"], json!({"inner": "v"}));
    assert_eq!(attrs["otel.span.kind"], "server");
    assert_eq!(attrs["otel.duration_ns"], 412_000_000);
    assert_eq!(
        attrs["otel.status_description"],
        "upstream deadline exceeded"
    );
    assert_eq!(attrs["otel.scope.name"], "io.opentelemetry.http");
    assert_eq!(attrs["otel.scope.version"], "1.2.3");
    assert_eq!(
        attrs["otel.resource"],
        json!({"service.name": "checkout", "host.name": "vps-1"})
    );
    assert_eq!(
        attrs["otel.events"],
        json!([{
            "name": "exception",
            "timestampMs": T0_MS + 400,
            "attributes": {"exception.message": "gateway timeout"}
        }])
    );
    assert_eq!(
        attrs["otel.links"],
        json!([{"traceId": "0af7651916cd43dd8448eb211c80319c", "spanId": "b7ad6b7169203331"}])
    );

    let child = &batch.spans[1];
    assert_eq!(child.parent_span_id.as_deref(), Some("eee19b7ec3c1b174"));
    assert_eq!(child.status, "ok");
    assert_eq!(child.started_at_ms, T0_MS + 5);
    assert!(
        (child.duration_ms - 40.5).abs() < f64::EPSILON,
        "µs precision"
    );
    assert_eq!(child.attributes["otel.duration_ns"], 40_500_000);
    assert_eq!(child.attributes["otel.span.kind"], "client");
}

#[test]
fn upstream_encoded_logs_decode_field_for_field() {
    let batch = logs_from_request(
        decode_log_request(LOGS, Encoding::Protobuf).expect("decode"),
        0,
    );
    assert_eq!(batch.logs.len(), 2);

    let error = &batch.logs[0];
    assert_eq!(error.timestamp_ms, T0_MS + 400);
    assert_eq!(error.service, "checkout");
    assert_eq!(error.severity, "ERROR");
    assert_eq!(error.trace_id.as_deref(), Some(TRACE_ID));
    assert_eq!(error.body, "payment gateway deadline exceeded after 400ms");
    assert_eq!(error.attributes["attempt"], 3);
    assert_eq!(error.attributes["otel.span_id"], "eee19b7ec3c1b174");
    assert_eq!(error.attributes["otel.event_name"], "payment.timeout");
    assert_eq!(error.attributes["otel.severity_number"], 17);

    let info = &batch.logs[1];
    assert_eq!(info.timestamp_ms, T0_MS + 500);
    assert_eq!(info.severity, "INFO");
    assert_eq!(info.trace_id, None);
    assert_eq!(info.body, r#"{"cache":"miss"}"#);
}
