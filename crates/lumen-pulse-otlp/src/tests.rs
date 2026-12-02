use std::io::Write;

use flate2::Compression;
use flate2::write::{GzEncoder, ZlibEncoder};
use serde_json::json;

use super::proto::{
    AnyValue, InstrumentationScope, KeyValue, LogRecord, Resource, ResourceLogs, ResourceSpans,
    ScopeLogs, ScopeSpans, Span, Status, any_value,
};
use super::*;

const TRACE_ID: [u8; 16] = [
    0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c,
];
const ROOT_ID: [u8; 8] = [0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74];
const CHILD_ID: [u8; 8] = [0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x73];

fn string_value(s: &str) -> AnyValue {
    AnyValue {
        value: Some(any_value::Value::StringValue(s.to_owned())),
    }
}

fn kv(key: &str, value: any_value::Value) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue { value: Some(value) }),
    }
}

fn resource(service: &str) -> Resource {
    Resource {
        attributes: vec![KeyValue {
            key: "service.name".to_owned(),
            value: Some(string_value(service)),
        }],
    }
}

fn sample_traces() -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource("checkout")),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "my.library".to_owned(),
                    version: "1.0.0".to_owned(),
                }),
                spans: vec![
                    Span {
                        trace_id: TRACE_ID.to_vec(),
                        span_id: ROOT_ID.to_vec(),
                        name: "POST /api/orders".to_owned(),
                        kind: 2,
                        start_time_unix_nano: 1_544_712_660_000_000_000,
                        end_time_unix_nano: 1_544_712_661_250_000_000,
                        attributes: vec![
                            kv("http.status_code", any_value::Value::IntValue(504)),
                            kv("retry", any_value::Value::BoolValue(true)),
                            kv("ratio", any_value::Value::DoubleValue(0.5)),
                            kv("raw", any_value::Value::BytesValue(b"foo".to_vec())),
                        ],
                        status: Some(Status {
                            message: "gateway timeout".to_owned(),
                            code: 2,
                        }),
                        ..Span::default()
                    },
                    Span {
                        trace_id: TRACE_ID.to_vec(),
                        span_id: CHILD_ID.to_vec(),
                        parent_span_id: ROOT_ID.to_vec(),
                        name: "SELECT orders".to_owned(),
                        kind: 3,
                        start_time_unix_nano: 1_544_712_660_100_000_000,
                        end_time_unix_nano: 1_544_712_660_100_400_000,
                        ..Span::default()
                    },
                ],
            }],
        }],
    }
}

#[test]
fn protobuf_traces_decode_into_parent_child_records() {
    let bytes = sample_traces().encode_to_vec();
    let request = decode_trace_request(&bytes, Encoding::Protobuf).expect("decode");
    let batch = spans_from_request(request);
    assert_eq!(batch.rejected, 0);
    assert_eq!(batch.spans.len(), 2);

    let root = &batch.spans[0];
    assert_eq!(root.trace_id, "5b8efff798038103d269b633813fc60c");
    assert_eq!(root.span_id, "eee19b7ec3c1b174");
    assert_eq!(root.parent_span_id, None);
    assert_eq!(root.service, "checkout");
    assert_eq!(root.status, "error");
    assert_eq!(root.started_at_ms, 1_544_712_660_000);
    assert!((root.duration_ms - 1_250.0).abs() < f64::EPSILON);
    assert_eq!(root.attributes["http.status_code"], 504);
    assert_eq!(root.attributes["retry"], true);
    assert_eq!(root.attributes["ratio"], 0.5);
    assert_eq!(root.attributes["raw"], "Zm9v");
    assert_eq!(root.attributes["otel.span.kind"], "server");
    assert_eq!(root.attributes["otel.scope.name"], "my.library");
    assert_eq!(
        root.attributes["otel.status_description"],
        "gateway timeout"
    );
    assert_eq!(root.attributes["otel.resource"]["service.name"], "checkout");

    let child = &batch.spans[1];
    assert_eq!(child.parent_span_id.as_deref(), Some("eee19b7ec3c1b174"));
    assert_eq!(child.status, "ok");
    assert!(
        (child.duration_ms - 0.4).abs() < f64::EPSILON,
        "sub-millisecond spans keep microsecond precision"
    );
    assert_eq!(child.attributes["otel.duration_ns"], 400_000);
    assert_eq!(child.attributes["otel.span.kind"], "client");
}

/// Mirrors `opentelemetry-proto/examples/trace.json`, the canonical OTLP/JSON example.
#[test]
fn otlp_json_traces_follow_the_spec_mapping() {
    let body = json!({
      "resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "my.service"}}]},
        "scopeSpans": [{
          "scope": {"name": "my.library", "version": "1.0.0",
                    "attributes": [{"key": "my.scope.attribute", "value": {"stringValue": "x"}}]},
          "spans": [{
            "traceId": "5B8EFFF798038103D269B633813FC60C",
            "spanId": "EEE19B7EC3C1B174",
            "parentSpanId": "EEE19B7EC3C1B173",
            "name": "I'm a server span",
            "startTimeUnixNano": "1544712660000000000",
            "endTimeUnixNano": 1_544_712_661_000_000_000_u64,
            "kind": 2,
            "attributes": [
              {"key": "my.span.attr", "value": {"stringValue": "some value"}},
              {"key": "count", "value": {"intValue": "42"}},
              {"key": "list", "value": {"arrayValue": {"values": [{"intValue": 1}, {"stringValue": "a"}]}}},
              {"key": "map", "value": {"kvlistValue": {"values": [{"key": "k", "value": {"boolValue": false}}]}}},
              {"key": "nan", "value": {"doubleValue": "NaN"}},
              {"key": "bin", "value": {"bytesValue": "Zm9vYmFy"}},
              {"key": "empty", "value": {}}
            ],
            "events": [{"timeUnixNano": "1544712660500000000", "name": "exception",
                        "attributes": [{"key": "exception.message", "value": {"stringValue": "boom"}}]}],
            "links": [{"traceId": "00000000000000000000000000000001", "spanId": "0000000000000002"}],
            "status": {"code": 2, "message": "boom"},
            "unknownField": {"ignored": true}
          }]
        }]
      }]
    });
    let request =
        decode_trace_request(body.to_string().as_bytes(), Encoding::Json).expect("decode json");
    let batch = spans_from_request(request);
    assert_eq!(batch.rejected, 0);
    let span = &batch.spans[0];
    assert_eq!(span.trace_id, "5b8efff798038103d269b633813fc60c");
    assert_eq!(span.parent_span_id.as_deref(), Some("eee19b7ec3c1b173"));
    assert_eq!(span.service, "my.service");
    assert_eq!(span.status, "error");
    assert!((span.duration_ms - 1_000.0).abs() < f64::EPSILON);
    assert_eq!(span.attributes["count"], 42);
    assert_eq!(span.attributes["list"], json!([1, "a"]));
    assert_eq!(span.attributes["map"], json!({"k": false}));
    assert_eq!(span.attributes["nan"], "NaN");
    assert_eq!(span.attributes["bin"], "Zm9vYmFy");
    assert_eq!(span.attributes["empty"], serde_json::Value::Null);
    assert_eq!(span.attributes["otel.events"][0]["name"], "exception");
    assert_eq!(
        span.attributes["otel.events"][0]["timestampMs"],
        1_544_712_660_500_i64
    );
    assert_eq!(
        span.attributes["otel.links"][0]["spanId"],
        "0000000000000002"
    );
}

#[test]
fn json_accepts_snake_case_keys_enum_names_and_nulls() {
    let body = json!({
      "resource_spans": [{
        "resource": null,
        "scope_spans": [{
          "spans": [{
            "trace_id": "5b8efff798038103d269b633813fc60c",
            "span_id": "eee19b7ec3c1b174",
            "parent_span_id": "",
            "name": "op",
            "kind": "SPAN_KIND_CONSUMER",
            "start_time_unix_nano": 2_000_000,
            "end_time_unix_nano": "5000000",
            "attributes": null,
            "status": {"code": "STATUS_CODE_OK"}
          }]
        }]
      }]
    });
    let batch = spans_from_request(
        decode_trace_request(body.to_string().as_bytes(), Encoding::Json).expect("decode"),
    );
    let span = &batch.spans[0];
    assert_eq!(span.service, UNKNOWN_SERVICE);
    assert_eq!(span.parent_span_id, None);
    assert_eq!(span.started_at_ms, 2);
    assert!((span.duration_ms - 3.0).abs() < f64::EPSILON);
    assert_eq!(span.attributes["otel.span.kind"], "consumer");
    assert_eq!(span.status, "ok");
}

#[test]
fn malformed_json_and_protobuf_are_rejected() {
    for bad in [
        r#"{"resourceSpans": [{"scopeSpans": [{"spans": [{"traceId": "xyz"}]}]}]}"#,
        r#"{"resourceSpans": [{"scopeSpans": [{"spans": [{"startTimeUnixNano": "-1"}]}]}]}"#,
        r#"{"resourceSpans": [{"scopeSpans": [{"spans": [{"kind": "SPAN_KIND_BOGUS"}]}]}]}"#,
        r#"{"resourceSpans": "#,
    ] {
        let err = decode_trace_request(bad.as_bytes(), Encoding::Json).expect_err(bad);
        assert_eq!(err.rpc_code(), RPC_INVALID_ARGUMENT);
    }
    let err = decode_trace_request(&[0x0a, 0xff, 0xff, 0xff], Encoding::Protobuf)
        .expect_err("truncated protobuf");
    assert!(matches!(err, OtlpError::Protobuf(_)));
}

#[test]
fn invalid_ids_are_rejected_per_span_as_partial_success() {
    let mut request = sample_traces();
    let spans = &mut request.resource_spans[0].scope_spans[0].spans;
    spans.push(Span {
        trace_id: vec![0; 16],
        span_id: ROOT_ID.to_vec(),
        name: "zero trace".to_owned(),
        ..Span::default()
    });
    spans.push(Span {
        trace_id: TRACE_ID.to_vec(),
        span_id: vec![1, 2, 3],
        name: "short span".to_owned(),
        ..Span::default()
    });
    spans.push(Span {
        trace_id: TRACE_ID.to_vec(),
        span_id: vec![9; 8],
        parent_span_id: vec![1; 4],
        name: "short parent".to_owned(),
        ..Span::default()
    });
    let batch = spans_from_request(request);
    assert_eq!(batch.spans.len(), 2);
    assert_eq!(batch.rejected, 3);
    assert!(
        batch
            .first_error
            .as_deref()
            .is_some_and(|e| e.contains("zero trace") && e.contains("trace_id"))
    );

    let proto = encode_trace_response(Encoding::Protobuf, batch.rejected, Some("bad ids"));
    let decoded = ExportTraceServiceResponse::decode(proto.as_slice()).expect("response");
    let partial = decoded.partial_success.expect("partial success");
    assert_eq!(
        (partial.rejected_spans, partial.error_message.as_str()),
        (3, "bad ids")
    );

    let json_body: serde_json::Value =
        serde_json::from_slice(&encode_trace_response(Encoding::Json, 3, Some("bad ids")))
            .expect("json response");
    assert_eq!(
        json_body,
        json!({"partialSuccess": {"rejectedSpans": "3", "errorMessage": "bad ids"}})
    );
    assert_eq!(
        encode_trace_response(Encoding::Protobuf, 0, None),
        Vec::<u8>::new()
    );
    assert_eq!(encode_trace_response(Encoding::Json, 0, None), b"{}");
}

fn sample_logs() -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(resource("checkout")),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "app.logger".to_owned(),
                    version: String::new(),
                }),
                log_records: vec![
                    LogRecord {
                        time_unix_nano: 1_544_712_660_300_000_000,
                        severity_number: 17,
                        severity_text: "Error".to_owned(),
                        body: Some(string_value("payment gateway deadline exceeded")),
                        attributes: vec![kv("attempt", any_value::Value::IntValue(3))],
                        trace_id: TRACE_ID.to_vec(),
                        span_id: ROOT_ID.to_vec(),
                        ..LogRecord::default()
                    },
                    LogRecord {
                        observed_time_unix_nano: 1_544_712_660_400_000_000,
                        severity_number: 13,
                        body: Some(AnyValue {
                            value: Some(any_value::Value::KvlistValue(proto::KeyValueList {
                                values: vec![kv(
                                    "event",
                                    any_value::Value::StringValue("cache_miss".to_owned()),
                                )],
                            })),
                        }),
                        trace_id: vec![0; 16],
                        event_name: "cache.miss".to_owned(),
                        ..LogRecord::default()
                    },
                    LogRecord::default(),
                ],
            }],
        }],
    }
}

#[test]
fn protobuf_logs_map_severity_body_timestamps_and_correlation() {
    let bytes = sample_logs().encode_to_vec();
    let request = decode_log_request(&bytes, Encoding::Protobuf).expect("decode logs");
    let batch = logs_from_request(request, 99);
    assert_eq!(batch.rejected, 0);
    assert_eq!(batch.logs.len(), 3);

    let first = &batch.logs[0];
    assert_eq!(first.timestamp_ms, 1_544_712_660_300);
    assert_eq!(first.service, "checkout");
    assert_eq!(first.severity, "ERROR");
    assert_eq!(
        first.trace_id.as_deref(),
        Some("5b8efff798038103d269b633813fc60c")
    );
    assert_eq!(first.body, "payment gateway deadline exceeded");
    assert_eq!(first.attributes["attempt"], 3);
    assert_eq!(first.attributes["otel.span_id"], "eee19b7ec3c1b174");
    assert_eq!(first.attributes["otel.scope.name"], "app.logger");

    let second = &batch.logs[1];
    assert_eq!(
        second.timestamp_ms, 1_544_712_660_400,
        "falls back to observed time"
    );
    assert_eq!(second.severity, "WARN", "derived from severity_number");
    assert_eq!(second.trace_id, None, "all-zero trace id is uncorrelated");
    assert_eq!(second.body, r#"{"event":"cache_miss"}"#);
    assert_eq!(second.attributes["otel.event_name"], "cache.miss");

    let third = &batch.logs[2];
    assert_eq!(third.timestamp_ms, 99, "falls back to receive time");
    assert_eq!(third.severity, "UNSPECIFIED");
    assert_eq!(third.body, "");
}

/// Mirrors `opentelemetry-proto/examples/logs.json`.
#[test]
fn otlp_json_logs_follow_the_spec_mapping() {
    let body = json!({
      "resourceLogs": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "my.service"}}]},
        "scopeLogs": [{
          "scope": {"name": "my.library", "version": "1.0.0"},
          "logRecords": [{
            "timeUnixNano": "1544712660300000000",
            "observedTimeUnixNano": "1544712660300000000",
            "severityNumber": 10,
            "severityText": "Information",
            "traceId": "5B8EFFF798038103D269B633813FC60C",
            "spanId": "EEE19B7EC3C1B174",
            "body": {"stringValue": "Example log record"},
            "attributes": [{"key": "string.attribute", "value": {"stringValue": "some string"}}]
          }]
        }]
      }]
    });
    let batch = logs_from_request(
        decode_log_request(body.to_string().as_bytes(), Encoding::Json).expect("decode"),
        0,
    );
    let log = &batch.logs[0];
    assert_eq!(log.service, "my.service");
    assert_eq!(log.severity, "INFORMATION");
    assert_eq!(log.body, "Example log record");
    assert_eq!(
        log.trace_id.as_deref(),
        Some("5b8efff798038103d269b633813fc60c")
    );
    assert_eq!(log.attributes["string.attribute"], "some string");
    assert_eq!(log.attributes["otel.severity_number"], 10);
}

#[test]
fn decompression_supports_gzip_deflate_and_enforces_limits() {
    let raw = sample_traces().encode_to_vec();

    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(&raw).expect("gzip");
    let gz = gz.finish().expect("gzip finish");
    assert_eq!(
        decompress(&gz, Some("gzip"), 1 << 20)
            .expect("gunzip")
            .as_ref(),
        raw.as_slice()
    );
    assert_eq!(
        decompress(&gz, Some(" GZIP "), 1 << 20)
            .expect("case-insensitive")
            .as_ref(),
        raw.as_slice()
    );

    let mut zlib = ZlibEncoder::new(Vec::new(), Compression::default());
    zlib.write_all(&raw).expect("deflate");
    let zlib = zlib.finish().expect("deflate finish");
    assert_eq!(
        decompress(&zlib, Some("deflate"), 1 << 20)
            .expect("inflate")
            .as_ref(),
        raw.as_slice()
    );

    assert!(matches!(
        decompress(&raw, None, 1 << 20),
        Ok(Cow::Borrowed(_))
    ));
    assert!(matches!(
        decompress(&raw, Some("identity"), 4),
        Err(OtlpError::PayloadTooLarge { limit: 4 })
    ));

    // 8 MiB of zeros compresses to a few KiB: the limit must stop inflation early.
    let mut bomb = GzEncoder::new(Vec::new(), Compression::best());
    bomb.write_all(&vec![0_u8; 8 << 20]).expect("bomb");
    let bomb = bomb.finish().expect("bomb finish");
    assert!(bomb.len() < 64 << 10);
    let err = decompress(&bomb, Some("gzip"), 1 << 20).expect_err("bomb");
    assert!(matches!(err, OtlpError::PayloadTooLarge { .. }));
    assert_eq!(err.rpc_code(), RPC_RESOURCE_EXHAUSTED);

    let err = decompress(&raw, Some("gzip"), 1 << 20).expect_err("not gzip");
    assert!(matches!(err, OtlpError::Decompress { .. }));
    let err = decompress(&raw, Some("br"), 1 << 20).expect_err("brotli");
    assert_eq!(err.rpc_code(), RPC_UNIMPLEMENTED);
}

#[test]
fn zstd_bodies_decode_with_the_same_limits() {
    use ruzstd::encoding::{CompressionLevel, compress_to_vec};

    let raw = br#"{"resourceSpans":[]}"#.repeat(64);
    let frame = compress_to_vec(raw.as_slice(), CompressionLevel::Fastest);
    assert_eq!(&frame[..4], &[0x28, 0xB5, 0x2F, 0xFD], "zstd magic");
    let decoded = decompress(&frame, Some("zstd"), 1 << 20).expect("zstd");
    assert_eq!(decoded.as_ref(), raw.as_slice());

    // Concatenated frames decode to the concatenation of their contents.
    let mut two = frame.clone();
    two.extend_from_slice(&compress_to_vec(&b"tail"[..], CompressionLevel::Fastest));
    let decoded = decompress(&two, Some("ZSTD"), 1 << 20).expect("two frames");
    assert_eq!(decoded.len(), raw.len() + 4);
    assert!(decoded.ends_with(b"tail"));

    // Skippable frames (e.g. metadata written by `zstd`-compatible tools) are ignored.
    let mut skippable = vec![0x5A, 0x2A, 0x4D, 0x18, 3, 0, 0, 0, 1, 2, 3];
    skippable.extend_from_slice(&frame);
    skippable.extend_from_slice(&[0x50, 0x2A, 0x4D, 0x18, 0, 0, 0, 0]);
    let decoded = decompress(&skippable, Some("zstd"), 1 << 20).expect("skippable");
    assert_eq!(decoded.as_ref(), raw.as_slice());
    let truncated_skip = [0x50, 0x2A, 0x4D, 0x18, 9, 0, 0, 0, 1];
    assert!(decompress(&truncated_skip, Some("zstd"), 1 << 20).is_err());

    let bomb = compress_to_vec(vec![0_u8; 8 << 20].as_slice(), CompressionLevel::Fastest);
    assert!(bomb.len() < 64 << 10);
    let err = decompress(&bomb, Some("zstd"), 1 << 20).expect_err("bomb");
    assert!(matches!(err, OtlpError::PayloadTooLarge { limit } if limit == 1 << 20));
    // Exactly at the limit is fine.
    assert_eq!(
        decompress(&frame, Some("zstd"), raw.len())
            .expect("at limit")
            .len(),
        raw.len()
    );

    let err = decompress(&raw, Some("zstd"), 1 << 20).expect_err("not zstd");
    assert!(matches!(
        err,
        OtlpError::Decompress {
            encoding: "zstd",
            ..
        }
    ));
    assert_eq!(err.rpc_code(), RPC_INVALID_ARGUMENT);
    let truncated = &frame[..frame.len() / 2];
    assert!(decompress(truncated, Some("zstd"), 1 << 20).is_err());
}

#[test]
fn content_types_and_status_bodies() {
    assert_eq!(
        Encoding::from_content_type("application/x-protobuf"),
        Some(Encoding::Protobuf)
    );
    assert_eq!(
        Encoding::from_content_type("Application/JSON; charset=utf-8"),
        Some(Encoding::Json)
    );
    assert_eq!(Encoding::from_content_type("text/plain"), None);

    let proto = encode_status(Encoding::Protobuf, RPC_INVALID_ARGUMENT, "nope");
    let decoded = RpcStatus::decode(proto.as_slice()).expect("status");
    assert_eq!((decoded.code, decoded.message.as_str()), (3, "nope"));
    let json_body: serde_json::Value =
        serde_json::from_slice(&encode_status(Encoding::Json, 3, "nope")).expect("json");
    assert_eq!(json_body, json!({"code": 3, "message": "nope"}));

    let logs = encode_logs_response(Encoding::Json, 2, Some("x"));
    let logs: serde_json::Value = serde_json::from_slice(&logs).expect("logs response");
    assert_eq!(logs["partialSuccess"]["rejectedLogRecords"], "2");
}
