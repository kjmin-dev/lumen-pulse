//! Maps decoded OTLP requests onto Lumen Pulse storage records.

use lumen_pulse_storage::{LogRecord, SpanRecord};
use serde_json::{Map, Number, Value, json};

use crate::json::base64_encode;
use crate::proto::{
    AnyValue, ExportLogsServiceRequest, ExportTraceServiceRequest, InstrumentationScope, KeyValue,
    Resource, Span, any_value,
};

/// Service name used when a resource carries no `service.name` attribute (OTel SDK default).
pub const UNKNOWN_SERVICE: &str = "unknown_service";

const NANOS_PER_MILLI: u64 = 1_000_000;
const NANOS_PER_MICRO: u64 = 1_000;

/// Spans accepted from one export request, plus how many were rejected and why.
#[derive(Debug, Default, PartialEq)]
pub struct SpanBatch {
    pub spans: Vec<SpanRecord>,
    pub rejected: u64,
    pub first_error: Option<String>,
}

/// Logs accepted from one export request, plus how many were rejected and why.
#[derive(Debug, Default, PartialEq)]
pub struct LogBatch {
    pub logs: Vec<LogRecord>,
    pub rejected: u64,
    pub first_error: Option<String>,
}

/// Flattens `resourceSpans[].scopeSpans[].spans[]` into storage records.
///
/// - `service` comes from the resource's `service.name` (falling back to `unknown_service`).
/// - IDs become lowercase hex; an all-zero or empty `parentSpanId` marks a root span.
/// - `status` is `"error"` for `STATUS_CODE_ERROR` and `"ok"` otherwise, matching the DSL.
/// - Span attributes are stored top-level; OTLP metadata goes under `otel.*` keys (`otel.resource`,
///   `otel.scope.name`, `otel.span.kind`, `otel.duration_ns`, `otel.events`, `otel.links`, ...).
///
/// Spans whose trace or span ID is not a valid non-zero 16/8-byte ID are rejected and counted,
/// so the server can answer with an OTLP partial-success response.
pub fn spans_from_request(request: ExportTraceServiceRequest) -> SpanBatch {
    let mut batch = SpanBatch::default();
    for resource_spans in request.resource_spans {
        let resource = resource_spans.resource.unwrap_or_default();
        let service = service_name(&resource);
        let resource_attrs = attributes_to_json(&resource.attributes);
        for scope_spans in resource_spans.scope_spans {
            let scope = scope_spans.scope.unwrap_or_default();
            for span in scope_spans.spans {
                match span_record(span, &service, &resource_attrs, &scope) {
                    Ok(record) => batch.spans.push(record),
                    Err(reason) => {
                        batch.rejected += 1;
                        batch.first_error.get_or_insert(reason);
                    }
                }
            }
        }
    }
    batch
}

/// Flattens `resourceLogs[].scopeLogs[].logRecords[]` into storage records.
///
/// - The timestamp is `timeUnixNano`, else `observedTimeUnixNano`, else `received_at_ms`.
/// - `severity` is `severityText` when present, else derived from `severityNumber`.
/// - A string body is stored verbatim; any other body is stored as compact JSON text.
/// - A malformed or all-zero `traceId` leaves the log uncorrelated instead of rejecting it.
pub fn logs_from_request(request: ExportLogsServiceRequest, received_at_ms: i64) -> LogBatch {
    let mut batch = LogBatch::default();
    for resource_logs in request.resource_logs {
        let resource = resource_logs.resource.unwrap_or_default();
        let service = service_name(&resource);
        let resource_attrs = attributes_to_json(&resource.attributes);
        for scope_logs in resource_logs.scope_logs {
            let scope = scope_logs.scope.unwrap_or_default();
            for record in scope_logs.log_records {
                let nanos = if record.time_unix_nano != 0 {
                    record.time_unix_nano
                } else {
                    record.observed_time_unix_nano
                };
                let timestamp_ms = if nanos == 0 {
                    received_at_ms
                } else {
                    nanos_to_millis(nanos)
                };
                let severity = if record.severity_text.trim().is_empty() {
                    severity_from_number(record.severity_number).to_owned()
                } else {
                    record.severity_text.trim().to_uppercase()
                };
                let body = match record.body.as_ref() {
                    None | Some(AnyValue { value: None }) => String::new(),
                    Some(AnyValue {
                        value: Some(any_value::Value::StringValue(s)),
                    }) => s.clone(),
                    Some(other) => any_value_to_json(other).to_string(),
                };

                let mut attributes = attributes_to_json(&record.attributes);
                insert_scope(&mut attributes, &scope);
                if !resource_attrs.is_empty() {
                    attributes.insert(
                        "otel.resource".to_owned(),
                        Value::Object(resource_attrs.clone()),
                    );
                }
                if let Some(span_id) = valid_id(&record.span_id, 8) {
                    attributes.insert("otel.span_id".to_owned(), Value::String(span_id));
                }
                if record.severity_number != 0 {
                    attributes.insert(
                        "otel.severity_number".to_owned(),
                        Value::from(record.severity_number),
                    );
                }
                if !record.event_name.is_empty() {
                    attributes.insert(
                        "otel.event_name".to_owned(),
                        Value::String(record.event_name.clone()),
                    );
                }

                batch.logs.push(LogRecord {
                    timestamp_ms,
                    service: service.clone(),
                    severity,
                    trace_id: valid_id(&record.trace_id, 16),
                    body,
                    attributes: Value::Object(attributes),
                });
            }
        }
    }
    batch
}

fn span_record(
    span: Span,
    service: &str,
    resource_attrs: &Map<String, Value>,
    scope: &InstrumentationScope,
) -> Result<SpanRecord, String> {
    let trace_id = valid_id(&span.trace_id, 16).ok_or_else(|| {
        format!(
            "span `{}` has invalid trace_id (expected 16 non-zero bytes, got {})",
            span.name,
            span.trace_id.len()
        )
    })?;
    let span_id = valid_id(&span.span_id, 8).ok_or_else(|| {
        format!(
            "span `{}` has invalid span_id (expected 8 non-zero bytes, got {})",
            span.name,
            span.span_id.len()
        )
    })?;
    let parent_span_id = match span.parent_span_id.len() {
        0 => None,
        8 => valid_id(&span.parent_span_id, 8),
        n => {
            return Err(format!(
                "span `{}` has invalid parent_span_id (expected 8 bytes, got {n})",
                span.name
            ));
        }
    };

    let duration_ns = span
        .end_time_unix_nano
        .saturating_sub(span.start_time_unix_nano);
    // Stored with microsecond precision (`otel.duration_ns` keeps the exact value).
    let duration_ms = lumen_pulse_storage::us_to_ms(duration_ns / NANOS_PER_MICRO);
    let status = span.status.unwrap_or_default();

    let mut attributes = attributes_to_json(&span.attributes);
    insert_scope(&mut attributes, scope);
    if !resource_attrs.is_empty() {
        attributes.insert(
            "otel.resource".to_owned(),
            Value::Object(resource_attrs.clone()),
        );
    }
    if let Some(kind) = span_kind_name(span.kind) {
        attributes.insert("otel.span.kind".to_owned(), Value::from(kind));
    }
    attributes.insert("otel.duration_ns".to_owned(), Value::from(duration_ns));
    if !status.message.is_empty() {
        attributes.insert(
            "otel.status_description".to_owned(),
            Value::String(status.message),
        );
    }
    if !span.events.is_empty() {
        let events = span
            .events
            .iter()
            .map(|event| {
                json!({
                    "name": event.name,
                    "timestampMs": nanos_to_millis(event.time_unix_nano),
                    "attributes": attributes_to_json(&event.attributes),
                })
            })
            .collect();
        attributes.insert("otel.events".to_owned(), Value::Array(events));
    }
    let links: Vec<Value> = span
        .links
        .iter()
        .filter_map(|link| {
            Some(json!({
                "traceId": valid_id(&link.trace_id, 16)?,
                "spanId": valid_id(&link.span_id, 8)?,
            }))
        })
        .collect();
    if !links.is_empty() {
        attributes.insert("otel.links".to_owned(), Value::Array(links));
    }

    Ok(SpanRecord {
        trace_id,
        span_id,
        parent_span_id,
        service: service.to_owned(),
        name: span.name,
        status: if status.code == 2 { "error" } else { "ok" }.to_owned(),
        started_at_ms: nanos_to_millis(span.start_time_unix_nano),
        duration_ms,
        attributes: Value::Object(attributes),
    })
}

fn insert_scope(attributes: &mut Map<String, Value>, scope: &InstrumentationScope) {
    if !scope.name.is_empty() {
        attributes.insert(
            "otel.scope.name".to_owned(),
            Value::String(scope.name.clone()),
        );
    }
    if !scope.version.is_empty() {
        attributes.insert(
            "otel.scope.version".to_owned(),
            Value::String(scope.version.clone()),
        );
    }
}

fn service_name(resource: &Resource) -> String {
    resource
        .attributes
        .iter()
        .rev()
        .find(|kv| kv.key == "service.name")
        .and_then(|kv| match kv.value.as_ref()?.value.as_ref()? {
            any_value::Value::StringValue(s) if !s.is_empty() => Some(s.clone()),
            _ => None,
        })
        .unwrap_or_else(|| UNKNOWN_SERVICE.to_owned())
}

/// Lowercase hex of an ID with exactly `len` bytes that are not all zero.
fn valid_id(bytes: &[u8], len: usize) -> Option<String> {
    if bytes.len() != len || bytes.iter().all(|&b| b == 0) {
        return None;
    }
    let mut out = String::with_capacity(len * 2);
    for byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    Some(out)
}

const HEX: &[u8; 16] = b"0123456789abcdef";

const fn nanos_to_millis(nanos: u64) -> i64 {
    (nanos / NANOS_PER_MILLI) as i64
}

const fn span_kind_name(kind: i32) -> Option<&'static str> {
    match kind {
        1 => Some("internal"),
        2 => Some("server"),
        3 => Some("client"),
        4 => Some("producer"),
        5 => Some("consumer"),
        _ => None,
    }
}

/// Short severity name for an OTLP `SeverityNumber` range.
pub const fn severity_from_number(number: i32) -> &'static str {
    match number {
        1..=4 => "TRACE",
        5..=8 => "DEBUG",
        9..=12 => "INFO",
        13..=16 => "WARN",
        17..=20 => "ERROR",
        21..=24 => "FATAL",
        _ => "UNSPECIFIED",
    }
}

/// Converts an OTLP attribute list into a JSON object; later duplicate keys win.
pub fn attributes_to_json(attributes: &[KeyValue]) -> Map<String, Value> {
    let mut out = Map::with_capacity(attributes.len());
    for kv in attributes {
        let value = kv.value.as_ref().map_or(Value::Null, any_value_to_json);
        out.insert(kv.key.clone(), value);
    }
    out
}

/// Converts an OTLP `AnyValue` into JSON. Bytes become base64 strings and non-finite doubles
/// become their proto3 JSON names (`"NaN"`, `"Infinity"`, `"-Infinity"`).
pub fn any_value_to_json(value: &AnyValue) -> Value {
    match &value.value {
        None => Value::Null,
        Some(any_value::Value::StringValue(s)) => Value::String(s.clone()),
        Some(any_value::Value::BoolValue(b)) => Value::Bool(*b),
        Some(any_value::Value::IntValue(i)) => Value::from(*i),
        Some(any_value::Value::DoubleValue(d)) => Number::from_f64(*d).map_or_else(
            || {
                Value::String(
                    if d.is_nan() {
                        "NaN"
                    } else if d.is_sign_negative() {
                        "-Infinity"
                    } else {
                        "Infinity"
                    }
                    .to_owned(),
                )
            },
            Value::Number,
        ),
        Some(any_value::Value::ArrayValue(array)) => {
            Value::Array(array.values.iter().map(any_value_to_json).collect())
        }
        Some(any_value::Value::KvlistValue(list)) => {
            Value::Object(attributes_to_json(&list.values))
        }
        Some(any_value::Value::BytesValue(bytes)) => Value::String(base64_encode(bytes)),
    }
}
