use std::collections::HashMap;

use serde::Deserialize;
use serde_json::{Map, Value};
use thiserror::Error;

use crate::stacktrace::{StackFrame, normalize_asset_path};

/// Upper bound on items decoded from one Sentry envelope.
pub const MAX_ENVELOPE_ITEMS: usize = 128;

#[derive(Debug, Error)]
pub enum SentryError {
    #[error("invalid Sentry envelope: {0}")]
    InvalidEnvelope(String),
    #[error("invalid Sentry JSON payload: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Sentry envelope exceeds maximum of {max} items")]
    TooManyItems { max: usize },
}

/// Decoded Sentry envelope (`POST /api/{project}/envelope/`).
#[derive(Debug, Clone, PartialEq)]
pub struct SentryEnvelope {
    pub event_id: Option<String>,
    pub dsn: Option<String>,
    pub trace_id: Option<String>,
    pub events: Vec<SentryEvent>,
    pub ignored_items: usize,
}

/// One decoded Sentry `"event"` item (or legacy `/store/` payload).
#[derive(Debug, Clone, PartialEq)]
pub struct SentryEvent {
    pub event_id: String,
    pub timestamp_ms: i64,
    pub level: String,
    pub service: String,
    pub release: Option<String>,
    pub environment: Option<String>,
    pub platform: Option<String>,
    pub trace_id: Option<String>,
    pub route: Option<String>,
    pub exception_type: Option<String>,
    pub exception_value: Option<String>,
    pub message: Option<String>,
    /// Frames ordered innermost-first (crash site at index 0), matching JS `Error.stack`.
    pub frames: Vec<StackFrame>,
    pub tags: Map<String, Value>,
    pub extra: Map<String, Value>,
}

#[derive(Deserialize)]
struct EnvelopeHeader {
    #[serde(default)]
    event_id: Option<String>,
    #[serde(default)]
    dsn: Option<String>,
    #[serde(default)]
    trace: Option<EnvelopeTrace>,
}

#[derive(Deserialize)]
struct EnvelopeTrace {
    #[serde(default)]
    trace_id: Option<String>,
}

#[derive(Deserialize)]
struct ItemHeader {
    #[serde(rename = "type")]
    item_type: String,
    #[serde(default)]
    length: Option<usize>,
}

/// Decodes a Sentry envelope body (`\n`-delimited header + typed items).
pub fn decode_envelope(
    bytes: &[u8],
    project_id: &str,
    received_at_ms: i64,
) -> Result<SentryEnvelope, SentryError> {
    if bytes.is_empty() {
        return Err(SentryError::InvalidEnvelope("empty body".to_owned()));
    }
    let (header_line, mut rest) = split_line(bytes);
    let header: EnvelopeHeader = serde_json::from_slice(header_line)?;
    let env_trace_id = header
        .trace
        .and_then(|t| t.trace_id)
        .and_then(|t| normalize_trace_id(&t));

    let mut events = Vec::new();
    let mut ignored_items = 0_usize;
    let mut item_count = 0_usize;

    while !rest.is_empty() {
        // Skip empty trailing newlines between items.
        while rest.first() == Some(&b'\n') || rest.first() == Some(&b'\r') {
            rest = &rest[1..];
        }
        if rest.is_empty() {
            break;
        }
        item_count += 1;
        if item_count > MAX_ENVELOPE_ITEMS {
            return Err(SentryError::TooManyItems {
                max: MAX_ENVELOPE_ITEMS,
            });
        }
        let (item_header_line, after_header) = split_line(rest);
        let item_header: ItemHeader = serde_json::from_slice(item_header_line)?;
        let (payload, next) = if let Some(len) = item_header.length {
            if after_header.len() < len {
                return Err(SentryError::InvalidEnvelope(format!(
                    "item `{}` declared length {len}, only {} bytes remain",
                    item_header.item_type,
                    after_header.len()
                )));
            }
            let payload = &after_header[..len];
            let mut next = &after_header[len..];
            if next.starts_with(b"\r\n") {
                next = &next[2..];
            } else if next.starts_with(b"\n") {
                next = &next[1..];
            }
            (payload, next)
        } else {
            split_line(after_header)
        };
        rest = next;

        if item_header.item_type == "event" {
            let value: Value = serde_json::from_slice(payload)?;
            let event = decode_event_value(
                &value,
                project_id,
                received_at_ms,
                header.event_id.as_deref(),
                env_trace_id.as_deref(),
            );
            events.push(event);
        } else {
            ignored_items += 1;
        }
    }

    Ok(SentryEnvelope {
        event_id: header.event_id,
        dsn: header.dsn,
        trace_id: env_trace_id,
        events,
        ignored_items,
    })
}

/// Decodes a legacy Sentry `POST /api/{project}/store/` JSON event body.
pub fn decode_store_event(
    bytes: &[u8],
    project_id: &str,
    received_at_ms: i64,
) -> Result<SentryEvent, SentryError> {
    let value: Value = serde_json::from_slice(bytes)?;
    if !value.is_object() {
        return Err(SentryError::InvalidEnvelope(
            "expected JSON object for Sentry event".to_owned(),
        ));
    }
    Ok(decode_event_value(
        &value,
        project_id,
        received_at_ms,
        None,
        None,
    ))
}

fn decode_event_value(
    value: &Value,
    project_id: &str,
    received_at_ms: i64,
    envelope_event_id: Option<&str>,
    envelope_trace_id: Option<&str>,
) -> SentryEvent {
    let obj = value.as_object();
    let get_str = |key: &str| -> Option<String> {
        obj.and_then(|m| m.get(key))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };

    let event_id = get_str("event_id")
        .or_else(|| envelope_event_id.map(str::to_owned))
        .unwrap_or_default();
    let timestamp_ms = obj
        .and_then(|m| m.get("timestamp"))
        .map_or(received_at_ms, |v| {
            parse_sentry_timestamp(v, received_at_ms)
        });
    let level = normalize_level(get_str("level").as_deref());
    let release = get_str("release");
    let environment = get_str("environment");
    let platform = get_str("platform");

    let tags = obj
        .and_then(|m| m.get("tags"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let extra = obj
        .and_then(|m| m.get("extra"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let service = tags
        .get("service")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| get_str("service"))
        .unwrap_or_else(|| default_service_for_project(project_id));

    let trace_id = obj
        .and_then(|m| m.get("contexts"))
        .and_then(|c| c.get("trace"))
        .and_then(|t| t.get("trace_id"))
        .and_then(Value::as_str)
        .and_then(normalize_trace_id)
        .or_else(|| envelope_trace_id.map(str::to_owned));

    let route = obj
        .and_then(|m| m.get("request"))
        .and_then(|r| r.get("url"))
        .and_then(Value::as_str)
        .map(normalize_asset_path)
        .or_else(|| tags.get("route").and_then(Value::as_str).map(str::to_owned));

    let debug_ids = extract_debug_ids(obj);

    // Sentry stores chained exceptions outermost-first; the last entry is the primary crash site.
    let primary_exception = obj
        .and_then(|m| m.get("exception"))
        .and_then(|e| e.get("values"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.last());

    let exception_type = primary_exception
        .and_then(|e| e.get("type"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let exception_value = primary_exception
        .and_then(|e| e.get("value"))
        .and_then(Value::as_str)
        .map(str::to_owned);

    let message = get_str("message").or_else(|| {
        obj.and_then(|m| m.get("logentry"))
            .and_then(|l| {
                l.get("formatted")
                    .or_else(|| l.get("message"))
                    .and_then(Value::as_str)
            })
            .map(str::to_owned)
    });

    let raw_frames = primary_exception
        .and_then(|e| e.get("stacktrace"))
        .and_then(|s| s.get("frames"))
        .and_then(Value::as_array)
        .or_else(|| {
            obj.and_then(|m| m.get("stacktrace"))
                .and_then(|s| s.get("frames"))
                .and_then(Value::as_array)
        });

    let mut frames = Vec::new();
    if let Some(raw_frames) = raw_frames {
        // Reverse from Sentry's oldest-first order so index 0 is the crash site.
        for frame_val in raw_frames.iter().rev() {
            if let Some(frame) = parse_sentry_frame(frame_val, &debug_ids) {
                frames.push(frame);
            }
        }
    }

    SentryEvent {
        event_id,
        timestamp_ms,
        level,
        service,
        release,
        environment,
        platform,
        trace_id,
        route,
        exception_type,
        exception_value,
        message,
        frames,
        tags,
        extra,
    }
}

fn default_service_for_project(project_id: &str) -> String {
    if !project_id.is_empty() && !project_id.bytes().all(|b| b.is_ascii_digit()) {
        project_id.to_owned()
    } else {
        format!("sentry-{project_id}")
    }
}

fn normalize_level(level: Option<&str>) -> String {
    match level.map(str::to_ascii_lowercase).as_deref() {
        Some("fatal") => "FATAL".to_owned(),
        Some("warning" | "warn") => "WARN".to_owned(),
        Some("info") => "INFO".to_owned(),
        Some("debug") => "DEBUG".to_owned(),
        _ => "ERROR".to_owned(),
    }
}

fn normalize_trace_id(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|&c| c != '-')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if cleaned.is_empty() || cleaned.len() > 64 || !cleaned.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(cleaned)
}

fn extract_debug_ids(obj: Option<&Map<String, Value>>) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Some(images) = obj
        .and_then(|m| m.get("debug_meta"))
        .and_then(|d| d.get("images"))
        .and_then(Value::as_array)
    else {
        return map;
    };
    for img in images {
        let Some(debug_id) = img.get("debug_id").and_then(Value::as_str) else {
            continue;
        };
        if debug_id.is_empty() {
            continue;
        }
        if let Some(code_file) = img.get("code_file").and_then(Value::as_str) {
            map.insert(code_file.to_owned(), debug_id.to_owned());
            map.insert(normalize_asset_path(code_file), debug_id.to_owned());
        }
    }
    map
}

fn parse_sentry_frame(val: &Value, debug_ids: &HashMap<String, String>) -> Option<StackFrame> {
    let obj = val.as_object()?;
    let filename = obj
        .get("abs_path")
        .or_else(|| obj.get("filename"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    if filename.is_empty() {
        return None;
    }
    let function = obj
        .get("function")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "?" && *s != "<anonymous>")
        .map(str::to_owned);
    let lineno = obj
        .get("lineno")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let colno = obj
        .get("colno")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let in_app = obj.get("in_app").and_then(Value::as_bool);
    let debug_id = debug_ids
        .get(&filename)
        .or_else(|| debug_ids.get(&normalize_asset_path(&filename)))
        .cloned();
    Some(StackFrame {
        function,
        filename,
        lineno,
        colno,
        debug_id,
        in_app,
    })
}

fn split_line(bytes: &[u8]) -> (&[u8], &[u8]) {
    match bytes.iter().position(|&b| b == b'\n') {
        Some(pos) => {
            let line = bytes[..pos].strip_suffix(b"\r").unwrap_or(&bytes[..pos]);
            (line, &bytes[pos + 1..])
        }
        None => (bytes.strip_suffix(b"\r").unwrap_or(bytes), &[]),
    }
}

/// Extracts `sentry_key` from an `X-Sentry-Auth` header value, e.g.
/// `Sentry sentry_version=7, sentry_key=abc123, sentry_client=sentry.javascript.browser/8.0.0`.
pub fn extract_sentry_key_from_auth(header: &str) -> Option<&str> {
    let trimmed = header.trim();
    let rest = if trimmed.len() >= 6 && trimmed[..6].eq_ignore_ascii_case("sentry") {
        trimmed[6..].trim_start()
    } else {
        return None;
    };
    for pair in rest.split(',') {
        let pair = pair.trim();
        if let Some((k, v)) = pair.split_once('=')
            && k.trim().eq_ignore_ascii_case("sentry_key")
        {
            let v = v.trim().trim_matches('"');
            if !v.is_empty() {
                return Some(v);
            }
        }
    }
    None
}

/// Parses Sentry `timestamp`: either Unix seconds (float/int) or an ISO-8601 / RFC3339 string.
pub fn parse_sentry_timestamp(value: &Value, fallback_ms: i64) -> i64 {
    if let Some(secs) = value.as_f64()
        && secs.is_finite()
        && secs > 0.0
    {
        return (secs * 1_000.0).round() as i64;
    }
    if let Some(s) = value.as_str()
        && let Some(ms) = parse_rfc3339_ms(s)
    {
        return ms;
    }
    fallback_ms
}

/// Minimal zero-dependency RFC3339 timestamp parser (`YYYY-MM-DDTHH:MM:SS[.fff](Z|±HH:MM)`).
fn parse_rfc3339_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let bytes = s.as_bytes();
    if bytes.len() < 19 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }
    if !matches!(bytes[10], b'T' | b't' | b' ') || bytes[13] != b':' || bytes[16] != b':' {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    let hour: i64 = s[11..13].parse().ok()?;
    let minute: i64 = s[14..16].parse().ok()?;
    let second: i64 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return None;
    }

    let mut rest = &s[19..];
    let mut millis: i64 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len == 0 {
            return None;
        }
        let frac = &after_dot[..digits_len];
        let mut scaled = 0_i64;
        for i in 0..3 {
            let d = frac.as_bytes().get(i).map_or(0, |b| i64::from(b - b'0'));
            scaled = scaled * 10 + d;
        }
        millis = scaled;
        rest = &after_dot[digits_len..];
    }

    let offset_secs: i64 = if rest.is_empty() || rest.eq_ignore_ascii_case("Z") {
        0
    } else if rest.len() == 6 && (rest.starts_with('+') || rest.starts_with('-')) {
        let sign = if rest.starts_with('-') { -1_i64 } else { 1_i64 };
        if rest.as_bytes()[3] != b':' {
            return None;
        }
        let oh: i64 = rest[1..3].parse().ok()?;
        let om: i64 = rest[4..6].parse().ok()?;
        sign * (oh * 3600 + om * 60)
    } else {
        return None;
    };

    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3_600 + minute * 60 + second - offset_secs;
    Some(secs * 1_000 + millis)
}

/// Howard Hinnant's civil-from-days inverse: days since 1970-01-01.
const fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month as i64;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
