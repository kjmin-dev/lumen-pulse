//! Local source-map resolution, bounded LRU caching, and exception-to-log conversion for
//! `@lumen-pulse/web` RUM beacons and Sentry DSN envelopes.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use lumen_pulse_sourcemap::{
    SentryEvent, SourceMap, StackFrame, SymbolicatedFrame, asset_basename, normalize_asset_path,
    parse_error_header, symbolicate_frames,
};
use lumen_pulse_storage::{LogRecord, PulseStore, RumBeacon};
use serde_json::{Map, Value, json};

/// Maximum parsed source maps kept in memory (0 bytes at idle).
const CACHE_CAPACITY: usize = 16;

type CacheKey = (i64, i64);
type CacheEntry = (CacheKey, Arc<SourceMap>);

/// Bounded LRU cache of parsed [`SourceMap`]s keyed by `(id, uploaded_at_ms)` so re-uploads
/// invalidate automatically and idle RSS stays flat.
#[derive(Default)]
pub struct SourceMapCache {
    entries: Mutex<VecDeque<CacheEntry>>,
}

impl SourceMapCache {
    pub fn new() -> Self {
        Self::default()
    }

    fn get(&self, key: (i64, i64)) -> Option<Arc<SourceMap>> {
        let mut guard = self.entries.lock().ok()?;
        let pos = guard.iter().position(|(k, _)| *k == key)?;
        let item = guard.remove(pos)?;
        let map = Arc::clone(&item.1);
        guard.push_front(item);
        Some(map)
    }

    fn insert(&self, key: (i64, i64), map: Arc<SourceMap>) {
        let Ok(mut guard) = self.entries.lock() else {
            return;
        };
        if let Some(pos) = guard.iter().position(|(k, _)| *k == key) {
            guard.remove(pos);
        }
        if guard.len() >= CACHE_CAPACITY {
            guard.pop_back();
        }
        guard.push_front((key, map));
    }
}

/// Resolves source maps from `store` (via `cache`) and symbolicates every frame in `frames`.
///
/// The store lock is held only for the SQLite lookups — never while parsing source map JSON/VLQ.
pub fn resolve_and_symbolicate(
    store: &Mutex<PulseStore>,
    cache: &SourceMapCache,
    release: Option<&str>,
    frames: &[StackFrame],
) -> Vec<SymbolicatedFrame> {
    if frames.is_empty() {
        return Vec::new();
    }
    let mut resolved: HashMap<(String, Option<String>), Option<Arc<SourceMap>>> = HashMap::new();
    for frame in frames {
        if frame.lineno.is_none_or(|l| l == 0) {
            continue;
        }
        let path = normalize_asset_path(&frame.filename);
        let key = (path.clone(), frame.debug_id.clone());
        if resolved.contains_key(&key) {
            continue;
        }
        let basename = asset_basename(&path);
        let lookup = store.lock().ok().and_then(|guard| {
            guard
                .find_sourcemap(release, &path, &basename, frame.debug_id.as_deref())
                .ok()
                .flatten()
        });
        let parsed = lookup.and_then(|(meta, raw_bytes)| {
            let cache_key = (meta.id, meta.uploaded_at_ms);
            if let Some(cached) = cache.get(cache_key) {
                return Some(cached);
            }
            let map = Arc::new(SourceMap::parse(&raw_bytes).ok()?);
            cache.insert(cache_key, Arc::clone(&map));
            Some(map)
        });
        resolved.insert(key, parsed);
    }

    symbolicate_frames(frames, |norm_path, debug_id| {
        resolved
            .get(&(norm_path.to_owned(), debug_id.map(str::to_owned)))
            .and_then(Clone::clone)
    })
}

/// Converts a `@lumen-pulse/web` `JS_ERROR` beacon and its symbolicated frames into a correlated
/// `ERROR` [`LogRecord`] indexed by `logs_fts` and streamed to `/api/tail`.
pub fn exception_log_from_rum(beacon: &RumBeacon, frames: &[SymbolicatedFrame]) -> LogRecord {
    let raw_msg = beacon
        .error_message
        .as_deref()
        .or(beacon.error_stack.as_deref())
        .unwrap_or("Unhandled JavaScript exception");
    let (exc_type, exc_value) = parse_error_header(raw_msg);
    let summary = format_exception_summary(exc_type.as_deref(), &exc_value, frames);
    let any_symbolicated = frames.iter().any(|f| f.symbolicated);

    let mut attrs = Map::new();
    attrs.insert("lumen.kind".to_owned(), json!("exception"));
    attrs.insert("exception.source".to_owned(), json!("rum"));
    if let Some(ty) = exc_type {
        attrs.insert("exception.type".to_owned(), json!(ty));
    }
    attrs.insert("exception.value".to_owned(), json!(exc_value));
    if let Some(release) = &beacon.release {
        attrs.insert("exception.release".to_owned(), json!(release));
    }
    if !beacon.route.is_empty() {
        attrs.insert("exception.route".to_owned(), json!(beacon.route));
    }
    attrs.insert("exception.symbolicated".to_owned(), json!(any_symbolicated));
    attrs.insert("exception.frames".to_owned(), json!(frames));
    if let Some(raw_stack) = &beacon.error_stack {
        attrs.insert("exception.rawStack".to_owned(), json!(raw_stack));
    }

    LogRecord {
        timestamp_ms: beacon.timestamp_ms,
        service: beacon
            .service
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("frontend")
            .to_owned(),
        severity: "ERROR".to_owned(),
        trace_id: beacon
            .trace_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned),
        body: summary,
        attributes: Value::Object(attrs),
    }
}

/// Converts a decoded [`SentryEvent`] and its symbolicated frames into a [`LogRecord`] indexed by
/// `logs_fts` and streamed to `/api/tail`.
pub fn exception_log_from_sentry(event: &SentryEvent, frames: &[SymbolicatedFrame]) -> LogRecord {
    let is_exception =
        event.exception_type.is_some() || event.exception_value.is_some() || !frames.is_empty();
    let value_text = event
        .exception_value
        .as_deref()
        .or(event.message.as_deref())
        .unwrap_or("Sentry event");
    let body = format_exception_summary(event.exception_type.as_deref(), value_text, frames);
    let any_symbolicated = frames.iter().any(|f| f.symbolicated);

    let mut attrs = Map::new();
    attrs.insert(
        "lumen.kind".to_owned(),
        json!(if is_exception {
            "exception"
        } else {
            "sentry.message"
        }),
    );
    attrs.insert("exception.source".to_owned(), json!("sentry"));
    if !event.event_id.is_empty() {
        attrs.insert("sentry.event_id".to_owned(), json!(event.event_id));
    }
    if let Some(ty) = &event.exception_type {
        attrs.insert("exception.type".to_owned(), json!(ty));
    }
    attrs.insert("exception.value".to_owned(), json!(value_text));
    if let Some(release) = &event.release {
        attrs.insert("exception.release".to_owned(), json!(release));
    }
    if let Some(env) = &event.environment {
        attrs.insert("exception.environment".to_owned(), json!(env));
    }
    if let Some(platform) = &event.platform {
        attrs.insert("exception.platform".to_owned(), json!(platform));
    }
    if let Some(route) = &event.route {
        attrs.insert("exception.route".to_owned(), json!(route));
    }
    attrs.insert("exception.symbolicated".to_owned(), json!(any_symbolicated));
    if !frames.is_empty() {
        attrs.insert("exception.frames".to_owned(), json!(frames));
    }
    if !event.tags.is_empty() {
        attrs.insert("sentry.tags".to_owned(), Value::Object(event.tags.clone()));
    }
    if !event.extra.is_empty() {
        attrs.insert(
            "sentry.extra".to_owned(),
            Value::Object(event.extra.clone()),
        );
    }

    LogRecord {
        timestamp_ms: event.timestamp_ms,
        service: event.service.clone(),
        severity: event.level.clone(),
        trace_id: event.trace_id.clone(),
        body,
        attributes: Value::Object(attrs),
    }
}

fn format_exception_summary(
    exc_type: Option<&str>,
    exc_value: &str,
    frames: &[SymbolicatedFrame],
) -> String {
    let headline = match exc_type {
        Some(ty) if !exc_value.is_empty() => format!("{ty}: {exc_value}"),
        Some(ty) => ty.to_owned(),
        None => exc_value.to_owned(),
    };
    let Some(top) = frames.first() else {
        return headline;
    };
    let loc = match (top.lineno, top.colno) {
        (Some(l), Some(c)) => format!("{}:{l}:{c}", top.filename),
        (Some(l), None) => format!("{}:{l}", top.filename),
        _ => top.filename.clone(),
    };
    match &top.function {
        Some(func) => format!("{headline} at {func} ({loc})"),
        None => format!("{headline} at {loc}"),
    }
}
