use std::fmt::Write as _;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::SourceMap;

/// A single raw (possibly minified) stack frame parsed from JS `Error.stack` or a Sentry event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StackFrame {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    pub filename: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineno: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub colno: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debug_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_app: Option<bool>,
}

/// A stack frame after local source-map symbolication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolicatedFrame {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    pub filename: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineno: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub colno: Option<u32>,
    pub symbolicated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_lineno: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_colno: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_line: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pre_context: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub post_context: Vec<String>,
}

/// Splits `"TypeError: cannot read properties of undefined"` into `(Some("TypeError"), "cannot …")`.
pub fn parse_error_header(message_or_stack: &str) -> (Option<String>, String) {
    let first_line = message_or_stack
        .lines()
        .find(|line| !line.trim().is_empty())
        .map_or("", str::trim);
    if let Some((ty, val)) = first_line.split_once(':') {
        let ty = ty.trim();
        let is_ident = !ty.is_empty()
            && ty.len() <= 64
            && ty
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '$' | '.'));
        if is_ident {
            return (Some(ty.to_owned()), val.trim().to_owned());
        }
    }
    (None, first_line.to_owned())
}

/// Parses a browser or Node.js `Error.stack` string (V8/Chrome/Edge/Node, SpiderMonkey/Firefox,
/// JavaScriptCore/Safari) into frames ordered innermost-first (crash site at index 0).
pub fn parse_js_stack(stack: &str) -> Vec<StackFrame> {
    let mut frames = Vec::new();
    for raw_line in stack.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(frame) = parse_v8_frame(line).or_else(|| parse_gecko_jsc_frame(line)) {
            frames.push(frame);
        }
    }
    frames
}

/// V8 / Chrome / Edge / Node.js:
/// - `at fnName (https://example.com/app.js:1:42)`
/// - `at async fnName (https://example.com/app.js:1:42)`
/// - `at new Foo (https://example.com/app.js:1:42)`
/// - `at https://example.com/app.js:1:42`
/// - `at eval (eval at foo (https://example.com/app.js:1:10), <anonymous>:1:5)`
fn parse_v8_frame(line: &str) -> Option<StackFrame> {
    let rest = line.strip_prefix("at ")?.trim();
    if rest.is_empty() {
        return None;
    }
    // Format with parenthesized location: `fn (location)`
    if let Some(open) = rest.find('(')
        && rest.ends_with(')')
    {
        let raw_fn = rest[..open].trim();
        let inner = &rest[open + 1..rest.len() - 1];
        // Handle nested `eval at outer (url:line:col), <anonymous>:1:1` by extracting outer location
        // if inner ends with `<anonymous>` or starts with `eval at `.
        let location = if let Some(eval_rest) = inner.strip_prefix("eval at ") {
            if let (Some(e_open), Some(e_close)) = (eval_rest.find('('), eval_rest.find(')'))
                && e_close > e_open
            {
                &eval_rest[e_open + 1..e_close]
            } else {
                inner
            }
        } else {
            inner
        };
        let (filename, lineno, colno) = split_location(location)?;
        let function = clean_v8_function_name(raw_fn);
        return Some(StackFrame {
            function,
            filename,
            lineno,
            colno,
            debug_id: None,
            in_app: None,
        });
    }
    // Bare location: `at https://example.com/app.js:1:42`
    let (filename, lineno, colno) = split_location(rest)?;
    Some(StackFrame {
        function: None,
        filename,
        lineno,
        colno,
        debug_id: None,
        in_app: None,
    })
}

fn clean_v8_function_name(raw: &str) -> Option<String> {
    let trimmed = raw
        .strip_prefix("async ")
        .unwrap_or(raw)
        .strip_prefix("new ")
        .unwrap_or_else(|| raw.strip_prefix("async ").unwrap_or(raw))
        .trim();
    // Strip `[as alias]` suffix if present while keeping the method name.
    let cleaned = trimmed
        .split_once(" [as ")
        .map_or(trimmed, |(before, _)| before.trim());
    if cleaned.is_empty() || cleaned == "<anonymous>" {
        None
    } else {
        Some(cleaned.to_owned())
    }
}

/// Firefox (SpiderMonkey) & Safari (JavaScriptCore):
/// - `fnName@https://example.com/app.js:1:42`
/// - `@https://example.com/app.js:1:42`
/// - `fnName@http://localhost:5173/app.js:12`
fn parse_gecko_jsc_frame(line: &str) -> Option<StackFrame> {
    let (raw_fn, location) = line.split_once('@')?;
    let location = location.trim();
    if location.is_empty() || location == "[native code]" {
        return None;
    }
    // Avoid misparsing email-like text in error messages (require a `:line` suffix or URL/path).
    let (filename, lineno, colno) = split_location(location)?;
    lineno?;
    let raw_fn = raw_fn.trim();
    let function = if raw_fn.is_empty() {
        None
    } else {
        Some(raw_fn.to_owned())
    };
    Some(StackFrame {
        function,
        filename,
        lineno,
        colno,
        debug_id: None,
        in_app: None,
    })
}

/// Splits `location` into `(filename, lineno, colno)` from trailing `:line:col` or `:line`.
fn split_location(location: &str) -> Option<(String, Option<u32>, Option<u32>)> {
    let location = location.trim();
    if location.is_empty() || location == "native" || location == "<anonymous>" {
        return None;
    }
    let Some((before_last, last)) = location.rsplit_once(':') else {
        return Some((location.to_owned(), None, None));
    };
    let Ok(last_num) = last.parse::<u32>() else {
        return Some((location.to_owned(), None, None));
    };
    if let Some((before_prev, prev)) = before_last.rsplit_once(':')
        && let Ok(prev_num) = prev.parse::<u32>()
    {
        return Some((before_prev.to_owned(), Some(prev_num), Some(last_num)));
    }
    Some((before_last.to_owned(), Some(last_num), None))
}

/// Normalizes a JS bundle URL or path to a canonical leading-slash asset path:
/// - `https://cdn.example.com/assets/index-abc.js?v=1#h` -> `/assets/index-abc.js`
/// - `app:///assets/index-abc.js` -> `/assets/index-abc.js`
/// - `~/assets/index-abc.js` -> `/assets/index-abc.js`
/// - `file:///tmp/vite/dist/assets/index-abc.js` -> `/tmp/vite/dist/assets/index-abc.js`
/// - `assets/index-abc.js` -> `/assets/index-abc.js`
pub fn normalize_asset_path(raw: &str) -> String {
    let mut s = raw.trim();
    if let Some((before, _)) = s.split_once('#') {
        s = before;
    }
    if let Some((before, _)) = s.split_once('?') {
        s = before;
    }
    // Strip scheme + authority for http/https/app/webpack/file URLs.
    if let Some(after_scheme) = s.strip_prefix("file://") {
        s = after_scheme;
    } else if let Some(after_app) = s.strip_prefix("app://") {
        s = after_app.strip_prefix('/').unwrap_or(after_app);
    } else if let Some(scheme_pos) = s.find("://") {
        let after = &s[scheme_pos + 3..];
        s = after.find('/').map_or("", |slash| &after[slash..]);
    } else if let Some(after_tilde) = s.strip_prefix("~/") {
        s = after_tilde;
    }
    // Collapse repeated slashes and ensure leading `/`.
    let mut out = String::with_capacity(s.len() + 1);
    for seg in s.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        out.push('/');
        out.push_str(seg);
    }
    if out.is_empty() { "/".to_owned() } else { out }
}

/// Like [`normalize_asset_path`], and also strips a trailing `.map` suffix (used when uploading
/// source maps named `index-abc.js.map` so they match runtime `index-abc.js` frames).
pub fn normalize_map_url_path(raw: &str) -> String {
    let path = normalize_asset_path(raw);
    path.strip_suffix(".map").unwrap_or(&path).to_owned()
}

/// Returns the final path segment (e.g. `index-abc.js` from `/assets/index-abc.js`), or `""` for `/`.
pub fn asset_basename(url_path: &str) -> String {
    url_path
        .rsplit('/')
        .find(|seg| !seg.is_empty())
        .unwrap_or("")
        .to_owned()
}

/// Symbolicates every frame using `resolver(normalized_url_path, frame.debug_id)`.
pub fn symbolicate_frames<F>(frames: &[StackFrame], mut resolver: F) -> Vec<SymbolicatedFrame>
where
    F: FnMut(&str, Option<&str>) -> Option<Arc<SourceMap>>,
{
    frames
        .iter()
        .map(|frame| {
            let normalized = normalize_asset_path(&frame.filename);
            if let Some(line) = frame.lineno
                && line >= 1
                && let Some(map) = resolver(&normalized, frame.debug_id.as_deref())
                && let Some(loc) = map.lookup_1based(line, frame.colno.unwrap_or(1))
            {
                return SymbolicatedFrame {
                    function: loc.name.or_else(|| frame.function.clone()),
                    filename: loc.source,
                    lineno: Some(loc.line),
                    colno: Some(loc.column),
                    symbolicated: true,
                    raw_filename: Some(frame.filename.clone()),
                    raw_lineno: frame.lineno,
                    raw_colno: frame.colno,
                    context_line: loc.context_line,
                    pre_context: loc.pre_context,
                    post_context: loc.post_context,
                };
            }
            SymbolicatedFrame {
                function: frame.function.clone(),
                filename: frame.filename.clone(),
                lineno: frame.lineno,
                colno: frame.colno,
                symbolicated: false,
                raw_filename: None,
                raw_lineno: None,
                raw_colno: None,
                context_line: None,
                pre_context: Vec::new(),
                post_context: Vec::new(),
            }
        })
        .collect()
}

/// Formats symbolicated frames into a human-readable stack trace.
pub fn format_symbolicated_stack(frames: &[SymbolicatedFrame]) -> String {
    let mut out = String::new();
    for (idx, frame) in frames.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        out.push_str("  at ");
        if let Some(func) = &frame.function {
            out.push_str(func);
            out.push_str(" (");
            write_frame_location(&mut out, frame);
            out.push(')');
        } else {
            write_frame_location(&mut out, frame);
        }
    }
    out
}

fn write_frame_location(out: &mut String, frame: &SymbolicatedFrame) {
    out.push_str(&frame.filename);
    if let Some(line) = frame.lineno {
        let _ = write!(out, ":{line}");
        if let Some(col) = frame.colno {
            let _ = write!(out, ":{col}");
        }
    }
}
