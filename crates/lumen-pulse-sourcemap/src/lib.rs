//! ECMA-426 Source Map v3 parser, JS stack trace symbolicator, and Sentry envelope decoder.
//!
//! Pure Rust with zero SQLite or HTTP dependencies (like `lumen-pulse-query`).

mod map;
pub mod sentry;
mod stacktrace;

pub use map::{OriginalLocation, SourceMap, SourceMapError};
pub use sentry::{
    MAX_ENVELOPE_ITEMS, SentryEnvelope, SentryError, SentryEvent, decode_envelope,
    decode_store_event, extract_sentry_key_from_auth, parse_sentry_timestamp,
};
pub use stacktrace::{
    StackFrame, SymbolicatedFrame, asset_basename, format_symbolicated_stack, normalize_asset_path,
    normalize_map_url_path, parse_error_header, parse_js_stack, symbolicate_frames,
};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;

    fn sample_map() -> SourceMap {
        // Generated line 0:
        //   col 0 -> src 0, line 2, col 4, name 0 ("applyDiscount")
        //   col 20 -> src 0, line 3, col 6, name 1 ("total")
        // Generated line 1:
        //   col 0 -> src 1, line 0, col 0
        let raw = json!({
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
        });
        SourceMap::parse(raw.to_string().as_bytes()).expect("parse map")
    }

    #[test]
    fn parses_sourcemap_v3_and_resolves_locations_with_context() {
        let map = sample_map();
        assert_eq!(map.debug_id(), Some("11111111-2222-3333-4444-555555555555"));
        assert_eq!(map.file(), Some("index-abc123.js"));
        assert_eq!(map.sources_len(), 2);
        assert_eq!(map.mappings_len(), 3);

        // 1-based lookup: line 1, col 5 -> falls back to col 0 segment on line 0.
        let loc = map.lookup_1based(1, 5).expect("lookup");
        assert_eq!(loc.source, "src/pricing.ts");
        assert_eq!(loc.line, 3);
        assert_eq!(loc.column, 5);
        assert_eq!(loc.name.as_deref(), Some("applyDiscount"));
        assert_eq!(
            loc.context_line.as_deref(),
            Some("    throw new RangeError('discount exceeds 100%');")
        );
        assert_eq!(loc.pre_context.len(), 2);
        assert_eq!(loc.post_context.len(), 3);

        // Second segment on line 1 (0-based col 20 -> 1-based col 21).
        let loc2 = map.lookup_1based(1, 25).expect("lookup 2");
        assert_eq!(loc2.source, "src/pricing.ts");
        assert_eq!(loc2.line, 4);
        assert_eq!(loc2.column, 7);
        assert_eq!(loc2.name.as_deref(), Some("total"));

        // Second generated line.
        let loc3 = map.lookup_1based(2, 1).expect("lookup 3");
        assert_eq!(loc3.source, "src/checkout.ts");
        assert_eq!(loc3.line, 1);
        assert_eq!(loc3.column, 1);
        assert_eq!(loc3.name, None);

        // Non-existent generated line returns None.
        assert_eq!(map.lookup_1based(99, 1), None);
        assert_eq!(map.lookup_1based(0, 1), None);
    }

    #[test]
    fn parses_indexed_sections_sourcemap() {
        let raw = json!({
            "version": 3,
            "sections": [
                {
                    "offset": { "line": 0, "column": 0 },
                    "map": {
                        "version": 3,
                        "sources": ["a.ts"],
                        "names": ["first"],
                        "mappings": "AAAAA"
                    }
                },
                {
                    "offset": { "line": 10, "column": 4 },
                    "map": {
                        "version": 3,
                        "sources": ["b.ts"],
                        "names": ["second"],
                        "mappings": "AAACA"
                    }
                }
            ]
        });
        let map = SourceMap::parse(raw.to_string().as_bytes()).expect("indexed map");
        let a = map.lookup_1based(1, 1).expect("a");
        assert_eq!((a.source.as_str(), a.line, a.column), ("a.ts", 1, 1));
        assert_eq!(a.name.as_deref(), Some("first"));

        // Offset line 10 (0-based) + col 4 (0-based) => 1-based line 11, col 5.
        let b = map.lookup_1based(11, 5).expect("b");
        assert_eq!((b.source.as_str(), b.line, b.column), ("b.ts", 1, 2));
        assert_eq!(b.name.as_deref(), Some("second"));
    }

    #[test]
    fn rejects_invalid_sourcemaps() {
        assert!(matches!(
            SourceMap::parse(br#"{"version":2,"mappings":""}"#),
            Err(SourceMapError::UnsupportedVersion(2))
        ));
        assert!(matches!(
            SourceMap::parse(br#"{"version":3}"#),
            Err(SourceMapError::MissingMappings)
        ));
        assert!(matches!(
            SourceMap::parse(br#"{"version":3,"sources":["a.ts"],"mappings":"!!!"}"#),
            Err(SourceMapError::InvalidVlq { .. })
        ));
        assert!(matches!(
            SourceMap::parse(br#"{"version":3,"sources":["a.ts"],"mappings":"AA"}"#),
            Err(SourceMapError::InvalidSegment { fields: 2, .. })
        ));
        assert!(matches!(
            SourceMap::parse(br#"{"version":3,"sources":[],"mappings":"AAAA"}"#),
            Err(SourceMapError::IndexOutOfBounds {
                kind: "sources",
                ..
            })
        ));
    }

    #[test]
    fn parses_v8_firefox_and_safari_js_stacks() {
        let v8 = "\
RangeError: discount exceeds 100%
    at r (https://shop.example.com/assets/index-abc123.js?v=9:1:5)
    at async submitOrder (https://shop.example.com/assets/index-abc123.js:2:1)
    at new CheckoutForm (http://localhost:5173/assets/index-abc123.js:2:1)
    at https://shop.example.com/assets/index-abc123.js:1:22";
        let frames = parse_js_stack(v8);
        assert_eq!(frames.len(), 4);
        assert_eq!(frames[0].function.as_deref(), Some("r"));
        assert_eq!(
            frames[0].filename,
            "https://shop.example.com/assets/index-abc123.js?v=9"
        );
        assert_eq!((frames[0].lineno, frames[0].colno), (Some(1), Some(5)));
        assert_eq!(frames[1].function.as_deref(), Some("submitOrder"));
        assert_eq!(frames[2].function.as_deref(), Some("CheckoutForm"));
        assert_eq!(frames[3].function, None);

        let gecko = "r@https://shop.example.com/assets/index-abc123.js:1:5\n@https://shop.example.com/assets/index-abc123.js:2:1";
        let gframes = parse_js_stack(gecko);
        assert_eq!(gframes.len(), 2);
        assert_eq!(gframes[0].function.as_deref(), Some("r"));
        assert_eq!(gframes[1].function, None);
        assert_eq!((gframes[1].lineno, gframes[1].colno), (Some(2), Some(1)));

        let (ty, val) = parse_error_header(v8);
        assert_eq!(ty.as_deref(), Some("RangeError"));
        assert_eq!(val, "discount exceeds 100%");
    }

    #[test]
    fn normalizes_asset_paths_and_symbolicates_frames() {
        assert_eq!(
            normalize_asset_path("https://cdn.example.com/assets/index-abc.js?v=1#top"),
            "/assets/index-abc.js"
        );
        assert_eq!(
            normalize_asset_path("app:///assets/index-abc.js"),
            "/assets/index-abc.js"
        );
        assert_eq!(
            normalize_asset_path("~/assets/index-abc.js"),
            "/assets/index-abc.js"
        );
        assert_eq!(
            normalize_map_url_path("assets/index-abc.js.map"),
            "/assets/index-abc.js"
        );
        assert_eq!(asset_basename("/assets/index-abc.js"), "index-abc.js");

        let map = Arc::new(sample_map());
        let frames =
            parse_js_stack("    at r (https://shop.example.com/assets/index-abc123.js:1:5)");
        let out = symbolicate_frames(&frames, |path, _| {
            (path == "/assets/index-abc123.js").then(|| Arc::clone(&map))
        });
        assert_eq!(out.len(), 1);
        assert!(out[0].symbolicated);
        assert_eq!(out[0].filename, "src/pricing.ts");
        assert_eq!((out[0].lineno, out[0].colno), (Some(3), Some(5)));
        assert_eq!(out[0].function.as_deref(), Some("applyDiscount"));
        assert_eq!(
            out[0].raw_filename.as_deref(),
            Some("https://shop.example.com/assets/index-abc123.js")
        );
        assert_eq!(
            format_symbolicated_stack(&out),
            "  at applyDiscount (src/pricing.ts:3:5)"
        );
    }

    #[test]
    fn decodes_sentry_envelope_with_mixed_items_and_debug_ids() {
        let event_json = serde_json::to_string(&json!({
            "event_id": "9ec79c33ec9942ab8353589fcb2e04dc",
            "timestamp": "2026-12-09T12:00:00.250Z",
            "level": "error",
            "platform": "javascript",
            "release": "web@1.2.3",
            "environment": "production",
            "tags": { "service": "checkout-web" },
            "request": { "url": "https://shop.example.com/checkout?step=2" },
            "contexts": { "trace": { "trace_id": "0AF76519-16CD-43DD-8448-EB211C80319C" } },
            "debug_meta": {
                "images": [
                    {
                        "type": "sourcemap",
                        "code_file": "https://shop.example.com/assets/index-abc123.js",
                        "debug_id": "11111111-2222-3333-4444-555555555555"
                    }
                ]
            },
            "exception": {
                "values": [{
                    "type": "RangeError",
                    "value": "discount exceeds 100% — 한계 초과",
                    "stacktrace": {
                        "frames": [
                            { "filename": "https://shop.example.com/assets/index-abc123.js", "function": "outer", "lineno": 2, "colno": 1, "in_app": true },
                            { "filename": "https://shop.example.com/assets/index-abc123.js", "function": "inner", "lineno": 1, "colno": 5, "in_app": true }
                        ]
                    }
                }]
            }
        }))
        .expect("event json");
        let session_json = r#"{"sid":"abc","status":"ok"}"#;
        let envelope = format!(
            "{{\"event_id\":\"9ec79c33ec9942ab8353589fcb2e04dc\",\"dsn\":\"http://k@localhost:4318/1\"}}\n\
             {{\"type\":\"session\",\"length\":{}}}\n{}\n\
             {{\"type\":\"event\",\"length\":{}}}\n{}\n",
            session_json.len(),
            session_json,
            event_json.len(),
            event_json,
        );

        let decoded = decode_envelope(envelope.as_bytes(), "1", 999).expect("decode");
        assert_eq!(decoded.ignored_items, 1);
        assert_eq!(decoded.events.len(), 1);
        let ev = &decoded.events[0];
        assert_eq!(ev.event_id, "9ec79c33ec9942ab8353589fcb2e04dc");
        assert_eq!(ev.timestamp_ms, 1_796_817_600_250);
        assert_eq!(ev.level, "ERROR");
        assert_eq!(ev.service, "checkout-web");
        assert_eq!(ev.release.as_deref(), Some("web@1.2.3"));
        assert_eq!(ev.route.as_deref(), Some("/checkout"));
        assert_eq!(
            ev.trace_id.as_deref(),
            Some("0af7651916cd43dd8448eb211c80319c")
        );
        assert_eq!(ev.exception_type.as_deref(), Some("RangeError"));
        // Reversed: innermost frame first!
        assert_eq!(ev.frames.len(), 2);
        assert_eq!(ev.frames[0].function.as_deref(), Some("inner"));
        assert_eq!(
            ev.frames[0].debug_id.as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
        assert_eq!(ev.frames[1].function.as_deref(), Some("outer"));
    }

    #[test]
    fn extracts_sentry_key_from_auth_header() {
        assert_eq!(
            extract_sentry_key_from_auth(
                "Sentry sentry_version=7, sentry_key=deadbeef123, sentry_client=sentry.js/8"
            ),
            Some("deadbeef123")
        );
        assert_eq!(
            extract_sentry_key_from_auth("sentry sentry_key=\"abc\""),
            Some("abc")
        );
        assert_eq!(extract_sentry_key_from_auth("Bearer token"), None);
    }
}
