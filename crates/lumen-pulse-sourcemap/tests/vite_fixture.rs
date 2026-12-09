use std::sync::Arc;

use lumen_pulse_sourcemap::{SourceMap, parse_js_stack, symbolicate_frames};

const VITE_MAP: &[u8] = include_bytes!("fixtures/vite-bundle.js.map");

/// Verifies local symbolication of a real minified Vite 8 (Rolldown) production bundle stack trace
/// back to the original TypeScript files, lines, and embedded `sourcesContent` lines.
#[test]
fn symbolicates_real_vite_production_stack_trace() {
    let map = Arc::new(SourceMap::parse(VITE_MAP).expect("parse real Vite source map"));
    assert!(map.sources_len() >= 2);

    let minified_stack = "\
RangeError: discount 150% exceeds 100%
    at e (https://shop.example.com/assets/checkout-bundle.js:3:21)
    at Module.t (https://shop.example.com/assets/checkout-bundle.js:8:9)";

    let raw = parse_js_stack(minified_stack);
    assert_eq!(raw.len(), 2);

    let sym = symbolicate_frames(&raw, |path, _| {
        (path == "/assets/checkout-bundle.js").then(|| Arc::clone(&map))
    });
    assert_eq!(sym.len(), 2);

    assert!(sym[0].symbolicated);
    assert!(
        sym[0].filename.ends_with("pricing.ts"),
        "expected pricing.ts, got {}",
        sym[0].filename
    );
    assert_eq!(sym[0].lineno, Some(3));
    assert!(
        sym[0]
            .context_line
            .as_deref()
            .is_some_and(|line| line.contains("RangeError")),
        "expected RangeError context line, got {:?}",
        sym[0].context_line
    );

    assert!(sym[1].symbolicated);
    assert!(
        sym[1].filename.ends_with("entry.ts"),
        "expected entry.ts, got {}",
        sym[1].filename
    );
    assert_eq!(sym[1].lineno, Some(3));
    assert!(
        sym[1]
            .context_line
            .as_deref()
            .is_some_and(|line| line.contains("applyDiscount")),
        "expected applyDiscount context line, got {:?}",
        sym[1].context_line
    );
}
