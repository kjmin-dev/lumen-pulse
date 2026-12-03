//! Usage: sdk-e2e-rust <proto|json|proto-gzip|json-gzip|proto-zstd>
//!
//! Exports a 3-level trace and two span-correlated logs (one through the `tracing` appender) with
//! the official Rust OTel SDK to `$OTEL_EXPORTER_OTLP_ENDPOINT`, then prints the span IDs as JSON
//! for `e2e/sdk/node/src/run.ts` to verify.
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use opentelemetry::logs::{AnyValue, LogRecord as _, Logger as _, LoggerProvider as _, Severity};
use opentelemetry::trace::{
    Span as _, SpanKind, Status, TraceContextExt as _, Tracer as _, TracerProvider as _,
};
use opentelemetry::{Array, Context, InstrumentationScope, KeyValue, StringValue, Value};
use opentelemetry_otlp::{Compression, Protocol, WithExportConfig as _, WithHttpConfig as _};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::logs::{LogBatch, LogExporter, SdkLoggerProvider};
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};

type Failures = Arc<Mutex<Vec<String>>>;

#[derive(Debug)]
struct CheckedSpans<E> {
    inner: E,
    failures: Failures,
}
impl<E: SpanExporter> SpanExporter for CheckedSpans<E> {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let n = batch.len();
        let r = self.inner.export(batch).await;
        eprintln!("[traces] exported {n} span(s): {r:?}");
        if let Err(e) = &r {
            self.failures.lock().unwrap().push(format!("traces: {e:?}"));
        }
        r
    }
    fn shutdown_with_timeout(&self, t: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(t)
    }
    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }
    fn set_resource(&mut self, r: &Resource) {
        self.inner.set_resource(r)
    }
}

#[derive(Debug)]
struct CheckedLogs<E> {
    inner: E,
    failures: Failures,
}
impl<E: LogExporter> LogExporter for CheckedLogs<E> {
    async fn export(&self, batch: LogBatch<'_>) -> OTelSdkResult {
        let n = batch.iter().count();
        let r = self.inner.export(batch).await;
        eprintln!("[logs] exported {n} record(s): {r:?}");
        if let Err(e) = &r {
            self.failures.lock().unwrap().push(format!("logs: {e:?}"));
        }
        r
    }
    fn shutdown_with_timeout(&self, t: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(t)
    }
    fn set_resource(&mut self, r: &Resource) {
        self.inner.set_resource(r)
    }
}

fn main() {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "proto".into());
    let service = format!("e2e-rust-{mode}");
    let protocol = if mode.starts_with("json") {
        Protocol::HttpJson
    } else {
        Protocol::HttpBinary
    };
    let compression = if mode.ends_with("-gzip") {
        Some(Compression::Gzip)
    } else if mode.ends_with("-zstd") {
        Some(Compression::Zstd)
    } else {
        None
    };
    let failures: Failures = Arc::default();

    // Endpoint from OTEL_EXPORTER_OTLP_ENDPOINT (default http://localhost:4318).
    let mut sb = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(protocol);
    let mut lb = opentelemetry_otlp::LogExporter::builder()
        .with_http()
        .with_protocol(protocol);
    if let Some(c) = compression {
        sb = sb.with_compression(c);
        lb = lb.with_compression(c);
    }
    let span_exporter = sb.build().expect("build span exporter");
    let log_exporter = lb.build().expect("build log exporter");

    let resource = Resource::builder()
        .with_service_name(service.clone())
        .with_attribute(KeyValue::new("service.version", "1.2.3"))
        .build();
    let tp = SdkTracerProvider::builder()
        .with_resource(resource.clone())
        .with_batch_exporter(CheckedSpans {
            inner: span_exporter,
            failures: failures.clone(),
        })
        .build();
    let lp = SdkLoggerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(CheckedLogs {
            inner: log_exporter,
            failures: failures.clone(),
        })
        .build();

    // Bridge `tracing` events into the OTel Logs SDK (second log record per run).
    {
        use tracing_subscriber::prelude::*;
        // Only this program's events: the SDK's own internal logs (and its HTTP client's) would
        // otherwise be exported as extra, uncorrelated log records.
        let bridge = opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(&lp)
            .with_filter(
                tracing_subscriber::filter::Targets::new()
                    .with_target("sdk-e2e", tracing::Level::TRACE),
            );
        tracing_subscriber::registry().with(bridge).init();
    }

    let scope = InstrumentationScope::builder("sdk-e2e")
        .with_version("0.0.1")
        .build();
    let tracer = tp.tracer_with_scope(scope.clone());
    let logger = lp.logger_with_scope(scope);

    let tags = Value::Array(Array::String(vec![
        StringValue::from("alpha"),
        StringValue::from("beta"),
        StringValue::from("gamma"),
    ]));
    let root = tracer
        .span_builder("GET /checkout")
        .with_kind(SpanKind::Server)
        .with_attributes(vec![
            KeyValue::new("http.request.method", "GET"),
            KeyValue::new("http.response.status_code", 200_i64),
            KeyValue::new("e2e.flag", true),
            KeyValue::new("e2e.ratio", 0.75_f64),
            KeyValue::new("e2e.tags", tags),
        ])
        .start(&tracer);
    let root_cx = Context::current_with_span(root);
    std::thread::sleep(Duration::from_millis(15));

    let child = tracer
        .span_builder("call payments")
        .with_kind(SpanKind::Client)
        .with_attributes(vec![
            KeyValue::new("peer.service", "payments"),
            KeyValue::new("e2e.retries", 3_i64),
            KeyValue::new("e2e.cached", false),
            KeyValue::new("e2e.latency_budget", 12.5_f64),
        ])
        .start_with_context(&tracer, &root_cx);
    let child_cx = root_cx.with_span(child);
    child_cx.span().add_event(
        "retrying",
        vec![
            KeyValue::new("e2e.attempt", 2_i64),
            KeyValue::new("e2e.reason", "timeout"),
        ],
    );

    {
        let _guard = child_cx.clone().attach();
        let mut rec = logger.create_log_record();
        rec.set_timestamp(SystemTime::now());
        rec.set_severity_number(Severity::Warn);
        rec.set_severity_text("WARN");
        rec.set_body(AnyValue::from(format!("payment call slow ({service})")));
        rec.add_attribute("e2e.order_id", "ord-42");
        rec.add_attribute("e2e.amount", 19.99_f64);
        rec.add_attribute("e2e.items", 3_i64);
        logger.emit(rec);
        tracing::warn!(target: "sdk-e2e", order_id = "ord-42", retries = 3_i64, "payment call slow via tracing appender");
    }
    std::thread::sleep(Duration::from_millis(10));

    let mut gc = tracer
        .span_builder("validate card")
        .with_kind(SpanKind::Internal)
        .with_attributes(vec![KeyValue::new("e2e.card_brand", "visa")])
        .start_with_context(&tracer, &child_cx);
    std::thread::sleep(Duration::from_millis(5));
    gc.set_status(Status::error("card declined"));
    let gc_id = gc.span_context().span_id().to_string();
    gc.end();
    child_cx.span().end();
    root_cx.span().end();

    let trace_id = root_cx.span().span_context().trace_id().to_string();
    let root_id = root_cx.span().span_context().span_id().to_string();
    let child_id = child_cx.span().span_context().span_id().to_string();

    let mut fails: Vec<String> = Vec::new();
    if let Err(e) = tp.force_flush() {
        fails.push(format!("tp.force_flush: {e:?}"));
    }
    if let Err(e) = lp.force_flush() {
        fails.push(format!("lp.force_flush: {e:?}"));
    }
    if let Err(e) = tp.shutdown() {
        fails.push(format!("tp.shutdown: {e:?}"));
    }
    if let Err(e) = lp.shutdown() {
        fails.push(format!("lp.shutdown: {e:?}"));
    }
    fails.extend(failures.lock().unwrap().iter().cloned());

    println!(
        "{}",
        serde_json::json!({"expectLogs": 2, "service": service, "traceId": trace_id, "root": root_id, "child": child_id, "grandchild": gc_id})
    );
    if !fails.is_empty() {
        eprintln!("EXPORT FAILURES:\n{}", fails.join("\n"));
        std::process::exit(1);
    }
}
