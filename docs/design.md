# Lumen Pulse storage and query engine design

## 1. Design verdicts

| Candidate                                                      | Verdict  | Rationale                                                                                                           |
| -------------------------------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------- |
| Bundled `duckdb-rs` inside the binary                          | Rejected | Compiles ~1.5M lines of C++, inflates binary size past 70 MB, and slows single-row point trace lookups              |
| External ClickHouse / OpenSearch requirement                   | Rejected | Defeats the `<25 MB` idle-RAM single-binary deployment model for VPS and edge sidecars                              |
| SQLite WAL + FTS5 virtual table + deflate JSON attribute blobs | Adopted  | Sub-millisecond point trace lookups, native BM25 full-text log search, `<20 MB` binary, and fast clean builds       |
| Ad-hoc SQL string concatenation for search bars                | Rejected | Injection-prone and couples UI syntax to internal table names; compile a typed pipe-filter DSL to bound `SqlParam`s |

## 2. Core principles

1. **Hot columns indexed, cold attributes compressed.** High-cardinality filter columns (`trace_id`, `service`, `status`, `started_at_ms`, `duration_ms`) live as native SQLite B-tree columns; arbitrary OpenTelemetry attribute maps are zlib-deflated into `attrs_deflate`.
2. **Trace-to-log correlation as a first-class join.** Structured logs carry an optional `trace_id` alongside FTS5-indexed `body`, jumping from an outlier span on the chart straight to matching error logs.
3. **Zero-bloat browser instrumentation.** `@lumen-pulse/web` relies exclusively on platform `crypto.getRandomValues`, `navigator.sendBeacon`, and `fetch(..., { keepalive: true })`.

## 3. Architecture

```
Instrumented Services & Browsers               lumen-pulse Binary (Rust + Hyper + SQLite WAL)
┌─────────────────────────────────┐           ┌──────────────────────────────────────────────┐
│ OTel SDK traces (/v1/traces)    │──────────▶│ Ingest Router (/v1/traces, /logs, /rum)      │
│ OTel SDK logs (/v1/logs)        │──────────▶│ lumen-pulse-otlp (Protobuf/JSON, gzip)       │
│ @lumen-pulse/web (/v1/rum)      │──────────▶│ PulseStore (SQLite WAL + FTS5 + Deflate)     │
└─────────────────────────────────┘           │ lumen-pulse-query (DSL -> Bound SqlParams)   │
                                              └──────────────────────┬───────────────────────┘
                                                                     │ /api/spans, /logs, /traces, /rollups
                                                                     ▼
                                              ┌──────────────────────────────────────────────┐
                                              │ Micro-APM Console (React 19 + Vite)          │
                                              │ - @lumen-ticks/core 10s p50/p95/max charts   │
                                              │ - trace waterfall + correlated FTS5 logs     │
                                              └──────────────────────────────────────────────┘
```

## 4. Pipe-filter DSL grammar

```text
query      := predicate* ("|" stage)*
predicate  := "service:" token
            | "status:" token
            | "level:" token
            | "duration:" (">" | ">=" | "<" | "<=") number ("ms" | "s")
            | quoted_phrase
            | bare_word
stage      := "limit" uint_1_to_10000
```

- On `spans`, `bare_word` / `quoted_phrase` binds parameterized `name LIKE ?N`.
- On `logs`, text terms compile into an FTS5 phrase conjunction (`l.id IN (SELECT rowid FROM logs_fts WHERE logs_fts MATCH ?N)`).

## 5. Measurement gates

| Gate                      | Workload                                           | Target                         | Enforced by                                   |
| ------------------------- | -------------------------------------------------- | ------------------------------ | --------------------------------------------- |
| Batch span ingestion      | 5,000 spans per transaction on local NVMe          | Throughput >= 50,000 spans/sec | `mise run bench` (CI job `Performance gates`) |
| FTS5 + service log filter | 1,000,000 stored log rows, selective 2-word phrase | Query p95 <= 8 ms              | `mise run bench` (CI job `Performance gates`) |
| Idle memory footprint     | `lumen-pulse serve` with warm WAL connection       | RSS <= 25 MB                   | `mise run bench` (CI job `Performance gates`) |
| Browser SDK size          | `@lumen-pulse/web` production bundle               | <= 3 KB gzip                   | `packages/web/test/size.test.ts` (`check:js`) |

`lumen-pulse bench` runs each server gate against a fresh temporary database from a release build and exits non-zero on any miss. Attribute blobs reuse one zlib `Compress` state per store: allocating a deflate window per span was the dominant ingestion cost.

## 6. OTLP/HTTP ingestion

`lumen-pulse-otlp` declares the subset of `opentelemetry-proto` v1 messages the server reads with `prost` derives (no `protoc` or build script). Unread fields (trace state, flags, dropped counts, schema URLs) are omitted: Protobuf skips unknown tags and serde skips unknown JSON keys. Field tags are checked against fixtures encoded by the official `opentelemetry-proto` runtime (`crates/lumen-pulse-otlp/tests/fixtures/generate.py`).

| Concern           | Behavior                                                                                                                                                               |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Content types     | `application/x-protobuf` (also `application/protobuf`) and `application/json`; anything else is `415`. A JSON array body is the native `SpanRecord`/`LogRecord` format |
| Content encodings | `gzip`, `deflate`, `identity`; others (e.g. `zstd`) are `415`. Bodies are capped at 16 MiB on the wire and 64 MiB after inflation (`413`)                              |
| OTLP/JSON         | lowerCamelCase keys (snake_case accepted), hex trace/span IDs, 64-bit integers as numbers or strings, enums as integers or names, base64 `bytesValue`                  |
| Responses         | `200` with `ExportTrace/LogsServiceResponse` in the request's encoding; errors are `google.rpc.Status` with `400`, `413`, `415`, or `500`                              |
| Span mapping      | `service.name` resource attribute → `service`; `STATUS_CODE_ERROR` → `status:error`, otherwise `ok`; nanosecond times → epoch ms, exact duration in `otel.duration_ns` |
| Metadata          | Span/log attributes stay top-level; `otel.resource`, `otel.scope.*`, `otel.span.kind`, `otel.events`, `otel.links`, `otel.span_id` hold OTLP metadata                  |
| Invalid spans     | Spans without a non-zero 16-byte trace ID and 8-byte span ID are dropped and counted in `partialSuccess.rejectedSpans`                                                 |
| Log mapping       | `timeUnixNano`, else `observedTimeUnixNano`, else receive time; `severityText`, else the `severityNumber` range name; non-string bodies stored as JSON text            |
| Browser exporters | `/v1/*` answers CORS preflights with `Access-Control-Allow-Origin: *`; `/api/*` stays same-origin                                                                      |

Verified end to end with unmodified Node.js (`@opentelemetry/exporter-*-otlp-proto` and `-otlp-http`), Go (`otlptracehttp`, `otlploghttp`), and Rust (`opentelemetry-otlp` `http-proto`/`http-json`) exporters, with and without gzip: three-level parent/child traces and span-correlated logs round-trip through `/api/traces/{traceId}`.

## 7. Query API and retention

- `GET /api/spans?q=` and `GET /api/logs?q=` compile the pipe-filter DSL (§4); `GET /api/traces/{traceId}` returns spans ordered by start time plus logs sharing the `trace_id` (indexed on both tables).
- `GET /api/rollups` buckets per service; `combined=true` merges every service into one exact series so each bucket start is unique, as `@lumen-ticks/core` requires strictly increasing times. Percentiles use the nearest-rank method.
- All responses are camelCase JSON, matching `@lumen-pulse/web` types. SQLite work runs on Tokio's blocking pool so requests never stall the async workers.
- `serve --retention-hours N` (default 72, `0` disables) prunes spans, logs, FTS5 index entries (via the external-content `'delete'` command), and RUM beacons older than `N` hours every `--prune-interval-secs`.
