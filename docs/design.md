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
│ Backend OTLP/HTTP (/v1/traces)  │──────────▶│ Ingest Router (/v1/traces, /logs, /rum)      │
│ Backend Logs (/v1/logs)         │──────────▶│ PulseStore (SQLite WAL + FTS5 + Deflate)     │
│ @lumen-pulse/web (/v1/rum)      │──────────▶│ lumen-pulse-query (DSL -> Bound SqlParams)   │
└─────────────────────────────────┘           └──────────────────────┬───────────────────────┘
                                                                     │ /api/rollups, /api/spans
                                                                     ▼
                                              ┌──────────────────────────────────────────────┐
                                              │ Micro-APM Console (React 19 + Vite)          │
                                              │ - @lumen-ticks/core 10s p50/p95/max charts   │
                                              │ - @lumen-timeline/core waterfall seam        │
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

| Gate                      | Workload                                           | Target                         |
| ------------------------- | -------------------------------------------------- | ------------------------------ |
| Batch span ingestion      | 5,000 spans per transaction on local NVMe          | Throughput >= 50,000 spans/sec |
| FTS5 + service log filter | 1,000,000 stored log rows, selective 2-word phrase | Query p95 <= 8 ms              |
| Idle memory footprint     | `lumen-pulse serve` with warm WAL connection       | RSS <= 25 MB                   |
| Browser SDK size          | `@lumen-pulse/web` production bundle               | <= 3 KB gzip                   |
