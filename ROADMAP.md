# Roadmap

This roadmap tracks `lumen-pulse` from its SQLite WAL + FTS5 storage and DSL compiler foundation to OTLP/Protobuf ingestion, SSE live tailing, and WebGPU latency heatmaps. See [docs/design.md](docs/design.md) for architectural rules.

## Milestones

| Milestone                               | Deliverable                                                                                                                                                    | Exit criteria                                                                                                                                       |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1. Storage, DSL & RUM foundation        | `lumen-pulse-query` compiler, `PulseStore` (spans, FTS5 logs, RUM beacons, 10s rollups), `lumen-pulse` HTTP/CLI binary, `@lumen-pulse/web`, and console shell. | Parameterized SQL injection defense, FTS5 phrase search, percentile rollup accuracy, RUM batching, and console build pass in CI (`mise run check`). |
| 2. OTLP/HTTP Protobuf & gzip            | Native `application/x-protobuf` OTLP trace/log decoding alongside JSON so unmodified OpenTelemetry SDKs export directly to `:4318`.                            | Point standard Rust, Node, and Go OTel SDKs at `http://localhost:4318` and verify full parent-child trace trees.                                    |
| 3. Real-time SSE live tail              | `/api/tail?q=<dsl>` Server-Sent Events stream evaluating `ParsedQuery` predicates in flight before disk flush.                                                 | Sub-25 ms end-to-end log/span appearance in the console under 2,000 events/sec load.                                                                |
| 4. WebGPU latency heatmaps              | Full 2D log-linear latency bucket matrix rendered through `@lumen-ticks/core` WebGPU/WebGL2 heatmap series with drag-to-zoom outlier selection.                | Select a high-latency outlier cluster on the heatmap and drill into the exact slow trace waterfall in <= 1 frame.                                   |
| 5. Source-map & Sentry DSN bridge       | Optional Sentry-compatible envelope endpoint + source-map symbolication for `@lumen-pulse/web` unhandled exceptions.                                           | Symbolicate minified Vite production stack traces locally without external SaaS uploads.                                                            |
| 6. Automated ring retention & S3 backup | Background size/age ring pruner with incremental SQLite snapshot streaming to S3/R2 object storage.                                                            | Bound disk usage within 5% of configured `--max-disk-gb` across continuous 7-day synthetic ingestion.                                               |

## Engine acceptance targets

| Area                 | Fixture                                            | Target                                                                                     | Current status                              |
| -------------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------ | ------------------------------------------- |
| SQL injection safety | Malicious `service:api';DROP_TABLE_spans;--` input | Zero unparameterized SQL interpolation; value bound strictly as `SqlParam::Text`           | Met in CI (`crates/lumen-pulse-query`)      |
| FTS5 correlation     | Multi-service logs with shared `trace_id`          | Phrase query returns exact matching service log with decompressed attributes intact        | Met in CI (`crates/lumen-pulse-storage`)    |
| RUM batch delivery   | `@lumen-pulse/web` `RumCollector`                  | Flushes deterministically at `maxBatchSize` and preserves W3C 55-char `traceparent` format | Met in CI (`packages/web/test/web.test.ts`) |
