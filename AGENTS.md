# Working in `lumen-pulse`

`lumen-pulse` combines a single-binary Rust OTLP/RUM telemetry server and SQLite WAL + FTS5 storage engine with a zero-dependency browser RUM SDK (`@lumen-pulse/web`) and React 19 observability console.

## Directory map

| Path                         | Ownership                                                                                                               |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-pulse-query`   | Pure query DSL lexer/parser and parameterized SQL clause generator. Depends on neither SQLite nor HTTP                  |
| `crates/lumen-pulse-otlp`    | OTLP/HTTP trace and log decoding (Protobuf via `prost` + OTLP/JSON, gzip/zstd/deflate) into storage records             |
| `crates/lumen-pulse-storage` | `PulseStore` SQLite WAL + FTS5 engine, deflate attribute codec, percentile rollups, and TTL pruning                     |
| `crates/lumen-pulse-cli`     | `lumen-pulse` HTTP server (ingestion, query API, `/api/tail` SSE live tail) and CLI (`serve`, `seed`, `query`, `bench`) |
| `packages/web`               | `@lumen-pulse/web`: W3C `traceparent`, `RumCollector`, client filter parser, and `@lumen-ticks/core` rollup mapper      |
| `apps/console`               | `@lumen-pulse/console`: Micro-APM web UI                                                                                |
| `e2e/sdk`                    | Real Node.js, Go, and Rust OpenTelemetry SDK exporters driven by `e2e/sdk/node/src/run.ts` against a real server        |
| `docs/design.md`             | Canonical storage, query compiler, and rollup design                                                                    |

## Engineering invariants

1. **Parameterized SQL by construction.** `lumen-pulse-query` never interpolates user filter strings into `where_clause`; every string or duration value becomes a `SqlParam` bound via `rusqlite::params_from_iter`, and `limit` is validated as a bounded `u32` (`1..=10_000`).
2. **Zero external runtime dependencies in `@lumen-pulse/web`.** Keep `packages/web` dependency-free so host web apps pay `<3 KB` gzipped for RUM + trace propagation.
3. **No `unsafe` Rust and no `any` TypeScript.** Enforced in CI via `mise run check`.
4. **Bounded ingestion.** `/v1/*` bodies are capped on the wire and again after gzip/deflate inflation (zip-bomb guard), and OTLP field tags in `lumen-pulse-otlp/src/proto.rs` stay checked against upstream-encoded fixtures (`tests/fixtures/*.binpb`).
5. **Live tail mirrors stored search.** `ParsedQuery::matches_span` / `matches_log_fields` plus FTS5 phrases from `FtsTokenizer` must select exactly what `compile_span_sql` / `compile_log_sql` select; change both together and keep the differential tests in `crates/lumen-pulse-storage/src/tests.rs` passing. Records are published only after they commit, and tail queues stay bounded in frames and bytes (lagging subscribers skip, never block ingestion).
6. **Schema changes bump `SCHEMA_VERSION`** in `lumen-pulse-storage` with an in-place migration from every older version and a test that opens a database in the old layout.

## Commands

| Task                       | Command                       |
| -------------------------- | ----------------------------- |
| Install JS dependencies    | `mise run install`            |
| Format Rust and TypeScript | `mise run fmt`                |
| Run all CI checks locally  | `mise run check`              |
| Run only Rust checks       | `mise run check:rust`         |
| Run only TypeScript checks | `mise run check:js`           |
| Verify Markdown links      | `mise run check:docs`         |
| Validate GitHub workflows  | `mise run check:workflows`    |
| Measure performance gates  | `mise run bench`              |
| Run real-SDK interop tests | `mise run e2e:sdk` (needs Go) |
