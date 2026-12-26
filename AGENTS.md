# Working in `lumen-pulse`

`lumen-pulse` combines a single-binary Rust OTLP/RUM telemetry server and SQLite WAL + FTS5 storage engine with a zero-dependency browser RUM SDK (`@lumen-pulse/web`) and React 19 observability console.

## Directory map

| Path                           | Ownership                                                                                                                                            |
| ------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-pulse-query`     | Pure query DSL lexer/parser and parameterized SQL clause generator. Depends on neither SQLite nor HTTP                                               |
| `crates/lumen-pulse-otlp`      | OTLP/HTTP trace and log decoding (Protobuf via `prost` + OTLP/JSON, gzip/zstd/deflate) into storage records                                          |
| `crates/lumen-pulse-sourcemap` | Pure-Rust ECMA-426 Source Map v3 parser, JS stack trace symbolicator, and Sentry envelope/store decoder                                              |
| `crates/lumen-pulse-storage`   | `PulseStore` SQLite WAL + FTS5 engine, deflate attribute & source-map codec, percentile rollups, heatmap, age/size ring pruning, and backup segments |
| `crates/lumen-pulse-backup`    | Incremental segment backups to S3/R2 (SigV4 client over `ureq`), and restore                                                                         |
| `crates/lumen-pulse-cli`       | `lumen-pulse` HTTP server (ingestion, query API, `/api/tail` SSE live tail) and CLI (`serve`, `seed`, `query`, `backup`, `restore`, `bench`)         |
| `packages/web`                 | `@lumen-pulse/web`: W3C `traceparent`, `RumCollector`, client filter parser, and `@lumen-ticks/core` rollup mapper                                   |
| `apps/console`                 | `@lumen-pulse/console`: Micro-APM web UI                                                                                                             |
| `e2e/sdk`                      | Real Node.js, Go, and Rust OpenTelemetry SDK exporters driven by `e2e/sdk/node/src/run.ts` against a real server                                     |
| `docs/design.md`               | Canonical storage, query compiler, and rollup design                                                                                                 |

## Engineering invariants

1. **Parameterized SQL by construction.** `lumen-pulse-query` never interpolates user filter strings into `where_clause`; every string or duration value becomes a `SqlParam` bound via `rusqlite::params_from_iter`, and `limit` is validated as a bounded `u32` (`1..=10_000`).
2. **Zero external runtime dependencies in `@lumen-pulse/web`.** Keep `packages/web` dependency-free so host web apps pay `<3 KB` gzipped for RUM + trace propagation.
3. **No `unsafe` Rust and no `any` TypeScript.** Enforced in CI via `mise run check`.
4. **Bounded ingestion.** `/v1/*` bodies are capped on the wire and again after gzip/deflate inflation (zip-bomb guard), and OTLP field tags in `lumen-pulse-otlp/src/proto.rs` stay checked against upstream-encoded fixtures (`tests/fixtures/*.binpb`).
5. **Live tail mirrors stored search.** `ParsedQuery::matches_span` / `matches_log_fields` plus FTS5 phrases from `FtsTokenizer` must select exactly what `compile_span_sql` / `compile_log_sql` select; change both together and keep the differential tests in `crates/lumen-pulse-storage/src/tests.rs` passing. Records are published only after they commit, in commit order (take `TailHub::sequencer` before releasing the store lock) so `Last-Event-ID` rowid cursors never skip a record; resume replays go through the same `compile_*_sql` clauses; and tail queues stay bounded in frames and bytes (lagging subscribers skip, never block ingestion).
6. **Tokens before bodies.** `--ingest-token`, `--read-token`, and `--sentry-key` are checked in `server::handle` before a request body is read, compared in constant time, and never logged; `/healthz`, CORS preflights, and `/v1/rum` stay open.
7. **Schema changes bump `SCHEMA_VERSION`** in `lumen-pulse-storage` with an in-place migration from every older version and a test that opens a database in the old layout.
8. **No `fsync` on the commit path.** WAL checkpoints run on `lumen-pulse-storage`'s checkpoint thread; every new write path must call `PulseStore::committed()` after its commit. Keep the bundled SQLite at 3.51.3 or newer (WAL-reset corruption bug).
9. **Bounded disk.** With `--max-disk-gb`, every write path calls `PulseStore::make_room` before its transaction, and nothing may hold a read transaction open across network I/O (it would hold the WAL back).
10. **Rowids are cursors.** Live tails and backups continue from rowids, so they must never be reused or renumbered: `prune_batch` records the last `spans` rowid, and anything that may renumber rows (`VACUUM`) rotates the database id.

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
| Run S3 backup tests        | `mise run e2e:backup`         |
