# Lumen Pulse storage and query engine design

## 1. Design verdicts

| Candidate                                                      | Verdict  | Rationale                                                                                                           |
| -------------------------------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------- |
| Bundled `duckdb-rs` inside the binary                          | Rejected | Compiles ~1.5M lines of C++, inflates binary size past 70 MB, and slows single-row point trace lookups              |
| External ClickHouse / OpenSearch requirement                   | Rejected | Defeats the `<25 MB` idle-RAM single-binary deployment model for VPS and edge sidecars                              |
| SQLite WAL + FTS5 virtual table + deflate JSON attribute blobs | Adopted  | Sub-millisecond point trace lookups, native BM25 full-text log search, `<20 MB` binary, and fast clean builds       |
| Ad-hoc SQL string concatenation for search bars                | Rejected | Injection-prone and couples UI syntax to internal table names; compile a typed pipe-filter DSL to bound `SqlParam`s |

## 2. Core principles

1. **Hot columns indexed, cold attributes compressed.** High-cardinality filter columns (`trace_id`, `service`, `status`, `started_at_ms`, `duration_us`) live as native SQLite B-tree columns; arbitrary OpenTelemetry attribute maps are zlib-deflated into `attrs_deflate`. Spans are keyed by `(trace_id, span_id)`, since span IDs are only unique within a trace.
2. **Trace-to-log correlation as a first-class join.** Structured logs carry an optional `trace_id` alongside FTS5-indexed `body`, jumping from an outlier span on the chart straight to matching error logs.
3. **Zero-bloat browser instrumentation.** `@lumen-pulse/web` relies exclusively on platform `crypto.getRandomValues`, `navigator.sendBeacon`, and `fetch(..., { keepalive: true })`.

## 3. Architecture

```
Instrumented Services & Browsers               lumen-pulse Binary (Rust + Hyper + SQLite WAL)
┌─────────────────────────────────┐           ┌──────────────────────────────────────────────┐
│ OTel SDK traces (/v1/traces)    │──────────▶│ Ingest Router (/v1/traces, /logs, /rum)      │
│ OTel SDK logs (/v1/logs)        │──────────▶│ lumen-pulse-otlp (Protobuf/JSON, gzip/zstd)  │
│ @lumen-pulse/web (/v1/rum)      │──────────▶│ TailHub (in-memory DSL match, after commit)  │
│ Sentry SDK (/api/*/envelope/)   │──────────▶│ SourceMapCache (ECMA-426 VLQ symbolication)  │
└─────────────────────────────────┘           │ PulseStore (SQLite WAL + FTS5 + Deflate)     │
                                              │ lumen-pulse-query (DSL -> Bound SqlParams)   │
                                              └──────────────────────┬───────────────────────┘
                                                                     │ /api/spans, /logs, /traces, /rollups, /heatmap, /sourcemaps, /tail (SSE)
                                                                     ▼
                                              ┌──────────────────────────────────────────────┐
                                              │ Micro-APM Console (React 19 + Vite)          │
                                              │ - @lumen-ticks/core 10s p50/p95/max charts   │
                                              │ - trace waterfall + correlated FTS5 logs     │
                                              │ - EventSource tail with Last-Event-ID resume │
                                              │ - WebGPU/WebGL2 latency heatmap + drill-down │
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

- On `spans`, `bare_word` / `quoted_phrase` binds parameterized `name LIKE ?N ESCAPE '\'` (ASCII case-insensitive substring; `%`, `_`, `\` in the term are literals), and `duration:` compares `duration_us` against the threshold in microseconds.
- On `logs`, text terms compile into an FTS5 phrase conjunction (`l.id IN (SELECT rowid FROM logs_fts WHERE logs_fts MATCH ?N)`).
- Span-only predicates (`status:`, `duration:`) do not constrain logs and `level:` does not constrain spans.
- `ParsedQuery::matches_span` and `matches_log_fields` evaluate the same predicates in memory for the live tail (§9). Text terms become FTS5 phrases through `ParsedQuery::log_phrases`, tokenized by SQLite itself (`lumen_pulse_storage::FtsTokenizer` reads a rolled-back scratch FTS5 row back through `fts5vocab`), so case folding, diacritic removal, and Unicode categories are exactly those of `logs_fts`. Differential tests run both paths over Unicode edge cases (`Dvořák`, `İstanbul`, final sigma, combining marks, private-use characters) and require the same rows.

## 5. Measurement gates

| Gate                      | Workload                                                                                                           | Target                                         | Enforced by                                   |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------- | --------------------------------------------- |
| Batch span ingestion      | 5,000 spans per transaction, file-backed WAL                                                                       | Throughput >= 50,000 spans/sec                 | `mise run bench` (CI job `Performance gates`) |
| FTS5 + service log filter | 1,000,000 stored log rows, selective 2-word phrase                                                                 | Query p95 <= 8 ms                              | `mise run bench` (CI job `Performance gates`) |
| Live tail latency         | 2,000 events/sec (spans + logs) with one `/api/tail` subscriber (service filter + FTS5 text term), file-backed WAL | Ingest-to-stream p99 <= 25 ms, nothing dropped | `mise run bench` (CI job `Performance gates`) |
| Latency heatmap           | 1,000,000 spans over one hour (log-uniform latencies with a slow tail), 120 columns, all spans and one service     | `/api/heatmap` matrix p95 <= 250 ms            | `mise run bench` (CI job `Performance gates`) |
| Disk ring                 | Seven days of synthetic spans and logs, about twice what fits, against a 150 MB `--max-disk-gb`                    | Database, WAL, and `-shm` never exceed 105%    | `mise run bench` (CI job `Performance gates`) |
| Idle memory footprint     | `lumen-pulse serve` with warm WAL connection                                                                       | RSS <= 25 MB                                   | `mise run bench` (CI job `Performance gates`) |
| Browser SDK size          | `@lumen-pulse/web` production bundle                                                                               | <= 3 KB gzip                                   | `packages/web/test/size.test.ts` (`check:js`) |

`lumen-pulse bench` runs each server gate against a fresh temporary database from a release build and exits non-zero on any miss. The ingestion and live-tail gates run first on an idle machine; the two query gates' million-row databases then load side by side (loading is not measured), next to the disk ring, and are queried one after the other.

What keeps ingestion within the gates on slow disks and CPUs:

- **Checkpoints stay off the commit path.** SQLite's automatic checkpoint runs inside the commit that crosses 1,000 WAL frames and waits for two `fsync`s while the store lock is held: on a cloud disk that stalled the live tail for up to 370 ms. `PulseStore` instead wakes a checkpoint thread after each commit. It has its own connection and runs `PASSIVE` checkpoints, which never block the writer, once 1,000 frames are pending. If commits never pause long enough for the WAL to restart, the commit that brings it to 8,192 frames (32 MiB) waits for the pass in progress and checkpoints the rest itself, so the WAL never exceeds that by more than one transaction. This needs SQLite >= 3.51.3, because older versions can corrupt a database that one connection writes while another checkpoints it ([WAL-reset bug](https://sqlite.org/wal.html#walresetbug)); a test pins the bundled version.
- **An 8 MiB page cache** (filled on demand) holds a 5,000-span batch, which SQLite's 2 MiB default spilled to the WAL and read back mid-transaction.
- **Attribute blobs** reuse their zlib `Compress` states, since allocating a deflate window per span was the dominant ingestion cost. Batches of 1,024 records or more are compressed on up to four threads before their transaction opens.

## 6. OTLP/HTTP ingestion

`lumen-pulse-otlp` declares the subset of `opentelemetry-proto` v1 messages the server reads with `prost` derives (no `protoc` or build script). Unread fields (trace state, flags, dropped counts, schema URLs) are omitted: Protobuf skips unknown tags and serde skips unknown JSON keys. Field tags are checked against fixtures encoded by the official `opentelemetry-proto` runtime (`crates/lumen-pulse-otlp/tests/fixtures/generate.py`).

| Concern           | Behavior                                                                                                                                                                                                                             |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Content types     | `application/x-protobuf` (also `application/protobuf`) and `application/json`; anything else is `415`. A JSON array body is the native `SpanRecord`/`LogRecord` format                                                               |
| Content encodings | `gzip`, `zstd` (pure-Rust `ruzstd`; concatenated frames; frame windows above max(decoded limit, 8 MiB) refused), `deflate`, `identity`; others are `415`. Bodies are capped at 16 MiB on the wire and 64 MiB after inflation (`413`) |
| OTLP/JSON         | lowerCamelCase keys (snake_case accepted), hex trace/span IDs, 64-bit integers as numbers or strings, enums as integers or names, base64 `bytesValue`                                                                                |
| Responses         | `200` with `ExportTrace/LogsServiceResponse` in the request's encoding; errors are `google.rpc.Status` with `400`, `413`, `415`, or `500`                                                                                            |
| Span mapping      | `service.name` resource attribute → `service`; `STATUS_CODE_ERROR` → `status:error`, otherwise `ok`; start → epoch ms; duration → fractional ms with µs precision (exact nanoseconds in `otel.duration_ns`)                          |
| Metadata          | Span/log attributes stay top-level; `otel.resource`, `otel.scope.*`, `otel.span.kind`, `otel.events`, `otel.links`, `otel.span_id` hold OTLP metadata                                                                                |
| Invalid spans     | Spans without a non-zero 16-byte trace ID and 8-byte span ID are dropped and counted in `partialSuccess.rejectedSpans`                                                                                                               |
| Log mapping       | `timeUnixNano`, else `observedTimeUnixNano`, else receive time; `severityText`, else the `severityNumber` range name; non-string bodies stored as JSON text                                                                          |
| Browser exporters | `/v1/*` answers CORS preflights with `Access-Control-Allow-Origin: *` (allowing `Authorization`); `/api/*` stays same-origin                                                                                                         |
| Access control    | `serve --ingest-token` requires `Authorization: Bearer <token>` on `/v1/traces` and `/v1/logs` (`401` before the body is read); `/v1/rum` beacons stay open (§11)                                                                    |

`mise run e2e:sdk` (CI job `SDK interop`) runs unmodified Node.js (`@opentelemetry/exporter-*-otlp-proto` and `-otlp-http`), Go (`otlptracehttp`, `otlploghttp`), and Rust (`opentelemetry-otlp` `http-proto`/`http-json`, plus `zstd`) exporters from [`e2e/sdk`](../e2e/sdk) against a real server, with and without compression. Each must round-trip a three-level parent/child trace and its span-correlated logs through `/api/traces/{traceId}`, the DSL search endpoints, and a `/api/tail` subscription opened before the export.

## 7. Query API and retention

- `GET /api/spans?q=` and `GET /api/logs?q=` compile the pipe-filter DSL (§4); `/api/spans` also takes `from`/`to` (epoch ms, `[from, to)`), `minUs`/`maxUs` (`[minUs, maxUs)` µs), and `sort=newest|slowest`, ANDed with the DSL as bound parameters (the heatmap drill-down, §10). `GET /api/traces/{traceId}` returns spans ordered by start time (served by the `(trace_id, span_id)` primary key) plus logs sharing the `trace_id` (partial index).
- Span `durationMs` and rollup `p50Ms`/`p95Ms`/`maxMs` are fractional milliseconds stored as whole microseconds (`duration_us`), so sub-millisecond spans keep their value.
- `GET /api/rollups` buckets per service; `combined=true` merges every service into one exact series so each bucket start is unique, as `@lumen-ticks/core` requires strictly increasing times. Percentiles use the nearest-rank method.
- All responses are camelCase JSON, matching `@lumen-pulse/web` types. SQLite work runs on Tokio's blocking pool so requests never stall the async workers.
- `serve --retention-hours N` (default 72, `0` disables) prunes spans, logs, FTS5 index entries (via the external-content `'delete'` command), and RUM beacons older than `N` hours every `--prune-interval-secs`. `--max-disk-gb` bounds the database by size (§13).

## 8. Schema versioning

`PRAGMA user_version` records the schema (`SCHEMA_VERSION = 5`). Opening a version-0 database that still has the original layout (spans keyed by `span_id` alone, whole-millisecond `duration_ms`) rebuilds `spans` in one transaction under the `(trace_id, span_id)` key with `duration_us = duration_ms * 1000`; logs, the FTS5 index, and RUM beacons are untouched. Version 3 replaces the `spans(trace_id)` and `spans(started_at_ms)` indexes with covering `(started_at_ms, duration_us)` and `(service, started_at_ms, duration_us)` indexes and `(service, status, duration_us)`, so heatmap scans never touch the table (§10); a version-2 database gets them in place. Version 4 adds the `sourcemaps` table (`(release, url_path)` unique key, `basename`, optional `debug_id`, and zlib-deflated Source Map v3 JSON) in place for v0/v2/v3 databases. Version 5 adds the `meta` key-value table: the database's id (§14), and the last `spans` rowid if pruning deleted the span that had it. `spans` has no `AUTOINCREMENT` key, so SQLite would otherwise hand out that rowid again, behind the cursors of live tails and backups. A database from a newer release is refused rather than modified.

## 9. Live tail (`GET /api/tail`)

```text
POST /v1/* ─▶ decode ─▶ PulseStore write (WAL commit) ─▶ TailHub.publish ─▶ per-subscriber queue ─▶ SSE body
                                                         (ParsedQuery::matches_*,   (≤ 1,024 frames,
                                                          FTS5 tokenizer)            32 MiB in total)
```

- `GET /api/tail?q=<dsl>&kind=all|spans|logs` streams `text/event-stream`: `event: span` / `event: log` frames carry the `/api/spans` / `/api/logs` JSON record on one `data:` line. `| limit` does not apply to a stream. An invalid query or `kind` is `400` before the stream opens.
- A batch is published right after its WAL transaction commits (outside the store lock), so a tail shows exactly what the query API returns: a failed write, or an exporter retrying it, never surfaces or repeats records. Predicates run on the ingest thread; only matching records are kept, each serialized once and shared by every subscriber that wants it. Without subscribers publishing is a no-op, and log bodies are tokenized only for queries with text terms.
- Memory is bounded on every path: each subscriber queues at most 1,024 frames, all queues together at most 32 MiB, and a record whose frame exceeds 1 MiB is not streamed. Records that do not fit are counted and reported before the subscriber's next record as `event: lagged` with `{"dropped": n}`; ingestion never waits for a client. A client whose queue stays full for 30 s (it stopped reading) is disconnected and its slot freed. At most 64 streams are open (`503` with `Retry-After` beyond that); `/api/stats` reports `tailSubscribers`.
- `: keepalive` comments every 15 s keep proxies from closing idle streams; `retry: 2000` sets `EventSource` reconnection; `X-Accel-Buffering: no` disables reverse-proxy buffering; sockets use `TCP_NODELAY`. Shutdown completes every open stream.
- **Resume.** Every record frame carries an SSE `id:` cursor `<span rowid>:<log id>`, and the preamble carries the stream's start cursor. Ingestion takes the hub's publish order (`TailHub::sequencer`) before it releases the store lock, so batches publish in commit order and a cursor never passes a committed record that has not been published; the hub starts from the store's largest rowids. When `EventSource` reconnects with `Last-Event-ID`, the server subscribes first (fixing the live start cursor), then replays from storage what the query selects between the two cursors (`spans_after` / `logs_after`, the same `compile_*_sql` WHERE clauses, so a replay selects what a search would): at most the newest 1,000 records per kind and 8 MiB, the rest reported as `lagged`, followed by an `id:` at the start cursor. A cursor past the start (another database) replays that kind from the beginning; a malformed one is ignored.
- Log bodies are tokenized on a per-thread FTS5 tokenizer, so concurrent ingest requests never wait on one another to evaluate text terms.
- The console batches frames into one React update per animation frame, so a 2,000 events/sec stream renders at display rate and keeps the newest 200 records. Its dev and preview proxies end the browser's stream when the server's ends, so `EventSource` reconnects and resumes.

## 10. Latency heatmap (`GET /api/heatmap`)

```text
GET /api/heatmap?q=&from=&to=&columns= ─▶ covering-index scan (started_at_ms, duration_us) ─▶ dense column × 512-row counts
                                          + slowest (duration, rowid) per cell ─▶ trimmed rows + top-10 exemplars per column
```

- Rows are log-linear: row `floor(8 · log2(max(µs, 1)))`, eight rows per doubling (each about 9% wide), so one matrix spans 1 µs to hours with constant relative resolution. The response carries only the occupied row range (`rowMin`, `rows`) and column-major `counts`.
- Columns snap to round widths (1 s, 2 s, 5 s, … 24 h) aligned to the epoch, so refreshes line up. `columns` (default 120, at most 720) is the wanted count; windows longer than 31 days, empty windows, and bad parameters are `400`. The DSL filters spans exactly as `/api/spans` does.
- **Exemplars.** For the 10 slowest occupied cells of every column the response names that cell's slowest span (`traceId`, `spanId`, service, name, status, start, duration), found with rowid point lookups after the scan. A selection's slowest span is therefore known locally whenever each selected column's highest occupied cell is among them, which always holds for an outlier cluster at the top of a column.
- **Drill-down in one frame.** The console prefetches the traces of the slowest 8 exemplars when a heatmap arrives, the hovered cell's exemplar, and the slowest exemplar under a drag while it is in progress, into a 64-trace LRU. Releasing the drag zooms the chart to the selection and, in the same React commit, opens that trace's waterfall from the cache with the span highlighted. The console measures pointer `timeStamp` to the waterfall's layout effect (`performance.measure('lumen-pulse:drill')`) and shows it: 2.6–3.4 ms in a production build, under one 16.7 ms frame. Selections whose slowest span is not an exemplar fall back to `/api/spans?sort=slowest` within the cell bounds and open the first result.
- Rendering uses `@lumen-ticks/core`'s heatmap series (`markRenderer: 'auto'`: WebGPU, else WebGL2, else canvas; the console shows which), with a log color scale over counts and latency labels computed from the visible `log2(µs)` price range. Refreshing pauses while a selection is open, so the matrix under it does not move.
- The chart library loads lazily with the first chart, keeping the console's initial bundle under Vite's 500 kB warning.

## 11. Access control

- `serve --ingest-token <t>` (or `LUMEN_PULSE_INGEST_TOKEN`) requires `Authorization: Bearer <t>` on `POST /v1/traces` and `/v1/logs`, the header the OpenTelemetry SDKs send from `OTEL_EXPORTER_OTLP_HEADERS`. It is checked before the body is read. `POST /v1/rum` stays open because browser beacons cannot keep a secret.
- `serve --read-token <t>` (or `LUMEN_PULSE_READ_TOKEN`) guards `/api/*`, the live tail included: scripts send the bearer token; the console posts it once to `POST /api/session` and receives a random per-process session cookie (`HttpOnly`, `SameSite=Strict`, `Path=/api`) that `fetch` and `EventSource` send on their own. `GET /api/session` reports `{required, authenticated}`; `DELETE` clears the cookie. A restart signs every console out, and the console returns to its sign-in form on any `401`.
- `serve --sentry-key <k>` (or `LUMEN_PULSE_SENTRY_KEY`) guards `POST /api/{project}/envelope/` and `/store/`: Sentry SDKs send the public key in `X-Sentry-Auth` or `?sentry_key=`, checked in constant time before the body is read (`401` with CORS headers on mismatch). When `--sentry-key` is unset but `--ingest-token` is set, Sentry routes require `--ingest-token`; when neither is set, they stay open for local development. `POST /api/sourcemaps` accepts either `--ingest-token` (CI uploads) or `--read-token` / console session.
- `/healthz` and CORS preflights stay open. Tokens and sessions are compared in constant time. Without a flag the routes stay open, as before. The tokens travel in plain HTTP headers: put a TLS-terminating proxy in front of a server others can reach.

## 12. Source-map symbolication & Sentry DSN bridge

- **Pure-Rust ECMA-426 decoder (`lumen-pulse-sourcemap`).** Parses Source Map v3 JSON (including indexed `sections`, `sourceRoot`, `sourcesContent`, `names`, and TC39 `debugId`) and decodes Base64 VLQ segments into a sorted `(gen_line, gen_col)` lookup table with O(log N) binary search and 3-line `pre_context`/`context_line`/`post_context` source snippets. Zero external crate dependencies beyond `serde`/`serde_json`/`thiserror`.
- **Storage & resolution (`sourcemaps`, schema v4).** Uploaded source maps are validated with `SourceMap::parse`, zlib-deflated, and stored keyed by `(release, url_path)` without telemetry TTL pruning. Frame lookup resolves in strict priority: exact `debug_id` → exact `(release, url_path)` → exact `url_path` → unambiguous `basename` within the release. A bounded 16-entry LRU (`SourceMapCache`) caches parsed maps keyed by `(id, uploaded_at_ms)` so re-uploads invalidate immediately and idle RSS stays flat.
- **`@lumen-pulse/web` unhandled exceptions.** `RumCollector.captureException()` and `installErrorHandlers()` record `JS_ERROR` beacons with raw `errorStack`, `release`, `service`, and `traceId` while keeping the browser bundle under 3 KB gzipped. On `POST /v1/rum`, `JS_ERROR` beacons are stored in `rum_events` and also symbolicated into correlated `ERROR` `LogRecord`s indexed in `logs_fts` and published to `/api/tail` in commit order.
- **Sentry DSN bridge.** `POST /api/{project}/envelope/` (and legacy `/store/`) accepts newline-delimited Sentry envelopes (plain, `gzip`, `zstd`, or `deflate`), decodes `"event"` items (silently skipping non-event items like `session` / `client_report` with `200 {"id": ...}`), attaches `debug_meta.images` debug IDs, reverses Sentry's oldest-first frames to innermost-first, symbolicates locally, and writes correlated `LogRecord`s into `logs` + `logs_fts` + `/api/tail`.
- **Management & CLI.** `POST/GET /api/sourcemaps`, `DELETE /api/sourcemaps/{id}`, `POST /api/symbolicate`, and `lumen-pulse sourcemaps upload|list|symbolicate` manage and verify maps locally without external SaaS uploads. The console renders expandable symbolicated stacks with inline source snippets inside matched logs and trace waterfalls, plus a collapsible Source Maps upload panel.

## 13. Disk ring (`--max-disk-gb`)

```text
limit ─┬─ 1/25, at most 48 MiB ─▶ WAL and -shm: commits checkpoint at 1/40 of the limit (at most 32 MiB)
       └─ the rest ─▶ database file ─┬─ up to 98%: background pruning keeps live pages below this
                                     └─ up to 100%: writes delete the oldest rows until they fit
```

- **Free pages are the ring.** Deleting rows leaves free pages in the file, and SQLite fills those before it grows the file. So bounding the _live_ pages (`page_count - freelist_count`) bounds the file, without `auto_vacuum`, which cost 5–10% of ingestion throughput.
- **Oldest first, same range everywhere.** A pass finds the time range that holds the oldest rows of `spans`, `logs`, and `rum_events`, and deletes that range from all three, so remaining traces keep their logs. One batch takes at most 2% of a table, so a few huge rows do not take everything else with them. Order follows the records' own timestamps: late records with old timestamps go first, and records dated in the future go last.
- **Deleted logs leave the index too.** FTS5 only drops a deleted row's entries when a merge meets them, and its own schedule let that garbage take the place of up to half of the logs. The ring therefore lowers `usermerge` to 2 and merges 256 index pages with every batch.
- **Small transactions.** Age and size retention both delete in batches sized to hold the store lock for about 10 ms, and leave it free for as long in between. A write that would not fit anyway, because ingestion outruns the background pass, makes room itself before its transaction.
- **Source maps** count towards the limit but are never deleted: `POST /api/sourcemaps` answers `507` once they would take more than half of it. The limit is stored in `meta`, so `lumen-pulse sourcemaps upload` keeps to it as well; a `serve` without `--max-disk-gb` lifts it. Maps that already exceed their half when a limit is set do not cost telemetry its own half: the database then exceeds the limit, and the server logs by how much.
- **Lowering the limit** below the size of an existing file deletes the share of the telemetry that does not fit, merges the FTS5 index, and then rebuilds the file with `VACUUM` at startup, which temporarily needs up to twice the new limit in disk space.
- The minimum is 0.1 GB (decimal, like disk sizes). `/api/stats` reports `disk.usedBytes`, `freeBytes`, and `maxBytes`.

## 14. Backups to S3 and R2

```text
s3://bucket/prefix/<database id>/segments/0000000001.sqlite.gz     rows since the previous segment
                                 segments/0000000002.sqlite.gz     x-amz-meta-lumen-cursor: <span>-<log>-<rum>
                                 sourcemaps/<id>-<uploaded ms>-<bytes>.sqlite.gz
```

| Candidate                               | Verdict  | Rationale                                                                                                                                              |
| --------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Shipping WAL frames                     | Rejected | A slow or unreachable bucket would hold the WAL back, which breaks the disk limit, and every index page touched is uploaded again                      |
| Copying changed pages or the whole file | Rejected | Random `(trace_id, span_id)` keys dirty most index pages between two runs; a consistent copy needs a second database's worth of disk                   |
| SQLite segments of new rows, by rowid   | Adopted  | Telemetry is append-only and rowids never repeat, so rows after a cursor are a complete increment; reads are short, and indexes are rebuilt on restore |

- **Runs.** `serve --backup-url` runs at startup and every `--backup-interval-secs` (default 300) on its own thread and connection; `lumen-pulse backup` runs once, also next to a server. Up to one interval of telemetry is not backed up yet at any time. Each segment holds about 8 MiB of rows as a gzipped SQLite file that `sqlite3` can open.
- **The bucket is the state.** The last segment's metadata holds the cursor to continue from, so an interrupted run loses nothing. Segments are created with `If-None-Match: *`: a second writer gets a conflict instead of overwriting one, and an upload whose response was lost is recognized by its random upload id.
- **Copies do not mix.** The database remembers the ids of its recent uploads. If the backup ends with an upload the file does not know, the file is an older or separately used copy, so it gets a new database id and starts its own backup.
- **Disk comes first.** If a bucket is unreachable for so long that the ring deletes rows before they were uploaded, those rows are missing from the backup.
- **Retention.** `--backup-retention-hours` deletes segments by upload time, oldest first, but never the last one. The default keeps everything. It only covers the current database id: remove backups under older ids by hand or with a bucket lifecycle rule. Source maps are mirrored: deleting one also deletes its copy.
- **Restore.** `lumen-pulse restore` downloads all segments in order into a new database, rebuilds the indexes and FTS5, and refuses gaps and damaged objects. It also refuses to restore next to a leftover `-wal` file, which SQLite would replay over the restored database, and only moves the file into place after a checked final checkpoint. The restored file has its own database id, so backing it up starts a new backup.
- **Client.** `lumen-pulse-backup` signs requests with AWS Signature Version 4 and addresses buckets path-style, over `ureq` and `rustls`. Credentials only come from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`. `mise run e2e:backup` runs backup and restore against [versitygw](https://github.com/versity/versitygw), which verifies the signatures.
