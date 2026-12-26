# Lumen Pulse

[한국어](README.ko.md)

Single-binary OpenTelemetry micro-APM for traces, FTS5 full-text logs, Web Vitals RUM, and live tail.

Lumen Pulse replaces multi-gigabyte observability stacks (Grafana + Loki + Tempo + Prometheus) on single-node servers, Coolify/Kamal deployments, and local development machines with a `<20 MB` Rust binary backed by SQLite WAL. Span and log attributes are deflate-compressed, log bodies are indexed in SQLite FTS5, 10-second p50/p95/max latency rollups feed `@lumen-ticks/core` charts directly, and a pipe-filter query DSL compiles exclusively into bound SQL parameters.

- [Storage and query compiler design](docs/design.md) — SQLite WAL + FTS5 vs. bundled DuckDB verdicts, pipe-filter DSL grammar, rollup percentiles, and RUM correlation.
- [Roadmap and acceptance gates](ROADMAP.md) — OTLP/Protobuf, SSE live tail, retention ring, backups, and performance targets.
- [Repository rules](AGENTS.md) — crate/package boundaries, SQL parameterization invariants, and `mise` tasks.

## Workspace layout

| Path                           | Stack                                              | Purpose                                                                                                                           |
| ------------------------------ | -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-pulse-query`     | Rust 1.100                                         | Pipe-filter DSL parser (`service:`, `status:`, `level:`, `duration:>150ms`, `"phrase" \| limit N`) and parameterized SQL compiler |
| `crates/lumen-pulse-otlp`      | Rust 1.100, `prost`, Flate2, `ruzstd`              | OTLP/HTTP trace and log decoding (Protobuf and OTLP/JSON, gzip/zstd/deflate) into storage records with partial-success accounting |
| `crates/lumen-pulse-sourcemap` | Rust 1.100                                         | Pure-Rust ECMA-426 Source Map v3 VLQ parser, JS stack trace symbolicator, and Sentry envelope/store decoder                       |
| `crates/lumen-pulse-storage`   | Rust 1.100, SQLite WAL + FTS5, Deflate             | `PulseStore` for spans, FTS5 logs, RUM beacons, compressed attributes & source maps, 10s rollups, size/age ring, and migrations   |
| `crates/lumen-pulse-backup`    | Rust 1.100, `ureq`, `rustls`                       | Incremental backups to S3, R2, and S3-compatible storage, and restore                                                             |
| `crates/lumen-pulse-cli`       | Rust 1.100, Hyper, Tokio, Clap                     | `lumen-pulse` single binary (`serve`, `query`, `backup`, `restore`, …): ingestion, query API, SSE live tail, and ring retention   |
| `packages/web`                 | TypeScript 7.1 (`tsrs`)                            | `@lumen-pulse/web` zero-dependency W3C `traceparent`, `RumCollector` (`sendBeacon`), and `@lumen-ticks/core` series formatter     |
| `apps/console`                 | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | Micro-APM console: DSL span/log search, live tail, p50/p95 rollup chart, and trace waterfall with correlated logs                 |
| `e2e/sdk`                      | Node.js, Go, and Rust OpenTelemetry SDKs           | `mise run e2e:sdk`: real SDK exporters against a real server, checking storage, query API, and live tail                          |

## Quickstart

```sh
mise trust
mise install
mise run check
```

Seed 15 minutes of synthetic traces, logs, and Web Vitals, query them, and serve them:

```sh
cargo run -p lumen-pulse -- seed pulse.db
cargo run -p lumen-pulse -- query pulse.db 'service:checkout status:error duration:>200ms'
cargo run -p lumen-pulse -- query --logs pulse.db 'level:error "deadline exceeded"'
cargo run -p lumen-pulse -- serve --db pulse.db --listen 127.0.0.1:4318 --retention-hours 72
```

To require tokens, pass `--ingest-token` (OTLP exporters send `Authorization: Bearer <token>`, e.g. `OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <token>"`) and/or `--read-token` (the console asks for it once and keeps an HttpOnly session cookie; scripts send it as a bearer token). Both also read `LUMEN_PULSE_INGEST_TOKEN` / `LUMEN_PULSE_READ_TOKEN`; `/v1/rum` and `/healthz` stay open.

Launch the Micro-APM web console (the Vite dev server proxies `/api` to `LUMEN_PULSE_URL`, default `http://127.0.0.1:4318`):

```sh
pnpm dev:console
```

## Disk limit and backups

```sh
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
lumen-pulse serve --db pulse.db --max-disk-gb 20 \
  --backup-url s3://my-bucket/pulse \
  --backup-endpoint https://<account>.r2.cloudflarestorage.com   # omit for AWS S3

lumen-pulse restore s3://my-bucket/pulse restored.db \
  --backup-endpoint https://<account>.r2.cloudflarestorage.com
```

- `--max-disk-gb` keeps the database and its WAL within that size by deleting the oldest telemetry first, on top of `--retention-hours`. The minimum is 0.1. Starting with a limit below the size of an existing database deletes what does not fit. Source maps are never deleted and may take up to half of the limit.
- `--backup-url` uploads what is new at startup and every `--backup-interval-secs` (default 300), so a lost disk costs at most that much telemetry. `lumen-pulse backup pulse.db s3://…` does the same once.
- Backups are kept forever unless you set `--backup-retention-hours`.
- `--backup-region` (or `AWS_REGION`) defaults to `us-east-1`, and to `auto` with an endpoint. For R2, pass `--backup-region auto` if `AWS_REGION` is set to something else.

`GET /api/stats` and the console header show disk use and whether backups succeed. See [docs/design.md](docs/design.md#13-disk-ring---max-disk-gb) for how both work.

## Sending OpenTelemetry data

`lumen-pulse serve` listens on the standard OTLP/HTTP port, so unmodified OpenTelemetry SDKs and Collectors export to it with only an endpoint setting:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf   # or http/json
export OTEL_EXPORTER_OTLP_COMPRESSION=gzip         # optional; zstd also accepted
```

| Route                           | Accepts                                                                                                                                     |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /v1/traces`               | OTLP `ExportTraceServiceRequest` as `application/x-protobuf` or `application/json`, optional `gzip`/`zstd`/`deflate`; JSON arrays           |
| `POST /v1/logs`                 | OTLP `ExportLogsServiceRequest` (same encodings); log records keep their `trace_id` for trace correlation                                   |
| `POST /v1/rum`                  | `@lumen-pulse/web` `RumCollector` batches (any content type, so `navigator.sendBeacon` needs no CORS preflight)                             |
| `GET /api/spans?q=`             | Pipe-filter DSL span search; `from`/`to` (epoch ms), `minUs`/`maxUs` (µs), and `sort=newest\|slowest` narrow it                             |
| `GET /api/logs?q=`              | Pipe-filter DSL log search; text terms use FTS5 phrases                                                                                     |
| `GET /api/traces/{id}`          | One trace's spans and correlated logs                                                                                                       |
| `GET /api/rollups`              | 10s p50/p95/max buckets; `service`, `sinceMs`, and `combined=true` (all services merged) parameters                                         |
| `GET /api/heatmap?q=`           | Span counts per time column × log latency row (8 per doubling) with each column's slowest exemplars; `from`, `to`, `columns`                |
| `GET /api/tail?q=`              | Server-Sent Events live tail of spans and logs matching the DSL as they commit; `kind=spans\|logs` narrows it; resumes from `Last-Event-ID` |
| `GET /api/stats`                | Stored span, log, RUM, and source-map counts, open live-tail streams, disk use, and backup status                                           |
| `GET/POST /api/sourcemaps`      | List or upload ECMA-426 Source Map v3 artifacts (`?release=&urlPath=`, gzip/zstd/deflate); `DELETE /api/sourcemaps/{id}` removes one        |
| `POST /api/symbolicate`         | Symbolicate a minified JS `stack` or `frames` payload against stored source maps                                                            |
| `POST /api/{project}/envelope/` | Sentry-compatible DSN envelope endpoint (and `/store/`); symbolicates events locally into FTS5 logs & live tail (`--sentry-key`)            |
| `/api/session`                  | `GET` whether `--read-token` sign-in is needed; `POST {"token": …}` signs the console in; `DELETE` signs out                                |

Ingestion answers with OTLP responses (`partialSuccess` when spans with invalid IDs are rejected) and `google.rpc.Status` errors, and allows cross-origin browser exporters. See [docs/design.md](docs/design.md#6-otlphttp-ingestion) for the field mapping.

## Latency heatmap

The console's latency heatmap (`@lumen-ticks/core` on WebGPU, falling back to WebGL2) plots span counts by time and log latency for the current query. Drag over a region to zoom into it and list its slowest spans: when the selection holds an outlier cluster, its slowest trace was prefetched with the heatmap's exemplars and its waterfall opens with the release, within one frame (the console shows the measured time). See [docs/design.md](docs/design.md#10-latency-heatmap-get-apiheatmap).

## Performance gates

`mise run bench` (also a CI job) builds in release mode and fails when a [design gate](docs/design.md#5-measurement-gates) is missed: batch span ingestion, FTS5 + service log query p95 on 1M rows, `/api/heatmap` p95 over 1M spans, live tail p99 latency at 2,000 events/sec, and idle server RSS. The browser SDK size gate runs in `mise run check:js`.

`mise run e2e:sdk` (CI job `SDK interop`, needs Go) exports a three-level trace and span-correlated logs with the official Node.js, Go, and Rust OpenTelemetry SDKs (Protobuf and JSON; none, gzip, and zstd compression) to a real server and checks the stored trace tree, the DSL search endpoints, and a live-tail subscription.

## Browser RUM, source maps & Sentry DSN bridge

```ts
import { createTraceparent, RumCollector } from '@lumen-pulse/web';

const rum = new RumCollector({
  endpoint: 'http://127.0.0.1:4318/v1/rum',
  release: 'web@1.0.0',
  service: 'checkout-web',
});
rum.installErrorHandlers(); // captures window errors & unhandled rejections
rum.record({
  timestampMs: Date.now(),
  route: '/checkout',
  metric: 'LCP',
  value: 1340,
  errorMessage: null,
});
```

Upload Vite production source maps locally (`lumen-pulse sourcemaps upload pulse.db --release web@1.0.0 dist/` or `POST /api/sourcemaps`), or point any Sentry SDK at `http://<sentry-key>@127.0.0.1:4318/<project>` (`serve --sentry-key <key>`). Minified stack frames are symbolicated locally into searchable FTS5 `ERROR` logs with embedded source snippets and trace correlation. See [docs/design.md](docs/design.md#12-source-map-symbolication--sentry-dsn-bridge).

## License

[MIT](LICENSE)
