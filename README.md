# Lumen Pulse

[한국어](README.ko.md)

Single-binary OpenTelemetry micro-APM for traces, FTS5 full-text logs, Web Vitals RUM, and live tail.

Lumen Pulse replaces multi-gigabyte observability stacks (Grafana + Loki + Tempo + Prometheus) on single-node servers, Coolify/Kamal deployments, and local development machines with a `<20 MB` Rust binary backed by SQLite WAL. Span and log attributes are deflate-compressed, log bodies are indexed in SQLite FTS5, 10-second p50/p95/max latency rollups feed `@lumen-ticks/core` charts directly, and a pipe-filter query DSL compiles exclusively into bound SQL parameters.

- [Storage and query compiler design](docs/design.md) — SQLite WAL + FTS5 vs. bundled DuckDB verdicts, pipe-filter DSL grammar, rollup percentiles, and RUM correlation.
- [Roadmap and acceptance gates](ROADMAP.md) — OTLP/Protobuf, SSE live tail, retention ring, and performance targets.
- [Repository rules](AGENTS.md) — crate/package boundaries, SQL parameterization invariants, and `mise` tasks.

## Workspace layout

| Path                         | Stack                                              | Purpose                                                                                                                           |
| ---------------------------- | -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-pulse-query`   | Rust 1.100                                         | Pipe-filter DSL parser (`service:`, `status:`, `level:`, `duration:>150ms`, `"phrase" \| limit N`) and parameterized SQL compiler |
| `crates/lumen-pulse-storage` | Rust 1.100, SQLite WAL + FTS5, Deflate             | `PulseStore` for spans, FTS5 logs, RUM beacons, compressed attribute blobs, and 10s latency rollups                               |
| `crates/lumen-pulse-cli`     | Rust 1.100, Hyper, Tokio, Clap                     | `lumen-pulse` single binary (`serve`, `seed`, `query`) exposing `/v1/traces`, `/v1/logs`, `/v1/rum`, `/api/spans`, `/api/rollups` |
| `packages/web`               | TypeScript 7.1 (`tsrs`)                            | `@lumen-pulse/web` zero-dependency W3C `traceparent`, `RumCollector` (`sendBeacon`), and `@lumen-ticks/core` series formatter     |
| `apps/console`               | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | Micro-APM console with live DSL filtering, p95 latency chart, and correlated log/trace view                                       |

## Quickstart

```sh
mise trust
mise install
mise run check
```

Seed a local telemetry store and run a pipe-filter query:

```sh
cargo run -p lumen-pulse -- seed pulse.db
cargo run -p lumen-pulse -- query pulse.db 'service:checkout status:error duration:>200ms'
cargo run -p lumen-pulse -- serve --db pulse.db --listen 127.0.0.1:4318
```

Launch the Micro-APM web console:

```sh
pnpm dev:console
```

## Browser RUM & W3C Trace Context

```ts
import { createTraceparent, RumCollector } from '@lumen-pulse/web';

const rum = new RumCollector({ endpoint: 'http://127.0.0.1:4318/v1/rum' });
rum.record({
  timestampMs: Date.now(),
  route: '/checkout',
  metric: 'LCP',
  value: 1340,
  errorMessage: null,
});
```

## License

[MIT](LICENSE)
