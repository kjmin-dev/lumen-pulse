# Lumen Pulse

[English](README.md)

트레이스(Traces), FTS5 전문 검색 로그(Logs), 프론트엔드 Web Vitals RUM을 단일 바이너리로 수집·조회하는 초경량 OpenTelemetry Micro-APM입니다.

수 기가바이트의 메모리를 점유하는 Grafana·Loki·Tempo 복합 스택 없이도 `<20 MB` Rust 단일 바이너리와 SQLite WAL 하나로 OTLP 수집, 압축 속성 저장, FTS5 로그 검색, 10초 단위 p50/p95/max 레이턴시 롤업, 파이프 필터 쿼리 DSL을 제공합니다.

- [설계 문서](docs/design.md) — 임베디드 DuckDB 대비 SQLite WAL + FTS5 채택 근거, 파이프 쿼리 컴파일러, 압축·보존 전략
- [로드맵 및 검증 게이트](ROADMAP.md) — 마일스톤과 수집·조회 성능 목표
- [작업 규칙](AGENTS.md) — SQL 바인딩 불변식, 디렉터리 구조, `mise` 검증 명령어

## 구성

| 경로                         | 스택                                               | 역할                                                                                                       |
| ---------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `crates/lumen-pulse-query`   | Rust 1.100                                         | 파이프 필터 쿼리 DSL 파서 및 파라미터 바인딩 SQL 컴파일러                                                  |
| `crates/lumen-pulse-otlp`    | Rust 1.100, `prost`, Flate2, `ruzstd`              | OTLP/HTTP 트레이스·로그 디코더 (Protobuf·OTLP/JSON, gzip/zstd/deflate) 및 부분 성공 집계                   |
| `crates/lumen-pulse-storage` | Rust 1.100, SQLite WAL + FTS5, Deflate             | 스팬·FTS5 로그·RUM 이벤트 압축 저장소, 10초 레이턴시 롤업, 버전 관리 스키마 마이그레이션                   |
| `crates/lumen-pulse-cli`     | Rust 1.100, Hyper, Tokio, Clap                     | `lumen-pulse` 단일 실행 파일 (`serve`, `seed`, `query`, `bench`), 수집·조회 API, SSE 라이브 테일, TTL 보존 |
| `packages/web`               | TypeScript 7.1 (`tsrs`)                            | `@lumen-pulse/web` 무의존성 W3C `traceparent` 생성기, `RumCollector`, 차트 시리즈 어댑터                   |
| `apps/console`               | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | DSL 스팬·로그 검색, 라이브 테일, p50/p95 롤업 차트, 상관 로그를 포함한 트레이스 워터폴 콘솔                |
| `e2e/sdk`                    | Node.js·Go·Rust OpenTelemetry SDK                  | `mise run e2e:sdk`: 실제 SDK로 실제 서버에 전송해 저장·조회 API·라이브 테일을 검증                         |

## 시작하기

```sh
mise trust
mise install
mise run check
```

샘플 데이터를 넣고 서버와 콘솔을 실행합니다.

```sh
cargo run -p lumen-pulse -- seed pulse.db
cargo run -p lumen-pulse -- serve --db pulse.db --listen 127.0.0.1:4318
pnpm dev:console
```

## OpenTelemetry 데이터 전송

`lumen-pulse serve`는 표준 OTLP/HTTP 포트에서 `application/x-protobuf`와 `application/json`, `gzip`/`zstd`/`deflate` 압축을 모두 받습니다. 기존 OpenTelemetry SDK는 엔드포인트만 지정하면 그대로 전송할 수 있습니다.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf   # 또는 http/json
```

라우트와 필드 매핑은 [README](README.md#sending-opentelemetry-data)와 [설계 문서](docs/design.md#6-otlphttp-ingestion)를 참고하세요.

`GET /api/tail?q=<DSL>`은 조건에 맞는 스팬과 로그를 WAL에 커밋되는 즉시 Server-Sent Events로 실시간 전달합니다. 콘솔의 라이브 테일 패널이 이 스트림을 사용합니다. 자세한 내용은 [설계 문서](docs/design.md#9-live-tail-get-apitail)를 참고하세요.

`mise run bench`는 릴리스 빌드에서 성능 게이트(라이브 테일 2,000 이벤트/초 p99 포함)를 측정하고, 목표를 놓치면 실패합니다. `mise run e2e:sdk`는 공식 Node.js·Go·Rust OpenTelemetry SDK로 실제 서버에 전송해 트레이스 트리, 검색 API, 라이브 테일을 검증합니다 (Go 필요).

## 라이선스

[MIT](LICENSE)
