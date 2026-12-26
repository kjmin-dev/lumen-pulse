# Lumen Pulse

[English](README.md)

트레이스(Traces), FTS5 전문 검색 로그(Logs), 프론트엔드 Web Vitals RUM을 단일 바이너리로 수집·조회하는 초경량 OpenTelemetry Micro-APM입니다.

수 기가바이트의 메모리를 점유하는 Grafana·Loki·Tempo 복합 스택 없이도 `<20 MB` Rust 단일 바이너리와 SQLite WAL 하나로 OTLP 수집, 압축 속성 저장, FTS5 로그 검색, 10초 단위 p50/p95/max 레이턴시 롤업, 파이프 필터 쿼리 DSL을 제공합니다.

- [설계 문서](docs/design.md) — 임베디드 DuckDB 대비 SQLite WAL + FTS5 채택 근거, 파이프 쿼리 컴파일러, 압축·보존 전략
- [로드맵 및 검증 게이트](ROADMAP.md) — 마일스톤과 수집·조회 성능 목표
- [작업 규칙](AGENTS.md) — SQL 바인딩 불변식, 디렉터리 구조, `mise` 검증 명령어

## 구성

| 경로                           | 스택                                               | 역할                                                                                                                    |
| ------------------------------ | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-pulse-query`     | Rust 1.100                                         | 파이프 필터 쿼리 DSL 파서 및 파라미터 바인딩 SQL 컴파일러                                                               |
| `crates/lumen-pulse-otlp`      | Rust 1.100, `prost`, Flate2, `ruzstd`              | OTLP/HTTP 트레이스·로그 디코더 (Protobuf·OTLP/JSON, gzip/zstd/deflate) 및 부분 성공 집계                                |
| `crates/lumen-pulse-sourcemap` | Rust 1.100                                         | 순수 Rust ECMA-426 Source Map v3 VLQ 파서, JS 스택 심볼리제이션, Sentry envelope/store 디코더                           |
| `crates/lumen-pulse-storage`   | Rust 1.100, SQLite WAL + FTS5, Deflate             | 스팬·FTS5 로그·RUM·소스맵 압축 저장소, 10초 레이턴시 롤업, 버전 관리 스키마 마이그레이션                                |
| `crates/lumen-pulse-backup`    | Rust 1.100, `ureq`, `rustls`                       | S3·R2·S3 호환 저장소로의 증분 백업과 복원                                                                               |
| `crates/lumen-pulse-cli`       | Rust 1.100, Hyper, Tokio, Clap                     | `lumen-pulse` 단일 실행 파일 (`serve`, `query`, `backup`, `restore` 등), 수집·조회 API, SSE 라이브 테일, 용량·기간 보존 |
| `packages/web`                 | TypeScript 7.1 (`tsrs`)                            | `@lumen-pulse/web` 무의존성 W3C `traceparent` 생성기, `RumCollector`, 차트 시리즈 어댑터                                |
| `apps/console`                 | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | DSL 스팬·로그 검색, 라이브 테일, p50/p95 롤업 차트, WebGPU 레이턴시 히트맵, 트레이스 워터폴 콘솔                        |
| `e2e/sdk`                      | Node.js·Go·Rust OpenTelemetry SDK                  | `mise run e2e:sdk`: 실제 SDK로 실제 서버에 전송해 저장·조회 API·라이브 테일을 검증                                      |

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

## 디스크 한도와 백업

```sh
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
lumen-pulse serve --db pulse.db --max-disk-gb 20 \
  --backup-url s3://my-bucket/pulse \
  --backup-endpoint https://<account>.r2.cloudflarestorage.com   # AWS S3는 생략

lumen-pulse restore s3://my-bucket/pulse restored.db \
  --backup-endpoint https://<account>.r2.cloudflarestorage.com
```

- `--max-disk-gb`는 `--retention-hours`와 별개로, 오래된 데이터부터 지워 DB와 WAL을 이 크기 안에 유지합니다. 최솟값은 0.1입니다. 기존 DB보다 작은 한도로 시작하면 넘치는 데이터는 삭제됩니다. 소스맵은 삭제하지 않으며 한도의 절반까지 쓸 수 있습니다.
- `--backup-url`은 시작할 때, 그리고 `--backup-interval-secs`(기본 300초)마다 새로 쌓인 데이터만 올립니다. `lumen-pulse backup pulse.db s3://…`는 같은 작업을 한 번만 실행합니다.
- `--backup-retention-hours`를 지정하지 않으면 백업을 계속 보관합니다.
- 리전은 `--backup-region` 또는 `AWS_REGION`으로 지정합니다. 기본값은 `us-east-1`이고, 엔드포인트를 지정하면 `auto`입니다.

디스크 사용량과 백업 상태는 `GET /api/stats`와 콘솔 상단에 표시됩니다. 자세한 내용은 [설계 문서](docs/design.md#13-disk-ring---max-disk-gb)를 참고하세요.

## OpenTelemetry 데이터 전송

`lumen-pulse serve`는 표준 OTLP/HTTP 포트에서 `application/x-protobuf`와 `application/json`, `gzip`/`zstd`/`deflate` 압축을 모두 받습니다. 기존 OpenTelemetry SDK는 엔드포인트만 지정하면 그대로 전송할 수 있습니다.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf   # 또는 http/json
```

서버를 공유한다면 `--ingest-token`(OTLP 전송 시 `Authorization: Bearer <토큰>`, 예: `OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer <토큰>"`)과 `--read-token`(콘솔은 한 번 입력받아 HttpOnly 세션 쿠키로 유지하고, 스크립트는 Bearer 헤더로 전송)으로 수집과 조회를 보호할 수 있습니다. 각각 `LUMEN_PULSE_INGEST_TOKEN`, `LUMEN_PULSE_READ_TOKEN` 환경 변수로도 지정할 수 있으며 `/v1/rum`과 `/healthz`는 항상 열려 있습니다.

라우트와 필드 매핑은 [README](README.md#sending-opentelemetry-data)와 [설계 문서](docs/design.md#6-otlphttp-ingestion)를 참고하세요.

`GET /api/tail?q=<DSL>`은 조건에 맞는 스팬과 로그를 WAL에 커밋되는 즉시 Server-Sent Events로 실시간 전달합니다. 콘솔의 라이브 테일 패널이 이 스트림을 사용하며, 연결이 끊겼다가 다시 붙으면 `Last-Event-ID`부터 그사이 커밋된 레코드를 저장소에서 재생합니다. 자세한 내용은 [설계 문서](docs/design.md#9-live-tail-get-apitail)를 참고하세요.

`GET /api/heatmap?q=<DSL>`은 시간 열 × 로그 레이턴시 행(2배마다 8행)별 스팬 수와 열마다 가장 느린 칸의 예시 스팬(exemplar)을 돌려줍니다. 콘솔 히트맵에서 영역을 드래그하면 확대와 함께 가장 느린 스팬 목록이 열리고, 이상치 군집이면 미리 받아 둔 트레이스 워터폴이 한 프레임 안에 표시됩니다. 자세한 내용은 [설계 문서](docs/design.md#10-latency-heatmap-get-apiheatmap)를 참고하세요.

Vite 프로덕션 빌드의 소스맵은 `lumen-pulse sourcemaps upload pulse.db --release web@1.0.0 dist/` 또는 `POST /api/sourcemaps`로 로컬 저장소에 올릴 수 있으며, `@lumen-pulse/web`의 `installErrorHandlers()` / `captureException()`이나 Sentry SDK(`http://<sentry-key>@127.0.0.1:4318/<project>`, `serve --sentry-key`)로 들어온 minified 스택 트레이스를 외부 SaaS 없이 로컬에서 원본 TypeScript 파일·줄·코드 스니펫으로 심볼리제이션합니다. 자세한 내용은 [설계 문서](docs/design.md#12-source-map-symbolication--sentry-dsn-bridge)를 참고하세요.

`mise run bench`는 릴리스 빌드에서 성능 게이트(히트맵 100만 스팬 p95, 라이브 테일 2,000 이벤트/초 p99 포함)를 측정하고, 목표를 놓치면 실패합니다. `mise run e2e:sdk`는 공식 Node.js·Go·Rust OpenTelemetry SDK로 실제 서버에 전송해 트레이스 트리, 검색 API, 라이브 테일을 검증합니다 (Go 필요).

## 라이선스

[MIT](LICENSE)
