# Lumen Pulse

[English](README.md)

트레이스(Traces), FTS5 전문 검색 로그(Logs), 프론트엔드 Web Vitals RUM을 단일 바이너리로 수집·조회하는 초경량 OpenTelemetry Micro-APM입니다.

수 기가바이트의 메모리를 점유하는 Grafana·Loki·Tempo 복합 스택 없이도 `<20 MB` Rust 단일 바이너리와 SQLite WAL 하나로 OTLP 수집, 압축 속성 저장, FTS5 로그 검색, 10초 단위 p50/p95/max 레이턴시 롤업, 파이프 필터 쿼리 DSL을 제공합니다.

- [설계 문서](docs/design.md) — 임베디드 DuckDB 대비 SQLite WAL + FTS5 채택 근거, 파이프 쿼리 컴파일러, 압축·보존 전략
- [로드맵 및 검증 게이트](ROADMAP.md) — 마일스톤과 수집·조회 성능 목표
- [작업 규칙](AGENTS.md) — SQL 바인딩 불변식, 디렉터리 구조, `mise` 검증 명령어

## 구성

| 경로                         | 스택                                               | 역할                                                                                     |
| ---------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `crates/lumen-pulse-query`   | Rust 1.100                                         | 파이프 필터 쿼리 DSL 파서 및 파라미터 바인딩 SQL 컴파일러                                |
| `crates/lumen-pulse-storage` | Rust 1.100, SQLite WAL + FTS5, Deflate             | 스팬·FTS5 로그·RUM 이벤트 압축 저장소 및 10초 레이턴시 롤업 집계기                       |
| `crates/lumen-pulse-cli`     | Rust 1.100, Hyper, Tokio, Clap                     | `lumen-pulse` 단일 실행 파일 (`serve`, `seed`, `query`)                                  |
| `packages/web`               | TypeScript 7.1 (`tsrs`)                            | `@lumen-pulse/web` 무의존성 W3C `traceparent` 생성기, `RumCollector`, 차트 시리즈 어댑터 |
| `apps/console`               | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | 실시간 필터 DSL, p95 차트, 트레이스-로그 상관 조회 콘솔                                  |

## 시작하기

```sh
mise trust
mise install
mise run check
```

## 라이선스

[MIT](LICENSE)
