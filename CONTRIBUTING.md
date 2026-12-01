# Contributing to Lumen Pulse

## Prerequisites

Install [mise](https://mise.jdx.dev) and pull the pinned workspace tools:

```sh
mise trust
mise install
```

## Verification before submitting a pull request

Run the full check suite enforced in CI:

```sh
mise run fmt
mise run check
```

Consult [AGENTS.md](AGENTS.md) and [docs/design.md](docs/design.md) before modifying query compilation or SQLite FTS5 triggers/indexes.
