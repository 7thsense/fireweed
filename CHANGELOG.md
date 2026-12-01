# Changelog

Releases are cut by pushing a tag `vX.Y.Z` from `main`; `.github/workflows/release.yml`
tests the crates against PostgreSQL 18, publishes `fireweed-dsl`, `fireweed-dsl-postgres`
and `fireweed-umf` to crates.io with Trusted Publishing, and creates the GitHub Release. All three share one
version.

## [Unreleased]

Breaking: one `Engine` interface for every executor, with nothing of a backend's storage
in it (ADR-027 D67).

- `fireweed-dsl`: `Engine`, an async trait with `apply_schema`, `get_schema`, `execute`
  and `execute_batch`, which every executor implements. `Swept` moves here. `exec` holds
  what API-008 defines once for every executor: statement outcomes, `expect` handling,
  the response, the claimed-item columns, and how a request record keeps claims.
- `fireweed-dsl`: `Error` gains `NotOwner` and `RetryLater { after_ms }`, and is
  `#[non_exhaustive]`.
- `fireweed-dsl`: each `check::RStatement` variant is a named struct (`RClaim`,
  `RUpdate`, …) and names a `QueueObj` or `TableObj` carrying its declaration.
  `Selection`'s key lists are one `Keys` enum. `Resolved` no longer has a
  `fingerprint`; take it from `check::fingerprint`.
- `fireweed-dsl-postgres`: `Postgres::new(client)` is an `Engine`; `sweep` is its
  method. The free functions and `CATALOG` are no longer public.
- `fireweed-dsl-local` (not published): Turso only. SQLite and `rusqlite`, `Backend`, the
  `sql`, `ddl` and `time` modules, `DataPlaneError` and the `is_busy`, `is_superseded` and
  `is_rate_limited` matchers are gone; refusals are `NotOwner` and `RetryLater`. A
  `Session` is an `Engine` (on tokio's blocking pool); its `blocking_*` methods run on the
  caller's thread. A program that names no durability asks for `durable`, as on
  PostgreSQL. The crate forbids `unsafe` code.
- `fireweed-dsl-conformance` (not published): every case runs through the executor's
  `Engine`. The microsite's `embed.rs` is compiled as one of its examples.

## [0.34.0] - 2026-12-01

The local executor and a conformance suite shared by every executor (ADR-027 §4, API-008
§Conformance). The published crates' code is unchanged from 0.33.0.

- `fireweed-dsl-local` (not published to crates.io): the DSL executor for one
  SQLite or Turso MVCC database per space on local disk, with the same five functions as
  the PostgreSQL executor. Each statement compiles to indexed SQL; nothing is held in
  memory between calls. Turso's log can ship to a directory or S3 (feature `s3`), with
  restore, takeover and an epoch fence.
- `fireweed-dsl-conformance` (not published): the executor tests, rewritten so any
  executor can run them, plus the microsite's examples. PostgreSQL, SQLite, Turso, and
  Turso with log shipping each pass all 25 cases. On the local executor, a case fails if a
  statement's query plan scans a whole table.
- `deny.toml` waives RUSTSEC-2026-0543 (`chrono` unmaintained), which reaches the build
  only through `turso_core` 0.8.3.
- The release packages only the three published crates.

## [0.33.0] - 2026-11-30

First release of the data-plane DSL (ADR-027, API-008).

- `fireweed-dsl`: schema and program documents in YAML or JSON, and the checker that
  resolves a program against a schema: name and type checks, the index rule, and limits.
- `fireweed-dsl-postgres`: the PostgreSQL 18 executor. `apply_schema` creates real tables
  and indexes; `execute` and `execute_batch` run programs as plain SQL in one transaction
  each, with request-id replay, a request horizon, token-fenced leases and versions that
  never repeat; `sweep` writes back expired leases and deletes what retention expired.
- `fireweed-umf`: space schemas as UMF core 0.10 documents with the `fireweed.space`
  extension (API-009), on UMF 0.10.15.
