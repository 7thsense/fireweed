# Changelog

Releases are cut by pushing a tag `vX.Y.Z` from `main`; `.github/workflows/release.yml`
tests the crates against PostgreSQL 18, publishes `fireweed-dsl`, `fireweed-dsl-postgres`,
`fireweed-umf` and `fireweed-dsl-local` to crates.io with Trusted Publishing, and creates the GitHub
Release. All four share one version.

## Unreleased

- `fireweed-cli` (not published): the `fireweed --config FILE` command runs `Executor`
  requests read as JSON lines from stdin against SQLite, Turso (optionally shipping its
  log) or PostgreSQL, and writes each response, with the executor's time, to stdout.
- `scripts/perf/run.sh` builds `fireweed` once and runs `scripts/perf/queue.py` (fill,
  then claim and settle; gates B1, B2 and B5) over backend configs, item counts, worker
  counts and claim durability. It replaces `fireweed-dsl-local`'s `throughput` example
  and the standalone `spikes/turso-mvcc-s3` and `scripts/pg-layout-spike` harnesses,
  which remain at commit 41a6adf4.

## [0.36.0] - 2026-12-01

One interface for every backend (ADR-027 D67): a consumer depends on `fireweed-dsl`
alone and runs against PostgreSQL or Turso with its log in S3, chosen at startup.

- `fireweed-dsl`: the `Executor` trait (`apply_schema`, `get_schema`, `execute`,
  `execute_batch`, `sweep` as boxed `Send` futures) and the shared `Swept` type.
- `fireweed-dsl`: `Error::is_retryable`, `is_rate_limited`, `is_busy` and `is_superseded`
  classify errors the same on every backend; the prefixes are in
  `fireweed_dsl::unavailable`. `fireweed-dsl-local`'s free functions of the same names
  call them.
- `fireweed-dsl-postgres`: `PgExecutor` implements `Executor` over a pool of connections
  (`new` without TLS, `with_connector` for TLS). `Swept` is now the shared type.
- `fireweed-dsl-local`: `Local` implements `Executor`, running each call on Tokio's
  blocking pool. `tokio` (feature `rt`) is now a regular dependency. `Swept` is now the
  shared type.
- The conformance suite runs the same programs through `Arc<dyn Executor>` on
  PostgreSQL, SQLite, Turso and Turso with shipping, and adds a fenced renew case.

## [0.35.0] - 2026-12-01

- `fireweed-dsl-local` is published to crates.io for the first time: the in-process
  SQLite and Turso MVCC executor described under 0.34.0, with feature `s3` for the S3 log
  store. Its code is unchanged from 0.34.0. The other three crates are unchanged.
- `fireweed-dsl-conformance` stays unpublished; it is the executors' test suite.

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
