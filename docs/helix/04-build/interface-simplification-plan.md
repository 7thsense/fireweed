---
ddx:
  id: build-interface-simplification-plan
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
  links:
    - {kind: informed_by, to: adr-data-plane-interface-implementation-boundary}
    - {kind: informed_by, to: api-data-plane-dsl}
  status: complete
---

# Build Plan: One Engine Interface, No Backend Leaks

**Goal.** Callers of the data-plane DSL use one interface whatever the
backend. Executors share code where API-008 defines a behaviour once, and
expose nothing of their storage. In a Turso and S3 build, no SQLite type is
reachable.

**Baseline.** 0.34.0 is on crates.io (`fireweed-dsl`,
`fireweed-dsl-postgres`, `fireweed-umf`). `fireweed-dsl-local` and
`fireweed-dsl-conformance` are not published. Every breaking change below
ships in 0.37.0 (see Outcome).

## Owner decisions (2026-12-01)

| # | Question | Decision |
|---|----------|----------|
| 1 | Engine trait | Published and async, in `fireweed-dsl`. Superseded at merge: D67's `Executor`, already on main, is the one trait. |
| 2 | Backend refusals | Two new errors, `NotOwner` and `RetryLater { after_ms }`. `Error` becomes `#[non_exhaustive]`. |
| 3 | Default durability | `durable` on every backend. |
| 4 | SQLite | Dropped. Turso is the only local backend; consumers' tests use Turso in a temporary directory. |

## Phases

Each phase is one commit with `cargo fmt`, `cargo clippy --workspace
--all-targets -D warnings` and `cargo test --workspace` (with
`FIREWEED_PG_TEST_URL`) passing.

### 1. Shared types in `fireweed-dsl`

- `Error`: add `NotOwner` (this process doesn't hold the space; recheck
  placement, ADR-027 §10) and `RetryLater { after_ms }` (the backend asks
  for a later retry). Mark it `#[non_exhaustive]`.
- `Swept` moves here from the PostgreSQL, local and conformance crates.
- `Engine`: the four operations every backend offers (`apply_schema`,
  `get_schema`, `execute`, `execute_batch`), as `async` methods on
  `&mut self` whose futures are `Send`. Sweeping, shipping and ownership stay
  on each executor (ADR-027 §12).
- `exec`: what API-008 defines once for every executor: a statement's
  outcome, unmet `expect` handling, the `met` flag, claim compaction for the
  request record, and the merge of re-read items into replayed claims.

### 2. The local executor's surface

- Remove SQLite: `rusqlite`, `SqliteSql`, `Backend`, and the `Sql` trait
  that existed to switch between the two. `Config::new(dir)`.
- `sql`, `ddl` and `time` become private. `DataPlaneError`, `Val`, `V` and
  `is_busy`/`is_rate_limited`/`is_superseded` leave the public API: their
  cases arrive as `NotOwner` and `RetryLater`.
- The scan probe moves behind a `probe` feature that only the crate's own
  tests enable.
- Delete `TursoSql::open`'s always-`None` storage parameter.
- Default durability becomes `durable`.
- `Session` implements `Engine`; each call runs its blocking work on
  tokio's blocking pool.
- `unsafe impl Send for TursoSql` stays only if `turso_core` types are not
  `Send`; if it stays, `concerns.md` records the exception.

### 3. The PostgreSQL executor

- `Postgres` wraps a `tokio_postgres::Client` and implements `Engine`. The
  four free functions become private; `sweep` stays public maintenance.
- `CATALOG` stops being public.

### 4. Conformance on the published trait

- `Conn` gets the four operations from the backend's `Engine`, so the
  suite tests the trait each executor ships. Backend probes (`now`,
  `set_now`, `stored_response`, `table_scans`, `index_reads`, `analyze`)
  and `sweep` stay on `Conn`.

### 5. The checker's output

- A resolved statement names a `QueueObj` or `TableObj` carrying its
  declaration, so executors stop indexing `schema.queues[&name]`.
- `Ctx` and `Selection` become enums; the `unreachable!()` arms go.
- Each `RStatement` variant becomes a named struct, which removes the five
  `too_many_arguments` allows.
- `resolve` takes the fingerprint the executor already computed.

### 6. Shared helpers and logical columns

- Both executors use `exec`. Request record and replay stay per executor
  (PostgreSQL runs them in `fireweed.open_space`).
- `merge_ok` stays per dialect.
- The program-visible queue columns stay `check::QUEUE_COLUMNS`; physical
  layout (types, collation, fillfactor, `lease_token`) stays per executor.

### 7. Specs, examples and release notes

- ADR-027: §4 crate table and the "holds nothing" list, §6 default, §10
  without SQLite, D9 and the alternatives table, D39's resolution, a D67 row
  for these decisions.
- API-008: error list, durability default, `Engine`, conformance arms.
- `architecture.md` module table; `concerns.md` testing and `unsafe`.
- The site example `embed.rs` uses `Engine` and is compiled by
  `cargo clippy --all-targets` as an example of the conformance crate.
- CHANGELOG: an unreleased 0.35.0 section listing the breaking changes.

## Outcome (2026-12-01)

All seven phases landed on `claude/fireweed-interface-simplification-e084a6`.
`cargo test --workspace` passes against PostgreSQL 18: 25 conformance cases
on PostgreSQL and 50 on Turso (with and without a shipped log), 7 local
engine checks, 2 PostgreSQL-only checks and 8 UMF checks. Where the work
departed from the plan:

- `unsafe impl Send for TursoSql` was removed outright: `turso_core` 0.8.3's
  connection, statement and database are `Send`. Every crate now forbids
  `unsafe` code.
- The checker's `Ctx` holds one `Obj` enum (queue or table, each with its
  declaration) rather than becoming an enum itself. `Selection` stays a
  struct, because a filter, ids and keys combine; its two exclusive key
  lists became the `Keys` enum.
- The PostgreSQL DDL that `fireweed-umf` repeats (fillfactor, indexes) stays
  repeated. `fireweed-umf` uses the PostgreSQL executor only in its tests,
  where a check compares the two catalogs; sharing the layout would publish
  PostgreSQL's physical layout.
- On merging, main had released 0.35.0 (`fireweed-dsl-local` published)
  and 0.36.0, whose `fireweed_dsl::Executor` (ADR-027 D67: `&self`,
  dyn-compatible, `sweep` included, `PgExecutor` over a pool) did what
  phase 1's `Engine` did. The owner chose "Keep Executor, drop Engine":
  `Engine` and `fireweed_dsl_postgres::Postgres` were removed, `Local` and
  `Session` implement `Executor`, the PostgreSQL free functions stay public
  for a caller with its own connection, and the conformance suite runs
  through `Executor` (its own harness trait is renamed `Harness`).
- 0.36.0's string-prefix classification met phase 1's typed errors; the
  owner chose "Typed variants + keep is_*": `NotOwner` and `RetryLater`
  replace the prefixes, and `is_retryable`, `is_rate_limited`, `is_busy`
  and `is_superseded` match the variants.
- SQLite, released in 0.35.0 and 0.36.0, is dropped in 0.37.0 ("Drop it in
  0.37.0"). These decisions are ADR-027 D68.

## Not in scope

- Trimming `fireweed-umf`'s API: API-009 names it as the contract.
- A shared physical table layout.
- A shared `merge_ok` or request-record path.
