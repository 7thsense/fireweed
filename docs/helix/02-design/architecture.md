---
ddx:
  id: architecture
  type: architecture
  authoring:
    home: repo
  links:
    - kind: informed_by
      to: prd
    - kind: informs
      to: api-data-plane-dsl
---

# Fireweed architecture

## Scope

ADR-027 and API-008 govern. Consumers declare queues and tables in a schema
document and change them with programs of typed statements, one transaction
each. A schema can also be a UMF document with Fireweed's extension
(API-009), and operations can be declared as qualified UMF transactional
actions lowered through `fireweed_umf::actions` (ADR-028, API-010). An executor
creates real tables and indexes and runs each statement as
one SQL statement. PostgreSQL 18 is the first executor; the local engine
runs the same programs on Turso. Both implement one `Executor` trait
(ADR-027 D67).

## System context

| Element | Role | Talks to Fireweed through |
|---------|------|---------------------------|
| Snorri | Workflow execution: instance heads, await keys, effects, idempotency | Programs over its workflow's space |
| Cayce | Campaign execution and its UI: recipients, admission chunks, suppression copies, timelines | Programs and declared reads |
| Control plane | Tenants, definitions, configuration, suppression masters | Not Fireweed; consumers read it themselves |
| Dragonfly | Tenant-wide counters and cross-workflow policies | Not Fireweed (ADR-027 D45, D58) |
| Niflheim | Exhaust, entity resolution, profiles | Not Fireweed (D57) |

## Modules

| Crate | Responsibility | Public API | Depends on | Must not depend on |
|-------|----------------|------------|------------|--------------------|
| `fireweed-dsl` | Schema and program documents, the checker that resolves a program against a schema, limits and fingerprints, the executor interface, and what API-008 defines once for every executor | `Schema`, `Program`, `Statement`, `Response`, `Error`, `Executor`, `Swept`, `check`, `exec`, `from_yaml` | serde, YAML and JSON parsing, SHA-256 | Any database driver, async runtime or executor |
| `fireweed-postgres` | The PostgreSQL executor: DDL from a schema, one SQL statement per DSL statement, request records, sweep | `PgExecutor` (an `Executor` over a pool); `apply_schema`, `get_schema`, `execute`, `execute_batch`, `sweep` over one connection | `fireweed-dsl`, `tokio-postgres` | In-process state between calls |
| `fireweed-turso` | The Turso executor: one database per space, a single writer per space, the log shipped to object storage | `TursoExecutor`, `Session` (each an `Executor`), `Config`, `ship`, `s3` (feature) | `fireweed-dsl`, `turso_core`, `tokio` (blocking pool); the AWS SDK with `s3` | Any other database driver; loaded rows between statements |
| `fireweed-conformance` (not published) | The cases every executor runs, through its `Executor` | `suite!`, `Conn`, `Harness`, `interface` | `fireweed-dsl`, `tokio` | Any executor |
| `fireweed-umf` | Space schemas as UMF documents (API-009) and qualification/lowering of UMF transactional actions (`fireweed_umf::actions`, ADR-028, API-010) | `resources`, `export`, `load`, `derive`, `deployment`, `Semantics`, `actions` | `fireweed-dsl`, UMF | Any executor |
| `fireweed` | Config-driven host facade selecting an executor (ADR-027 D70); optional PostgreSQL TLS (`PostgresTlsConfig` / `PostgresTlsMode`: `disable \| require \| verify`), injectable clock (`Clock` / `open_with_clock`), and per-space ownership (`Backend::acquire` / `release` / `close`) | `Config`, `Backend` (`executor`, `acquire`, `release`, `close`), `open`, `open_with_clock`, `Clock`, `PostgresTlsConfig`, `PostgresTlsMode` | `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso` | — |
| `fireweed-cli` (binary) | Stdin/stdout JSON-lines runner (`fireweed`) for scripting and perf benchmarks | CLI binary | `fireweed`, `fireweed-dsl`, `tokio` | — |

## Runtime instrumentation

Executor-owned, default-off `telemetry` features emit the anonymous
`fireweed::runtime` tracing events specified in API-008. The facade forwards
opt-in to enabled executors; the host owns the process-wide subscriber, filtering
and export. Fireweed installs no subscriber, and the DSL stays independent of
runtime instrumentation. Subscriber callbacks run synchronously and must be
fast and avoid executor re-entry.

## Running a program

1. One pipelined flight sets the transaction's settings, opens the space
   (its schema row and request record) and sets savepoints.
2. The program is checked against the space's schema in Rust.
3. Each statement runs as one SQL statement.
4. The response is recorded with the request id, and the transaction
   commits.

[postgres-executor.md](postgres-executor.md) gives the PostgreSQL layout
(one PostgreSQL schema per space, one table per queue and table) and each
statement's SQL.

## Model, diagrams and data design

The [architecture model](architecture-model.toml) is the source for the
[overview](diagrams/fireweed-overview.svg) and
[internals](diagrams/fireweed-internals.svg) diagrams
(`umf.visual` 1.5.0). [Data design](data-design.md) records the physical
layouts, indexes, time authority, shipping thresholds, and open ADR-027
questions.

<!-- architecture-view: fireweed-overview -> diagrams/fireweed-overview.svg -->
<!-- architecture-view: fireweed-internals -> diagrams/fireweed-internals.svg -->

## Quality attributes

| Attribute | How it is met | How it is checked |
|-----------|---------------|-------------------|
| Work bounded by indexes | The index rule; sequential scans off in program transactions | Tests assert no sequential scan and few index reads over thousands of items |
| No in-process state | Every call reads the schema and request record from the database, except the Turso open-space lane, which parses each schema once per version and reuses it while `fw_space.version` still matches its cache (`OpenSpace.schema`, cleared whenever a schema is applied or the database closes; ADR-027 §4) | Code review; no crate holds loaded rows or statics, and the per-space cached schema handle is version-checked against `fw_space.version` before reuse (`cached_schema`, `crates/fireweed-turso/src/lib.rs`) |
| Exact replay | Request records written in the program's transaction; horizon refusal | Replay, conflict and expiry tests |
| Concurrency | Row locks, `SKIP LOCKED` claims, deadlock retries | Several connections claiming one queue without leasing an item twice |

## Decisions

ADR-027 records the decision and the owner's rulings. Its open questions
(PostgreSQL layout, cohorts, a narrow lease table, run retirement) are the
remaining design work; UMF schema documents are accepted in API-009, and
qualified UMF transactional actions lower through `fireweed_umf::actions`
under ADR-028 and API-010.
