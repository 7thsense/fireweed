---
ddx:
  id: adr-umf-native-actions-dsl
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
    - api-umf-space-documents
    - api-umf-actions-qualification
  status: accepted
---

# ADR-028: UMF-native actions DSL and `fireweed.actions` extension

| Date | Status | Deciders | Related | Confidence |
|------|--------|----------|---------|------------|
| 2026-12-09 | Accepted | Project owner | ADR-027, API-008, API-009, API-010 | High |

## Context

[ADR-027](ADR-027-data-plane-interface-is-the-implementation-boundary.md) established Fireweed's data-plane DSL ([API-008](../contracts/API-008-data-plane-dsl.md)) as the implementation boundary for both `fireweed-postgres` and `fireweed-turso`. [API-009](../contracts/API-009-umf-space-documents.md) subsequently mapped space schemas onto UMF core 0.10 documents (`umf.tables` + `fireweed.space`), and [API-010](../contracts/API-010-umf-actions-qualification.md) qualified both executors against UMF's transactional action profiles (`umf.actions.tx/2`, `umf.actions.sets/1`, and `umf.actions.emit/1`).

Maintaining two diverging action languages — API-008's standalone YAML/JSON program grammar alongside UMF's `umf.actions.*` profiles — creates duplicate parsers, schema drift across Snorri/Cayce/UMF tooling, and extra translation layers. At the same time, walking dynamic UTF-16 `umf_core::Value` trees on every data-plane transaction would add unacceptable allocation and CPU overhead on Fireweed's hot path.

## Decision

### 1. Single surface DSL with typed Rust IR on the hot path

UMF (`umf.actions.*` core profiles combined with the Fireweed-owned `fireweed.actions` host extension) is Fireweed's canonical schema and action language:

- **Typed hot-path IR.** Action and program payloads deserialize directly into typed Rust IR (`umf_codegen::actions::ir`) before entering Fireweed's checker and SQL executors. Fireweed never walks UTF-16 `umf_core::Value` trees per transaction on the data-plane hot path; `umf_core` / `umf_codegen` document validation runs at schema/action registration and deployment time.
- **Compatible migration wire format.** [API-008](../contracts/API-008-data-plane-dsl.md) YAML/JSON program documents remain supported as a compatible wire representation while downstream consumers (Snorri and Cayce) migrate to UMF-native action documents.

### 2. Portable UMF core (`umf.actions.*`)

General-purpose transactional, set-manipulation, read, JSON-patch, and monotonic-merge semantics live in portable UMF core action profiles rather than Fireweed-only syntax:

| Profile | Contract | Portable semantics |
|---------|----------|--------------------|
| `umf.actions.tx/2` | CONTRACT-911 | Transactional envelope, `caller_key`, `issued_at`, future-skew bound, monotonic persisted receipt horizon, idempotent replay (including rejection replay), and `on_unmet: report` |
| `umf.actions.sets/1` | CONTRACT-912 | Indexed `where` predicates (`and`, `or`, `not`, comparisons, `in`, `contains`, `is_null`, `not_null`, `exists`), `limit`, `on_limit: reject \| step`, and key-ordered `cursor`/`last` pagination |
| `umf.actions.emit/1` | CONTRACT-913 | Transactional outbox emission (`emit`) staged atomically with business writes and rolled back on rejection |
| `umf.actions.insert/1` | CONTRACT-914 | Batch `insert` with `on_conflict: reject \| skip \| update \| merge` |
| `umf.actions.read/1` | CONTRACT-915 | Bounded `select`, named versioned `reads`, and indexed `exists` semi-join lookups |
| `umf.actions.patch/1` | CONTRACT-916 | Ordered JSON-pointer patches (`set`, `remove`, `append` with `keep_last`, `replace`) on `json` fields |
| `umf.actions.merge/1` | CONTRACT-917 | Monotonic field merge rules (`add_only`, `non_decreasing`), `on_conflict: merge`, `override_merge`, and `merge_violation` |

### 3. Fireweed host extension (`fireweed.actions` `0.1.0`)

Operational semantics specific to Fireweed's queue and storage engine remain outside UMF core in the Fireweed-owned `fireweed.actions` (`0.1.0`) host extension package ([fireweed-actions-0.1.0.package.json](../../../../crates/fireweed-umf/schemas/fireweed-actions-0.1.0.package.json)), registered at runtime alongside `fireweed.space` via `CodegenResources::register_host_extension`:

- **Queue lifecycle & leasing (`claim`, `settle`, `renew`, `pause`, `resume`, `queue_policy`):** token-fenced claiming (`claim` with `limit`, `lease`, `worker`, optional `where` and `eligible_at`), batched settlement (`settle` with `outcome: complete | fail | retry | release`, optional `after`, `set`, `body`, `require_all`), batched lease renewal/mutation (`renew` with optional `lease`, `set`, `body`, `require_all`), queue control (`pause`, `resume`), and leased-item mutation policies (`leased: skip | preserve | break | any`).
- **Engine durability tiers (`program_options`):** per-program durability requests (`durability: fire_and_forget | tracked | durable`) matching ADR-027 D14/D68.
- **Sequenced gapless tables & row-id stepping (`queue_policy`):** `step_by: id` (alongside portable `step_by: key`) for sequenced append-only tables and row-id cursor stepping.
- **`select` `percentiles` aggregates (API-008 surface, not this package):** exact discrete percentile aggregates over live queue/table data (ADR-027 D23) remain an API-008 `select` feature; `fireweed-actions-0.1.0.package.json` declares no `select` or percentile schema, so they stay expressible only as direct API-008 statements.

### 4. PostgreSQL 18 standardization

PostgreSQL 18 is the sole supported PostgreSQL target across Fireweed's DDL generation, `umf.tables` physical profile (`postgresql18/0.1`), and executor qualification suite (ADR-027 D44). Earlier PostgreSQL major versions are not supported.

## Consequences

- **One canonical model across schemas and actions.** Consumers author both space schemas (`umf.tables` + `fireweed.space`) and transactional operations (`umf.actions.*` + `fireweed.actions`) in UMF, validated by a single extension registry (`fireweed_umf::resources()`).
- **Clear core vs. host boundary.** Portable transactional primitives (`tx/2`, `sets/1`, `emit/1`, `insert/1`, `read/1`, `patch/1`, `merge/1`) stay reusable across non-Fireweed UMF executors, while Fireweed's queue leasing, durability tiers, and sequenced row-id stepping evolve independently under `fireweed.actions`; exact discrete percentile aggregates stay an API-008 `select` feature rather than a declaration in the actions package.
- **Zero hot-path UTF-16 overhead.** Deserializing directly into typed Rust IR (`umf_codegen::actions::ir`) preserves Fireweed's direct statement-to-SQL execution latency (ADR-027 D33, D41).
- **Phased consumer migration.** Retaining API-008 YAML/JSON compatibility lets Snorri and Cayce adopt UMF-native action documents incrementally without a flag-day cutover.
