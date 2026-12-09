---
ddx:
  id: api-umf-actions-qualification
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
    - api-umf-space-documents
  status: accepted
---

# API-010: UMF transactional actions qualification (`umf.actions.tx/2`)

**Type**: Executor qualification and projection boundary
**Version**: v1
**Status**: accepted
**Related**: ADR-027, API-008, API-009, UMF CONTRACT-911 (`umf.actions.tx/2`), UMF CONTRACT-912 (`umf.actions.sets/1`), UMF CONTRACT-913 (`umf.actions.emit/1`)

Fireweed's executors (`fireweed-postgres` and `fireweed-turso`) qualify against
UMF's portable transactional-action profiles (`umf.actions.tx/2`,
`umf.actions.sets/1`, and `umf.actions.emit/1`) through `fireweed-umf::actions`.

## Executor capability profiles

Each backend declares its `umf_codegen::actions::tx_v2::ExecutorCapabilities`
with the space's configured `request_retention` and Fireweed's 5-minute
(`300_000` ms) future-skew bound:

| Capability | `fireweed-postgres` (`pg_capabilities`) | `fireweed-turso` (`turso_capabilities`) |
|------------|-----------------------------------------|-----------------------------------------|
| `isolation` | `ReadCommitted` | `Serializable` (single local writer per space) |
| `evaluation` | `InDatabase` | `InDatabase` |
| `predicate_protection` | `MatchedRows` | `Predicate` |
| `profiles` | `umf.actions.tx/2`, `umf.actions.sets/1`, `umf.actions.emit/1` | `umf.actions.tx/2`, `umf.actions.sets/1`, `umf.actions.emit/1` |
| `capabilities` | `transactional_emit`, `on_limit_step` | `transactional_emit`, `on_limit_step` |
| `future_skew_ms` | `300_000` (5 minutes) | `300_000` (5 minutes) |
| `supports_step` | `true` | `true` |

`fireweed_umf::actions::check_admission` delegates to
`umf_codegen::actions::tx_v2::check_executor_admission`. Actions requiring
`Serializable` isolation or `Predicate`-level phantom protection are admitted
on `TursoExecutor` and refused on `PgExecutor` with `TX2_ADMISSION_REFUSED`.
Actions requiring `ExternalSnapshot` evaluation are refused on both backends.

## Public lowering and schema compilation (`fireweed_umf::actions`)

`fireweed_umf::actions` provides the full production bridge from UMF action and
record documents to API-008 `Schema` and `Program` values:

| Function | Does |
|----------|------|
| `schema_from_records(records, indexed_fields, retention_ms, include_outbox)` | Compiles UMF record declarations into an API-008 `Schema` (preserving declared field names including `id`, key columns, secondary indexes, and optional `fw_umf_outbox` table) |
| `action_requirements(action)` | Parses `umf.actions.tx/2` `ActionRequirements` from an action document |
| `check_admission(requirements, capabilities)` | Delegates to `umf_codegen::actions::tx_v2::check_executor_admission` |
| `lower_predicate(pred, input)` / `lower_expect(expect)` | Translates UMF `tx/2` predicates and expectations to API-008 `Pred` / `Expect` |
| `lower_action(schema, action, invocation)` | Validates `sets/1` / `emit/1` rules and lowers a UMF action invocation (including `cursor`) into an `ActionLowering` containing one API-008 `Program` |
| `decode_action_response(lowering, response)` | Decodes the executor `Response` into `ActionOutcome` (committed/rejected, replay flag, and per-effect `StepOutcome { matched, more, last }` directly from `last_key`) |

## Mapping to API-008 programs

Each `umf.actions.tx/2` invocation lowers via `lower_action` to one API-008
`Program` running in one database transaction (with no external cursor-translation
queries or field renaming):

| UMF `tx/2` / `sets/1` / `emit/1` construct | API-008 `Program` / executor mechanism |
|--------------------------------------------|----------------------------------------|
| Record with field `id` | Keyed API-008 table declaring user field `id` (stored in `f_id`, shadowing internal row `id`) |
| `invoke.key` + `invoke.issued_at` | `Program.request_id` + `Program.issued_at` (SHA-256 fingerprint covers `issued_at` and all resolved statements) |
| Future-skew check (`> now + future_skew_ms`) | `Error::Invalid` (`invalid`) in `fireweed.open_space` and `TursoExecutor` |
| Binding conflict on inputs or `issued_at` | `Error::RequestIdConflict` (`invocation_conflict`) |
| Receipt pruning + monotonic persisted horizon | `sweep` advances `horizon = max(horizon, now - request_retention)` and deletes old `fw_requests`; requests before `horizon` return `Error::RequestExpired` (`receipt_expired`), even if the clock is rewound |
| `set` (`key` or bounded `where` + `limit` + `on_limit`) | `Statement::Update` (`keys` or `where` + `limit` + `on_limit: reject \| step` + `step_by: key` when stepping + `expect`) |
| `delete` (`key` or bounded `where` + `limit` + `on_limit`) | `Statement::Delete` (`step_by: key` when stepping) |
| `cursor` on `on_limit: step` | Key-order predicate (`{gt: [key_field, cursor]}` or lexicographic composite predicate) combined with `step_by: key`; next cursor comes straight from `AffectedResult.last_key` inside the same transaction |
| `assert` (`key` or `where` + `expect`) | `Statement::Assert` (`on_unmet: reject`) |
| `emit` (`channel`, `payload`) | `Statement::Insert` into `fw_umf_outbox` keyed by `derive_emit_message_id(caller_key, ordinal)` (`on_conflict: reject`), rolling back atomically with all earlier writes on any later rejection |
| Rejection with receipt replay | `Status::Rejected { statement, reason }` rolled back to savepoint, recorded in `fw_requests`, and replayed with `replayed: true` |
| `sets/1` index rule | `fireweed_umf::actions::validate_sets_where` / `validate_sets_effect` paired with `indexed_fields_for_table` (leading `key` field, `index: true` fields, plus system `id` when not shadowed) |

## Conformance fixtures

The canonical UMF fixture set (`crates/fireweed-umf/tests/fixtures/actions-tx/`,
vendored from `DocumentDrivenDX/umf` `fixtures/actions-tx/`) declares its own
UMF `records` schemas and is executed through `fireweed_umf::actions` by
`crates/fireweed-umf/tests/actions_tx.rs` across:

- `fireweed-turso` (local MVCC);
- `fireweed-turso` with log shipping (`DirLogStore`);
- `fireweed-postgres` (PostgreSQL 18, marked `#[ignore = "requires FIREWEED_PG_TEST_URL"]`, run with `FIREWEED_PG_TEST_URL=... cargo test -p fireweed-umf -- --ignored`).

The four scenarios verify effect-time visibility and rejection replay
(`submit-week.json`), future skew, binding conflicts, and clock-rewind-proof
horizon expiry (`horizon-and-binding.json`), bounded `on_limit: step` key-order
cursor pagination over out-of-order initial rows and replay
(`sets-index-and-limits.json`), and rollback of an `emit` staged before a
failing `assert` (`emit-rollback.json`).

## Projection boundary

UMF `umf.actions.tx/2`, `umf.actions.sets/1`, and `umf.actions.emit/1` cover
the shared transactional action core. Fireweed-specific operational semantics
stay in API-008 / `fireweed.space` (and future Fireweed extension profiles)
rather than widening core UMF:

- queue lifecycle (`claim`, `settle`, `renew`, `pause`, `resume`, `leased` policies, lease tokens, and `attempts`);
- durability tiers (`fire_and_forget`, `tracked`, `durable`, `committed_at_least`);
- merge rules (`add_only`, `non_decreasing`, `override_merge`);
- JSON body patches (`set`, `remove`, `append` with `keep_last`, `replace`);
- sequenced append-only tables (`sequenced: true`) and table row TTLs (`expire_after_write`).
