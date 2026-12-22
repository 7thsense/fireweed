---
ddx:
  id: api-umf-actions-qualification
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
    - api-umf-space-documents
  status: accepted
---

# API-010: UMF transactional actions qualification (`umf.actions.*`)

**Type**: Executor qualification and projection boundary
**Version**: v2 (UMF 0.10.18 / ADR-028)
**Status**: accepted
**Related**: [ADR-027](../adr/ADR-027-data-plane-interface-is-the-implementation-boundary.md), [ADR-028](../adr/ADR-028-umf-native-actions-dsl.md), [API-008](API-008-data-plane-dsl.md), [API-009](API-009-umf-space-documents.md), UMF CONTRACT-911 (`umf.actions.tx/2`), CONTRACT-912 (`umf.actions.sets/1`), CONTRACT-913 (`umf.actions.emit/1`), CONTRACT-914 (`umf.actions.insert/1`), CONTRACT-915 (`umf.actions.read/1`), CONTRACT-916 (`umf.actions.patch/1`), CONTRACT-917 (`umf.actions.merge/1`)

Fireweed's executors (`fireweed-postgres` targeting PostgreSQL 18 and
`fireweed-turso`) qualify against all seven portable UMF transactional-action
profiles (`umf.actions.tx/2`, `umf.actions.sets/1`, `umf.actions.emit/1`,
`umf.actions.insert/1`, `umf.actions.read/1`, `umf.actions.patch/1`, and
`umf.actions.merge/1`) through `fireweed_umf::actions` (UMF `0.10.18`,
ADR-028).

## Typed IR hot path and host extension

Per [ADR-028](../adr/ADR-028-umf-native-actions-dsl.md), `fireweed_umf::actions`
deserializes UMF action, record, read, and invocation payloads directly into
the typed Rust IR exposed by `umf_codegen::actions::ir` (`ActionDoc`,
`ActionEffect`, `ActionPred`, `RecordDecl`, `ReadDecl`, `InvokeRequest`) before
lowering into API-008 `Schema` / `Program` values. There is zero UTF-16
`umf_core::Value` tree walking on the data-plane hot path; UMF document
validation runs at registration and deployment time with both
`fireweed.space` (`0.1.0`) and `fireweed.actions` (`0.1.0`) registered via
`fireweed_umf::resources()`.

## Executor capability profiles

Each backend declares its `umf_codegen::actions::tx_v2::ExecutorCapabilities`
with the space's configured `request_retention` and Fireweed's 5-minute
(`300_000` ms) future-skew bound:

| Capability | `fireweed-postgres` (`pg_capabilities`) | `fireweed-turso` (`turso_capabilities`) |
|------------|-----------------------------------------|-----------------------------------------|
| `isolation` | `ReadCommitted` | `Serializable` (single local writer per space) |
| `evaluation` | `InDatabase` | `InDatabase` |
| `predicate_protection` | `MatchedRows` | `Predicate` |
| `profiles` | `umf.actions.tx/2`, `umf.actions.sets/1`, `umf.actions.emit/1`, `umf.actions.insert/1`, `umf.actions.read/1`, `umf.actions.patch/1`, `umf.actions.merge/1` | `umf.actions.tx/2`, `umf.actions.sets/1`, `umf.actions.emit/1`, `umf.actions.insert/1`, `umf.actions.read/1`, `umf.actions.patch/1`, `umf.actions.merge/1` |
| `capabilities` | `transactional_emit`, `on_limit_step`, `merge_rules` | `transactional_emit`, `on_limit_step`, `merge_rules` |
| `future_skew_ms` | `300_000` (5 minutes) | `300_000` (5 minutes) |
| `supports_step` | `true` | `true` |

`fireweed_umf::actions::check_admission` delegates to
`umf_codegen::actions::tx_v2::check_executor_admission`. Actions requiring
`Serializable` isolation or `Predicate`-level phantom protection are admitted
on `TursoExecutor` and refused on `PgExecutor` with `TX2_ADMISSION_REFUSED`.
Actions requiring `ExternalSnapshot` evaluation are refused on both backends.
The third capability, `CAP_MERGE_RULES` (`"merge_rules"`,
`crates/fireweed-umf/src/actions.rs`), declares monotonic field merge-rule
support (`add_only`, `non_decreasing`) for `umf.actions.merge/1` and is
registered by both backends' capability profiles.

## Public lowering and schema compilation (`fireweed_umf::actions`)

`fireweed_umf::actions` provides the full production bridge from typed
`umf_codegen::actions::ir` documents (`RecordDecl`, `ReadDecl`, `ActionDoc`,
`ActionEffect`, `ActionPred`, `InvokeRequest`) to API-008 `Schema` and
`Program` values:

| Function | Does |
|----------|------|
| `schema_from_record_decls(records, reads, indexed_fields, retention_ms, include_outbox)` | Compiles typed `RecordDecl` (including `merge` rules and user `id` fields) and versioned `ReadDecl` declarations into an API-008 `Schema` with secondary indexes and, when `include_outbox` is set, the `outbox` table (`OUTBOX_TABLE`). `schema_from_records_with_reads` and `schema_from_records` (no reads) take the same declarations as JSON |
| `action_requirements(doc)` / `action_requirements_for_docs(profiles, required_capabilities, actions)` | Derives `umf.actions.tx/2` `ActionRequirements` from a JSON document holding `profiles`, optional `required_capabilities`, and `action`, `actions`, or `effects`, or from typed `ActionDoc`s |
| `check_admission(capabilities, requirements)` | Delegates to `umf_codegen::actions::tx_v2::check_executor_admission` |
| `lower_action_pred(pred, inputs, path)` / `lower_action_expect(expect)` | Translates typed `ActionPred` (including `exists` semi-join lookups and `contains`) and `ActionExpect` (`on_unmet: reject \| report`) to API-008 `Pred` / `Expect`; `lower_predicate(pred, inputs, path)` and `lower_expect(expect, path)` take the same as JSON |
| `lower_action_doc(schema, action, invoke)` | Validates `sets/1` / `emit/1` / `insert/1` / `read/1` / `patch/1` / `merge/1` rules and lowers a typed `ActionDoc` and `InvokeRequest` (including `cursor`) into an `ActionLowering` containing one API-008 `Program`. `lower_action(schema, action, invocation)` does the same for a JSON action and an `Invocation`, and refuses a `limit` that is not an integer from 0 to `u32::MAX` |
| `lower_fireweed_action(schema, program, invoke)` | Lowers a `FireweedActionProgram` (`id`, `profiles`, optional `Durability`, effects) that mixes the portable `umf.actions.*` effects (`FireweedEffect::Portable`) with Fireweed's queue effects (`claim`, `settle`, `renew`, `pause`, `resume`; `FireweedEffect`) into one `ActionLowering` / API-008 `Program` (`crates/fireweed-umf/src/actions.rs`) |
| `decode_action_response(lowering, response)` | Decodes the executor `Response` into `ActionOutcome` (committed/rejected, replay flag, per-effect `StepOutcome { matched, more, last }` from `last_key`, `met` reports, and returned `select`/`read` rows) |

## Mapping to API-008 programs

Each `umf.actions.*` invocation lowers via `lower_action` to one API-008
`Program` running in one database transaction (with no external cursor-translation
queries, no field renaming, and no UTF-16 `Value` traversal):

| Portable UMF profile & construct | API-008 `Program` / executor mechanism |
|----------------------------------|----------------------------------------|
| **Record with field `id`** | Keyed API-008 table declaring user field `id` (stored in `f_id`, shadowing internal row `id`) |
| **`tx/2`** (`CONTRACT-911`): `invoke.key` + `invoke.issued_at`, future-skew check, binding conflict, monotonic persisted horizon, rejection replay, `on_unmet: report` | `Program.request_id` + `Program.issued_at` (SHA-256 fingerprint), `Error::Invalid` (`> now + future_skew_ms`), `Error::RequestIdConflict` (`invocation_conflict`), `sweep`-advanced `horizon` + `Error::RequestExpired` (`receipt_expired`), recorded `Status::Rejected` replay, and `Expect.on_unmet: Report` |
| **`sets/1`** (`CONTRACT-912`): indexed `where`, `set` / `delete` with `limit` + `on_limit: reject \| step`, key-order `cursor` / `last` | `Statement::Update` / `Statement::Delete` with `step_by: key`, key-order predicate past `cursor`, `AffectedResult.last_key`, and `validate_sets_where` / `validate_sets_effect` paired with `indexed_fields_for_table` |
| **`emit/1`** (`CONTRACT-913`): transactional `emit` (`channel`, `payload`) | `Statement::Insert` into the `outbox` table (`OUTBOX_TABLE`) keyed by `derive_emit_message_id(caller_key, ordinal)` (`on_conflict: reject`), rolling back atomically with earlier writes on any later rejection |
| **`insert/1`** (`CONTRACT-914`): batch `insert` with `on_conflict: reject \| skip \| update \| merge` | `Statement::Insert` with matching `OnConflict` mode |
| **`read/1`** (`CONTRACT-915`): bounded `select`, named versioned `reads`, and indexed `exists` lookups | `Statement::Select`, schema-declared `Statement::Read`, and `Pred::Exists` |
| **`patch/1`** (`CONTRACT-916`): ordered JSON-pointer `patch` (`set`, `remove`, `append` with `keep_last`, `replace`) on declared `json` fields | `Statement::Update` with `Update.patches` targeting the declared `json` column |
| **`merge/1`** (`CONTRACT-917`): field `merge` rules (`add_only`, `non_decreasing`), `on_conflict: merge`, `override_merge`, `merge_violation` | Table field `MergeRule` (`AddOnly`, `NonDecreasing`), `OnConflict::Merge`, `Update.override_merge`, and `RejectionReason::MergeViolation` |

Where-addressed `sets/1` `set` / `delete` effects refuse a `limit` outside
`1..=1000` (`validate_sets_effect`, `crates/fireweed-umf/src/actions.rs`),
stricter than API-008's checker bound for direct statements (`MAX_UPDATE =
10_000` for `update` / `delete`, `MAX_CLAIM = 1_000` for `claim`,
`crates/fireweed-dsl/src/check.rs`). Lowered programs remain subject to those
API-008 bounds when the executor checks them.

## Conformance fixtures

The canonical UMF fixture set (`crates/fireweed-umf/tests/fixtures/actions-tx/`,
vendored from `DocumentDrivenDX/umf` `fixtures/actions-tx/`) declares its own
UMF `records` (and optional `reads`) schemas and is executed through
`fireweed_umf::actions` by `crates/fireweed-umf/tests/actions_tx.rs` across:

- `fireweed-turso` (local MVCC);
- `fireweed-turso` with log shipping (`DirLogStore`);
- `fireweed-postgres` (PostgreSQL 18, marked `#[ignore = "requires FIREWEED_PG_TEST_URL"]`, run with `FIREWEED_PG_TEST_URL=... cargo test -p fireweed-umf -- --ignored`).

All seven canonical fixtures are qualified on every backend:

| Fixture | Profiles verified |
|---------|-------------------|
| `submit-week.json` | `tx/2`, `emit/1` — effect-time visibility, rollback on `expect_unmet`, rejection replay after data changes, and single-publication `emit` commit/replay |
| `horizon-and-binding.json` | `tx/2` — future-skew rejection, binding conflicts on inputs and `issued_at`, receipt pruning advancing the monotonic horizon, and `receipt_expired` surviving clock rewind |
| `sets-index-and-limits.json` | `tx/2`, `sets/1` — bounded `where` selection with `on_limit: step` over out-of-order seeded keys, key-order `cursor`/`last` pagination, and step replay |
| `emit-rollback.json` | `tx/2`, `emit/1` — staging an `emit` before a failing `assert` rolls back both business writes and the staged outbox entry while recording the rejection receipt |
| `insert-and-merge.json` | `tx/2`, `insert/1`, `merge/1` — `insert` with `on_conflict: merge` on `add_only` and `non_decreasing` fields, out-of-order convergence, `merge_violation` rejection/replay on `set`, and `override_merge: true` |
| `read-and-exists.json` | `tx/2`, `sets/1`, `read/1` — cross-record `exists` semi-join guard (`not` + `is_null`), `expect.on_unmet: report`, bounded `select` observing prior writes, and named versioned `read` execution |
| `json-patch.json` | `tx/2`, `patch/1` — `patch` on a `json` field with `set` (overwrite and nested object creation), `remove`, `append` with `keep_last`, idempotent replay, and whole-document `replace` |

## Projection boundary

The seven portable profiles (`umf.actions.tx/2`, `sets/1`, `emit/1`, `insert/1`,
`read/1`, `patch/1`, `merge/1`) cover the shared transactional action core.
Fireweed-specific operational semantics stay outside UMF core in
`fireweed.space` (`0.1.0`) and the `fireweed.actions` (`0.1.0`) host extension
package (`crates/fireweed-umf/schemas/fireweed-actions-0.1.0.package.json`,
ADR-028):

- queue lifecycle and leasing (`claim`, `settle`, `renew`, `pause`, `resume`,
  `leased` policies, lease tokens, and `attempts`);
- engine durability tiers (`fire_and_forget`, `tracked`, `durable`, `committed_at_least`);
- sequenced append-only tables (`sequenced: true`), row-id stepping (`step_by: id`), and table row TTLs (`expire_after_write`);
- exact discrete `percentiles` aggregates on `select`, which stay an API-008 DSL feature rather than a declaration in either package.

The `queue_policy` constructs ADR-028 §3 declares in this package — leased-item
mutation policies (`leased: skip | preserve | break | any`) and `step_by: id | key`
stepping — are declared in `fireweed-actions-0.1.0.package.json` but are not yet
lowered by `FireweedEffect` / `lower_fireweed_action`; they remain expressible as
direct API-008 statements (`update` / `delete` `leased` and `step_by`). The
package declares no `select` or percentile schema: the `percentiles` aggregate
extension remains expressible only as a direct API-008 statement (`select`
aggregates with `{percentile: [field, p]}`).

`FireweedActionProgram::from_json`, `FireweedEffect::from_json` and
`lower_action` refuse a `queue_policy` with `QUEUE_POLICY_UNSUPPORTED`, whether
it is an effect `kind`, a `queue_policy` member or a `fireweed.actions`
extension payload on the action, program or effect.

The one accepted form is a `leased` policy on a portable `set` or `delete`
effect: `extensions."fireweed.actions" = {"kind": "queue_policy", "leased":
...}` on that effect. A policy attaches to one effect; there is no action-level
or program-level default and nothing is inherited. `set` accepts `skip`,
`preserve` and `break` (default `skip`); `delete` accepts `skip` and `any`
(default `any`). The policy applies to queues only. A portable `delete` that
targets a queue must state its policy, or it is refused with
`QUEUE_POLICY_REQUIRED`. A bare `leased` member, `extensions.queue_policy`, a
`fireweed.actions` payload without `kind: queue_policy`, an unknown member or
a value the effect kind does not accept is refused with
`QUEUE_POLICY_INVALID`. A policy with `step_by`, or with no `leased`, stays
`QUEUE_POLICY_UNSUPPORTED`. `lower_action_doc` takes a typed `ir::ActionDoc`
that carries no policy, so a delete on a queue through it is always refused
with `QUEUE_POLICY_REQUIRED`; use `lower_action` or
`lower_fireweed_action`.
