# Transactional action conformance fixtures

These scenarios are proposed adapter inputs for the UMF transactional action
profiles:

- `umf.actions.tx/2` (CONTRACT-911)
- `umf.actions.sets/1` (CONTRACT-912)
- `umf.actions.emit/1` (CONTRACT-913)
- `umf.actions.insert/1` (CONTRACT-914)
- `umf.actions.read/1` (CONTRACT-915)
- `umf.actions.patch/1` (CONTRACT-916)
- `umf.actions.merge/1` (CONTRACT-917)

Every fixture validates against
`spec/extensions/actions/fixture-tx-v2.schema.json`. Each executor adapter maps
the generic step, `records`, optional `reads`, and action notation to its
native declaration and invocation forms.

## Scenarios

| Fixture | What it checks |
| --- | --- |
| `submit-week.json` | Effect-time visibility, rollback on `expect_unmet`, rejection replay after data changes, and single-publication `emit` commit/replay. |
| `horizon-and-binding.json` | Future-skew rejection, binding conflicts on inputs and `issued_at`, receipt pruning advancing the monotonic horizon, and `receipt_expired` surviving clock rewind. |
| `sets-index-and-limits.json` | Bounded `where` selection with `on_limit: step` over out-of-order seeded keys (`e-3`, `e-1`, `e-2`), cursor continuation (`matched`, `more`, `last`) across fresh keys, and step replay. |
| `emit-rollback.json` | Staging an `emit` *before* a failing `assert` (`expect_unmet`) rolls back both business writes and the staged outbox entry while recording the rejection receipt. |
| `insert-and-merge.json` | `insert` with `on_conflict: merge` on `add_only` and `non_decreasing` fields, out-of-order convergence, `merge_violation` rejection and replay on `set`, and lowering with `override_merge: true`. |
| `read-and-exists.json` | Cross-record `exists` semi-join guard (with `not` and `is_null`), `expect.on_unmet: report`, bounded `select` observing prior writes, and named versioned `read` execution. |
| `json-patch.json` | `patch` on a `json` field with `set` (overwrite and nested object creation), `remove`, `append` with `keep_last`, idempotent replay, and whole-document `replace`. |

## Adapter rules

The adapter installs the declared `records`, optional `reads`, initial state,
and declared `action` (or named `actions`), performs each step in array order
(using `step.action` when a fixture defines multiple `actions`), and compares
the normalized outcome and state after that step. The harness controls the
clock (`set_now`) and pruning (`prune`). An administrative setup step
(`insert_entry` or `insert_row`) writes independently of the action under test.
A binding in `capture_message_id` records the first committed publication ID
for comparison with a later replay and with the actual staged outbox entry.
Native executor harnesses separately test concurrent phantoms, permission
revocation, and ambiguous commit.
