# Transactional action conformance fixtures

These scenarios are proposed adapter inputs for `umf.actions.tx/2`
(CONTRACT-911), `umf.actions.sets/1` (CONTRACT-912), and `umf.actions.emit/1`
(CONTRACT-913). Every fixture validates against
`spec/extensions/actions/fixture-tx-v2.schema.json`. Each executor adapter maps
the generic step and action notation to its native declaration and invocation
forms.

## Scenarios

| Fixture | What it checks |
| --- | --- |
| `submit-week.json` | Effect-time visibility, rollback on `expect_unmet`, rejection replay after data changes, and single-publication `emit` commit/replay. |
| `horizon-and-binding.json` | Future-skew rejection, binding conflicts on inputs and `issued_at`, receipt pruning advancing the monotonic horizon, and `receipt_expired` surviving clock rewind. |
| `sets-index-and-limits.json` | Bounded `where` selection with `on_limit: step`, cursor continuation (`matched`, `more`, `last`) across fresh keys, and step replay. |
| `emit-rollback.json` | Staging an `emit` *before* a failing `assert` (`expect_unmet`) rolls back both business writes and the staged outbox entry while recording the rejection receipt. |

## Adapter rules

The adapter installs the initial state and declared action, performs each step
in array order, and compares the normalized outcome and state after that step.
The harness controls the clock (`set_now`) and pruning (`prune`). An
administrative setup step (`insert_entry` or `insert_row`) writes independently
of the action under test. A binding in `capture_message_id` records the first
committed publication ID for comparison with a later replay and with the actual
staged outbox entry. Native executor harnesses separately test concurrent
phantoms, permission revocation, and ambiguous commit.
