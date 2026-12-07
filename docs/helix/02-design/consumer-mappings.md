---
ddx:
  id: design-consumer-mappings
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
  status: accepted
---

# Consumer mappings: Snorri and Cayce on Fireweed

This document records how Fireweed's two primary consumers — Snorri and
Cayce — map their durable workflow and campaign state onto the
[API-008](contracts/API-008-data-plane-dsl.md) data-plane DSL. It is
informative for consumers and kept separate from API-008's normative
contract.

## Snorri (TD-012 revision 6 §3.7)

| # | State | In the DSL |
|---|-------|-----------|
| 1 | Instance body | Item in an `instances` queue with a `json` body. A transition is one program: a `settle` of the head item with `body` patches and `set`. |
| 2 | Consumed inputs | Items in an `inputs` queue, settled `complete` in the transition's program. |
| 3 | Waits and routing | `awaits: text_set, index: true`; changed with `set_add` and `set_remove`; routed by a declared read with `contains`. |
| 4 | Effects | Items in an `effects` queue, inserted in the transition's program, which uses `durability: durable`. |
| 5 | Handler idempotency | Table keyed by idempotency key, with `expire_after_write`. |
| 6 | External events, 31-day dedupe | Items keyed by provider event id in a queue with `retention: 31d`; `insert` with `on_conflict: skip`. |
| 7 | Timeline | A sequenced table, inserted last in each transition's program. Full history goes to Niflheim. |
| 8 | Definitions (up to 256 KiB, ADR-027 D31) | Table row keyed by digest, with a `text` field. |
| 9 | Admission chunk | Table row keyed by run and chunk: `insert` with `on_conflict: reject`, then `update` by keys with `where: {eq: [version, v]}` and `expect: {min: 1, max: 1}`. |
| 10 | Send-rate counters | Not Fireweed's (ADR-027 D49). |
| 11 | Re-entry across runs (ADR-027 D29) | Table in the workflow's space, keyed by subject, with `non_decreasing` timestamps, updated with `expect`. Admission and the re-entry check share one program, so one transaction (ADR-027 D51). |

Snorri's queues declare `max_attempts: unlimited` (ADR-027 D30). A Snorri
space is one workflow with all its runs (ADR-027 D50). Its queues and
tables carry an indexed `run` field, so run-scoped selects, cancels and
stepped retirement meet the index rule and step through `(run, id)`.

### At-most-once effect dispatch

This flow follows the general consumer rules in
[API-008 §Worked example: at-most-once dispatch](contracts/API-008-data-plane-dsl.md#worked-example-at-most-once-dispatch-snorri):

1. **Claim** a batch of effects at `tracked`, without a `request_id`.
2. **Record the intents** at `durable`, with a `request_id` and `issued_at`.
   Effects without dispatch guards share one `renew`, with per-item `params`
   for values that differ. An effect with guards gets its own program in an
   `execute_batch`: a `renew` with `require_all: true`, then the guards, so a
   failed guard rolls back the intent.
3. **Call the handler** for an effect only when its item is `Applied`,
   `committed_at_least(Durability::Durable)` is `true` and Snorri still holds
   the lease.
4. **Recover** an intent that returned `tracked`, or whose response was lost,
   by resending the identical program, then make the same three checks. After
   a restart, an unsent or unconfirmed intent follows Snorri's at-most-once
   recovery path.
5. **Heartbeat** with a `renew` that only extends the lease, at `tracked` and
   without a `request_id`.
6. **Settle** the effect under its lease token when the handler answers, and
   join the result to its owner when the owner awaits it. A settle that shares
   a program with workflow writes carries a `request_id`.

## Cayce (draft)

| State | In the DSL |
|-------|-----------|
| Per-recipient lifecycle | Queue items with indexed fields (`campaign`, `step`, `domain`, `status`). |
| Suppression | A copy in each workflow space (ADR-027 D54): a `suppression` table (`reasons` `add_only`, `lifted_at`, `seq` `non_decreasing`) and a `host_cursors` table, kept current by Cayce's background propagation (ADR-027 §14). A send's claim excludes suppressed contacts with `not exists`, or a send's program runs `assert` on the address with `expect: {max: 0}`. |
| Dedupe by resolved entity | Cayce stamps an indexed `entity` field at admission. Guard: `not exists` an item with the same entity in a done state (ADR-027 §14). |
| Caps and rate windows | Not Fireweed's (ADR-027 D49). |
| Delivery and engagement events | Queue items keyed by provider id (`on_conflict: skip`); a sequenced table for timelines. |
| UI counts and lists | Declared reads. |
