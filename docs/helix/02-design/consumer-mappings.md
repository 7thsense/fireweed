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
| 6 | External events, 31-day dedupe | Items keyed by provider event id in a queue with `retention: 31d`; `insert` with `on_conflict: skip` (may omit `request_id` when duplicate-skip semantics suffice without result replay). |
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

1. **Claim at NVMe speed:** Snorri claims batches of effects with
   `durability: tracked`, omitting `request_id` (lease expiry recovers a
   lost claim response) and optionally passing `fields` to skip large
   payloads while still receiving `id`, `token` and `version`. Results are
   decoded with `Response::statement_result`.
2. **Record dispatch intent at `durability: durable` with `request_id` +
   `issued_at`:**
   - When claimed effects share a mutation with no per-effect guards,
     Snorri batches them into one `renew` statement
     (`items: [{id, token, version}, …]`, `set`/`body`, optional `lease`).
     Because `require_all` defaults to `false`, the batch can commit
     durably while reporting `Stale` for individual items.
   - When effects need distinct per-item intent payloads or per-effect
     dispatch guards, Snorri submits one intent program per effect through
     `execute_batch`, amortizing one commit, one fsync and one S3 log frame
     across the batch. Each program runs `renew` with
     `items: [{id, token, version}]`, `set`/`body`, `lease` and
     `require_all: true`, followed by its dispatch guards so a rejected
     guard rolls back the intent.
3. **Gate external handler invocation on all three checks:** Commit
   durability is separate from per-item success. For each item, Snorri
   invokes the external handler **only** when:
   - the item's `LeaseItemResult` is `Applied` (never `Stale`),
   - `response.committed_at_least(Durability::Durable)` is `true`, and
   - Snorri still holds the active lease.
4. **Recover from `tracked` commits or lost responses:** If an intent
   committed below `durable` (e.g., `tracked` during a slow S3 PUT), or
   the response was lost after commit (an ambiguous outcome), the live
   attempt resends the identical program with the same `request_id` and
   `issued_at`. Replay waits only on that original commit's log sequence
   without reapplying writes (preventing duplicate `body` appends or
   double side effects), then rechecks all three conditions before
   dispatch.
5. **Heartbeats and settlement:** Pure deadline-extending heartbeats
   (`renew` with `lease` only, no non-idempotent patches) run at
   `durability: tracked` without `request_id`. Any `renew` carrying a
   non-idempotent patch (such as `body` `append`) without a `version`
   guard must include `request_id` + `issued_at`. After a restart, an
   existing unsent or unconfirmed intent follows Snorri's at-most-once
   recovery path. On a handler answer, Snorri settles the effect under its
   lease token (carrying `request_id` + `issued_at` whenever the settle is
   combined with cross-object workflow writes) and joins the result to its
   owner when the owner awaits it.

## Cayce (draft)

| State | In the DSL |
|-------|-----------|
| Per-recipient lifecycle | Queue items with indexed fields (`campaign`, `step`, `domain`, `status`). |
| Suppression | A copy in each workflow space (ADR-027 D54): a `suppression` table (`reasons` `add_only`, `lifted_at`, `seq` `non_decreasing`) and a `host_cursors` table, kept current by Cayce's background propagation (ADR-027 §14). A send's claim excludes suppressed contacts with `not exists`, or a send's program runs `assert` on the address with `expect: {max: 0}`. |
| Dedupe by resolved entity | Cayce stamps an indexed `entity` field at admission. Guard: `not exists` an item with the same entity in a done state (ADR-027 §14). |
| Caps and rate windows | Not Fireweed's (ADR-027 D49). |
| Delivery and engagement events | Queue items keyed by provider id (`on_conflict: skip`); a sequenced table for timelines. |
| UI counts and lists | Declared reads. |
