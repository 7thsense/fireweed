---
ddx:
  id: data-design
  type: design
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
  links:
    - kind: informed_by
      to: adr-data-plane-interface-implementation-boundary
    - kind: informed_by
      to: api-data-plane-dsl
  status: accepted
---

# Fireweed physical data design

Fireweed stores one independently addressed space per workflow or campaign.
The logical schema is declared through API-008 and is compiled into backend
tables and indexes. PostgreSQL is the shared-server executor; Turso stores one
database per space and can ship its write log and checkpoint images to S3.

## PostgreSQL 18: Layout A

The shared `fireweed.spaces` catalog maps `(tenant, space)` to an identity and
stores the schema document and monotonic request horizon. Each space gets its
own schema named `fws_<id>` (Layout A). The schema contains one `q_<name>` per
queue and `t_<name>` per table, plus `fw_requests`, `fw_queue_state`,
`fw_sequences`, and the `fw_versions` sequence. Queue and table fields become
`f_<name>` columns. PostgreSQL text uses `COLLATE "C"`; JSON uses `jsonb`,
sets use `text[]`, and queue pages use `fillfactor = 80`.

The generated index contracts are:

- Queues have a unique `key` index; a partial claim index on
  `(due_at, priority [DESC], id) WHERE state IN ('pending', 'leased')`; a
  partial `finished_at` retention index; and `(state, due_at, attempts)`.
- Declared scalar field indexes are `(f_<field>, id)` btrees. A declared
  `text_set` index is GIN.
- Tables have an `expires_at` partial index, a unique index for declared keys,
  and indexes for declared indexed fields. Sequenced tables use a row in
  `fw_sequences`.
- `fw_requests` is keyed by `request_id` and indexed by `issued_at`. Its
  fingerprint and response implement exact replay. `fireweed.spaces.horizon`
  advances monotonically to `now - request_retention`; requests older than the
  horizon are refused even after their receipt rows have been removed.

These shapes are emitted by
[`crates/fireweed-postgres/src/ddl.rs`](../../../crates/fireweed-postgres/src/ddl.rs)
and described in [the PostgreSQL executor design](postgres-executor.md).

## Turso MVCC: one database per space

Each space has its own database file and writer lane. Its local catalog holds
`fw_space`, `fw_requests`, `fw_queue_state`, `fw_sequences`, and `fw_counters`
(IDs and versions), alongside `q_<name>` and `t_<name>` objects. Timestamps
are integer microseconds since the epoch; integer-like fields are `INTEGER`,
floats are `REAL`, and JSON and text sets are stored as text. The schema is
compiled in [`crates/fireweed-turso/src/ddl.rs`](../../../crates/fireweed-turso/src/ddl.rs).

Turso implements the corresponding index contracts with its own names and
representations:

- A queue uses the partial `q_<name>_due` index on
  `(due_at, priority [DESC], id) WHERE state IN ('pending', 'leased')`, and
  `q_<name>_done` on non-null `finished_at`. There is no active `claim_at`
  column in the current layout; `layout_upgrade` installs the partial index.
- Scalar field indexes are `(f_<field>, id)` btrees. Indexed `text_set`
  values use `(value, id)` side tables instead of GIN, named
  `x_q_<name>_<field>` for queues and `x_t_<name>_<field>` for tables.
- Queue keys and table keys have unique indexes; queue state and table expiry
  have their supporting indexes. The Turso planner uses the partial index when
  the claim predicate matches it.

## Request identity, retention, and time

Programs with a `request_id` persist a fingerprint and response in
`fw_requests`. The request's `issued_at` must be no more than five minutes
ahead of the authoritative clock and must not be before the request horizon or
`now - request_retention`. Sweeps process bounded batches, persist effective
lease state, remove expired rows and old receipts, and advance the horizon
monotonically. Queue `retention` governs finished queue items; table
`expire_after_write` governs expiring table rows. Non-expiring per-run table
rows have no automatic run-level collection today; see open question Q42.

Time normally comes from PostgreSQL's transaction timestamp and Turso's
nondecreasing per-space clock floor. Hosts can provide `fireweed::Clock` to
`fireweed::open_with_clock`. PostgreSQL samples it once at the start of every
transaction attempt and applies the value with `SET LOCAL fireweed.now`, so a
retry gets a fresh sample and statements within an attempt agree. Turso samples
once per transaction. Program `issued_at` values should use that same clock.
See `crates/fireweed/src/lib.rs`, `crates/fireweed-postgres/src/lib.rs`,
`crates/fireweed-turso/src/lib.rs`, and ADR-027 §7.

## Turso log shipping and checkpoint images

For each space, object keys are rooted at
`<prefix>/<tenant hex>/<space hex>/`. Ordered log records are stored as
`log/<seq>` and written conditionally with `If-None-Match: *`. Records include
takeovers, contiguous log frames, and references to checkpoint images stored
under `img/`. Checkpoint images are page deltas until a full base is needed;
the log's `BaseRef` or `DeltaRef` makes the image part of the ordered history.
Epoch conflicts fence the old writer as `NotOwner`.

Automatic engine checkpoints are disabled so truncation cannot race shipping.
The shipped-generation threshold defaults to 16 MiB. Background passive
checkpoints run at 4 MiB; after the shipped checkpoint threshold, the shipper
captures required log bytes, runs a `TRUNCATE` checkpoint, uploads the image,
then publishes its reference. When unshipped bytes exceed the default 64 MiB
limit, new writes receive `RetryLater` backpressure until shipping catches up.
These defaults and sequencing are implemented in
[`crates/fireweed-turso/src/ship.rs`](../../../crates/fireweed-turso/src/ship.rs)
and exposed by [`crates/fireweed/src/lib.rs`](../../../crates/fireweed/src/lib.rs).

## Runtime telemetry and storage

When the executor's optional `telemetry` feature is enabled, successful sweeps
on both backends report the returned expired-lease and deleted counts, including
zero. Turso reports nonzero shipping backlog changes after releasing its lock;
samples can arrive out of order. Checkpoint events time the complete passive or
truncate sequence and report success or failure; shipped truncate includes
capture and image queueing, while upload continues asynchronously. A conflicting
upload emits one fencing event after the old writer is fenced and waiters are
notified. Open-time supersession and subsequent fenced calls do not emit another
fencing transition. See API-008 for the event fields and privacy contract.

## Open ADR-027 questions

The following are unresolved owner questions, not design decisions.

### Q31: PostgreSQL space layout

Layout A is implemented: one `fws_<id>` schema per space. SPIKE-002 measured
PostgreSQL 18.7 at 1,024 and 4,096 spaces. At 1,024, Layout A reached 44,453
`pg_class` rows (207 MiB catalog), generated 13,437 autovacuum and 24,113
autoanalyze jobs, and had 26 ten-second windows with commit latency above five
seconds. At 4,096 spaces, the catalog reached 176,549 relations (757 MiB),
and a connection touching all spaces used 686 MiB without a statement cache or
1,721 MiB with one. The spike cautions that counts below 1,024 were not
measured; its few-hundred-space operating range is an extrapolation. Layout B
shares tables with `space_id` leading keys and indexes and measured better on
the high-space-count steady-state measures.

SPIKE-002 ties the measured layout choice to spaces per database: at roughly
1,024 spaces and above, Layout B did better on every steady-state measure;
at a few hundred spaces or fewer, Layout A is reasonable with connections
given space affinity and autovacuum/analyze thresholds raised for small
tables; counts below 1,024 were not measured. These are the spike's measured
choices recorded as evidence, not adopted decisions, and ADR-027 question 31
remains open. See
[`spikes/SPIKE-002-postgres-space-layout.md`](spikes/SPIKE-002-postgres-space-layout.md)
and ADR-027 question 31.

### Q42: long-lived run garbage collection

Queue retention removes finished items and table `expire_after_write` removes
expiring rows. Non-expiring rows keyed by a run, including admission chunks or
per-run re-entry state, remain until a caller deletes them. Today's cleanup runs inside `sweep` and
deletes only by those two bounds: finished queue items once past their queue's
`retention`, and table rows once past their `expire_after_write` expiry; no
code path deletes rows keyed by `run`. ADR-027 question 42 keeps one unadopted
draft — declare a run key, add a single `retire(tenant, space, run, batch)`
operation beside `sweep`, and let the embedder call it when a run closes — and
question 42 remains open. Evidence:
`crates/fireweed-postgres/src/run.rs`, `crates/fireweed-turso/src/run.rs`,
and ADR-027 question 42.
