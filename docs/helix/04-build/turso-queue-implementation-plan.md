---
ddx:
  id: build-turso-queue-implementation-plan
  depends_on:
    - api-native-client-interface
    - adr-turso-derived-projection
    - adr-log-single-source-of-truth
    - tp-fireweed-facade-and-snorri-acceptance
  links:
    - {kind: informed_by, to: api-native-client-interface}
    - {kind: informed_by, to: adr-turso-derived-projection}
    - {kind: informed_by, to: adr-log-single-source-of-truth}
    - {kind: informed_by, to: tp-fireweed-facade-and-snorri-acceptance}
  status: draft
---

# Build Plan: A Turso Queue Implementation, and Snorri on Turso Directly

## Scope

Fireweed's surface is becoming a support library for queue semantics. Its boundary is the queue
operation model, defined by the proposed ADR-025 ("the queue interface is the implementation
boundary") and the draft API-006 ("queue implementation interface"). Both live on branch
`claude/fireweed-interface-definition-0a54e5`. When that branch merges, this plan adds them to
`depends_on`.

This plan does not redefine that interface. It covers four things:

1. **A Turso queue implementation of API-006.** Queue state lives in tables in a Turso database,
   which is the system of record. There is no command log.
2. **An in-transaction extension on that implementation's concrete type.** An embedder that owns the
   same Turso database can run queue operations inside its own transaction.
3. **What Snorri moves to Turso directly.** Snorri's instance state, audit, outbox, awaits, and input
   acknowledgements are not queue semantics. Snorri keeps them in its own Turso tables, in the same
   database and transaction as its queue operations.
4. **The Turso dependency.** Fireweed moves to the latest Turso release, and vendors only if it
   still has to.

Durability to S3 for a Turso database is Cayce's hosting concern, not part of Fireweed's queue
surface (Part 5).

## Stack context

The owner's stack architecture, as relayed by the Cayce orchestrator on 2026-11-13:

| Component | Role |
|---|---|
| Cayce | Customer-facing endpoint. Owns mail and event connectors and the UI. Opens and hosts the tenant's Turso databases and provides work directories. |
| Snorri | Workflow engine. Owns action execution and handling, and the queue metadata shapes. |
| Fireweed | The priority queue on Turso: an optimized interface that treats a set of tables as a priority queue. |
| Turso | The tenant's queue data plane: local NVMe for speed, S3 for durability. Fireweed and Snorri layer queue and workflow semantics on it. Other tables live alongside. Cayce may read the queue tables directly for the UI. |
| Niflheim | The tenant's analytic data plane (exhaust, logs, enrichment, entity resolution): local NVMe plus S3. |
| Postgres | Control plane and orchestration for Cayce and Niflheim. |

The sharding unit is the machine. One machine hosts several tenant databases, and one large tenant's
queues may span machines.

## Principle

> Anything that does not need or benefit from the queue interface uses Turso directly.

Applied to Snorri, "the queue interface" means: priority and FIFO selection, leases, attempts,
retry and backoff, delayed eligibility, gates, and request-id idempotency for queue mutations.
Everything else Snorri persists is ordinary relational data. Today that data is forced through
Fireweed side records and instance fences (API-006's `ClaimedWorkCommit` family). Under this plan it
goes into Snorri-owned tables.

The principle applies to Fireweed's own backlog too. API-006 extension families that exist only
because Snorri had no database (§6.1) should not be built for Snorri.

## Why

Snorri's Fireweed adapter (`snorri/crates/snorri-fireweed/src/lib.rs`, about 18,000 non-test lines)
emulates a database on top of queue commands:

- Instance state is a whole-object side-record blob, rewritten on every commit and fenced with an
  opaque `InstanceFence`. Snorri's TD-009 measured these checkpoints at 63% of durable volume.
- Effects, awaits, timers, and input acks have no queryable home. The adapter keeps an in-process
  inventory with a cold-open census and a 25,000-instance cache cap. Unbounded residency measured
  16.1 GB RSS at 100k members.
- Timers do not use Fireweed scheduling. Due timers are found by scanning memory.
- Consuming an await or effect means claiming a lifecycle item and using its lease as a lock. This
  often over-claims a key range of up to 10,000 items and releases the rest.
- Per-transition and per-batch idempotency lives in process memory.
- Sharding inside one store made throughput worse (6,344 claim tps at one queue, 2,519 at eight with
  eight workers), because every queue funnels into one durable writer.

Each item is a database feature that Snorri gets by using Turso directly.

---

## Part 1 — The interface Snorri sees

Snorri sees two surfaces:

- **Turso** (`turso::Database`, `Connection`, `Transaction`, SQL, `SAVEPOINT`) for its own state.
- **The Fireweed queue interface**, reached through the Turso implementation's concrete type, so that
  queue operations join Snorri's transaction.

### 1.1 Who opens the database

Cayce hosts the tenant's Turso data plane. It opens each database, places it on local NVMe, keeps it
durable in S3, and passes the handle down. This follows Snorri's TD-012 (from the Snorri
API-encapsulation session), in which Cayce opens the Turso handle and passes it in. The exact handle
type is not yet confirmed against TD-012 (§8, open question 4).

```rust
// Cayce
let db: turso::Database = host.open_tenant_database(tenant, shard).await?;

// Snorri, given `db` by Cayce
snorri_schema::migrate(&db).await?;                     // plain Turso SQL
let queues = fireweed_turso_queue::TursoQueues::open(
    db.clone(),
    clock,                                              // Arc<dyn fireweed_interface::Clock>
    TursoQueueOptions { durability: Durability::Durable, ..Default::default() },
).await?;                                               // creates or migrates only fw_ tables and views
```

Rules:

- **Fireweed does no hosting.** Fireweed never opens a file, takes a lock, or configures
  replication. At `open` it reads back `journal_mode` and `synchronous`, and fails if they contradict
  the durability the host declared.
- **Table ownership.** Fireweed owns every table, index, and view whose name starts with `fw_`.
  Snorri and Cayce read queue state only through the versioned read schema (§3.4a), and must not
  write any `fw_` table. The Phase 1 conformance suite checks this in test builds (§3.7).
- **Migrations.** Fireweed migrates only its own tables and views, at `open`. Snorri migrates its own
  tables. Neither migrates the other's. If TD-012 gives Cayce control of migration ordering, Fireweed
  still exposes only `open`.
- **One writer.** Turso allows one write transaction at a time per database. Snorri's transactions
  and the provider's own calls serialize on that one writer.
- **One process.** Cayce opens each database for writing in exactly one process. The implementation
  declares `Sharing::SingleProcess` and relies on the host for it.
- **One database at a time.** The machine is the sharding unit, and a machine hosts several
  databases. A `TursoQueues` serves one database and has no operations that span databases.

### 1.2 The provider

`TursoQueues` implements `fireweed_interface::QueueProvider` (API-006). Each provider call runs in
its own `BEGIN IMMEDIATE` transaction on a connection the provider owns. Snorri can therefore pass
the provider to anything written against the interface, such as the facade, RESP, or conformance.

Declared guarantees:

| Guarantee | Value | Reason |
|---|---|---|
| Durability | Declared by the host in `TursoQueueOptions` | Checked against the pragmas at `open`. In production the host is Cayce: NVMe plus its S3 replication (Part 5). |
| New-work visibility | `Immediate` | The next transaction reads committed rows; there is no apply stage |
| Sharing | `SingleProcess` | Cayce opens each database for writing in one process |

Phase 1 capabilities:

| Category | Supported in Phase 1 | Rejected by `create_queue` with `FeatureUnsupported` until Phase 4 |
|---|---|---|
| Priority kinds | `Timestamp`, `Int64` | — |
| Ordering modes | `Strict` | — |
| Queue features | `DynamicGates` | `Cohorts`, `GroupBatching`, `Recurrence`, `MetadataBlockers`, `TypedPayloadSchema`, `SecondaryIndexes` |
| Extension families | `Upsert` | Others (§6.1) |

### 1.3 The in-transaction extension

This is the part API-006 deliberately leaves to implementations. ADR-025 §9 keeps
implementation-specific methods on the concrete type, and this extension follows that rule. It is
not part of `QueueProvider`.

```rust
impl TursoQueues {
    /// Queue operations bound to a transaction the caller opened on the same
    /// database. Effects commit or roll back with the caller's transaction.
    pub fn in_tx<'t>(&'t self, conn: &'t turso::Connection) -> Result<TxQueues<'t>, TxBindError>;
}

pub enum TxBindError {
    NotInTransaction,   // conn.is_autocommit() is true
    ForeignDatabase,    // conn was not opened from this provider's Database
}

/// The same request and response types as QueueProvider's core methods.
impl TxQueues<'_> {
    pub async fn push(&self, r: PushRequest) -> QueueResult<PushResponse>;
    pub async fn update(&self, r: UpdateRequest) -> QueueResult<UpdateResponse>;
    pub async fn set_gates(&self, r: SetGatesRequest) -> QueueResult<SetGatesResponse>;
    pub async fn purge(&self, r: PurgeRequest) -> QueueResult<PurgeResponse>;
    pub async fn claim(&self, r: ClaimRequest) -> QueueResult<ClaimResponse>;
    pub async fn claim_by_item_ids(&self, r: ClaimByItemIdsRequest) -> QueueResult<ClaimByItemIdsResponse>;
    pub async fn renew(&self, r: RenewRequest) -> QueueResult<RenewResponse>;
    pub async fn reassign(&self, r: ReassignRequest) -> QueueResult<ReassignResponse>;
    pub async fn finalize(&self, r: FinalizeRequest) -> QueueResult<FinalizeResponse>;
    pub async fn get_live_items(&self, r: GetLiveItemsRequest) -> QueueResult<GetLiveItemsResponse>;
    pub async fn metrics(&self, queue: QueueKey) -> QueueResult<QueueMetrics>;
    pub async fn upsert(&self, r: UpsertRequest) -> QueueResult<UpsertResponse>;
}
```

`turso::Transaction` dereferences to `turso::Connection`, so Snorri writes
`queues.in_tx(&tx)?.claim(…)` inside its own `let tx = conn.transaction().await?`.

Semantics inside a transaction:

- **Same results.** Every operation returns the same result it would return as a provider call
  executed at the same point in the database's serial order. The conformance suite runs every core
  scenario both ways.
- **Request-id idempotency.** It is recorded in the caller's transaction. A rolled-back transaction
  leaves no request record, so a retry runs fresh. A committed one replays as API-001 specifies.
- **Visibility.** Effects are visible to later statements in the same transaction, and to other
  transactions only after commit.
- **Errors.** An error leaves the transaction open and the database unchanged by that operation. The
  implementation wraps each operation in its own savepoint. The caller decides whether to roll back.
- **Durability.** Durability is the caller's commit. The queue result is not durable until Snorri's
  `tx.commit()` returns.
- **Write budget.** The caller holds the writer. Fireweed cannot bound how long Snorri's own SQL
  takes. Snorri must keep its statements index-backed.

### 1.4 Time

API-006 says every implementation takes an `Arc<dyn Clock>` and uses it for every time-dependent
decision, with no per-call overrides. Snorri's CONTRACT-005 needs two separate times per claim:
`execution_time` for eligibility and `lease_time` for lease expiry. It also forbids implementing
that split by mutating a shared clock.

That conflict has to be settled before Phase 2. Two options:

| Option | Change | Cost |
|---|---|---|
| A. API-006 keeps optional `eligibility_time` and `lease_time` on `ClaimRequest` | ADR-025 §4 allows explicit claim times beside the clock, as API-001 already does for `MutateItems.evaluated_at` | The interface carries two time sources |
| B. Snorri changes CONTRACT-005 | Snorri lets eligibility and lease time come from one clock reading per claim | Snorri gives up replaying a claim at a past execution time with a current lease time |

This plan recommends **A**, scoped to `claim` and `claim_by_item_ids`. It is an owner decision for
ADR-025.

---

## Part 2 — Snorri on Turso

This part is guidance for Snorri's new adapter. Snorri owns the final design.

### 2.1 Layout per shard database

- **Shards.** Snorri shard *k* (`SHA-256(instance_id)` modulo N, as today) is one Turso database file.
  Each shard has its own writer, which removes the single-writer funnel behind the shard-sweep
  regression.
- **Queues**, created with `create_queue` at startup:
  - `work`: continuations. `Timestamp` priority set to `available_at`, with `not_before` set to the
    same value.
  - `effects`: dispatchable effects. `not_before = next_attempt_at`.
  - `timers`: timer awaits. `not_before = deadline`; `client_item_key` is the await key.
- **Snorri tables** (sketch):

```sql
CREATE TABLE snorri_instances (
  instance_id TEXT PRIMARY KEY, artifact_digest TEXT NOT NULL, identity TEXT NOT NULL,
  current_state_id TEXT NOT NULL, state TEXT NOT NULL,          -- mutable head only
  state_version INTEGER NOT NULL, revision INTEGER NOT NULL, updated_at INTEGER NOT NULL);
CREATE TABLE snorri_audit (
  instance_id TEXT NOT NULL, seq INTEGER NOT NULL, transition_request_id TEXT NOT NULL,
  facts TEXT NOT NULL, digest BLOB NOT NULL, PRIMARY KEY (instance_id, seq));
CREATE TABLE snorri_inputs (event_id TEXT PRIMARY KEY, transition_request_id TEXT NOT NULL);
CREATE TABLE snorri_requests (                                   -- batch and transition replay
  scope TEXT NOT NULL, request_id TEXT NOT NULL, fingerprint BLOB NOT NULL, outcome BLOB NOT NULL,
  expires_at INTEGER NOT NULL, PRIMARY KEY (scope, request_id));
CREATE TABLE snorri_effects (
  idempotency_key TEXT PRIMARY KEY, instance_id TEXT NOT NULL, handler_id TEXT NOT NULL,
  effect_type TEXT NOT NULL, payload_digest BLOB NOT NULL, payload TEXT,
  status TEXT NOT NULL, attempts INTEGER NOT NULL, next_attempt_at INTEGER, fw_item_id TEXT);
CREATE INDEX snorri_effects_instance ON snorri_effects (instance_id, status);
CREATE TABLE snorri_awaits (
  await_key TEXT PRIMARY KEY, instance_id TEXT NOT NULL, await_type TEXT NOT NULL,
  status TEXT NOT NULL, deadline INTEGER, continuation TEXT, fw_item_id TEXT);
CREATE INDEX snorri_awaits_instance ON snorri_awaits (instance_id, status);
CREATE TABLE snorri_scheduled_actions ( /* visibility rows; today's 15 typed indexes become SQL indexes */ );
```

### 2.2 The transition commit

```text
tx = conn.transaction()                                   -- BEGIN IMMEDIATE
if snorri_requests has ("batch", batch_request_id):
    same fingerprint → return the stored outcomes; else → RequestIdConflict
for each entry:
    SAVEPOINT e
    if snorri_requests has ("transition", transition_request_id) → stored outcome; RELEASE e; continue
    UPDATE snorri_instances SET … , state_version = state_version + 1
     WHERE instance_id = ? AND state_version = ?          0 rows → ROLLBACK TO e: StateFenceConflict
    INSERT snorri_inputs                                  conflict → ROLLBACK TO e: DuplicateInput
    INSERT snorri_audit
    INSERT snorri_effects; in_tx.push(effects, not_before = now)
    INSERT snorri_awaits;  in_tx.push(timers, key = await_key, not_before = deadline)   -- timer awaits
    in_tx.push(work, continuation)                        -- when there is no await
    in_tx.finalize(work, Complete, [claim item_id + lease_token])
                                                          StaleLease → ROLLBACK TO e: ClaimRejected
    INSERT snorri_requests ("transition", …, Committed)
    RELEASE e
INSERT snorri_requests ("batch", …, positional outcomes)
tx.commit()
```

All of this is one Turso transaction and one fsync. Graph-edge validation stays in Snorri code,
before any SQL runs.

### 2.3 Port mapping

| Snorri port method | Implementation |
|---|---|
| `read_instance_states_for_queue_batch` | `SELECT … FROM snorri_instances WHERE instance_id IN (…)`, then reorder to match input positions |
| `is_input_consumed`, `state_version`, `pending_effects`, `unresolved_effects`, `preview_external_event` | Plain `SELECT`s |
| `dispatch_ready_effects(max, t)` | Transaction: `in_tx.claim(effects)`; join `snorri_effects`; mark dispatched |
| `apply_effect_result[_batch]` | Transaction with one savepoint per result: `in_tx.finalize` the effect lease; update the effect row; consume the await; bump `state_version`; push the continuation |
| `apply_external_event[_batch]` | Transaction: `UPDATE snorri_awaits … WHERE await_key = ? AND status = 'Pending'`; push the continuation. No lease is used as a lock. |
| `fire_due_timers(t)` | Transaction: `in_tx.claim(timers)`; consume the awaits; push continuations; complete the timer leases |
| `record_handler_timeout`, `record_dispatch_outcome` | Transaction: update `snorri_effects`; `finalize` with Retry (with backoff) or Fail |
| `claim_work` | Per shard: `claim(work)`; fan out and merge as today |
| `mutate_live` (pause, suppress, cancel, reschedule) | Select ids with SQL over `snorri_scheduled_actions`, then `set_gates`, `update`, and `purge` in the same transaction |
| Migration and identity recovery | Ordinary transactions with savepoints |
| `ProjectionLifecycle` | Removed. There is no projection. |
| `EnrollmentStore` | A `snorri_enrollments` table |

### 2.4 How each gap is resolved

| Gap in the Snorri report | Resolution |
|---|---|
| 1. Instance blob rewritten per commit | Row update of the mutable head; audit is append-only rows |
| 2. No queries over non-claimable records | Snorri tables and indexes |
| 3. Timers do not use scheduling | `timers` queue with `not_before` |
| 4. Mutable shared clock | §1.4, option A |
| 5. No atomicity across queues | Queues in one database share Snorri's transaction. Across shards there is still no atomicity, as today. |
| 6. One fence revision per instance per commit | `state_version` CAS is plain SQL, any number per transaction |
| 7. Lease used as a lock; over-claim | Await and effect consumption is a conditional `UPDATE`; `claim_by_item_ids` for exact selection |
| 8. Claim fallback over-claims | No fallback path exists |
| 9. No insert-if-absent | `Upsert` family, or `INSERT … ON CONFLICT` on Snorri's own tables |
| 10. ack/nack without a token; non-atomic `claimed()` | API-006 finalize is token-addressed and per-item (ADR-025 §7) |
| 11. Idempotency in process memory | `snorri_requests`, plus API-001 request ids on queue operations |
| 12. Opaque byte keys and hand-built prefixes | Typed SQL columns and primary keys |
| 13. Index cost and rigidity | Native SQL indexes that Snorri adds through its own migrations |
| 14. Three representations per item | One payload, plus Snorri rows keyed by item id |
| 15. Throughput ceilings in Fireweed | No command log, no apply stage, no gate held across two stores |
| 16. Sharding regressed | One writer per shard database; Phase 1 measures scaling directly |
| 17. Snorri-domain coupling in the adapter | Domain concepts move into Snorri tables |

---

## Part 3 — Simplest implementation (the Phase 1 handoff)

### 3.1 Scope

**In scope**
- New crate `fireweed-turso-queue` (working name). It depends on `fireweed-interface` and `turso`
  only. It does not depend on `fireweed-engine`, `fireweed-objectlog`, `fireweed-projection`,
  `fireweed-relational`, or the existing `fireweed-turso` projection crate. SQL is ported from them,
  not linked.
- `QueueProvider` core plus the `Upsert` family.
- The `DynamicGates` feature, `Timestamp` and `Int64` priority kinds, and `Strict` ordering.
- The in-transaction extension (§1.3).
- A `turso::Database` opened by the caller. The test harness opens local files with `journal_mode=WAL`
  and `synchronous=FULL`, and Turso `:memory:` (declaring `Durability::Process`).
- The versioned read schema (§3.4a).
- The time rule of ADR-025 §4. Expiry is evaluated lazily at claim and read time against the clock.
  There is no sweeper task and no tick.

**Out of scope** (Phase 4 or later): cohorts, group batching, recurrence, metadata blockers, entity
schemas, secondary and typed indexes, the `ItemMutation`, `ClaimedWorkCommit`, `IndexQuery`,
`ProjectionQuery`, `MultiQueueClaim` and `OperatorRepair` families, and RESP composition. S3
durability is Cayce's (Part 5).

### 3.2 Crate layout

```text
crates/fireweed-turso-queue/
  src/lib.rs          TursoQueues, TursoQueueOptions, QueueProvider impl
  src/open.rs         pragma readback checks, fw_ schema migration
  src/read_schema.rs  fw_read_v1 views, fw_read_schema version table
  src/tx.rs           TxQueues, savepoint per operation, autocommit and foreign-database checks
  src/ops/queue.rs    create_queue, get_queue (exact-ensure semantics from ADR-018)
  src/ops/push.rs     push, upsert
  src/ops/claim.rs    claim, claim_by_item_ids
  src/ops/lease.rs    renew, reassign, finalize
  src/ops/update.rs   update, set_gates, purge
  src/ops/read.rs     get_live_items, metrics, discover_active_scopes
  src/time.rs         lazy expiry predicates shared by claim and read
  src/request.rs      request-id records, replay, expiry
  src/sql.rs          statements
```

Expected size is 3,000–4,000 lines, plus tests.

### 3.3 Hosting

- **Pragmas.** The host sets them. Fireweed reads back `journal_mode` (must be `wal`) and
  `synchronous` (must be `FULL` when the declared durability is `Durable`), one pragma at a time, as
  ADR-016 requires for Turso.
- **Connections.** One writer connection from the host's `Database` for provider calls, and a small
  reader pool for `get_live_items`, `metrics`, and `discover_active_scopes`.
- **Locking and placement.** None in Fireweed. They are the host's.
- **Group commit.** Not needed. Snorri batches 512 transitions per transaction.

### 3.4 Schema

```sql
CREATE TABLE fw_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);        -- schema_version, next_item_id
CREATE TABLE fw_queues (
  tenant_id TEXT NOT NULL, queue_id TEXT NOT NULL, definition TEXT NOT NULL,
  paused INTEGER NOT NULL DEFAULT 0, drain_intake INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, queue_id));

CREATE TABLE fw_items (
  item_id INTEGER PRIMARY KEY,               -- database-unique, never reused; from fw_meta.next_item_id
  tenant_id TEXT NOT NULL, queue_id TEXT NOT NULL,
  client_item_key TEXT,
  state INTEGER NOT NULL,                    -- 0 Pending, 1 Leased, 2 Complete, 3 Failed
  priority_sort BLOB NOT NULL,               -- order-preserving encoding, direction applied
  priority TEXT,                             -- the PriorityValue as given
  not_before INTEGER, eligible_since INTEGER,
  group_key TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
  item_version INTEGER NOT NULL DEFAULT 1,
  lease_token_hash BLOB, lease_expires_at INTEGER, worker_id TEXT,
  payload BLOB, metadata TEXT NOT NULL DEFAULT '{}',
  created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, terminal_at INTEGER);

CREATE UNIQUE INDEX fw_items_key    ON fw_items (tenant_id, queue_id, client_item_key)
  WHERE client_item_key IS NOT NULL;
CREATE INDEX fw_items_ready         ON fw_items (tenant_id, queue_id, priority_sort, item_id)
  WHERE state = 0;
CREATE INDEX fw_items_leased        ON fw_items (tenant_id, queue_id, lease_expires_at)
  WHERE state = 1;
CREATE INDEX fw_items_terminal      ON fw_items (tenant_id, queue_id, terminal_at)
  WHERE state >= 2;

CREATE TABLE fw_item_gates (item_id INTEGER NOT NULL, gate_key TEXT NOT NULL,
  PRIMARY KEY (item_id, gate_key));
CREATE INDEX fw_item_gates_key ON fw_item_gates (gate_key, item_id);
CREATE TABLE fw_gate_state (tenant_id TEXT NOT NULL, queue_id TEXT NOT NULL, gate_key TEXT NOT NULL,
  gate_epoch INTEGER NOT NULL, PRIMARY KEY (tenant_id, queue_id, gate_key));   -- blocked keys only

CREATE TABLE fw_requests (
  tenant_id TEXT NOT NULL, queue_id TEXT NOT NULL, operation TEXT NOT NULL, request_id TEXT NOT NULL,
  fingerprint BLOB NOT NULL, response BLOB NOT NULL, expires_at INTEGER NOT NULL,
  PRIMARY KEY (tenant_id, queue_id, operation, request_id));
CREATE INDEX fw_requests_expiry ON fw_requests (expires_at);
```

Base tables are private and may change in any release. The read contract is the views in §3.4a.

**Lazy expiry.** A row with `state = 1` and `lease_expires_at < now` is treated as Pending by claim,
`get_live_items`, and `metrics`. The claim statement selects such rows directly, and moves them to
Failed instead if their attempts are exhausted. Lease expiry does not change `item_version`
(ADR-025 §4). Terminal rows past retention are invisible to reads and deleted opportunistically, at
most 64 per write transaction.

### 3.4a Versioned read schema

Cayce reads queue tables directly for its UI, and Snorri joins them to its own tables. Both read
through versioned views:

```sql
CREATE TABLE fw_read_schema (
  version INTEGER PRIMARY KEY, introduced_in TEXT NOT NULL, deprecated_in TEXT, retired_in TEXT);

CREATE VIEW fw_read_v1_queues AS
  SELECT tenant_id, queue_id, paused, drain_intake FROM fw_queues;

CREATE VIEW fw_read_v1_items AS
  SELECT item_id, tenant_id, queue_id, client_item_key,
         CASE state WHEN 0 THEN 'pending' WHEN 1 THEN 'leased'
                    WHEN 2 THEN 'complete' ELSE 'failed' END AS state,
         priority, not_before, eligible_since, group_key,
         attempt_count, max_attempts, item_version,
         lease_expires_at, worker_id,
         created_at, updated_at, terminal_at,
         payload, metadata
    FROM fw_items;

CREATE VIEW fw_read_v1_item_gates AS
  SELECT item_id, gate_key FROM fw_item_gates;

CREATE VIEW fw_read_v1_blocked_gates AS
  SELECT tenant_id, queue_id, gate_key FROM fw_gate_state;
```

Rules:

- **Stability.** A `v<N>` view never changes its columns, types, or meaning. A change adds
  `v<N+1>` views beside the old ones.
- **Retirement.** A version is retired only after one release in which it is marked
  `deprecated_in` while its successor exists. Readers check `fw_read_schema` at startup for the
  version they need.
- **Lazy expiry.** A row with `state = 'leased'` and `lease_expires_at` before the reader's current
  time is, for the contract, pending (§3.4). Views cannot know the reader's clock, so the reader
  applies this rule.
- **Indexes.** Views read through the base-table indexes. A UI query that needs another access path
  belongs on the embedder's own table, joined by `item_id`.
- **Writes.** No embedder writes through or around these views.
- **Tests.** A golden test fixes each view's column list and types. Changing a released version
  fails the build.

### 3.5 Claim statement

```sql
UPDATE fw_items
   SET state = 1, lease_token_hash = ?lh, lease_expires_at = ?exp, worker_id = ?w,
       attempt_count = attempt_count + 1, item_version = item_version + 1, updated_at = ?now
 WHERE item_id IN (
   SELECT item_id FROM fw_items
    WHERE tenant_id = ?t AND queue_id = ?q
      AND (state = 0 OR (state = 1 AND lease_expires_at < ?now))
      AND (not_before IS NULL OR not_before <= ?eligible_at)
      AND attempt_count < max_attempts
      AND NOT EXISTS (SELECT 1 FROM fw_item_gates ig JOIN fw_gate_state gs
                        ON gs.tenant_id = ?t AND gs.queue_id = ?q AND gs.gate_key = ig.gate_key
                       WHERE ig.item_id = fw_items.item_id)
    ORDER BY priority_sort, item_id
    LIMIT ?max)
RETURNING item_id, client_item_key, priority, not_before, group_key, attempt_count,
          item_version, payload, metadata;
```

The `OR` across two partial indexes is shown for clarity. The implementation runs two index-backed
selects (ready rows, and expired leases) and merges them in Rust. The gate clause is added only when
`fw_gate_state` has rows for the queue. `RETURNING` order is not guaranteed, so rows are sorted in
Rust.

### 3.6 Turso features this depends on

The following must work on the release chosen in Phase 0. Each one is a conformance case:

- `SAVEPOINT` and `RELEASE`
- `UPDATE … WHERE … IN (SELECT … ORDER BY … LIMIT …) RETURNING`
- partial indexes whose predicate changes under `UPDATE`. Today's vendored patch fixes a bug in
  exactly this path.
- `INSERT … ON CONFLICT`
- the `is_autocommit()` check
- WAL with `synchronous=FULL`

### 3.7 Conformance and checks

- **The ADR-025 black-box suite** (`fireweed-conformance` `run_core` and `run_extensions`) against
  the provider.
- **The same suite through `in_tx`.** A harness adapter wraps each call in a caller transaction that
  commits, then runs the scenarios that also roll back, and checks that a rollback leaves no request
  record.
- **The differential test** against the Postgres reference, once ADR-025 step 6 exists.
- **Table ownership.** In test builds, a wrapper snapshots `fw_` row counts and checksums around each
  embedder statement and fails on any change.
- **Crash.** Kill a child process after `tx.commit()` returns: the effects are present after reopen.
  Kill it before commit: they are absent.

### 3.8 Performance gates

The harness runs the §2.2 transition commit with Snorri-sized payloads (state head of about 400 B,
audit of about 1 KB, one continuation per transition) on the host Snorri used for its shard sweep.

| Gate | Target | Floor (below this, Phase 2 waits for a decision) |
|---|---|---|
| P1: one database, 512 transitions per transaction | ≥ 20,000 transitions/s | > 8,100/s, Snorri's current end-to-end peak |
| P2: four databases on four cores | ≥ 3× P1 | ≥ 2× P1 |
| P3: claim 500 from a 1M-item queue | p99 ≤ 25 ms | p99 ≤ 100 ms |
| P4: WAL bytes per transition | Recorded | Input to Cayce's S3 hosting (Part 5) |

**Batch-throughput gates.** The owner's target is multi-million-recipient workflows in minutes on
one machine. That means batched claim and transition on the main recipient table, plus dynamic query
and bulk change of that table. The harness models the recipient table as an embedder table with one
queue item per recipient, spread over the machine's shard databases (default: one database per core).

| Gate | Target | Floor |
|---|---|---|
| B1: bulk enqueue 5M recipients on one machine, batches of 10,000 | ≤ 60 s | ≤ 3 min |
| B2: one full pass of claim, transition, and finalize for all 5M | ≤ 5 min (≥ 16,700/s aggregate) | ≤ 10 min |
| B3: select about 10% of a 5M-row recipient table with an indexed SQL predicate, then bulk-change those items (reschedule or gate) in batched transactions | ≤ 30 s for 500,000 items | ≤ 2 min |
| B4: claim p99 for a concurrent worker during B3 | Recorded | — |

**Baseline.** The Fireweed v0.32.0 object-log spike, measuring the current implementation on the
same host. The Cayce orchestrator forwards its numbers. The Phase 1 report shows both, with the
machine specification.

These targets are estimates. Phase 1 replaces them with measurements.

### 3.9 Handoff package

1. `fireweed-turso-queue` at a tagged version, consumed by Snorri as a git dependency.
2. A short contract note (TD, §6) covering §1.1–§1.4, and the read schema in §3.4a.
3. An example, `examples/snorri_transition.rs`, implementing §2.2 against the §2.1 tables.
4. The benchmark report for P1–P4 and B1–B4, beside the v0.32.0 baseline.
5. A migration note mapping each facade call in the Snorri report §2b to its replacement: a Turso
   statement, a core operation, or `Upsert`.

---

## Part 4 — Phases

### Phase 0 — Prerequisites

**Work**
- **Turso version** (Part 7). Move to the latest release and re-vendor only what upstream still lacks.
- **Interface.** ADR-025 and API-006 are accepted on their branch, with the §1.4 time decision and the
  §6.1 profile change.
- **ADR.** Write the next free ADR number: "The Turso queue implementation keeps queue state as the
  system of record". It records:
  - the in-transaction extension;
  - the table-ownership rule;
  - `SingleProcess`, relying on the host for single-writer placement;
  - the versioned read schema;
  - the principle that non-queue state uses Turso directly.

  Under ADR-025, ADR-016 becomes internal to the object-log implementation. This new ADR applies only
  to the Turso queue implementation.

**Exit:** the ADR is accepted, and the Turso version is fixed.

### Phase 1 — The handoff

**Depends on** ADR-025 migration steps 1 (`fireweed-interface`) and 3 (the black-box conformance
suite).

**Work:** Part 3.

**Exit**
- Conformance is green, both direct and in-transaction.
- P1–P3 and B1–B3 meet the targets, or the floors with a recorded decision.
- The `fw_read_v1` views ship, and their golden test is in place.
- The handoff package is published.

### Phase 2 — Snorri adoption (Snorri repository)

**Work**
- Snorri adds an adapter implementing `RuntimeStateStorePort` and `WorkflowStateStore` over Turso plus
  `TursoQueues`.
- It deletes the in-memory inventories, census, await-routing caches, adapter clock, and commit
  bookkeeping.
- It updates CONTRACT-003 and CONTRACT-005 to name Turso as the state store.

**Exit**
- Snorri's durable end-to-end tests pass.
- Its 10k-member benchmark beats the current adapter.
- Snorri switches its default backend.

### Phase 3 — Durability beyond one disk (Cayce)

**Work:** Cayce's hosting work (Part 5). Fireweed's share is only the commit hook and the checkpoint
compatibility check.

### Phase 4 — Feature parity in the Turso implementation

**Work**
- Add, each with conformance coverage, as needed by a consumer other than Snorri or by the server
  default:
  - cohorts
  - group batching
  - recurrence
  - typed payload schemas
  - secondary indexes
  - the `ItemMutation` and `OperatorRepair` families
- A two-index claim plan for queues whose low priorities are mostly future-dated.

**Exit:** the Turso implementation meets the profile the server needs.

### Phase 5 — Server default and the object-log implementation

**Work**
- Decide whether `fireweed-server` composes the Turso implementation by default. Under ADR-025 §12
  the server is the composition root.
- Decide whether the object-log × Turso implementation is retired or kept as a second implementation.
  If retired, the crates ADR-025 leaves as its internals (`fireweed-engine`, `fireweed-objectlog`'s
  command store, `fireweed-projection`, `fireweed-relational`, `fireweed-turso`, `fireweed-memory`)
  are deleted, along with the documents ADR-025 rescopes to that implementation.

---

## Part 5 — Durability to S3 (Cayce's hosting concern)

A Turso database's durability does not depend on queue semantics, so it is not part of Fireweed's
queue surface. Cayce owns it: opening, NVMe placement, replication to S3, snapshots, truncation, and
restore. The options below are input to Cayce's decision, recorded in Cayce's own ADR.

| Option | Shape | Notes |
|---|---|---|
| Turso's own sync engine (`turso_sync_engine`, vendored) | Push and pull of WAL frames to a Turso server | ADR-016 excluded it; requires a Turso server or Turso Cloud |
| A WAL shipper built on `object_log` | After each commit, read new frames (`wal_get_frame`) or CDC rows, and `produce` them to a partition per database. Acknowledge after `Durability::Sequenced`. Snapshot and truncate. Restore is snapshot plus tail. | Reuses the existing S3 work (fencing, create-only puts, group commit across databases). The acknowledgement point moves from Snorri's `tx.commit()` to commit-plus-ship, so it needs a wrapper around commit. |
| Litestream-style sidecar | External process | Asynchronous: loses acknowledged writes |

If Cayce chooses the `object_log` shipper, it lives with Cayce or next to `object_log`, with no
dependency on `fireweed-interface`. Fireweed needs two things to be compatible with it:

- **Checkpointing** belongs to the host. Fireweed never issues a checkpoint, so the host can
  checkpoint only frames that have shipped.
- **A commit hook.** `TursoQueueOptions` accepts the host's commit wrapper, so provider calls (those
  not made through `in_tx`) acknowledge only after the host says the commit is durable. Commits made
  through `in_tx` are the caller's, and the caller's commit path is already Cayce's.

---

## Part 6 — Documents

This plan touches fewer documents than the earlier draft, because ADR-025's "Documents this ADR
changes" table already handles the storage-language removal, API-005, and the ADR-008/012/013/016/017
rescoping.

| Document | Action | Phase |
|---|---|---|
| New ADR: Turso queue implementation keeps queue state as the system of record | Create | 0 |
| New TD: Turso queue implementation schema, lazy expiry, in-transaction extension | Create | 1 |
| ADR-025 | Owner decisions: §1.4 time option; Snorri profile reduced (§6.1 below) | 0 (on its branch) |
| API-006 | If option A: optional claim times. Planned implementations table gains the Turso queue implementation (`Durable`, `Immediate`, `SingleProcess`). | 0 (on its branch) |
| TP-004 (Snorri acceptance) | Rewritten around Turso plus `TursoQueues` | 2 |
| Read schema (`fw_read_v1`) contract | Part of the new TD, with its golden test | 1 |
| S3 durability for tenant Turso databases | Cayce's ADR, in the Cayce repository | 3 |
| Snorri CONTRACT-003, CONTRACT-005, architecture | Updated by Snorri | 2 |

### 6.1 Snorri's profile under ADR-025

ADR-025 open question 2 proposes this Snorri profile:

- families: `Upsert`, `ItemMutation`, `ClaimedWorkCommit`, `IndexQuery`, `ProjectionQuery`
- features: `TypedPayloadSchema`, `SecondaryIndexes`, `DynamicGates`

Under this plan, Snorri needs **core, `Upsert`, and `DynamicGates`** only. The rest exist because
Snorri had no database:

- `ClaimedWorkCommit` and its side records are replaced by Snorri tables in the same transaction.
- `IndexQuery`, `ProjectionQuery`, `TypedPayloadSchema`, and `SecondaryIndexes` are replaced by
  Snorri's own SQL.
- `ItemMutation` is replaced by SQL selection plus core `update`, `set_gates`, and `purge`.

If no other consumer needs those families, ADR-025 can drop them from the roadmap instead of
specifying them. API-006 already lists `ClaimedWorkCommit` as needing a written contract before it
becomes normative.

---

## Part 7 — Turso version and vendoring

Fireweed vendors `turso` and `turso_core` 0.7.2 with these patches:

- `wal_autocheckpoint` control
- page-cache evictable-count reconciliation
- checkpoint writes in destination page order
- zeroing of freed pages
- a partial-index `UPDATE` predicate fix
- a transaction rollback fix in the binding

These are documented in `vendor/turso_core/FIREWEED.md` and `vendor/README.md`. Vendoring rather than
a Cargo `[patch]` exists so that downstream crates such as Snorri get the patched code.

As of 2026-11-13, crates.io lists `turso` 0.8.3 (2026-10-12) as the latest stable release, with
`0.8.4-pre.3` and `0.9.0-pre.5` as pre-releases.

**Phase 0 work**
1. For each patch, check whether 0.8.3 already contains the fix. Use each patch's existing native
   regression test.
2. If all of them have landed, drop the vendor tree and depend on `turso = "0.8.3"` from crates.io.
3. Otherwise, re-vendor on 0.8.3 with only the patches that are still needed. Submit each one
   upstream, and record the upstream issue or PR in `FIREWEED.md`.
4. Re-run the Turso conformance cases in §3.6, and the existing `fireweed-turso` suites while the
   object-log implementation still uses Turso.
5. **Rule:** while Fireweed vendors Turso, the vendored base is the latest stable release. Each new
   stable release triggers steps 1–4. Pre-releases are not vendored unless a fix Fireweed needs exists
   only there.

---

## Part 8 — Risks and open questions

| Risk or question | Impact | Mitigation or owner |
|---|---|---|
| §1.4 time conflict unresolved | Snorri cannot adopt without breaking CONTRACT-005 | Owner decision in ADR-025 before Phase 1 ends |
| The in-transaction extension drifts from provider semantics | Different results in and out of a transaction | Conformance runs every core scenario both ways |
| Snorri SQL holds the writer too long | Queue operations stall behind it | Snorri's responsibility; the hold time is recorded per transaction in the harness |
| Snorri writes `fw_` tables | Broken queue invariants | Test-build checker; Turso has no authorizer hook for hard enforcement |
| One writer per database caps a hot shard | The 100k/s target needs about 5–8 busy shards | Snorri hashes instances across shards; P2 measures scaling |
| Turso maturity on the features in §3.6 | Correctness or speed surprises | Conformance and P1–P3 on every Turso upgrade |
| S3 durability is not in Phase 1 | Snorri on local disk only until Cayce's Phase 3 work lands | Same as Snorri today with the local backends |
| Read-schema drift breaks Cayce's UI | UI errors after a Fireweed upgrade | Versioned views, golden test, deprecation window (§3.4a) |
| The recipient table is hot for writes and UI reads at once | UI queries slow the writer, or claims slow the UI | UI reads use reader connections on WAL snapshots; B4 measures it |
| Two queue implementations over Turso coexist until Phase 5 | Confusion over which one is "the Turso implementation" | Distinct crate names; ADR-025's implementation table lists both |

**Open questions**
1. Option A or B for time (§1.4)?
2. Does ADR-025 drop `ClaimedWorkCommit`, `IndexQuery`, and `ProjectionQuery` from the roadmap if
   Snorri no longer needs them (§6.1)?
3. Should Snorri's effects and timers be Fireweed queues (§2.1), or its own tables with plain due-time
   indexes?
4. Snorri TD-012 handle story. Is the handle a `turso::Database`, or a connection or pool that
   Cayce hands out? Who orders migrations across Snorri and Fireweed? Does TD-012 say anything about
   time sources? That session was not reachable from this host, so these are unconfirmed.
5. The owner calls Fireweed "an optimized interface that treats a set of tables as a priority queue".
   This plan keeps queue state in Fireweed's own `fw_items`, with the recipient rows in an embedder
   table joined by `item_id`. Should Fireweed instead run its queue over an embedder-defined table,
   such as the recipient table itself? The B2 and B3 gates measure the join design; the alternative
   needs its own spike.

## Proposed beads (not filed)

| Phase | Bead |
|---|---|
| 0 | Check each vendored Turso patch against 0.8.3; re-vendor or drop; upstream the remaining patches. Write the Turso queue implementation ADR. Raise the §1.4 and §6.1 decisions on ADR-025. |
| 1 | Crate skeleton and open checks. Schema and migration. Read-schema views and golden test. Push and upsert. Claim with lazy expiry. Lease operations. Update, gates, and purge. Reads and discovery. In-transaction extension. Conformance both ways. Snorri example. P and B benchmark report against the v0.32.0 baseline. |
| 3 | Fireweed commit hook for Cayce's S3 hosting. |
| 4 | Each feature and family, as a consumer needs it. |
| 5 | Server default decision; object-log implementation retirement decision. |
