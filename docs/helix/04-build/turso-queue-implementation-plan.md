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

> **Engine status (2026-11-14, updated).** The Cayce storage spike (§1.6) favoured SQLite. The owner
> has since directed investment in Turso: it is Rust and open source, so Fireweed closes gaps
> upstream instead of mixing runtimes (no Go, no Litestream). The owner also set the durability
> requirement for action execution: zero loss of acknowledged commits, or a separate idempotent
> execution layer. The Turso MVCC spike (§1.7) shows Turso can hold each commit until it is in S3.
> The working engine is therefore **Turso in MVCC mode with an S3-backed `DurableStorage`**, with the
> gaps in §1.7 to close. The handle stays swappable, and the queue crate names no engine.

## Scope

Fireweed's surface is becoming a support library for queue semantics. Its boundary is the queue
operation model, defined by the proposed ADR-025 ("the queue interface is the implementation
boundary") and the draft API-006 ("queue implementation interface"). Both live on branch
`claude/fireweed-interface-definition-0a54e5`. When that branch merges, this plan adds them to
`depends_on`.

This plan does not redefine that interface. It covers four things:

1. **A queue implementation of API-006 over the shared SQLite database handle.** Turso, SQLite, and
   Durable Object handles are swapped at construction (§1.5). Queue state lives in tables in the
   tenant database, which is the system of record. There is no command log.
2. **An in-transaction extension on that implementation's concrete type.** An embedder that owns the
   same Turso database can run queue operations inside its own transaction.
3. **What Snorri moves to Turso directly.** Snorri's instance state, audit, outbox, awaits, and input
   acknowledgements are not queue semantics. Snorri keeps them in its own Turso tables, in the same
   database and transaction as its queue operations.
4. **The Turso dependency.** Fireweed moves to the latest Turso release, and vendors only if it
   still has to. With Turso as the working engine (§1.7), Fireweed also invests upstream in the MVCC
   gaps the spike found (Part 7).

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

- **The shared SQLite database handle** (§1.5) for its own state. Turso, SQLite, and Cloudflare
  Durable Object implementations of the handle are swapped where the database is constructed.
- **The Fireweed queue interface**, implemented over the same handle. Queue operations can join
  Snorri's writes in one atomic unit, in whatever form the handle allows (§1.3, §1.5).

Nothing in the queue implementation names `turso::Database` or any other engine type.

### 1.1 Who opens the database

Cayce hosts the tenant's queue data plane. It constructs each database handle (Turso, SQLite, or a
Durable Object), places it, keeps it durable, and passes the handle down. This follows Snorri's
TD-012 (from the Snorri API-encapsulation session), in which Cayce opens the handle and passes it in.
The exact handle shape is not yet confirmed against TD-012 (§8, open question 4), and the handle
spike (§1.5) is defining its interface.

```rust
// Cayce: the engine is chosen here and nowhere else
let db: Arc<dyn SqlHandle> = host.open_tenant_database(tenant, shard).await?;

// Snorri, given `db` by Cayce
snorri_schema::migrate(&*db).await?;
let queues = fireweed_sql_queue::SqlQueues::open(
    db.clone(),
    clock,                                              // Arc<dyn fireweed_interface::Clock>
    SqlQueueOptions::default(),
).await?;                                               // creates or migrates only fw_ tables and views
```

`SqlHandle` is a placeholder name for whatever the spike defines.

**Where the handle type lives.** Snorri's TD-012 rules R1 and R2 (§4.1) forbid any Fireweed type in
Snorri's public API. If Fireweed defined the handle type (for example in `fireweed-sql-queue`), Cayce
could not hand it to Snorri through Snorri's API. The handle type therefore belongs in a neutral
crate, either Cayce's hosting library or a small standalone handle crate. Snorri and Fireweed both
accept it, and Snorri's dependency guard allowlists that one crate. Which crate it is is the owner's
call (§8, open item 7). TD-012 rev 2 currently takes one `turso::Database` per queue and marks the
handle type "pending storage spike" (§8).

Rules:

- **Fireweed does no hosting.** Fireweed never opens a file, takes a lock, or configures
  replication. Durability is a property the handle declares, and the provider reports it unchanged.
- **Table ownership.** Fireweed owns every table, index, and view whose name starts with `fw_`.
  Snorri and Cayce read queue state only through the versioned read schema (§3.4a), and must not
  write any `fw_` table. The Phase 1 conformance suite checks this in test builds (§3.7).
- **Migrations.** Each component migrates its own objects at open, and Snorri drives the order
  (TD-012 §3.5). Cayce only supplies the handle. Inside `Snorri::open`:
  1. Fireweed's `SqlQueues::open` creates its tables and `fw_read_v<N>` views.
  2. Snorri then creates its own `snorri_v<N>_*` views on top of Fireweed's read views (TD-012 §5.1).

  Neither component migrates the other's objects. TD-012 will adopt the `fw_` and `fw_read_v<N>_`
  names. Snorri's asks are F2 (a stable, versioned read schema, §3.4a) and F3 (Fireweed creates
  nothing outside its prefix).
- **One writer.** Every candidate engine allows one writer at a time per database. A Durable Object
  is also single-threaded. Snorri's writes and the provider's own calls serialize on that one writer.
- **One process.** Cayce opens each database for writing in exactly one process. The implementation
  declares `Sharing::SingleProcess` and relies on the host for it.
- **One database at a time.** The machine is the sharding unit, and a machine hosts several
  databases. A `SqlQueues` serves one database and has no operations that span databases.

### 1.2 The provider

`SqlQueues` implements `fireweed_interface::QueueProvider` (API-006). Each provider call is one
atomic unit on the handle: a single statement or one atomic statement batch (§1.5). Snorri can
therefore pass the provider to anything written against the interface, such as the facade, RESP, or
conformance.

Declared guarantees:

| Guarantee | Value | Reason |
|---|---|---|
| Durability | Declared by the handle | In production the host is Cayce: NVMe plus S3 replication for Turso or SQLite, and the platform's storage for a Durable Object (Part 5). API-006's `Durable` covers a process kill and reopen, not machine loss; what an acknowledged commit survives beyond that is H5 (§8, open item 9). |
| New-work visibility | `Immediate` | The next transaction reads committed rows; there is no apply stage |
| Sharing | `SingleProcess` | Cayce opens each database for writing in one process; a Durable Object is single-instance |

Phase 1 capabilities:

| Category | Supported in Phase 1 | Rejected by `create_queue` with `FeatureUnsupported` until Phase 4 |
|---|---|---|
| Priority kinds | `Timestamp`, `Int64` | — |
| Ordering modes | `Strict` | — |
| Queue features | `DynamicGates` | `Cohorts`, `GroupBatching`, `Recurrence`, `MetadataBlockers`, `TypedPayloadSchema`, `SecondaryIndexes` |
| Extension families | `Upsert` | Others (§6.1) |

### 1.3 The in-transaction extension

> **Status: pending the handle spike (§1.5).** This extension is not built on `turso::Connection` or
> any other concrete engine type. Its final form depends on whether the shared handle offers
> interactive transactions. The shape below is the **interactive variant (H2)**. §1.5 gives the
> **statement-plan variant (H1)** that works when the handle offers only atomic statement batches.

This is the part API-006 deliberately leaves to implementations. ADR-025 §9 keeps
implementation-specific methods on the concrete type, and this extension follows that rule. It is
not part of `QueueProvider`.

```rust
impl SqlQueues {
    /// Queue operations bound to a transaction the caller opened on the same
    /// handle. Effects commit or roll back with the caller's transaction.
    pub fn in_tx<'t>(&'t self, tx: &'t dyn SqlTransaction) -> Result<TxQueues<'t>, TxBindError>;
}

pub enum TxBindError {
    NotInTransaction,
    ForeignDatabase,    // tx was not opened on this provider's handle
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

Snorri would write `queues.in_tx(&tx)?.claim(…)` inside a transaction it opened on the handle.

Semantics inside a transaction (H2):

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

| C. One `Clock` with two readings, `execution_time()` and `lease_time()` | Snorri TD-012 §8.2 (O2) recommends this. It keeps the logical-time and lease-time separation of Snorri's deterministic-time plan inside one injected clock. | API-006's `Clock` trait gains a second method; every implementation uses `execution_time()` for eligibility and `lease_time()` for leases |

This plan previously recommended **A**. **C** meets the same need without per-call times, and stays
inside ADR-025's one-injected-clock rule.

The interface session recommends **A, narrowed**:
- an optional `eligibility_time` on `claim` and `claim_by_item_ids`;
- lease time always from the implementation's time authority.

Today's `claim_by_query_at` already takes the two times separately. Under this option, Snorri would
implement Fireweed's `Clock` with its existing `LeaseClock`, which Snorri uses only for leases, and
pass `execution_time` on each claim. That appears to meet CONTRACT-005 without mutating a shared
clock.

All of these remain owner decisions: ADR-025 §4 for Fireweed, and TD-012 O2 for Snorri. Neither is
decided.

### 1.5 The shared database handle (open item, depends on the handle spike)

**Owner design goal (relayed by the Cayce orchestrator).** The queue implementation runs on a shared
SQLite database handle interface. SQLite, Turso, and Cloudflare Durable Object implementations are
swapped where the database is constructed. A spike is testing what that interface can honestly
offer. A Durable Object may offer no more than atomic statement batches.

**Two capability levels:**

| Level | What the handle offers | SQLite / Turso | Durable Object (spike result, §1.6) |
|---|---|---|---|
| **H1: atomic batch** | An ordered list of statements with bound parameters, applied atomically. Each statement sees the effects of earlier ones. The result is per-statement rows (including `RETURNING`) and change counts. | Yes | Yes, but only when the batch runs as code inside the object. A batch sent statement by statement from outside is not atomic. |
| **H2: interactive transaction** | Open a transaction, read, decide in caller code across `await` points, write, use savepoints, then commit or roll back | Yes | No. `BEGIN` and `SAVEPOINT` are rejected. `transactionSync` with an async callback is silently non-atomic after the first `await`. |

**How each piece behaves with H1 only:**

| Piece | Needs H2 as written? | H1-only shape |
|---|---|---|
| Claim (§3.5) | No, as one statement. Yes for the "two selects merged in Rust" optimization, and for adding the gate clause only after reading `fw_gate_state`. | One `UPDATE … RETURNING`. The ready and expired-lease candidates are a `UNION ALL` inside the subquery, and the gate `NOT EXISTS` is always present. B2 measures the cost. |
| Claim request-id replay | Yes: read `fw_requests`, then decide | One batch. (1) Select any existing record, for the replay response. (2) Run the claim `UPDATE`, guarded by `NOT EXISTS` on that record. (3) Record the response with `INSERT INTO fw_requests … SELECT … FROM fw_items WHERE lease_token_hash = ?`. The call's fresh lease token identifies exactly the rows this call claimed. |
| Renew, reassign, finalize | Lease check, then update | One guarded `UPDATE … RETURNING` per target state, then a classification `SELECT` in the same batch. Outcomes are decoded from what was returned. |
| Push and upsert | Item-id allocation is a read-modify-write | `INSERT … SELECT` from `json_each(?)` with ids computed from the `fw_meta` counter in the same statement, then the counter `UPDATE`, using `ON CONFLICT DO NOTHING`. A classification `SELECT` follows. |
| Lazy expiry, retry exhaustion | No | `CASE` expressions |
| Snorri's transition commit (§2.2) with per-entry rollback | Yes: savepoints rolled back on a CAS failure, with decisions made in Rust between statements | **Optimistic, with guarded entries.** Snorri reads first (instances, claims, replay records) and computes every entry in code. It then submits one batch. Each entry's first statement is the `state_version` CAS, which also stamps `last_tx = ?entry_tag`. Every later statement of that entry, including the Fireweed statements, carries `AND EXISTS (SELECT 1 FROM snorri_instances WHERE instance_id = ? AND last_tx = ?entry_tag)`. A failed CAS turns the whole entry into no-ops, and outcomes are decoded from change counts. A conflict detected this way is retried from the read phase. |
| The in-transaction extension (§1.3) | Yes, as specified | **Statement plans.** For example, `queues.plan_finalize(req, guard) -> StmtPlan`. A plan is the statement list, plus a decoder that turns the batch results into the API-006 response. `guard` is an embedder SQL predicate appended to every statement. Snorri concatenates its own statements and Fireweed plans into one batch, submits it, then calls `plan.decode(&results)`. |

**What the plan does now:**
- **Phase 1a** builds the provider's core operations as single statements or guarded batches (H1),
  on SQLite (§1.6). They then run unchanged on every candidate handle.
- **Phase 1b** builds the extension in the form the spike supports:
  - **H2 everywhere:** `in_tx` over the handle's transaction type.
  - **H1 only:** statement plans.
  - **Mixed:** statement plans as the portable form, with `in_tx` as an optional capability on
    handles that have H2.
- **No engine-specific APIs** in the queue implementation. That excludes pragma readback,
  `is_autocommit`, `INDEXED BY` hints, and vendored Turso calls. Durability comes from the handle's
  declaration.
- **SQL dialect.** Fireweed's SQL stays inside what all three engines accept: partial indexes,
  `RETURNING`, `ON CONFLICT`, `json_each`, `UNION ALL` in subqueries. The spike confirms this list for
  Durable Objects.

**Costs of H1:**
- Guarded statements add one primary-key probe per statement.
- Snorri's commit becomes read-then-write with retry on conflict. With one writer per database and
  claims leased to one worker, conflicts should be rare. The B2 gate measures it.

### 1.6 Storage spike result (2026-11-14)

Relayed by the Cayce orchestrator. The full report is on the Mac that ran it, and is not in this
repository. **The owner has not confirmed the engine.**

**Conditions:** 5M rows of 200 bytes, one machine (macOS, with other load running), one run each.
No run included a real drive flush (§1.7, findings).

| Gate (§3.8) | SQLite (`rusqlite`, WAL, one writer) | `tursodb` 0.8.3 | Durable Object over local HTTP |
|---|---|---|---|
| B1: enqueue 5M (≤ 60 s) | 52.8 s, pass | 60.25 s, 0.25 s over | 141 s, fail |
| B2: claim, transition, finalize (≤ 5 min) | 251 s, pass: 17.9k rows/s through three stages on 4.5M rows | 344 s, fail | 485 s, fail |
| B3: select and bulk-change 500k (≤ 30 s) | 2.3 s, pass | — | — |
| B4: claim latency during B3 | One claim waited about 2.3 s behind the unchunked bulk `UPDATE` (single writer) | — | — |

**Baseline.** The legacy Fireweed object-log path ran about **100 recipients/s end to end**. That is
the number this implementation replaces. SQLite's B2 rate is about two orders of magnitude higher,
but the two numbers do not measure the same path: the baseline is a whole workflow, and B2 is queue
transitions only.

**Engine findings**
- **SQLite** passes B1–B3. B4 shows that a bulk change holds the single writer for its whole
  duration, so bulk operations must be chunked (§3.5a).
- **`tursodb` 0.8.3:**
  - `wal_autocheckpoint` is ignored (reproduced; matches Part 7).
  - The partial-index `UPDATE` bug and the unconditional-`ROLLBACK` bug did not reproduce, each in
    one pattern. Part 7's code reading says neither fix is in 0.8.3, so this is not evidence they
    are fixed.
  - A WAL shipper does not work on its files. Turso needs a snapshot shipper, or no shipper.
- **Durable Objects:**
  - `BEGIN` and `SAVEPOINT` are rejected.
  - A guarded batch is atomic only when it runs as code inside the object.
  - `transactionSync` with an async callback is silently non-atomic after the first `await`.
  - `UPDATE … RETURNING` with a `UNION ALL` subquery, partial indexes, CTEs, views, and JSON
    functions all work.
  - A statement takes at most 100 bound parameters.

**What changes in this plan**
- Phase 1a targets SQLite. The stand-in handle is `rusqlite` (§3.1). *Superseded by §1.7: the
  working engine is now Turso MVCC.*
- B1–B4 use the numbers above as the baseline to beat or hold (§3.8).
- Multi-item writes are chunked (§3.5a), and B4 gets a target.
- Open item 6 is answered for Durable Objects: H1 only, executed inside the object (§8).
- H5 is open item 9: an acknowledged commit is not yet in S3 when it is acknowledged.

### 1.7 Turso MVCC spike: S3 inside the commit (2026-11-14)

**Question.** Can Turso acknowledge a commit only after it is stored in S3, in process and in Rust,
and what does that cost?

**Mechanism.** `turso_core` 0.8.3 has a pluggable `DurableStorage` trait for MVCC mode. Its
`on_log_write_complete` returns a completion that must finish before the commit is published; Turso's
own server uses it to wait for S3. The spike wraps the stock storage: it captures each commit's
logical-log frame in `log_tx`, uploads it in `on_log_write_complete` (or buffers it there and uploads
in `sync`), and completes the commit only after the PUT succeeds. A failed PUT fails the commit, and
every later commit fails, so `sync` can never acknowledge an unstored prefix (issue #9512).

**Harness.** Standalone crate `spikes/turso-mvcc-s3/`: the §3.4 `fw_items` schema with its three
partial indexes, 200-byte payloads, B1 (enqueue in 10,000-row transactions) and B2 (claim 1,000 with
the §3.5 statement, transition, finalize). Two B2 shapes:
- staged: three commits per batch;
- pipelined: one commit per batch, finalizing batch k−2, transitioning k−1, and claiming k, the way
  Snorri batches transitions.

S3 is MinIO on the same machine (about 5 ms per PUT); `--extra-ms` adds delay before each PUT to model
S3 Express (+10 ms) and S3 Standard (+40 ms). Machine: AMD Ryzen 7 4800H laptop, 16 threads. One run
per arm, 1M rows. `synchronous=FULL` everywhere.

**Correctness.**
- With MVCC checkpoints disabled, the S3 copy of the log is byte-identical to the local log, and a
  database rebuilt from S3 alone (a base snapshot plus the uploaded log) matches the live one on
  row count, final states, and version and attempt sums.
- **With Turso's default checkpointing, a rebuild from the uploaded log is silently wrong.** All
  20,000 rows came back, but none of the later state changes. After each checkpoint the log restarts
  with a new salt, and recovery stops quietly at the first checkpoint boundary.
- A failed PUT (MinIO out of space) failed the commit with "Completion was aborted". Nothing was
  acknowledged.

**Results on tmpfs** (no fsync cost; the engine's own speed, closest to server NVMe with
power-loss protection):

| Arm | B1 1M | B2 1M | B2 rate | Commit p99 | Peak RSS |
|---|---|---|---|---|---|
| SQLite (`rusqlite`) | 5.1 s | 36.1 s | 27,700/s | 5 ms | 11 MB |
| Turso WAL | 8.3 s | 42.4 s | 23,600/s | 10 ms | 42 MB |
| Turso MVCC, local only | 27.2 s | 97.2 s | 10,300/s | 177 ms | 154 MB |
| Turso MVCC + S3 (MinIO ~5 ms), staged | 29.1 s | 113.9 s | 8,800/s | 188 ms | 164 MB |
| Turso MVCC + S3 +10 ms, pipelined | 30.0 s | 128.2 s | 7,800/s | 250 ms | 172 MB |
| Turso MVCC + S3 +40 ms, pipelined | 33.3 s | 159.1 s | 6,300/s | 287 ms | 172 MB |
| Turso MVCC, 256 MB checkpoint threshold | 18.5 s | 201.4 s | 5,000/s | 3 ms | 2.4 GB |

**Results on the laptop disk** (btrfs on LUKS; one synced 4 KB write takes about 25 ms, so every arm
is disk-bound):

| Arm | B1 1M | B2 1M |
|---|---|---|
| SQLite | 16.9 s | 669 s |
| Turso WAL | 29.5 s | 496 s |
| Turso MVCC, local only | 41.7 s | 242 s |
| Turso MVCC + S3 (MinIO), staged | 42.2 s | 258 s |
| Turso MVCC + S3 +40 ms, pipelined | 46.3 s | 306 s |

**Findings**
- **S3 inside the commit is affordable.** Against local-only MVCC it adds 17% to B2 at MinIO latency
  and 64% at +40 ms. One commit per batch keeps the PUT count at about one per 1,000 items (1,106 PUTs
  for B2 at 1M).
- **On slow fsync, MVCC wins.** Its commit is one sequential log append, so it beat SQLite by 2.8× on
  this disk. On tmpfs, SQLite is 2.7× faster than MVCC: the MVCC engine itself is the bottleneck.
- **Projected to 5M** (linear, which is optimistic for MVCC): Turso MVCC + S3 +10 ms pipelined does B2
  in about 640 s. That misses the 5-minute target, and only just meets the 10-minute floor. B1 at
  about 150 s misses its 60 s target and meets its 3-minute floor.
- **Where MVCC spends its CPU** (perf, 300k rows): 21% in `SortableIndexKey::compare`, with about
  another 10% in record decoding and value comparison under it. The in-memory index decodes stored
  records on every comparison. This is the first upstream fix to try.
- **Checkpoint stalls.** At the default threshold (about 4 MB of log), checkpoints run inside commits
  and set the p99 (177–287 ms). A 256 MB threshold removed the stalls but used 2.4 GB of memory and
  halved B2 throughput.
- **Upload volume.** MVCC logs whole row versions: about 1.2 KB per item for B2 and 260 bytes per row
  for B1, so about 1.5 GB of PUTs per 1M recipients end to end.
- **The Mac spike's numbers do not include a real drive flush** (confirmed by the Cayce orchestrator,
  2026-11-14). SQLite ran WAL with `synchronous=NORMAL` and `wal_autocheckpoint=10000`, without
  `PRAGMA fullfsync`, so macOS never flushed the drive cache. Turso ran its defaults (1,000-frame
  checkpoint, no fullfsync control). Load during the runs was 4 to 12, and crash testing was
  `kill -9` only, never power loss. Treat §1.6 as engine-speed figures, not durable-write figures.
  The laptop-disk table above is the first measurement in this plan that includes a real flush.

**Gaps to close in Turso (the owner's direction is to fix these upstream)**
1. **Checkpoint shipping.** Before the S3 log can be trimmed, a checkpoint must ship the folded pages
   or a snapshot (`on_checkpoint_start`/`on_checkpoint_end`). Restore is then the latest snapshot
   plus the log after it. Not built yet; this is the main piece.
2. **Silent restore truncation.** Recovery that stops at a salt change must report it, so a restore
   tool can refuse an incomplete log.
3. **MVCC index comparison cost** (finding above).
4. **Checkpoint stalls inside commits**: checkpoint in the background, or incrementally.
5. **Group commit** (#9512): a once-per-group hook independent of `synchronous`, and documented `sync`
   failure semantics. The spike used one writer, so it did not test concurrent group commit.
6. **API exposure.** The `turso` crate does not expose `durable_storage`, so the spike drives
   `turso_core` directly. `clear_database_registry` is behind the `simulator` feature, and
   `EncryptionContext` is private.

**Not tested:** concurrent writers with `BEGIN CONCURRENT`; claim latency during a bulk change (B4);
a crash between PUT and publication; real S3; and 5M rows.

---

## Part 2 — Snorri on Turso

> **Conflict to resolve (§8, open item 8).** This part follows the principle that non-queue state uses
> the database directly, so it gives Snorri its own tables. Snorri's TD-011 says the opposite: Snorri
> has no tables of its own and no side records. Its only database objects are views over Fireweed's
> read schema, and every Snorri write is a Fireweed commit group. If TD-011 stands, this part, the
> in-transaction extension's purpose (§1.3, §1.5), and the reduced profile in §6.1 do not apply.
> Fireweed would then need an atomic multi-operation commit group carrying Snorri's state as item
> data. That is close to API-006's `ClaimedWorkCommit` family. The owner decides which design holds.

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

All of this is one transaction and one fsync. This is the H2 (interactive) shape. If the handle
offers only atomic batches (H1), the same commit becomes a read phase followed by one batch of
guarded entries (§1.5). Graph-edge validation stays in Snorri code, before any SQL runs.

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
- New crate `fireweed-sql-queue` (working name). It depends on `fireweed-interface` and the shared
  handle interface only, not on `turso` or any other engine. It does not depend on
  `fireweed-engine`, `fireweed-objectlog`, `fireweed-projection`, `fireweed-relational`, or the
  existing `fireweed-turso` projection crate. SQL is ported from them, not linked.
- `QueueProvider` core plus the `Upsert` family.
- The `DynamicGates` feature, `Timestamp` and `Int64` priority kinds, and `Strict` ordering.
- The in-transaction extension or statement plans (§1.3, §1.5): Phase 1b, after the handle spike.
- A handle constructed by the caller. Until the shared handle interface exists, the test harness
  uses a local stand-in trait implemented on Turso (`turso_core`) in MVCC mode, with
  `synchronous=FULL` for files and `:memory:` declaring `Durability::Process`. A second stand-in
  implementation on SQLite (`rusqlite`, WAL mode) runs the same conformance and gates as the
  comparison arm (§1.7). The stand-in has an H1-only mode that refuses interactive transactions;
  running in it proves the portable path. Both engines are dev-dependencies of the queue crate,
  never normal ones.
- The versioned read schema (§3.4a).
- The time rule of ADR-025 §4. Expiry is evaluated lazily at claim and read time against the clock.
  There is no sweeper task and no tick.

**Out of scope** (Phase 4 or later): cohorts, group batching, recurrence, metadata blockers, entity
schemas, secondary and typed indexes, the `ItemMutation`, `ClaimedWorkCommit`, `IndexQuery`,
`ProjectionQuery`, `MultiQueueClaim` and `OperatorRepair` families, and RESP composition. S3
durability is Cayce's (Part 5).

### 3.2 Crate layout

```text
crates/fireweed-sql-queue/
  src/lib.rs          SqlQueues, SqlQueueOptions, QueueProvider impl
  src/open.rs         fw_ schema migration
  src/read_schema.rs  fw_read_v1 views, fw_read_schema version table
  src/plan.rs         statement plans and decoders (every operation is built as a plan)
  src/tx.rs           in_tx over H2 handles, Phase 1b only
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

- **Pragmas and engine settings.** The host sets them. Fireweed does not read them back, because that
  is not portable to a Durable Object. The handle declares its durability.
- **Connections.** Whatever the handle provides. Provider writes are batches; reads use the handle's
  read path.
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

The `OR` across two partial indexes is shown for clarity. The implementation writes the candidate set
as a `UNION ALL` of two index-backed selects (ready rows, and expired leases) inside the subquery, so
the claim stays a single statement on an H1 handle (§1.5). The gate clause is always present.
`RETURNING` order is not guaranteed, so rows are sorted in Rust.

**Validation.** The spike (§1.6) confirmed that `UPDATE … RETURNING` with a `UNION ALL` subquery runs
on Durable Objects, and B2 passed on SQLite. Neither run used this exact statement with gates, lazy
expiry, and exhausted-attempt handling. Phase 1a validates the full statement on SQLite before
building on it:
- `EXPLAIN QUERY PLAN` shows both `UNION ALL` branches using `fw_items_ready` and `fw_items_leased`,
  with no full scan of `fw_items`. A test asserts this.
- Conformance covers ordering, gates, lazy expiry, and attempt exhaustion through this statement.
- P3 and B2 measure it at 1M and 5M items.
- An exhausted expired lease moves to Failed in the same batch as the claim, not in a later pass.

### 3.5a Chunked multi-item writes

There is one writer per database, so a write transaction blocks every claim until it commits. In
the spike, one claim waited about 2.3 s behind an unchunked 500,000-row `UPDATE` (§1.6). Every
multi-item write is therefore bounded.

- **Provider calls.** `SqlQueues` declares `max_push_batch_size` and `max_claim_batch_size` in
  API-006's `ImplementationLimits` (proposed default: 5,000 each). It applies the same cap to the
  item list of `update`, `set_gates`, and `purge`, and rejects a larger call with `BatchTooLarge`.
  API-006 has no limit field for those three operations; that gap goes to the interface session.
- **Bulk changes** (B3: select by SQL predicate, then reschedule or gate) are a sequence of bounded
  calls. Each chunk is its own atomic unit with its own request id. A bulk change is not atomic as a
  whole; a crash leaves a prefix applied, and re-running the selection finishes the rest.
- **Embedder SQL.** Snorri and Cayce chunk their own bulk statements on shared databases by the same
  budget. Fireweed cannot enforce this (§1.3, write budget). The contract note (§3.9) states it.
- **Opportunistic cleanup** stays at 64 terminal rows per write transaction (§3.4).
- **Chunk size.** At the spike's B3 rate (about 4.6 µs per row), 5,000 rows hold the writer for
  about 23 ms. Phase 1a measures the size against B4 and records it in `SqlQueueOptions`.

### 3.6 SQL features this depends on

Each one is a conformance case, run on every handle implementation:

- `UPDATE … WHERE … IN (SELECT … UNION ALL … ORDER BY … LIMIT …) RETURNING` (works on Durable
  Objects per the spike)
- partial indexes whose predicate changes under `UPDATE`. Fireweed's vendored Turso patch fixes a
  bug in exactly this path. Partial indexes work on Durable Objects.
- `INSERT … ON CONFLICT`, and `INSERT … SELECT … FROM json_each(?)` (JSON works on Durable Objects)
- statements guarded by `EXISTS` and `NOT EXISTS` subqueries
- an atomic multi-statement batch with per-statement results (H1)
- `SAVEPOINT` and `RELEASE`, on H2 handles only (rejected on Durable Objects)

**At most 100 bound parameters per statement.** Durable Objects reject more. Multi-item inputs go
in as one JSON parameter read with `json_each(?)`, never as an expanded parameter list, on every
handle.

### 3.7 Conformance and checks

- **The ADR-025 black-box suite** (`fireweed-conformance` `run_core` and `run_extensions`) against
  the provider.
- **The same suite through the Phase 1b extension** (`in_tx` or statement plans). A harness adapter
  submits each call inside a caller's atomic unit that commits. It also runs the scenarios that roll
  back or are guarded off, and checks that they leave no request record.
- **An H1-only run.** The whole core suite runs on a handle that refuses interactive transactions.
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

| Gate | Target | Floor | Spike on SQLite (§1.6) |
|---|---|---|---|
| B1: bulk enqueue 5M recipients on one machine, in push batches at the §3.5a cap | ≤ 60 s | ≤ 3 min | 52.8 s |
| B2: one full pass of claim, transition, and finalize for all 5M | ≤ 5 min (≥ 16,700/s aggregate) | ≤ 10 min | 251 s (4.5M rows) |
| B3: select about 10% of a 5M-row recipient table with an indexed SQL predicate, then bulk-change those items (reschedule or gate) in chunks (§3.5a) | ≤ 30 s for 500,000 items | ≤ 2 min | 2.3 s, unchunked |
| B4: claim p99 for a concurrent worker during B3 | ≤ 100 ms (proposed: the P3 floor), with the chunk size recorded | ≤ 250 ms | About 2.3 s for one claim, unchunked |

**Baseline.** The legacy Fireweed object-log path ran about 100 recipients/s end to end (§1.6).
Phase 1a must also hold the SQLite spike numbers above within its gates, with the full API-006
semantics the spike did not implement (request records, gates, lazy expiry, read views). Chunking
will make B3 slower than the spike's 2.3 s; the 30 s target leaves room for that. The Phase 1
report shows the baseline, the spike, and Phase 1a side by side, with the machine specification.
The spike ran on one macOS machine with other load; Phase 1a reruns on the Linux host Snorri used.

These targets are estimates. Phase 1 replaces them with measurements.

### 3.9 Handoff package

1. `fireweed-sql-queue` at a tagged version, consumed by Snorri as a git dependency.
2. A short contract note (TD, §6) covering §1.1–§1.4, and the read schema in §3.4a.
3. An example, `examples/snorri_transition.rs`, implementing §2.2 against the §2.1 tables.
4. The benchmark report for P1–P4 and B1–B4, beside the object-log baseline and the §1.6 spike.
   The contract note also states the chunking rule for embedder SQL (§3.5a).
5. A migration note mapping each facade call in the Snorri report §2b to its replacement: a Turso
   statement, a core operation, or `Upsert`.

---

## Part 4 — Phases

### Phase 0 — Prerequisites

**Work**
- **Engine.** Turso MVCC with an S3-backed `DurableStorage` (§1.7, open item 10). Phase 1a can start
  before the upstream gaps close.
- **Turso version** (Part 7). Move to the latest release and re-vendor only what upstream still lacks.
  The §1.7 gaps are added to the upstream work list.
- **Interface.** ADR-025 and API-006 are accepted on their branch, with the §1.4 time decision and the
  §6.1 profile change.
- **ADR.** Write the next free ADR number: "The SQL queue implementation keeps queue state as the
  system of record". It records:
  - the shared-handle dependency and the extension form chosen after the spike;
  - the table-ownership rule;
  - `SingleProcess`, relying on the host for single-writer placement;
  - the versioned read schema;
  - the chunking rule for multi-item writes (§3.5a);
  - the principle that non-queue state uses the database directly.

  Under ADR-025, ADR-016 becomes internal to the object-log implementation. This new ADR applies only
  to the Turso queue implementation.

**Exit:** the ADR is accepted, the engine is confirmed, and, if Turso stays in use, its version is
fixed.

### Phase 1 — The handoff

**Depends on** ADR-025 migration steps 1 (`fireweed-interface`) and 3 (the black-box conformance
suite).

**Work**
- **1a.** Part 3 core on H1-only statements, against the Turso MVCC stand-in handle, with SQLite as
  the comparison arm (§3.1). Includes the claim statement validation (§3.5), chunked multi-item
  writes (§3.5a), and B1–B4 against the §1.6 and §1.7 baselines.
- **1b.** After the handle spike reports: the extension in the supported form (§1.5), and a move from
  the stand-in to the shared handle interface.

**Exit**
- Conformance is green: direct, H1-only, and through the 1b extension.
- P1–P3 and B1–B4 meet the targets, or the floors with a recorded decision.
- The claim statement's query-plan test passes (§3.5).
- The `fw_read_v1` views ship, and their golden test is in place.
- The handoff package is published.

### Phase 2 — Snorri adoption (Snorri repository)

**Work**
- Snorri adds an adapter implementing `RuntimeStateStorePort` and `WorkflowStateStore` over the shared
  handle plus `SqlQueues`. It depends on Phase 1b.
- It deletes the in-memory inventories, census, await-routing caches, adapter clock, and commit
  bookkeeping.
- It updates CONTRACT-003 and CONTRACT-005 to name Turso as the state store.

**Exit**
- Snorri's durable end-to-end tests pass.
- Its 10k-member benchmark beats the current adapter.
- Snorri switches its default backend.

### Phase 3 — Durability beyond one disk (Cayce)

**Work:** Cayce's hosting work (Part 5). Fireweed's share is only the commit hook and the checkpoint
compatibility check. Waits for the owner's RPO decision (H5, §8 open item 9).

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

**Working engine (§1.7):** Turso MVCC. Each commit's logical-log frame is stored in S3 by a
`DurableStorage` before the commit is published, which gives RPO = 0 for acknowledged commits. A
checkpoint must ship folded pages or a snapshot before the S3 log is trimmed (§1.7 gap 1). This needs
no separate process and no Go. The spike found that a WAL-file shipper does not work on Turso's files.

| Option | Shape | Notes |
|---|---|---|
| **Turso MVCC `DurableStorage` to S3 (working choice)** | Upload each commit's log frame in `on_log_write_complete` (or per group in `sync`); ship pages or a snapshot at each checkpoint; restore is snapshot plus log | In process, Rust. Spike: +17% to +64% on B2 against local-only MVCC (§1.7). Uploads could go through `object_log` for fencing and cross-database batching. |
| Turso's own sync engine (`turso_sync_engine`, vendored) | Push and pull of WAL frames to a Turso server | ADR-016 excluded it; requires a Turso server or Turso Cloud |
| A synchronous WAL shipper (SQLite), possibly built on `object_log` | After each commit, read the new WAL frames and `produce` them to a partition per database. Acknowledge after `Durability::Sequenced`. Snapshot and truncate. Restore is snapshot plus tail. | Reuses the existing S3 work (fencing, create-only puts, group commit across databases). The acknowledgement point moves from Snorri's `tx.commit()` to commit-plus-ship, so it needs a wrapper around commit. The spike found this does not work on Turso's WAL files. |
| An asynchronous WAL shipper (SQLite; Litestream-style, in process or as a sidecar; fails the owner's zero-loss requirement for actions) | Ships frames after the commit is acknowledged | Acknowledged writes in the shipping lag are lost with the machine (H5) |
| A snapshot shipper (Turso or SQLite) | Periodic consistent snapshots to S3 | Loses everything since the last snapshot with the machine (H5) |

### H5: an acknowledged commit is not in S3 when it is acknowledged

With an asynchronous or snapshot shipper, a commit that Fireweed or Snorri acknowledges is durable on
the local NVMe disk only. If the machine or its disk is lost before the shipper catches up, that
commit is lost, even though its caller saw success and may have acted on it (sent mail, told a
user). The window between acknowledgement and arrival in S3 is the recovery point objective (RPO).

- **API-006 is not violated.** `Durable` promises survival of a process kill and reopen of the same
  storage. It says nothing about machine loss. The plan states this in §1.2 so no consumer reads
  `Durable` as "in S3".
- **The owner decides the RPO** (§8, open item 9). The choices:
  - **RPO = 0:** a synchronous shipper. Every acknowledgement waits for S3. That adds S3 write latency
    (typically tens of milliseconds) to every commit, amortized by group commit across the machine's
    databases. B2 must be rerun with it, since the spike measured local commits only.
  - **A bounded RPO** (for example, N seconds of shipping lag): an asynchronous shipper with a lag
    alarm. Commits stay at local-disk speed.
  - **A split:** a bounded RPO by default, with a synchronous "wait until shipped" barrier that a
    caller requests before an irreversible external effect.
- **Recovery behaviour.** After a restore that lost a tail, leases, request records, and item states
  from that tail are gone. A worker may then repeat an effect it already performed. Consumers need
  their effect idempotency to tolerate this, or the RPO must be 0.

If Cayce chooses the `object_log` shipper, it lives with Cayce or next to `object_log`, with no
dependency on `fireweed-interface`. Fireweed needs two things to be compatible with it:

- **Checkpointing** belongs to the host. Fireweed never issues a checkpoint, so the host can
  checkpoint only frames that have shipped.
- **A commit hook.** `SqlQueueOptions` accepts the host's commit wrapper, so provider calls (those
  not made through `in_tx`) acknowledge only after the host says the commit is durable. Commits made
  through `in_tx` are the caller's, and the caller's commit path is already Cayce's. With a bounded
  RPO the hook returns at the local commit; with RPO = 0 it waits for the shipper.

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
| TP-004 (Snorri acceptance) | Rewritten around the shared handle plus `SqlQueues` | 2 |
| Read schema (`fw_read_v1`) contract | Part of the new TD, with its golden test | 1 |
| S3 durability for tenant databases, including the H5 RPO | Cayce's ADR, in the Cayce repository | 3 |
| Snorri CONTRACT-003, CONTRACT-005, architecture | Updated by Snorri | 2 |

### 6.1 Snorri's profile under ADR-025

ADR-025 open question 2 proposes this Snorri profile:

- families: `Upsert`, `ItemMutation`, `ClaimedWorkCommit`, `IndexQuery`, `ProjectionQuery`
- features: `TypedPayloadSchema`, `SecondaryIndexes`, `DynamicGates`

Under this plan, and only if open item 8 resolves in favour of Snorri-owned tables, Snorri needs
**core, `Upsert`, and `DynamicGates`** only. The rest exist because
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

**Step 1 result (2026-11-13), from reading the code with `patch --dry-run`. Nothing was built or
tested.**

- **None of the six listed fixes is in 0.8.3.** The vendor tree stays. Each finding cites the 0.8.3
  code:
  - `wal_autocheckpoint`: the threshold is hard-coded at 1000 (`storage/wal.rs:4845`), and the
    pragma is silently ignored.
  - Checkpoint order: checkpoint still sorts by frame id (`storage/wal.rs:5005`).
  - Evictable-page count: no recount after commit.
  - Freed pages: not zeroed.
  - Partial-index `UPDATE`: still evaluates the new key unconditionally. This one is from reading the
    code; the regression test was not run.
  - Rollback: the binding still issues `ROLLBACK` unconditionally (`turso/src/connection.rs:101`).
    0.8.3 also adds a second copy of that path, `maybe_handle_dangling_tx_without_operation_guard`,
    which needs the same guard.
- **The patches carry undocumented changes.**
  - Selective page-cache invalidation in `begin_read_tx`: a real change, still needed.
  - `FIREWEED_PROJECTION_IO_TRACE`: a diagnostic.
  - `Row::into_values()`: an API Fireweed calls.
  - Register-copy buffer reuse: the `Copy` half has landed upstream; the `Variable` half has not.
- **The patches do not apply cleanly.** Six core hunks fail and need a hand rebase (page cache,
  checkpoint order, trace, `Copy`). Two hunks that do apply would break the build: the trace field
  and a test calling the removed `copy_register_range`. The manifest trims must keep `num-traits`
  (used unconditionally in 0.8.3), and keep `uncased` if `fts` is ever enabled.
- **Re-vendor plan.** Rebase every remaining fix onto 0.8.3, including selective invalidation and the
  `Variable` half. Guard both dangling-transaction paths. Keep the optional sync SDK and
  `into_values`. Drop the landed `Copy` half. Decide whether the trace is still wanted. Document all
  of it in `FIREWEED.md`. Then run:
  - the native page-cache, WAL, and pager tests;
  - `checkpoint_policy.rs`, `checkpoint_locality.rs`, `freelist_wal.rs`, and
    `partial_index_updates_skip_keys_outside_the_predicate`.

**Spike check (2026-11-14, §1.6).** The storage spike reproduced the ignored `wal_autocheckpoint` in
0.8.3. The partial-index `UPDATE` and unconditional-`ROLLBACK` bugs did not reproduce in the one
pattern tried for each, which does not overturn the code reading above. `tursodb` 0.8.3 missed B1 by
0.25 s and failed B2 (344 s), and a WAL shipper does not work on its files.

**Turso is the working engine (§1.7).** The re-vendor goes ahead in Phase 0, and the vendored base
also carries the upstream work for the §1.7 gaps until each lands upstream: checkpoint shipping,
reporting a restore that stops early, the MVCC index comparison cost, checkpoint stalls, the group
commit hook (#9512), and exposing `durable_storage` in the `turso` crate. Each fix goes upstream as a
PR, recorded in `FIREWEED.md`.

**Scope note.** Under §1.5 the queue crate does not depend on Turso. The vendored Turso matters to the
Turso handle implementation (Cayce's) and to the object-log implementation, not to
`fireweed-sql-queue`.

---

## Part 8 — Risks and open questions

| Risk or question | Impact | Mitigation or owner |
|---|---|---|
| §1.4 time conflict unresolved | Snorri cannot adopt without breaking CONTRACT-005 | Owner decision in ADR-025 before Phase 1 ends |
| The in-transaction extension drifts from provider semantics | Different results in and out of a transaction | Conformance runs every core scenario both ways |
| Snorri SQL holds the writer too long | Queue operations stall behind it | Snorri's responsibility; the hold time is recorded per transaction in the harness |
| Snorri writes `fw_` tables | Broken queue invariants | Test-build checker; Turso has no authorizer hook for hard enforcement |
| One writer per database caps a hot shard | The 100k/s target needs about 5–8 busy shards | Snorri hashes instances across shards; P2 measures scaling |
| A long write blocks claims on the single writer | One claim waited about 2.3 s behind an unchunked 500k-row `UPDATE` in the spike | Chunked multi-item writes (§3.5a); B4 target ≤ 100 ms |
| Engine maturity on the features in §3.6 | Correctness or speed surprises | Conformance and P1–P3 on every engine upgrade; Turso failed B2 in the spike |
| S3 durability is not in Phase 1 | Snorri on local disk only until Cayce's Phase 3 work lands | Same as Snorri today with the local backends |
| H5: acknowledged commits not yet in S3 | Machine loss loses acknowledged work inside the RPO, and effects may repeat after restore | Owner sets the RPO (open item 9); Part 5 gives the options |
| Read-schema drift breaks Cayce's UI | UI errors after a Fireweed upgrade | Versioned views, golden test, deprecation window (§3.4a) |
| The recipient table is hot for writes and UI reads at once | UI queries slow the writer, or claims slow the UI | UI reads use reader connections on WAL snapshots; B4 measures it |
| The handle spike finds Durable Objects offer only H1 | Snorri's commit becomes optimistic read-then-guarded-batch; the in-transaction extension becomes statement plans | Phase 1a is H1-only already; §1.5 gives the H1 shapes; B2 measures guard and retry cost |
| API-006 revision 2 still has blocking review findings: cohort-deadline semantics, lost-response state, the metrics observation rule, harness reopen and clock sharing, and missing change-table entries | The request and response types and the conformance harness this plan builds on will change | Phase 1a starts only on an accepted API-006; until then, spike work tracks the interface session's branch |
| Two queue implementations over Turso coexist until Phase 5 | Confusion over which one is "the Turso implementation" | Distinct crate names; ADR-025's implementation table lists both |

**Open questions**
1. Option A or B for time (§1.4)?
2. Does ADR-025 drop `ClaimedWorkCommit`, `IndexQuery`, and `ProjectionQuery` from the roadmap if
   Snorri no longer needs them (§6.1)?
3. Should Snorri's effects and timers be Fireweed queues (§2.1), or its own tables with plain due-time
   indexes?
4. Snorri TD-012 handle story. Is the handle the shared SQLite handle (§1.5), or a connection or pool
   that Cayce hands out? Who orders migrations across Snorri and Fireweed? Does TD-012 say anything about
   time sources? That session was not reachable from this host, so these are unconfirmed.
5. The owner calls Fireweed "an optimized interface that treats a set of tables as a priority queue".
   This plan keeps queue state in Fireweed's own `fw_items`, with the recipient rows in an embedder
   table joined by `item_id`. Should Fireweed instead run its queue over an embedder-defined table,
   such as the recipient table itself? The B2 and B3 gates measure the join design; the alternative
   needs its own spike.
6. **Handle capability (depends on the handle spike).** Does the shared handle offer interactive
   transactions (H2) on every engine, or only atomic statement batches (H1) on Durable Objects? The
   answer decides the form of the Phase 1b extension (`in_tx` or statement plans), and whether Snorri's
   transition commit is interactive or optimistic with guarded entries (§1.5). Phase 1b and Phase 2
   wait for it. Phase 1a does not.

   **Spike answer (§1.6).** SQLite and Turso offer H2. Durable Objects offer H1 only, and only when
   the batch runs as code inside the object; an async `transactionSync` callback is silently
   non-atomic. Durable Objects also failed B1 and B2. **Remaining question:** are Durable Objects
   still a handle target? If yes, Phase 1b ships statement plans as the portable form, with `in_tx`
   on H2 handles. If no, Phase 1b ships `in_tx` alone.
7. **Neutral handle crate (owner's call).** Snorri's TD-012 R1/R2 forbid Fireweed types in Snorri's
   public API, so the shared handle type cannot be defined by Fireweed. Should it live in Cayce's
   hosting library, or in a small standalone handle crate that Snorri, Fireweed, and Cayce all depend
   on (§1.1)?
8. **Snorri-owned tables or Fireweed commit groups (owner's call).** The owner's principle ("anything
   that does not need the queue interface uses the database directly") puts Snorri's instance state,
   audit, and ledgers in Snorri tables (Part 2). Snorri's TD-011 gives Snorri no tables, only views
   over Fireweed's read schema, with every Snorri write a Fireweed commit group.
   - **If TD-011 holds:** Fireweed must provide an atomic multi-operation commit group with item data
     rich enough for Snorri's state. The §6.1 profile reduction is void, and the in-transaction
     extension may be unnecessary.
   - **If the principle holds:** TD-011 changes, and Part 2 stands.

   **Record so far.** TD-011 revision 2 (2026-11-10, Snorri main) records owner decisions that are
   older than the principle, which does not name TD-011:
   - **D1:** "Workflow instance heads are work items, and the body is the state. No state collection
     holds instance state." This follows Cayce's approved "no separately persisted workflow head"
     design.
   - **D10:** durable history beyond a bounded audit trail waits for the Fireweed change feed, with no
     second history store.
   - **§2.17:** every current Snorri side record is mapped to a Fireweed replacement or deleted.

   **Snorri's reading.** Most of Part 2's tables do benefit from the queue interface under TD-011:
   - instances are the claimable work;
   - inputs and the effect and await ledgers are consumed atomically with a transition (TD-011 §2.5,
     §2.7, §2.8);
   - replay is covered by Fireweed request ids.

   The strongest candidate for direct database use is the audit and history trail (D10), which needs
   neither a claim nor atomicity with a transition. That matches the "LOG" workload in Snorri's
   storage-needs §B13.

   **A middle option for the owner:** keep TD-011's D1 (state in item bodies, commit groups), and move
   only audit and history to plain tables (amending D10).

   Phase 1a (core queue operations) is unaffected either way. Phase 1b and Phase 2 wait for this
   answer.
9. **H5: RPO for acknowledged commits.** **Owner requirement (2026-11-14):** for action execution with
   side effects, zero loss of acknowledged commits, or a separate idempotent execution layer.
   **Working answer:** RPO = 0 at commit, through Turso MVCC's `DurableStorage` (§1.7, Part 5). The
   spike measured the cost on B2 (+17% to +64%). Actions still run at least once, because a worker can
   crash after acting and before finalizing. Effects therefore still need an idempotency key derived
   from the durable intent, plus a durable "started" record and reconciliation for targets that
   cannot deduplicate. Open: checkpoint shipping (§1.7 gap 1) before RPO = 0 holds across checkpoints.
10. **Engine.** **Owner direction (2026-11-14):** invest in Turso, which is Rust and open source, and
    close gaps upstream; no Go runtime and no Litestream. Working engine: Turso MVCC with an
    S3-backed `DurableStorage` (§1.7). **Open:** whether Turso MVCC can reach the B1 and B2 targets
    after the upstream fixes. On tmpfs it is 2.7× slower than SQLite, and its projected 5M B2 (about
    640 s) misses the 5-minute target and only just meets the 10-minute floor. SQLite stays the
    comparison arm in every gate run.

## Proposed beads (not filed)

| Phase | Bead |
|---|---|
| 0 | Write the queue implementation ADR. Raise the §1.4 time decision (options A or C) and open items 7 and 8 with the owner. Re-vendor Turso on 0.8.3 (Part 7). Upstream work for the §1.7 gaps, starting with checkpoint shipping and the MVCC index comparison cost. Send API-006's missing limit for `update`, `set_gates`, and `purge` (§3.5a) to the interface session. |
| 1a | Crate skeleton over the Turso MVCC stand-in handle (SQLite as comparison arm), with an H1-only mode. Schema and migration. Read-schema views and golden test. Push and upsert. Claim with lazy expiry, and its query-plan test. Lease operations. Update, gates, and purge, capped per §3.5a. Reads and discovery. Conformance, including the H1-only run. P and B benchmark report against the object-log baseline and the §1.6 spike. |
| 1b | After the handle spike: the extension (`in_tx` or statement plans); move to the shared handle interface; Snorri example; conformance through the extension. |
| 3 | Fireweed commit hook for Cayce's S3 hosting. |
| 4 | Each feature and family, as a consumer needs it. |
| 5 | Server default decision; object-log implementation retirement decision. |
