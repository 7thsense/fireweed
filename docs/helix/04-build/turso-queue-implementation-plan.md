---
ddx:
  id: build-turso-queue-implementation-plan
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
  links:
    - {kind: informed_by, to: adr-data-plane-interface-implementation-boundary}
    - {kind: informed_by, to: api-data-plane-dsl}
  status: draft
---

# Build Plan: The Local Engine (Turso MVCC with an S3 Log) behind Fireweed's Data-Plane Interface

> **Update (2026-12-01): Turso only.** The owner dropped the SQLite arm
> (ADR-027 D67): the local executor runs on Turso, a `Session` implements
> `fireweed_dsl::Engine`, a program that names no durability asks for
> `durable`, and refusals are `NotOwner` and `RetryLater`. The SQLite figures
> below are the comparison that arm gave. See
> [the interface simplification plan](interface-simplification-plan.md).
>
> **Status (2026-11-30): ported to API-008.** `crates/fireweed-dsl-local` is the
> local executor for the data-plane DSL (API-008): the PostgreSQL executor's
> functions (`apply_schema`, `get_schema`, `execute`, `execute_batch`,
> `sweep`) over one SQLite or Turso MVCC database per space, with no
> interpreter and no rows held in the process (ADR-027 D33). Each statement
> lowers to a few index-driven SQL statements in the space's single-writer
> transaction (ADR-027 §4). The shipping layer carried over unchanged: the S3
> log, page deltas, restore, takeover and the epoch fence (`ship.rs`, `s3.rs`).
>
> - **Same suite.** `crates/fireweed-dsl-conformance` holds the PostgreSQL
>   executor's tests as backend-neutral cases, plus cases for types,
>   aggregates and percentiles, body paths, the sweep and descending
>   priority: 25 cases. PostgreSQL 18.7 passes all 25 (and its two
>   PostgreSQL-only checks); SQLite, Turso and Turso with shipping pass all
>   25 each. Every local statement's plan is read, and a statement that reads
>   a whole object table fails the index checks.
> - **Local checks.** `tests/engine.rs` (7): a held space refuses a second
>   engine, tracked commits survive a reopen, durable commits survive loss of
>   local storage through bases and deltas across three owners, a clean
>   handover keeps tracked commits, the epoch fence, a lower epoch is refused,
>   and held shipping reports `tracked` then backpressure. `tests/s3.rs` (2)
>   passes against MinIO.
> - **Layout differences from PostgreSQL** (`ddl.rs`): timestamps are integer
>   microseconds; a queue's claim index is the partial
>   `(due_at, priority, id) WHERE state IN ('pending', 'leased')`, which
>   Turso's planner uses when the claim names it (this first used a
>   `claim_at` column under a full index, since dropped); an indexed `text_set` has a side
>   table of `(value, id)`. Every row a statement writes takes that
>   statement's version, so a key's versions still never repeat.
> - **Throughput** (`examples/throughput.rs`, since replaced by
>   `scripts/perf/run.sh`; tmpfs, 100,000 items, batches
>   of 100, claim then settle plus an audit row per item): SQLite 14,332
>   items/s; Turso 3,648; Turso with shipping 3,421 tracked and 3,567 with
>   durable claims. The interpreter engine below measured 5,068 (Turso), about
>   3,300–3,500 (shipping) and durable claims at 39–43% of tracked. Turso's
>   time goes to its in-memory MVCC index (`SortableIndexKey::compare`).
>
> The sections below describe the interpreter-era engine (API-006 revision
> 7, last qualified at `e14d2d2e`); its shipping design still holds.

> **Status (2026-11-15).** ADR-025 makes Fireweed the complete data-plane storage API for
> Snorri and Cayce: queues and tables behind one `DataPlane` interface (API-006 revision 7). PostgreSQL is the first full implementation and defines the semantics. This plan is
> the later **local engine**: Turso MVCC on NVMe with S3 in the commit path, behind the same
> interface, passing the same conformance suite and the differential test against Postgres (ADR-025
> migration step 5). Turso is the owner's choice (Rust, open source, gaps closed upstream; no Go).
> SQLite is the comparison arm.
>
> **Implementation (2026-11-16).** Crate `fireweed-local` (now `fireweed-dsl-local`) implemented
> phase L1 and a first increment of L3: see "Status" at the start of Part 4.
>
> Earlier drafts planned a queue library over a shared SQL handle, with Snorri using Turso directly.
> Those sections were removed on 2026-11-15 and remain in git history (commit d0e46c55). The
> surviving sections keep their numbers because ADR-025 cites §1.4 and §3.8.

## Scope

1. **Storage design.** One Turso MVCC database per space, with queue state in tables as the system of
   record (§3.4), the claim statement (§3.5), and chunked multi-item writes (§3.5a). Tables, including
   sequenced tables for history and event feeds, follow in the order the conformance suite needs them
   (Part 4).
2. **Durability and ownership.** Niflheim's write modes per request, an S3 log through Turso's
   `DurableStorage` (§5.1), and ownership epochs supplied by the embedder's control plane (§5.2).
3. **Speed gates B1 to B4** (§3.8), which apply to this engine only (ADR-025 D9).
4. **DSL coverage.** Every Snorri DSL construct can be implemented on `DataPlane` (Part 2).
5. **The Turso dependency** and upstream work on the gaps the spike found (§1.7, Part 7).

Out of scope: the interface itself (ADR-025, API-006), the Postgres implementation (ADR-025 step 3),
Snorri and Cayce adopting the interface (step 4), and moving data from Postgres to the local engine,
which is not needed (owner, 2026-11-15).

## Responsibilities

| Who | Owns |
|---|---|
| Embedder's control plane (Snorri or Cayce, on Postgres) | Space placement and ownership epochs; deciding when a space moves; parking a poison item before `max_attempts` if it wants to |
| Local engine | Storage; bounding redelivery with `max_attempts` (ADR-025 D17); acknowledging each request at its write mode; enforcing the ownership epoch it was given; stopping when S3 shows a newer owner |
| Cayce hosting | Machines, NVMe placement, the S3 bucket |

## Stack context

| Component | Role |
|---|---|
| Cayce | Customer-facing endpoint: mail and event connectors, UI. Hosts tenant spaces. |
| Snorri | Workflow engine: workflow execution and actions. |
| Fireweed | The data-plane storage API for Snorri and Cayce. Postgres implementation first; this local engine later. |
| Niflheim | The tenant's analytic data plane. Its write modes are the model for §5.1. |
| Postgres | Control plane and orchestration, including space ownership (§5.2). Also the first Fireweed implementation. |

One machine hosts several spaces. A space is one workflow or one campaign (ADR-025 D13).

---

## Part 1 — Background and spikes

### 1.4 Time

Decided in ADR-025. A claim takes an optional `eligibility_time`, and lease time always comes from
the implementation's time authority. This section earlier compared three options: A (explicit claim
times), B (Snorri changes CONTRACT-005), and C (one clock with two readings). ADR-025's alternatives
table cites them. The local engine evaluates lease expiry lazily against the time authority (§3.4).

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

**What this changed in the plan**
- B1–B4 use the numbers above as the baseline to beat or hold (§3.8).
- Multi-item writes are chunked (§3.5a), and B4 gets a target.
- Durable Objects are not scheduled (ADR-025 D9); their results are kept as a record.

### 1.7 Turso MVCC spike: S3 inside the commit (2026-11-14)

**Question.** Can Turso acknowledge a commit only after it is stored in S3, in process and in Rust,
and what does that cost?

**Mechanism.** `turso_core` 0.8.3 has a pluggable `DurableStorage` trait for MVCC mode. Its
`on_log_write_complete` returns a completion that must finish before the commit is published; Turso's
own server uses it to wait for S3. The spike wraps the stock storage: it captures each commit's
logical-log frame in `log_tx`, uploads it in `on_log_write_complete` (or buffers it there and uploads
in `sync`), and completes the commit only after the PUT succeeds. A failed PUT fails the commit, and
every later commit fails, so `sync` can never acknowledge an unstored prefix (issue #9512).

**Harness.** Standalone crate `spikes/turso-mvcc-s3/` (removed after commit 41a6adf4;
`git checkout 41a6adf4 -- spikes/turso-mvcc-s3` restores it): the §3.4 `fw_items` schema with its three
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

## Part 2 — The Snorri DSL on this model

Owner requirement (2026-11-15): the Snorri DSL must be fully implementable on this model. The check
below maps each DSL construct (Snorri `dsl-language-reference.md`, main as of 2026-10-15, with
`storage-needs-first.md` and `storage-decision-packet.md` of 2026-11-13) onto API-006 revision 7. Newer
DSL work that has not been pushed is not covered.

**Result.** Every construct can be implemented, and none needs a new storage shape. One gap is real
(a guard-only operation). Three fits are awkward enough to justify small additions. On the local
engine, constructs that span spaces become per-space loops.

| DSL construct | `DataPlane` shapes and operations | Fit |
|---|---|---|
| Workflow id and version, compiled artifact | A table row keyed by digest (no blobs, ADR-025 D16) | Fits |
| `state_schema`, `update_state` | JSON item body; `FinalizeEntry.patch` | Fits |
| Transition atomicity (state, effects, consumed inputs, wake time) | One group commit: Finalize the instance (token and `expected_item_version`), Enqueue effects, Mutate events and counters | Fits within one space |
| `entry` (manual, api, list, audience) | Bulk Enqueue keyed by (run, subject) with `KeyConflict::Duplicate`; chunk state in a table | Pattern; dedupe lasts as long as key retention |
| `entry` on an event | Event item keyed by provider id; a group that finalizes the event and enqueues the instance | Fits when the event is routed to the subject's space |
| `entry` on a schedule | A recurring item whose `Rearm` enqueues each tick; Snorri computes cron times | Pattern; `Recurrence` is missing from the `snorri` profile |
| `gate`, `suppression` | Predicates in WASM; the rows they read are checked at commit by `WriteOp::Assert` | Fits (Assert added in revision 7); suppression reasons use the `AddOnly` merge rule |
| `wait` | `Rearm` on a recurring queue, which charges no attempt (conformance DSL-2); priority = due time | Pattern; see addition 3 |
| `await_external_event` | Indexed `awaits` set (`SetAdd`, `SetRemove`); routing by a declared read with `Contains`; wake by `Mutate` | Pattern; see gap 3 |
| Event arrives before its wait | Each side's group carries a `Mutate` with `expect {0,0}` on the other's record | Pattern; one linearization point, so no recheck loop |
| One correlation key, many waiters | Chunked `Mutate` with `run` as the access term | Pattern; not atomic across spaces |
| `emit_effect`, `send_email`, `request_subject_mutation` | Effect items; the intent commit is `Durable` (§5.1); receipt finalizes the effect and wakes the instance in one group; a handler idempotency table | Fits |
| Per-node `retry_policy`, `timeout_policy` | Snorri computes `Retry { at }` and checks `attempt_count` | Pattern; `QueueSpec` backoff is per queue, not per node |
| `branch_on_result`, `observes` (fan-in) | Result patched into the body; a counter decrement plus a filtered `Mutate` that reschedules at zero | Pattern |
| `hubspot_branch` cohort assignment | A declared field or completion code, read by aggregate | Fits |
| `exit` | Finalize `Complete { code }`; terminal retention | Fits |
| Pause, cancel, archive | Claim filter on open runs; chunked `Mutate` | Fits, per space |
| Fencing and poison items | Lease token plus version; `max_attempts` bounds redelivery at expiry; `attempt_count` in every claim | Fits; Snorri may park sooner |
| Rate caps | Table row plus a `Mutate` filtered on `count < limit` | Fits per contact; a per-account cap spans spaces |
| Migrating running instances to a new version | Chunked `Mutate` on (workflow, node), or claim and recompute | Pattern |
| Counts, visibility, history | Aggregate declared reads; body `Append keep_last: 16`; history and outbox as sequenced tables read from a cursor (ADR-025 D16) | Fits |

**Status of the additions this check proposed** (interface revision 7). The guard-only operation is
implemented as `WriteOp::Assert`, which never bumps a version. Three remain open in ADR-025:

1. **Claim scan starvation** (open question 26). The claim scan budget counts gated and not-yet-due
   items, and claim order is priority only, so sleeping instances at the head of a queue can starve
   claims. The workaround is priority = due time. The local engine's claim (§3.5) already indexes
   ready rows apart from leased ones, so a due-time-first order is cheap here.
2. **One action per `Mutate`** (open question 27). A wake needs three operations on one key; the
   proposal is `Action::Seq(Vec<Action>)`.
3. **Non-charging reschedule** (open question 28). Drafted as "use `Rearm` on a recurring queue";
   conformance DSL-2 shows `Rearm` charges no attempts.

The conformance suite now runs the DSL as scenario tests DSL-1 to DSL-14; the local engine runs them
in Phase L1.

**What the local engine adds to the check.** The patterns above are atomic only inside one space,
and a space has one writer. A space is one workflow or one campaign (ADR-025 D13), so everything a
workflow's transitions touch commits atomically. Records scoped wider than a workflow (suppression
by address, per-account rate caps, event routing across workflows) need a per-space loop with
idempotent keys; ADR-025 open question 25 decides where they live. The race guards cost nothing
extra on a single writer.

**Without a migration path** (owner, 2026-11-15), spaces start on the engine they will keep. Workflows
that wait for months then stay on Postgres until they finish.

---

## Part 3 — Engine design

One Turso MVCC database per space. Queue state lives in tables, which are the system of record; there
is no command log. Each space has one group-commit writer.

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

Base tables are private and may change in any release. Consumers read through API-006's declared
reads only.

**Lazy expiry** (API-006 revision 7, time-driven transitions; ADR-025 D17). A lease has expired when
`lease_expires_at <= now`. An expired row with `attempt_count < max_attempts` reads as Pending and is
claimable. An expired row with `attempt_count >= max_attempts` reads as Failed, with code
`attempts-exhausted` and `terminal_at = lease_expires_at`, and is not claimable. Expiry charges
nothing (each claim already charged its attempt) and does not change `item_version`. Reads and
metrics apply the same rule in SQL, and write transactions materialize such rows opportunistically
without a version bump. A Pending row at its limit (for example, after `release`) stays claimable; a
`retry` finalize at the limit fails it as before. Terminal rows past retention are invisible to reads and deleted opportunistically, at
most 64 per write transaction.

### 3.5 Claim statement

```sql
UPDATE fw_items
   SET state = 1, lease_token_hash = ?lh, lease_expires_at = ?exp, worker_id = ?w,
       attempt_count = attempt_count + 1, item_version = item_version + 1, updated_at = ?now
 WHERE item_id IN (
   SELECT item_id FROM fw_items
    WHERE tenant_id = ?t AND queue_id = ?q
      AND (state = 0 OR (state = 1 AND lease_expires_at <= ?now
                             AND attempt_count < max_attempts))
      AND (not_before IS NULL OR not_before <= ?eligible_at)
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
the claim stays a single statement. The gate clause is always present.
`RETURNING` order is not guaranteed, so rows are sorted in Rust.

**Validation.** The spike (§1.6) confirmed that `UPDATE … RETURNING` with a `UNION ALL` subquery runs
on Durable Objects, and B2 passed on SQLite. Neither run used this exact statement with gates and lazy
expiry. Phase L1 validates the full statement on Turso MVCC and SQLite before
building on it:
- `EXPLAIN QUERY PLAN` shows both `UNION ALL` branches using `fw_items_ready` and `fw_items_leased`,
  with no full scan of `fw_items`. A test asserts this.
- Conformance covers ordering, gates, lazy expiry (expired at equality), and attempt charging through
  this statement.
- P3 and B2 measure it at 1M and 5M items.
- An expired lease whose attempts are used up is not claimed; it reads as Failed
  (`attempts-exhausted`, conformance LEASE-MAX). The limit applies only to the expired-lease branch,
  so a Pending item at its limit is still claimable.

### 3.5a Chunked multi-item writes

There is one writer per database, so a write transaction blocks every claim until it commits. In
the spike, one claim waited about 2.3 s behind an unchunked 500,000-row `UPDATE` (§1.6). Every
multi-item write is therefore bounded.

- **Requests.** The engine sets API-006 revision 7's limits: `max_entries_per_commit` and
  `max_claim_batch_size` (proposed default: 5,000 each), and `max_writer_scan_rows` and
  `max_selector_affected` for `Where` mutations. A larger request fails with `BatchTooLarge`, or runs
  as API-006 chunk steps. Revision 5 closed the earlier gap (no limit for `update`, `set_gates`, and
  `purge`).
- **Bulk changes** (B3: select by SQL predicate, then reschedule or gate) are a sequence of bounded
  calls. Each chunk is its own atomic unit with its own request id. A bulk change is not atomic as a
  whole; a crash leaves a prefix applied, and re-running the selection finishes the rest.
- **Opportunistic cleanup** stays at 64 terminal rows per write transaction (§3.4).
- **Chunk size.** At the spike's B3 rate (about 4.6 µs per row), 5,000 rows hold the writer for
  about 23 ms. Phase L2 measures the size against B4 and records it in the engine's options.

### 3.6 SQL features this depends on

Each is a conformance case on Turso MVCC and on the SQLite arm:

- `UPDATE … WHERE … IN (SELECT … UNION ALL … ORDER BY … LIMIT …) RETURNING`
- partial indexes whose predicate changes under `UPDATE` (Fireweed's vendored Turso patch fixes a
  bug in this path; Part 7)
- `INSERT … ON CONFLICT`, and `INSERT … SELECT … FROM json_each(?)`
- statements guarded by `EXISTS` and `NOT EXISTS` subqueries

Multi-item inputs go in as one JSON parameter read with `json_each(?)`, not as an expanded parameter
list.

### 3.7 Conformance and checks

- **The ADR-025 suite** (`fireweed-interface-conformance`) against the engine, through `DataPlane`
  only.
- **The differential test** against the Postgres implementation, once Postgres passes the suite.
- **DSL scenarios** DSL-1 to DSL-14 from the suite (Part 2).
- **Peer.** The suite's `Peer` hook opens a second instance on the same storage; the engine answers
  `SpaceBusy` on one host, and `InstanceSuperseded` once fenced by a higher epoch (§5.2).
- **Crash.** Kill the process after a `Tracked` acknowledgement: the commit is present after reopen.
  Kill it before the acknowledgement: the commit is absent or whole, never partial.
  `FireAndForget` commits may be absent. `Durable` restore tests are in Phase L3.

### 3.8 Performance gates

These gates apply to the local engine only (ADR-025 D9). The harness runs Snorri's transition commit as
one `DataPlane` group commit (a queue finalize plus Snorri's table writes), with Snorri-sized payloads
(state head of about 400 B, audit of about 1 KB, one continuation per transition) on the host Snorri used for its shard sweep.

| Gate | Target | Floor (below this, no consumer moves from Postgres to the local engine without an owner decision) |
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
On Turso MVCC (§1.7, tmpfs, 1M rows, local durability) B1 took 27.2 s and B2 97.2 s; the projected
5M B2 of about 640 s misses the target and only just meets the floor (Part 8, risks). Phase L2 must
reach the gates with the full API-006 semantics the spikes did not implement (request records,
gates, lazy expiry, declared reads). Chunking will make B3 slower than the spike's 2.3 s; the 30 s
target leaves room for that. The gate report shows the baseline, both spikes, and the engine side by
side, with the machine specification, and runs on the Linux host Snorri used, not the macOS machine
of §1.6.

**Durability and space-count gates (Phase L3).** Requested by the interface session for Snorri's
proposal of one space per (run, shard), about 1,024 spaces per fleet (16 runs × 64 shards).

| Gate | Measures | Target | Floor |
|---|---|---|---|
| B5: B2 with `Durable` claims and `Tracked` transitions | Throughput, and claim p50/p99, at ship intervals of 10, 50 and 100 ms, with S3 latency at local MinIO and +10 ms and +40 ms injected (the §1.7 arms) | ≥ 80% of B2 at `Tracked` | B2's floor |
| B6: 1,024 spaces on the fleet's machines, 5% active | Per idle space: memory, open files, threads, S3 requests per second. Per active space: fsyncs/s and PUTs/s. Takeover: time to open a space at a higher epoch and restore it, at 10 MB, 100 MB and 1 GB of state | Idle space: 0 S3 requests/s, ≤ 4 MB, ≤ 3 open files, no thread of its own. Takeover of a 100 MB space ≤ 5 s | Takeover ≤ 30 s |

B5 matters because a `Durable` claim waits for its own frame and every earlier frame, so it also makes
the `Tracked` transitions before it durable (§5.1). Only the figure with every commit waiting for S3
exists so far: +17% to +64% on B2 (§1.7). In the mix, each claim batch waits about one ship interval
plus one PUT, and the writer keeps committing transitions meanwhile, so throughput should stay close
to `Tracked`. Claim latency rises by roughly the ship interval plus the PUT time. None of this is
measured yet.

**Harness commands (§3.8).** Build `fireweed-cli` in release mode (`cargo build --release -p fireweed-cli`), then run:

- **B1/B2 (multi-space aggregate fill & pass, one space per core):**
  `SPACES=auto ITEMS=100000 scripts/perf/run.sh turso "turso-ship SHIP_MS=10 PUT_DELAY_MS=0"`
  (or directly `python3 scripts/perf/queue.py --fireweed target/release/fireweed --config scripts/perf/configs/turso.yaml --spaces auto --items 100000`).
- **B5 (durable claims across ship intervals & PUT delays):**
  `CLAIMS="tracked durable" SPACES=auto scripts/perf/run.sh "turso-ship SHIP_MS=10 PUT_DELAY_MS=0" "turso-ship SHIP_MS=10 PUT_DELAY_MS=40" "turso-ship SHIP_MS=100 PUT_DELAY_MS=0" "turso-ship SHIP_MS=100 PUT_DELAY_MS=40"`
- **B3/B4 (indexed bulk change + concurrent claim p99), P3 (steady-state claim p99), and B6 (multi-space idle RSS & epoch takeover):**
  `python3 scripts/perf/gates.py --header && python3 scripts/perf/gates.py --gate all --fireweed target/release/fireweed --config scripts/perf/configs/turso-ship.yaml --set SHIP_MS=10 --set PUT_DELAY_MS=0`

**Measurements (2026-12-09, macOS Apple Silicon 24-thread NVMe, release build, §3.8 400 B body + 1 KB audit, off-commit `Passive` checkpointing):**

| Gate / run | Config | Fill (items/s) | Pass (items/s) | Claim p50 / p99 | Settle p50 / p99 | DB / Ship B/item |
|---|---|---|---|---|---|---|
| B1/B2 (500k, 24 spaces) | `turso` (`tracked`) | 148,429 (5M ≈ 34 s) | 53,459 (5M ≈ 94 s) | 5.54 / 14.79 ms | 5.45 / 14.71 ms | 2,358 / 0 |
| B1/B2 (500k, 24 spaces) | `turso-ship` (`SHIP_MS=10`, `+0 ms`) | 134,854 (5M ≈ 37 s) | 34,086 (5M ≈ 147 s) | 22.42 / 154.43 ms | 23.16 / 158.76 ms | 2,674 / 5,738 |
| B5 (100k, 8 spaces) | `turso-ship` (`SHIP_MS=10`, `+0 ms`) `tracked` / `durable` (8w) | 154,021 / 146,805 | 28,175 / 27,206 (96.6%) | 141.6 / 386.0 ms (`durable`) | 55.6 / 243.8 ms | 2,056 / 6,037 |
| B5 (100k, 8 spaces) | `turso-ship` (`SHIP_MS=10`, `+40 ms`) `tracked` / `durable` (8w) | 154,084 / 160,681 | 42,546 / 31,499 (74.0%) | 132.2 / 337.9 ms (`durable`) | 19.6 / 148.1 ms | 2,063 / 5,997 |
| B5 (100k, 8 spaces) | `turso-ship` (`SHIP_MS=100`, `+40 ms`) `tracked` / `durable` (8w) | 152,323 / 150,648 | 50,276 / 31,836 (63.3%) | 133.6 / 340.9 ms (`durable`) | 20.4 / 131.0 ms | 2,064 / 6,003 |
| B3 / B4 / P3 / B6 (20k / 16 spaces) | `turso-ship` (`SHIP_MS=10`, `+0 ms`) | B3: 36,105/s | B4 p99: 28.9 ms | P3 p50/p99: 4.87 / 10.02 ms | B6 takeover: 23.6 ms | B6 idle: 7.75 MB/sp |

All B1, B2, B3, B4, and P3 figures exceed the §3.8 targets on this NVMe host (formal Linux NVMe + real S3 sign-off for B5's ≥ 80% tracked ratio across all four arms remains tracked in `fireweed-3f67a845`, as local APFS `DirLogStore` `fsync`s contend with local DB `fsync`s at high durable PUT rates).

**What is known or derivable about B6 now**
- **Idle S3 requests are zero by design.** The engine ships only when it has frames, and ownership is
  the control plane's, so there is no heartbeat to S3. Opening a space costs one takeover-record PUT
  plus the restore reads.
- **Active S3 cost scales with active spaces × ship rate, not with data volume.** Each space ships to
  its own prefix, because fencing uses per-space conditional keys. At 100 ms, 1,024 active spaces
  make about 10,240 PUTs/s. At S3 Standard's $0.005 per 1,000 PUTs, that is about $51 per thousand
  seconds, or about $4,400 a day. At 20 ms it is five times that. The per-prefix limit (3,500 PUTs/s)
  is not reached. `Durable` claims force a ship per claim batch, so they set the PUT rate for busy
  spaces. Options if the cost matters: a longer interval for spaces with no waiting `Durable`
  request, or one coalesced data object per machine per interval with a small per-space conditional
  index object. The second still needs one PUT per space and so only halves the bytes, not the
  requests. B6 records the measured rate.
- **Fsyncs scale with active spaces.** Each active space fsyncs its own log once per batch. On the
  laptop disk of §1.7 a synchronous write took about 25 ms; a data-centre NVMe with power-loss
  protection is far faster. B6 records fsyncs/s per machine.
- **Writers should be tasks, not threads.** One OS thread per space would mean about 1,024 threads
  per fleet; the engine runs each space's writer as an async task on a shared runtime.
- **Memory and restore time are unmeasured.** The spike's 154 MB high-water mark (§1.7) was one
  1M-row space under load. An idle space holds Turso's page cache plus the MVCC rows since its last
  checkpoint (default threshold about 4 MB of log), so a cap per space is set in L3. Restore reads
  the latest snapshot, lists the space's log prefix, and replays the log since the snapshot, so
  checkpoint shipping (§1.7 gap 1) bounds it.

These targets are estimates. Phases L2 and L3 replace them with measurements.

---

## Part 4 — Phases

ADR-025's migration order puts the local engine at step 5. Before it come the interface (step 1),
the conformance suite with the in-memory reference (step 2), the Postgres implementation (step 3),
and Snorri and Cayce adopting the interface on Postgres (step 4). Steps 1 to 3 are under way on
branch `claude/fireweed-interface-definition-0a54e5`, now at revision 7 with in-memory and
PostgreSQL 16 implementations, DSL scenario tests DSL-1 to DSL-14, and a `Peer` hook that opens a
second instance on the same storage. Phases L0 to L2 depend only on the interface and the suite, so
they can run alongside steps 3 and 4. The differential test needs Postgres to pass the suite first.
The object-log and RESP decisions are ADR-025 step 6, not this plan.

### Status (2026-11-16)

Crate `crates/fireweed-local`, on Turso 0.8.3 from crates.io, implements `DataPlane`. Local commits only,
not pushed.

**L1.** One database per space, one writer per space under a mutex, run on a thread dedicated to that space
(`lane.rs`; concurrent requests queue to it, which keeps the space's MVCC structures hot in one core's
caches), one transaction per write request. The request logic is the shared `fireweed-interface-engine`. A request loads only what it
needs, through indexes, and writes back what changed:

| Request | Loads |
|---|---|
| Claim | A prefix of claim order (pending items, and leased items with an expired lease), widened until the claim is decided |
| Enqueue | The items with the same client keys |
| Finalize, renew, reassign, claim by ids | The lease targets |
| Row writes and gets | Those keys |
| Reads, metrics, discovery, `Where` selections, writes to objects with a `Unique` field | The whole object, for now |

Items are stored as JSON records with indexed columns: state, claim-order priority, lease expiry,
attempt count and client key. The claim index is partial on pending items.

Two Turso 0.8.3 planner gaps shaped the layout; both are upstream candidates:
- With a `(queue, item_id)` key, Turso chose that index for `queue = ? AND ckey = ?` and scanned the
  queue. `item_id` is now the rowid.
- Turso ignores a partial index for `ckey = ?`. The key index is now a plain index.

**Against API-006 revision 8 (draft, 2026-11-16).** Revision 8 makes requests programs in a typed IR.
`fireweed-compiler` lowers them to SQL per backend, and `fireweed-engine` runs the result. This crate
is the revision 7 shape: it interprets requests over loaded records, which revision 8 keeps only for
the memory backend. Two things carry over as the Turso backend:
- the storage layout, one database per space with the claim index;
- the engine's duties: transactions, request time, durability, log shipping, takeover and fencing.

The claim prefix query is the shape revision 8 lowers a `Claim` to. Moving the semantics into SQL
waits for the compiler. That is under way only as the weft extraction, and the interface session has
not started the compiler or the engine crates.

| Conformance run | Passed | Failed | Skipped |
|---|---|---|---|
| Turso MVCC | 137 | 0 | 11 |
| SQLite arm | 137 | 0 | 11 |
| Turso MVCC with shipping (`Durable` declared) | 136 | 0 | 12 |

DSL-1 to DSL-18 pass on every arm. The skips are IDX-2 and REC-4 (harness hooks), SCAN-6, GRP-9,
GRP-13 and COH-1 (cohorts are not declared), DUR-2 (it runs only without `Durable`), DUR-3 to DUR-6
and SHARE-1. The engine's own tests (`tests/engine.rs`, `tests/s3.rs`) cover:

- SHARE-1;
- DUR-3, DUR-5 and DUR-6;
- a clean handover;
- the fence;
- an open below the log's epoch.

DUR-4 (SIGKILL) is not covered yet.

**L3, first increment.** It differs from §5.1 and §5.2 in these ways:

- **Shipping streams the log file.** After each commit the engine queues the byte range the commit
  added to Turso's logical log (`space.db-log`); it reads nothing. It does not wrap `DurableStorage`,
  so Turso is unchanged. A pool of uploader threads (`upload_threads`, default 8) stores each space's
  queue, one put at a time and in order, with at least `interval` between a space's put starts: a
  commit on an idle space ships at once, a busy one about every interval, and a space with a
  `durable` request waiting does not wait out the interval at all. A put streams its frames
  from the log file in chunks (`LogStore::put_if_absent_body`; the directory store and S3 do, a store
  that doesn't gets the bytes in memory). Another space's slow put does not delay a space.
- **The engine runs checkpoints, and an uploader thread ships their image.** Turso's automatic
  checkpoint is off (`mvcc_checkpoint_threshold = -1`). Past a threshold (default 4 MB of log), the
  commit that crossed it:
  1. copies into memory the log bytes still queued (a checkpoint truncates the file they stream
     from);
  2. runs a `TRUNCATE` checkpoint, which in Turso 0.8.3 takes the blocking checkpoint lock: no
     transaction runs during it;
  3. starts a new generation and queues its image, then returns.

  An uploader thread then hashes the database file (a 64-bit hash per page, off the space lock),
  compares it with the image the log holds, and stores the changed pages as a delta (or, once deltas
  outgrow the database, the whole file, copied aside first) as a side object under
  `<space>/img/<epoch>-<generation>-<nonce>`, in parallel with the log objects before it. Only then
  does the log object that references it (`BaseRef` or `DeltaRef`, which also carries the new
  generation's first frames) ship. The next checkpoint waits until a delta has been read from the
  database file. A restore is the latest base reference (or base) plus the deltas and that
  generation's frames, after a continuity check. An image stored before its reference ships is
  unreferenced, and restore ignores it; frames of the new generation are never acknowledged before
  the reference ships. This closes §1.7 gaps 1 and 2 without an upstream change. Turso's
  `experimental_mvcc_passive_checkpoint` would let writers run during a checkpoint, but it leaves the
  WAL non-empty and keeps pre-snapshot frames in the logical log, which this restore recipe (a
  database file plus a log from offset 0) cannot ship.
- **The fence is per space.** A put that finds its sequence taken fences that space only. The
  engine's other spaces keep serving.
- **Each space is granted on its own.** `TursoExecutor::acquire(key, epoch)` records the control
  plane's grant and opens the space at once, so the takeover (and the fence on the old owner) happens
  when the grant does. A request for a space this engine holds no grant for fails with `NotOwner`
  and writes nothing to the log, so a misrouted request can't fence the owner. `release(key)` ships
  what the space committed and closes it alone; its later requests and unfinished `durable` waits
  fail with `NotOwner`, and the engine's other spaces keep serving. `Ownership::All(epoch)` keeps the
  single-engine mode with no control plane: every space at one epoch, taken over at its first
  request.
- **An open keeps local files only when their confirmed record fits the end of the log** (same or
  higher epoch), preserving any unstored tail while this host is still the last owner. Otherwise, or
  without a record, the space folder is atomically renamed under a fresh `set-aside/` path with a
  warning and restored from object storage via a staging folder (ADR-027 §10).
- **`Durable` waits outside the space lock**, so transitions keep committing while a claim waits.
- **MinIO honours `If-None-Match: *`** (tested). Real S3 is not tested.

**Measurements after targeted loading (2026-11-16).** All on tmpfs, so with no fsync cost, and one
run each.

- **B2 without shipping, 100,000 items:** 20 s, or 5,068 items/s. The first increment ran 1,278/s at
  5,000 items and grew quadratically.
- **The checkpoint threshold dominates with shipping.** Turso's default is about 4 MB. At 16 MB the
  in-memory MVCC store grows, and `SortableIndexKey::compare` alone takes 21% of CPU. At 50,000
  items, shipping with `Tracked` claims ran:
  - 804 items/s at 16 MB;
  - 3,870 items/s at 4 MB;
  - 3,659 items/s at 1 MB.

  The default is now 4 MB. At 100,000 items, `Tracked` with shipping ran 3,267–3,539 items/s.
- **`Durable` claims ran at only 39–43% of `Tracked` at 100,000 items.** A `Durable` claim waits
  behind any page delta or base queued before it.
- **Each checkpoint reads and diffs the whole database file.** This costs time in proportion to the
  database's size, and full bases recur once deltas outgrow the database. Upload volume is about
  12 KB per item for this workload.

Fixing the `Durable` and checkpoint costs needs Turso to expose the pages a checkpoint writes (§1.7
gap 1), so the engine can ship them without reading the file.

**First gate measurements (before targeted loading).** These are harness checks, not gate results:

- 5,000 items for B5 and 256 spaces for B6;
- `/tmp` on tmpfs, so there is no fsync cost;
- MinIO on the same machine;
- the load-whole-queue engine above.

Harness: `cargo run --release -p fireweed-local --features s3 --example gates -- b5|b6` (removed
with `fireweed-local`). `scripts/perf/run.sh` now measures B1, B2 and B5 on every backend; its
header shows a B5 sweep. B6 has no harness.

| Gate | Measured | Target |
|---|---|---|
| B5, 10 ms interval, +0 / +40 ms latency | `Durable` claims at 89% / 78% of the `Tracked` pass | ≥ 80% |
| B5, 100 ms interval, +0 / +40 ms latency | 63% / 52% | ≥ 80% |
| B6, idle S3 requests | 0 over 5 s | 0 |
| B6, per idle space | 4.7 MB RSS; 6 open files (database, WAL, log, lock file and Turso's own) | ≤ 4 MB; ≤ 3 |
| B6, threads | 1 for the whole engine (the uploader) | none per space |
| B6, per active space at 100 ms | about 200 commits/s, 11 PUTs/s | recorded |
| B6, takeover | 10 MB of items: 0.15 s. 100 MB of items (152 MB database and log): 0.45 s | ≤ 5 s for 100 MB |

At long intervals, B5 misses because a `Durable` claim waits up to a full interval before its batch
uploads. One fix is to upload early when a `Durable` request is waiting, at the cost of more PUTs.
Without shipping, the `Tracked` pass ran at a third of the speed it reached with shipping, because
Turso's automatic checkpoints run inside commits.

**Not done:**
- L1: the §3.4 schema and §3.5 claim; the differential test against Postgres.
- L2: every gate.
- L3:
  - kill tests: between a PUT and publication, during a checkpoint, and DUR-4;
  - B5 and B6 at gate scale, on NVMe and real S3.
- L0: the ADR.

### Phase L0 — Prerequisites

**Work**
- **Interface.** ADR-025 and API-006 accepted, with Part 8's notes and Part 2's gaps folded in.
- **Turso version** (Part 7): 0.8.3 or later. Upstream work on the §1.7 gaps starts with checkpoint
  shipping, the silent restore truncation, and the MVCC index comparison cost.
- **ADR.** Next free number: "The local engine keeps each space in Turso MVCC with an S3 log". It
  records:
  - tables as the system of record, with no command log;
  - `SingleProcess` per space, with one group-commit writer per space;
  - the write modes and the S3 log format (§5.1);
  - ownership epochs from the embedder's control plane (§5.2);
  - the chunking rule for multi-item writes (§3.5a);
  - lazy expiry under ADR-025's time rule (§3.4).

**Exit:** the ADR is accepted and the Turso version is fixed.

### Phase L1 — Queues and tables on the suite

**Work**
- New crate `fireweed-local` (working name) implementing `DataPlane` over `turso_core` in MVCC mode.
  It depends on `fireweed-interface` and on no other Fireweed crate. SQLite (`rusqlite`, WAL) is a
  comparison arm behind the same internal statement layer, as a dev-dependency only.
- Queues per §3.4 to §3.5a, then tables, group commit, request records, declared reads, metrics and
  discovery, in the order the suite's capabilities need them.
- The claim statement's query-plan test (§3.5).

**Exit:** `fireweed-interface-conformance` is green for every capability the engine declares. The
differential test against Postgres is green once Postgres passes the suite.

### Phase L2 — Speed gates

**Work**
- P1 to P3 and B1 to B4 (§3.8) at `Tracked`, on the Linux host, with the SQLite arm and
  the §1.6 and §1.7 baselines.
- If Turso MVCC misses the B1 or B2 target, the upstream index comparison fix comes first, then an
  owner decision (Part 8, risks).

**Exit:** every gate meets its target, or its floor with a recorded decision.

### Phase L3 — The S3 log

**Work**
- The three write modes (§5.1): a per-batch fsync barrier, a `DurableStorage` that uploads log frames
  in order and in batches after the local fsync, the shipped watermark, `Durable` waits, and
  backpressure. The spike built only modes that hold every commit for S3; this is new.
- Ownership epochs, takeover records and conditional log keys (§5.2).
- Checkpoint shipping (§1.7 gap 1). Restore from snapshot plus log, with a check that rejects a log
  that does not continue the snapshot (gap 2).
- Tests:
  - kill between the PUT and publication;
  - kill during a checkpoint;
  - a restore equals the acknowledged `Durable` prefix;
  - two processes on one bucket: the one with the older epoch is fenced and returns
    `InstanceSuperseded`, and the newer one restores to its takeover record;
  - B2 rerun with every send intent `Durable`;
  - B5 (`Durable` claims between `Tracked` transitions) and B6 (1,024 spaces, idle cost, takeover
    time) from §3.8.

**Exit:** the crash and fencing tests pass, and B2 with `Durable` send intents, B5 and B6 meet their
floors.

### Phase L4 — Remaining shapes

**Work:** sequenced tables (`KeyAssignment::Sequence`): a per-table counter inside the space's writer,
consumed only by a stored row, so keys are gapless and in commit order and never reused. Then
cohorts and group batching, each when the suite or a consumer needs it. There are no blobs or event
logs (ADR-025 D16).

**Exit:** the local engine declares the same capabilities as Postgres, or the owner accepts a
smaller profile.

---

## Part 5 — Durability and ownership

### 5.1 Write modes

Fireweed uses Niflheim's write modes (Niflheim ADR-002 and architecture, "Write Modes"), chosen per
request:

| Mode | Acknowledged when | Lost by a process crash after the acknowledgement | Lost by machine or disk loss after the acknowledgement |
|---|---|---|---|
| `FireAndForget` | the commit is visible, before the local fsync | possibly | possibly |
| `Tracked` (default) | the batch's local fsync completes | no | possibly, until shipped |
| `Durable` | the commit's log frame, and every earlier frame, is in S3 | no | no |

These map to ADR-025 §7 as `FireAndForget` = `Process`, `Tracked` = `Local`, `Durable` =
`Replicated`. Using Niflheim's names and per-request choice gives Snorri, Cayce and Niflheim one
vocabulary (Part 8, note 4).

**How the engine meets them**
- The space's writer commits requests in order and fsyncs the log once per batch, as Niflheim's
  fsync barrier does. `FireAndForget` replies once its commit is visible, `Tracked` after the
  barrier, and `Durable` once the shipped watermark passes its commit.
- Log frames upload to S3 in order and in batches after the local fsync. The watermark is the last
  commit whose frame and every earlier frame are in S3.
- **Prefix property.** The log is ordered, so when a `Durable` commit is acknowledged, every earlier
  commit in the space is in S3 too, including the `FireAndForget` and `Tracked` commits it may depend
  on. Snorri's send intents are `Durable`, which makes the state they were derived from durable as
  well.
- **Waiting later.** Each response returns its commit sequence. A caller can wait for a stronger mode
  afterwards, as Niflheim's `await_commit` does; ADR-025 also allows replaying the `request_id`.
- **Visibility.** Reads see every committed effect whatever its mode (ADR-025 §7). A reader can act on
  a commit that is not yet durable; the prefix property is what makes a `Durable` send intent safe.
- **Backpressure.** As in Niflheim ADR-002, the engine rejects writes in every mode when shipping
  falls behind (unshipped bytes or the oldest unshipped commit's age), so a stalled S3 cannot grow
  the local log without bound.
- **Cost.** The spike measured every commit waiting for S3: +17% to +64% on B2 (§1.7). With `Durable`
  only on send intents, claims and transitions run at local speed.
- **To check in Phase L3.** With `synchronous=FULL`, `turso_core` fsyncs inside each commit.
  Acknowledging `FireAndForget` before the fsync, with one barrier per batch, may need
  `synchronous=OFF` plus an explicit log sync, or an upstream hook.
- **Effects still run at least once.** A worker can crash after acting and before finalizing. Effects
  carry an idempotency key derived from the durable intent.

The local engine offers all three and defaults to `Tracked`. PostgreSQL is assumed fully replicated
(ADR-025 D14): it offers `FireAndForget` (`synchronous_commit = off`) and `Durable` (the default), and
acknowledges a `Tracked` request at `Durable`.

### 5.2 Ownership and stale writers

The embedder's control plane (Snorri or Cayce, on Postgres) owns space placement and ownership
leases (ADR-025 D15). API-006 §Local engine rules 3 to 5 specify what follows. The engine runs no lease and no clock for this. Ownership is a
construction parameter of the local engine, not a `DataPlane` operation.

- **Open.** The embedder opens a space with the ownership epoch its control plane granted. An epoch
  only has to exceed the space's previous one, so one counter shared across all spaces is enough. Before
  accepting writes, the engine writes a takeover record carrying that epoch at the next log sequence
  in S3. Log objects are written with `If-None-Match: *`, so a key is never overwritten.
- **Close.** When the lease ends, the embedder closes the space. The engine refuses new requests and
  fails pending waits.
- **Backstop.** A stale writer's next upload targets a key the new owner already wrote and fails. The
  engine then stops for good: every later request, and every request still waiting for `Durable`,
  fails with the definitive `InstanceSuperseded`. No `Durable` commit is lost or forked, whatever
  the control plane does.
- **Takeover.** A space opened at a higher epoch restores from the S3 log up to its takeover record.
  Item state (attempt counts, versions, leases) moves with the log. A second open on the same host
  fails with `SpaceBusy` while the holder lives. Clients recheck placement on an interval and after
  `SpaceBusy` or `InstanceSuperseded`.
- **The control plane's rule.** `FireAndForget` and `Tracked` commits touch only the local disk, so
  only the control plane can fence them: it grants a new epoch only once the old process is dead or
  its lease has lapsed. Commits the old writer acknowledged after its last shipped frame are then lost,
  the same as machine loss.
- **Crash loops.** A worker crash lets the lease expire. Below `max_attempts` the item returns to
  pending; at the limit it fails with `attempts-exhausted` at the expiry instant (ADR-025 D17, §3.4).
  The embedder may park an item sooner from `attempt_count`. Attempt charges from claims acknowledged
  at `Tracked` after the last shipped frame are lost with the machine; a consumer that needs every
  charge to survive claims at `Durable`.
- **Turso and S3.** Turso has no fencing of its own. The fence is in the engine's uploader, which
  reads the local log after each commit (Part 4, Status), so no Turso change is needed. AWS documents
  `If-None-Match: *` on `PutObject` since August 2024. MinIO honours it (tested 2026-11-16). Real S3
  is not tested yet.

### 5.3 Alternatives considered

| Option | Why not |
|---|---|
| Every commit waits for S3 (the spike's mode) | Fences everything, but costs +17% to +64% on B2; `Durable` per request gives the same guarantee where it is needed |
| Asynchronous WAL shipper (Litestream-style) | No zero-loss mode for actions; Litestream is Go; the spike found a WAL-file shipper does not work on Turso's files |
| Turso's sync engine | Needs a Turso server or Turso Cloud |
| Snapshot shipper | Loses everything since the last snapshot with the machine |

---

## Part 6 — Documents

| Document | Action | Phase |
|---|---|---|
| New ADR: the local engine keeps each space in Turso MVCC with an S3 log | Create | L0 |
| New TD: local engine schema, lazy expiry, S3 log format, ownership epochs | Create | L1, L3 |
| ADR-025 and API-006 | Fold in Part 8's notes: Niflheim write modes, ownership as an implementation concern, DSL gaps | L0, on their branch |
| Cayce hosting ADR | Machines, NVMe placement, bucket; the control plane grants ownership epochs | L3 |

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

**Phase L0 work**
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

**Turso is the working engine (§1.7).** The re-vendor goes ahead in Phase L0, and the vendored base
also carries the upstream work for the §1.7 gaps until each lands upstream: checkpoint shipping,
reporting a restore that stops early, the MVCC index comparison cost, checkpoint stalls, the group
commit hook (#9512), and exposing `durable_storage` in the `turso` crate. Each fix goes upstream as a
PR, recorded in `FIREWEED.md`.

**Scope note.** The local engine (`fireweed-local`) depends on the vendored Turso. So does the
object-log implementation until ADR-025 step 6 decides its future.

---

## Part 8 — Risks, and notes for the interface session

| Risk | Impact | Mitigation |
|---|---|---|
| One writer per space caps a hot space | The 100k/s target needs about 5–8 busy spaces | P2 measures scaling; space granularity is ADR-025's |
| A long write blocks claims | One claim waited about 2.3 s behind an unchunked 500k-row `UPDATE` in the spike | Chunked multi-item writes (§3.5a); B4 |
| Turso MVCC misses B1 or B2 | On tmpfs it ran 2.7× slower than SQLite; the projected 5M B2 (about 640 s) only meets the floor | Upstream index comparison fix (§1.7); the SQLite arm runs in every gate |
| Local engine results differ from Postgres | Moving a space changes behaviour | The suite and the differential test |
| The control plane grants a new epoch while the old writer lives | `Tracked` commits lost, or a lease granted twice | The control plane's rule (§5.2); `Durable` commits are fenced by S3 regardless |
| S3 stalls | The local log grows | Backpressure in every mode (§5.1) |
| Engine maturity on the features in §3.6 | Correctness or speed surprises | Conformance, the differential test and P1–P3 on every Turso upgrade |
| The interface changes before acceptance | The engine tracks a moving target | L1 reruns the suite on each revision |

**Interface status (revision 7).** The questions this plan answered are settled in ADR-025: durability
uses Niflheim's write modes (D14), ownership belongs to the control plane (D15), history and feeds are
sequenced tables (D16), lease expiry counts toward `max_attempts` (D17), and no migration is needed.
Still open and relevant here: account-scoped records (open question 25), due-time-first claim order
(26), `Action::Seq` (27), and the non-charging reschedule (28).

**Object-log.** ADR-025 D24 deprecates object-log once this engine's S3 log works without it, so
Phase L3 is the condition (bead `fireweed-edea1e1c`, filed by the interface session).

## Proposed beads (not filed)

| Phase | Bead |
|---|---|
| L0 | Write the local engine ADR. Send Part 8's notes and the Part 2 gaps to the interface session. Re-vendor Turso on 0.8.3 (Part 7). Upstream work for the §1.7 gaps, starting with checkpoint shipping and the MVCC index comparison cost. |
| L1 | `fireweed-local` implementing `DataPlane` over Turso MVCC, with the SQLite arm. Queues (schema, enqueue, claim with lazy expiry and its query-plan test, lease verbs, chunked `Mutate`), then tables, group commit, request records, declared reads, metrics and discovery. Conformance green per declared capability; DSL coverage cases. |
| L2 | Gate report for P1–P3 and B1–B4 against the object-log baseline and both spikes. |
| L3 | Write modes, ordered batched upload with the watermark and backpressure, ownership epochs and takeover records, checkpoint shipping, restore with a continuity check, crash and fencing tests, gates B5 and B6. |
| L4 | Sequenced tables with the per-table counter; cohorts and group batching, as needed. |
