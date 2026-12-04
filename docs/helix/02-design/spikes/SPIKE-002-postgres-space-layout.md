---
ddx:
  id: spike-postgres-space-layout
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
  links:
    - {kind: informed_by, to: adr-data-plane-interface-implementation-boundary}
    - {kind: informed_by, to: api-data-plane-dsl}
  status: completed
---

# Technical Spike: PostgreSQL Space Layout (ADR-027 Question 31)

**Spike ID**: SPIKE-002 | **Date**: 2026-11-16 | **Status**: Measured; the owner rules on question 31

This spike was run against ADR-025 (revision 8) and API-006, which ADR-027
and API-008 have since replaced. Decision and question numbers carry over
unchanged (D32, D36, D50, D53; questions 31, 40 and 42), and the section
references to ADR-025 and API-006 below are to those earlier documents. The
crate `fireweed-interface-postgres` that set 1 took its table shapes from
has been removed; sets 2 and 3 follow the executor that replaced it.

## Objective

ADR-027 question 31 asks how the PostgreSQL backend stores spaces:

- **Layout A**: each space gets its own tables, in its own PostgreSQL schema.
- **Layout B**: spaces on one schema version share tables, with the space id
  leading every key and index.

The owner is concerned that deletes and indexes become a problem without
independent tables (D36). This spike measures both layouts at 1,024 and
4,096 spaces under a Snorri-shaped workload: claim and commit latency,
throughput, index size and bloat, vacuum load, the cost of creating a space,
the cost of retiring a whole space (DROP SCHEMA against DELETE by space id,
with the vacuum that follows), and catalog and plan-cache cost.

That first set was measured while a Snorri space was one run shard (D32).
The owner has since ruled that a space is one workflow holding every run
(D50). A second set measures what D50 makes the main cost: retiring a
finished run inside a workflow's queue, by stepwise `DELETE` or by
partitioning the queue by run, and, for ADR-025 question 40, a narrow lease
table beside the item table. A third set measures the unit the owner
reaffirmed in D53, one workflow space with up to 64 open runs, at 1 and 4
million items, and asks whether a workflow outgrows one space (the
alternative being one space per run).

This report recommends; it does not decide.

## Summary

All three sets ran on PostgreSQL 18.7. The summary groups the D50 and D53
sets.

### Space count (measured under D32, when a space was a run shard)

1,024 and 4,096 spaces, a Snorri-shaped workload of claims and
serializable group commits, 24 workers.

| Question | Layout A: tables per space | Layout B: shared tables |
|----------|----------------------------|-------------------------|
| Retire a full-size shard (935,000 rows), idle | `DROP SCHEMA` 0.2–0.4 s, no dead rows | `DELETE` 0.8–2.5 s, then a vacuum pass over every shared index (3.4–4.1 s); autovacuum does not start by itself |
| Retire under churn, 4,096 spaces (p50 / p99) | 1.7 s / 10.7 s | 1.6 s / 13.4 s |
| Steady-state index growth and leaf density | Similar to B, plus a two-page floor per index per space | Similar to A; freed pages reused after vacuum |
| Autovacuum / autoanalyze runs in 600 s, 1,024 spaces | 13,437 / 24,113 | 35 / 42 |
| Commit latency, 1,024 spaces (start commit p99) | 68 ms; 26 of 60 ten-second windows had a commit over 5 s | 8.8 ms; no such window |
| Memory of one connection touching every space, 4,096 | 686 MiB with no statement cache; 1,721 MiB with one | 2–3 MiB |
| Catalog at 4,096 spaces | 176,549 relations, 757 MiB | 464 relations, 8 MiB |
| Create a space | 21–48 ms and 0.6–0.8 MiB WAL idle; 1.35 s p50 under churn at 4,096 | One row: 5–7 ms idle; 22 ms under churn |
| Serializable isolation | Never crosses spaces | Crosses spaces through shared pages; one unexplained retry storm (half of all commits) in the 4,096 main run |

The owner's concern holds for deletes and not for indexes. In layout B,
retiring a space turns into vacuum work on tables every space shares, and
nothing schedules it unless the engine does. Index growth and bloat under
steady load were about the same in both layouts. Layout A's costs are of
another kind: they grow with the number of spaces on every connection and
every maintenance cycle, and at these counts they produced the worst
latency measured.

### Retiring a run inside one workflow's space (D50, D53)

The owner then ruled that a Snorri space is one workflow holding every run,
with the run as an indexed field (D50, superseding D32). The second set
measures one workflow queue of about 1 million items, built with the
PostgreSQL executor's table shapes and statements, while claims run:

| Question | Result |
|----------|--------|
| Delete a finished run of 300,000 items in 1,000-row steps | 18.6 s. One 5 s window with claim p99 2.1 s (buffer-content and WAL waits); otherwise no change in claim latency. Autovacuum reclaimed the rows with the rest of the churn |
| The same run as a LIST partition: `DETACH PARTITION CONCURRENTLY` and `DROP` | 0.23 s; no stall; nothing to vacuum |
| Claim batches per second: plain table, and 5, 50, 500 run partitions | about 1,000; 571; 205; 24. Planning one claim takes 1.6, 4.7, 31 and 236 ms |
| A narrow lease table beside the item table (question 40) | 7% more claims, 22% less WAL per claim and settle, the same index growth, point reads 0.5 ms slower |
| D53's unit: 64 open runs and 16 finished runs, 1M and 4M items, retiring one finished run every 15 s | Plain table: 884–913 claim batches/s; each run retired in 0.36 s (15,000 items) or 1.3 s (50,000); claim p99 unchanged. 80 LIST partitions: 286–289 batches/s at four times the claim latency; detach and drop under 0.3 s. One partitioned run collapsed to 47 batches/s with 14–44 s detaches; a repeat did not |

### Recommendation (for the owner's ruling)

- **Keep one space per workflow (D53).** Between 1M and 4M items, with 64
  open runs, the workflow queue's claims and retirements barely changed;
  nothing showed a workflow outgrowing its space. One space per run would
  multiply spaces by up to 64 per workflow, into the range where per-space
  tables measured worst.
- **Do not partition a workflow's queue by run.** A claim wants the
  earliest due items across all runs, so it cannot prune partitions, and its
  cost grows with the number of runs kept: at D53's 64–80 runs it ran a
  third as many claims as one table. Retire a run with the executor's
  bounded `DELETE` by run (seconds per run, no visible effect on claims),
  and let autovacuum, with settings sized for the queue's churn, reclaim it.
- **Layout follows the number of spaces per database.** Under D50 that is
  the number of workflows, plus Cayce's spaces. At 1,024 spaces and more,
  shared tables (layout B) did better on every steady-state measure, and
  per-space tables (layout A, which the executor implements) produced
  multi-second stalls, hundreds of MiB per connection and thousands of
  autovacuum jobs. If a database will hold on the order of a thousand
  spaces or more, use layout B. If it will hold a few hundred or fewer,
  layout A is reasonable, with connections given space affinity and
  autovacuum and analyze thresholds raised for small tables. Below 1,024
  spaces is not measured here.
- **Question 40:** the narrow lease table does not pay for itself at this
  scale.

## Method

### Server and host

| Item | Value |
|------|-------|
| PostgreSQL | 18.7 (Debian 18.7-1.pgdg13+2), image `postgres:18`, container `fw-layout-pg` |
| Host | 16 cores, 62 GiB RAM, one consumer NVMe SSD behind LUKS; shared with other work |
| WAL fsync (`pg_test_fsync`) | about 3 ms for one 8 kB write; 23–46 ms for two writes while other I/O ran |
| Settings changed | `shared_buffers=4GB`, `max_connections=200`, `work_mem=16MB`, `maintenance_work_mem=512MB`, `effective_cache_size=24GB`, `max_wal_size=16GB`, `checkpoint_timeout=15min`, `max_locks_per_transaction=256`, `track_io_timing=on`, `log_autovacuum_min_duration=0`, `log_checkpoints=on`, `pg_stat_statements` loaded with tracking off |
| Autovacuum | Defaults: `autovacuum_max_workers=3`, `autovacuum_naptime=60s`, cost limit 200 (`vacuum_cost_limit`), cost delay 2 ms, scale factor 0.2, threshold 50, `autovacuum_vacuum_max_threshold=100000000` |
| Other defaults that matter | `io_method=worker`, `max_pred_locks_per_transaction=64`, `max_pred_locks_per_relation=-2`, `max_files_per_process=1000`, `plan_cache_mode=auto`, `wal_level=replica`, `fsync=on` |

Each layout lives in its own database (`layout_a`, `layout_b`) in one
server, so catalog and statistics numbers do not mix. Runs of the two
layouts never overlapped.

### What a space holds

The compiler does not exist yet, so the DDL and the request SQL are written
by hand in `scripts/pg-layout-spike/src/sql.rs`. One space is a Snorri run
shard (ADR-025 D32) with the objects the Snorri inventory in API-006 maps to
shapes. Columns follow API-006's system fields; key and naming follow
`fireweed-interface-postgres` (`tenant`/`space` keys, `COLLATE "C"` text,
request records keyed by request id, a per-table counter for sequenced
tables).

| Table | Shape | Indexes |
|-------|-------|---------|
| `instances` | Queue: `fw_item_id`, `fw_key`, `fw_state`, `fw_priority`, `fw_not_before`, `fw_due_at`, lease token, lease expiry, worker, attempt count, item version, created/updated/terminal times, a declared `stage`, an `await_keys` text set, a `jsonb` body (about 0.7 KiB) | primary key; unique `fw_key`; claim index `(fw_due_at, fw_priority, fw_item_id) WHERE fw_state IN (pending, leased)`; terminal-time index; GIN on `await_keys` |
| `effects` | Queue: the same system fields, the instance id, an await key, a `jsonb` intent and receipt (about 1.1 KiB) | primary key; unique `fw_key`; claim index; terminal-time index |
| `timeline` | Sequenced table: `seq`, instance id, kind, time, small `jsonb` | primary key |
| `requests` | Request records | primary key on request id; recorded-time index |
| `idem` | Handler idempotency (inventory item 5), with expiry | primary key; expiry index |
| `enrolment` | Enrolment history (inventory item 11): subject, rule, `last_enrolled_at`, `last_ended_at`, row version | primary key on subject |
| `seq_counter` | The sequenced table's counter row | primary key |
| `queue_state` | Queue-state rows the lock protocol locks | primary key |

In layout B every table gains `space_id int` as the first column of every
key and index, except the GIN index (see Findings, SSI). The claim index
leads with due time (ADR-025 §6, D39); in layout B it is
`(space_id, fw_due_at, fw_priority, fw_item_id)`. A leased item's due time is
its lease expiry, so an expired lease is claimable again without a sweeper.

Layout A has 43 relations per space (8 tables, 17 indexes, 7 TOAST tables
with their indexes, 2 identity sequences, and the schema). Enrolment history
belongs in a family space (ADR-025 D29); the harness gives every space its
own enrolment table, which adds two relations per space to layout A and
makes its catalog numbers slightly pessimistic.

Each space is seeded with 300 live instances due over the first minute, 700
terminal instances and 300 terminal effects spread over the 5-minute
retention window, 3,100 timeline rows, 2,000 request records, 300
idempotency rows and 1,000 enrolment rows: about 7,700 rows and 3 MiB.

### Request SQL

Claims follow API-006 §PostgreSQL rule 1 at `READ COMMITTED`: lock the
queue-state row `FOR SHARE`, then

```sql
UPDATE instances i SET fw_state = 1, fw_lease_token = i.fw_item_version + 1,
  fw_lease_expires_at = $t + $lease, fw_due_at = $t + $lease, ...
FROM (SELECT fw_item_id FROM instances
      WHERE [space_id = $s AND] fw_state IN (0, 1) AND fw_due_at <= $t
      ORDER BY [space_id,] fw_due_at, fw_priority, fw_item_id LIMIT 8
      FOR UPDATE SKIP LOCKED) c
WHERE [i.space_id = $s AND] i.fw_item_id = c.fw_item_id
RETURNING ...
```

Commits are group commits at `SERIALIZABLE` (API-006 rule 1) with retry on
serialization failure, up to eight attempts. They are guarded by item id and
lease token. Every commit writes a request record and appends a timeline row
through the space's counter row (rule 8). Time is a parameter (rule 3).
`EXPLAIN` shows the same plan shape in both layouts: the claim index for
claims, the GIN index for await routing, the terminal index for retention.

### Workload

Rates come from the Snorri inventory in API-006, which gives them per
recipient of a single-send campaign. One recipient is:

1. **Admission** (one commit per chunk of up to 32 recipients): enrolment
   `PutRows` with conflict rejection, enqueue the instances, timeline rows,
   a request record.
2. **Start transition**: claim the instance; commit patches the body, sets an
   await key, requeues the instance to wait, enqueues the send intent
   (inventory item 4) and appends the timeline.
3. **Effect** (three commits per send, counting the intent): claim the
   effect; commit finalizes it with the receipt, writes the handler
   idempotency row, routes the receipt to the instance through its await key
   (GIN lookup) and wakes it.
4. **Receipt transition**: claim; commit clears the await key and makes the
   instance due.
5. **Completion**: claim; commit completes the instance and ends the
   enrolment with the guarded `Mutate` of inventory item 11.
6. **Retention**: one in sixteen worker iterations deletes, for one space,
   up to 500 terminal instances, terminal effects and request records older
   than 5 minutes, and expired idempotency rows.

That is three body rewrites per recipient, as the inventory gives, and five
commits per recipient plus a share of an admission chunk. Timeline rows are
not expired: they leave with the space.

24 worker connections run a closed loop. Each iteration picks a live space
at random, admits as many recipients as the worker has completed, claims up
to 8 due instances and commits each, claims up to 8 due effects and commits
each. Live instances per space stay near 300.

**Durability.** API-006 makes every PostgreSQL commit `Durable`. On this
host a WAL flush costs 3 ms or more and varies with other I/O, so with
`synchronous_commit=on` both layouts measure mostly the disk. The main runs
use `synchronous_commit=off` so that what differs between the layouts
(CPU, locks, index and heap I/O, WAL volume, vacuum) shows. One run per
layout at `synchronous_commit=on` gives the `Durable` numbers.

**Statement cache.** In layout A every space has its own statement text, so
a connection that prepares statements holds one prepared statement per space
per statement. The 1,024-space main runs keep an unbounded cache per
connection (`cache`). Because that does not fit in memory at 4,096 spaces,
the 4,096-space runs, and a 1,024-space comparison run, prepare nothing
(`none`: parse and plan on every execution, as a bounded LRU cache that
misses would).

### Phases

| Phase | What it measures |
|-------|------------------|
| setup | Create and seed every space, 12 threads in parallel |
| stats0 / stats1 | Relation sizes, catalog size, B-tree leaf density (`pgstatindex`), heap dead and free space (`pgstattuple_approx`), before and after the main run |
| run | 600 s main run; 10 s windows of latency and throughput; table statistics, WAL and autovacuum activity every 15 s; what active backends wait on, every second |
| plancost | One fresh connection runs all 20 request statements once per space (cold), then again (warm), recording backend memory |
| createretire | 64 spaces created one at a time on an idle server; then retired one at a time: A by `DROP SCHEMA … CASCADE`, B by `DELETE … WHERE space_id = $1` in one transaction and in 5,000-row batches; then a manual `VACUUM` |
| big | One full-size retiring shard (125,000 recipients: 125,000 instances and effects, 500,000 timeline rows, 50,000 request records, 10,000 idempotency rows, 125,000 enrolment rows; about 935,000 rows) created, retired, vacuumed, and created again to see whether freed index pages are reused |
| bigload | A full-size shard retired while the workload runs (A: `DROP SCHEMA`; B: 5,000-row batches) |
| churn | 300 s of workload while one space is retired and a new one created and seeded every 2 s |
| ablations | At 1,024 spaces: no statement cache; `synchronous_commit=on`; autovacuum with 6 workers and cost limit 2000; and two B lowering variants |

Phases run in that order on the same two databases, so later phases see
databases that earlier phases have grown, deleted from and vacuumed. The
main run at each space count is the only one on fresh databases; later runs
are compared pairwise (A against B at the same point in the sequence), not
against the main run.

### Limitations

- One host, one disk, shared with other work. Absolute numbers are
  this host's; the comparisons between layouts are the result.
- Spaces are smaller than production shards (about 7,700 rows) so that
  4,096 of them fit; the full-size shard phases cover the retire path at
  the inventory's ceiling.
- Bodies stay below the TOAST threshold. Snorri bodies up to 2 MiB would
  add TOAST traffic to both layouts equally per row.
- Workers pick spaces uniformly. Real traffic is skewed toward active
  campaigns, which favours layout A's caches somewhat.
- The SQL is hand-written; the compiler may lower differently.
- At 1,024 spaces both databases shared one server and so one set of three
  autovacuum workers; a backlog left by one layout's phase could consume
  workers during the other's. The autovacuum log shows none of layout A's
  vacuums during B's main run; in later 1,024-space runs workers did cross
  over (for example 72 s of layout A vacuums during B's no-cache run). For
  4,096 spaces each layout ran on its own server (`fw-layout-pg` and
  `fw-layout-pg-b`, same image and settings).
- The server log for A's 1,024-space main run was lost to docker's log
  rotation; its autovacuum counts and times come from
  `pg_stat_all_tables` (PostgreSQL 18's `total_autovacuum_time`), not the log.
- Run-to-run variation on this host is large (A's repeat runs at 1,024
  spaces ranged from 842 to 1,697 commits/s). Differences of less than
  about a factor of two in throughput should not be read as layout effects.

## Results

### 1,024 spaces

#### Catalog and space creation

| Layout | pg_class rows | pg_attribute rows | Catalog MiB | Database MiB | Setup wall s (12 threads) | Create p50 ms (one at a time, idle) | Create p99 ms | Create WAL KiB |
|---|---|---|---|---|---|---|---|---|
| A | 44,453 | 244,901 | 207 | 3,231 | 36 | 21.1 | 33.8 | 640 |
| B | 464 | 3,497 | 8 | 2,724 | 45 | 5.1 | 404.4 | 5 |

#### Sustained run

24 workers, 600 s, statement cache `cache`, `synchronous_commit=off`.

| Metric | A | B |
|---|---|---|
| Commits/s | 1,788 | 4,155 |
| Non-empty claims/s | 221 | 537 |
| Recipients completed/s | 242 | 826 |
| Serialization retries | 63,008 | 143,960 |
| Gave up after 8 tries | 5,993 | 2,704 |
| Errors | 0 | 0 |

| Operation | A n | A p50 ms | A p99 ms | A p99.9 ms | B n | B p50 ms | B p99 ms | B p99.9 ms |
|---|---|---|---|---|---|---|---|---|
| Claim instances | 71,711 | 4.0 | 36.7 | 876.2 | 195,236 | 3.2 | 7.1 | 12.8 |
| Claim, first touch of space | 24,088 | 5.8 | 54.1 | 551.2 | 24,573 | 3.3 | 7.9 | 17.6 |
| Commit: start + intent | 310,383 | 4.3 | 68.3 | 607.4 | 651,918 | 4.2 | 8.8 | 33.6 |
| Commit: receipt | 306,508 | 3.8 | 33.1 | 666.9 | 610,323 | 3.5 | 7.2 | 22.6 |
| Commit: complete + enrolment end | 149,501 | 4.5 | 35.1 | 898.3 | 496,231 | 4.0 | 8.2 | 28.9 |
| Claim effects | 39,802 | 3.7 | 51.0 | 418.9 | 102,557 | 2.6 | 5.9 | 10.2 |
| Commit: effect + wake | 309,516 | 5.0 | 67.7 | 610.8 | 653,667 | 5.1 | 35.0 | 63.6 |
| Admission chunk | 19,968 | 7.9 | 68.1 | 4402.1 | 81,073 | 4.5 | 16.4 | 39.4 |
| Retention sweep | 5,946 | 6.3 | 75.0 | 546.5 | 13,827 | 3.4 | 11.5 | 21.7 |

#### Growth and vacuum during the run

| Layout | Commits (M) | Heap MiB start | Heap MiB end | Index MiB start | Index MiB end | Heap MiB per M commits | Index MiB per M commits | Dead tuples end | Autovacuums | Autovacuum s | Autoanalyzes | Autoanalyze s | Worker-seconds busy (of 1,800) | Autovacuum CPU s (log) | Autovacuum WAL MiB (log) | WAL bytes/commit | Catalog autovacuums |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A | 1.10 | 2,120 | 3,456 | 664 | 956 | 1,219 | 266 | 180,697 | 13,437 | 138 | 24,113 | 212 | 682 | lost | lost | 7,310 | 5 |
| B | 2.49 | 2,143 | 4,389 | 572 | 1,184 | 901 | 246 | 742,682 | 35 | 139 | 42 | 32 | 179 | 23 | 1,002 | 4,841 | 1 |

##### Autovacuum by table

| Layout | Table | Runs | Elapsed s | CPU s | Pages scanned | Tuples removed | WAL MiB |
|---|---|---|---|---|---|---|---|
| B | effects | 6 | 33.5 | 4.8 | 581,429 | 393,342 | 325 |
| B | enrolment | 1 | 1.0 | 0.2 | 14,390 | 26,255 | 1 |
| B | idem | 4 | 2.5 | 0.5 | 29,692 | 127,650 | 24 |
| B | instances | 9 | 87.7 | 15.4 | 1,040,601 | 630,749 | 461 |
| B | pg_statistic | 1 | 0.0 | 0.0 | 48 | 45 | 0 |
| B | pg_toast_2619 | 2 | 0.0 | 0.0 | 58 | 140 | 0 |
| B | requests | 3 | 10.5 | 1.2 | 50,407 | 64,722 | 54 |
| B | seq_counter | 9 | 0.0 | 0.0 | 604 | 45,981 | 0 |
| B | timeline | 2 | 2.9 | 0.6 | 56,590 | 70,647 | 137 |

#### Backend memory at end of run

| Layout | Spaces touched per backend | Mean backend MiB | Max backend MiB | Mean cached plans MiB | Mean relcache MiB | Prepared statements per backend | All 24 backends MiB |
|---|---|---|---|---|---|---|---|
| A | 1,004 | 402 | 417 | 300 | 59 | 13,657 | 9,640 |
| B | 1,024 | 3 | 3 | 1 | 1 | 21 | 68 |

#### B-tree indexes: size and leaf density before and after the run

| Index | A MiB before | A MiB after | A density % before | A density % after | B MiB before | B MiB after | B density % before | B density % after |
|---|---|---|---|---|---|---|---|---|
| effects_claim | 8 | 32 | 0 | 20 | 0 | 16 | 0 | 62 |
| effects_key | 32 | 49 | 52 | 43 | 16 | 49 | 62 | 56 |
| effects_pkey | 16 | 31 | 74 | 72 | 13 | 45 | 66 | 58 |
| effects_terminal | 16 | 30 | 74 | 70 | 13 | 37 | 66 | 65 |
| enrolment_pkey | 64 | 72 | 54 | 55 | 71 | 98 | 39 | 44 |
| idem_expires | 16 | 32 | 74 | 71 | 12 | 36 | 70 | 67 |
| idem_pkey | 32 | 48 | 52 | 49 | 16 | 55 | 66 | 57 |
| instances_claim | 32 | 98 | 66 | 27 | 20 | 79 | 64 | 32 |
| instances_key | 64 | 71 | 54 | 54 | 57 | 79 | 49 | 49 |
| instances_pkey | 40 | 51 | 82 | 63 | 35 | 68 | 79 | 57 |
| instances_terminal | 32 | 38 | 86 | 72 | 26 | 42 | 73 | 73 |
| queue_state_pkey | 16 | 16 | 1 | 1 | 0 | 0 | 88 | 88 |
| requests_pkey | 112 | 137 | 58 | 61 | 124 | 214 | 57 | 60 |
| requests_recorded | 64 | 86 | 82 | 84 | 66 | 135 | 84 | 85 |
| seq_counter_pkey | 16 | 16 | 0 | 0 | 0 | 0 | 88 | 50 |
| timeline_pkey | 88 | 113 | 85 | 87 | 100 | 190 | 86 | 86 |

#### Heap after the run (dead + free space as % of table)

| Table | A MiB | A dead+free % | B MiB | B dead+free % |
|---|---|---|---|---|
| effects | 992 | 37 | 1,313 | 22 |
| enrolment | 110 | 16 | 137 | 3 |
| idem | 68 | 30 | 85 | 1 |
| instances | 1,179 | 27 | 1,370 | 17 |
| queue_state | 8 | 99 | 0 | 38 |
| requests | 324 | 19 | 428 | 3 |
| seq_counter | 8 | 94 | 1 | 83 |
| timeline | 768 | 7 | 1,056 | 1 |

#### Plan cache and relation cache, one connection touching every space

| Layout | Statement cache | Spaces | Cold p50 ms | Cold p99 ms | Warm p50 ms | Warm p99 ms | Backend MiB at start | Backend MiB at end | Plans MiB | Prepared statements |
|---|---|---|---|---|---|---|---|---|---|---|
| A | cache | 1024 | 12.9 | 42.6 | 5.6 | 13.4 | 2 | 522 | 304 | 20,481 |
| A | none | 1024 | 6.9 | 9.7 | 5.7 | 7.8 | 2 | 179 | 0 | 1 |
| B | cache | 1024 | 5.3 | 13.6 | 5.1 | 14.2 | 2 | 3 | 1 | 21 |
| B | none | 1024 | 5.9 | 8.0 | 5.7 | 8.2 | 2 | 2 | 0 | 1 |

#### Retiring a standard space (idle server, one at a time)

| Method | Spaces | p50 ms | p99 ms | WAL KiB per space | Dead tuples after (layout tables) | Dead catalog tuples after | Manual VACUUM ms | VACUUM WAL MiB |
|---|---|---|---|---|---|---|---|---|
| A drop | 64 | 16.0 | 19.0 | 52 | 194,107 | 23,776 | 110 | 1 |
| B delete, one txn | 64 | 20.6 | 33.4 | 423 | 1,114,516 | 356 | 3341 | 56 |
| B delete, 5k batches | 64 | 55.6 | 70.3 | 473 | 699,854 | 356 |  |  |

#### Retiring a full-size shard (125,000 recipients, about 935,000 rows), idle server

| Layout | Method | Load ms | Retire ms | Retire WAL MiB | Dead tuples after | Manual VACUUM ms | VACUUM WAL MiB | B-tree MiB before | B-tree MiB after vacuum | B-tree MiB after refill | Second retire ms |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A | drop | 13972.5 | 195.6 | 0 | 188,451 | 113 | 2 | 965 | 919 | 965 | 112.5 |
| B | delete | 7245.0 | 790.3 | 50 | 935,003 | 4107 | 428 | 1,263 | 1,263 | 1,278 | 769.5 |

#### Retiring a full-size shard under load

| Layout | Method | Retire s | Retire WAL MiB | Commit p99 ms before (mean of windows) | Worst window commit p99 ms during | Max commit ms during | Worst window commit p99 ms after | Commits/s before | Commits/s during |
|---|---|---|---|---|---|---|---|---|---|
| A | drop | 0.3 | 1 | 73.6 | 38.7 | 4153.7 | 3049.4 | 2,707 | 1,351 |
| B | batched | 94.9 | 904 | 18.4 | 346.0 | 4242.1 | 20.9 | 2,572 | 1,862 |

#### Space churn under load (retire one space and create one every 2 s)

| Layout | Retire | Cycles | Retire p50 ms | Retire p99 ms | Create p50 ms | Create p99 ms | Seed p50 ms | Commits/s | Commit start p99 ms | Claim p99 ms | First-touch claim p99 ms | Stale-space errors | Other errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A | drop | 99 | 831.4 | 4518.8 | 238.3 | 3033.7 | 317.8 | 1,369 | 217.2 | 132.1 | 690.8 | 0 | 9 |
| B | batched | 17 | 15181.0 | 28956.5 | 18.2 | 2082.2 | 1448.1 | 709 | 189.4 | 951.5 | 1396.4 | 0 | 21 |

#### Later runs and ablations

| Run | Layout | s | Commits/s | Start commit p50 ms | p99 ms | p99.9 ms | Claim p99 ms | 10 s windows with a commit over 5 s | Autovacuums | Autoanalyzes | SSI rw-conflict retries | Mean backend MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Repeat, no size sampling | A | 300 | 1,697 | 4.2 | 86.5 | 2476.7 | 73.5 | 5 | 2,082 | 3,483 | 14,229 | 367 |
| Repeat, no size sampling | B | 300 | 1,545 | 3.7 | 34.7 | 2899.8 | 193.0 | 5 | 0 | 0 | 12,027 | 3 |
| Repeat (A only) | A | 300 | 842 | 4.3 | 372.4 | 3133.0 | 964.3 | 4 | 646 | 1,283 | 1,499 | 284 |
| No statement cache | A | 300 | 1,628 | 5.1 | 33.4 | 2024.3 | 23.0 | 4 | 620 | 983 | 3,725 | 147 |
| No statement cache | B | 300 | 1,282 | 5.1 | 19.9 | 2885.2 | 9.8 | 7 | 1 | 0 | 1,680 | 2 |
| `synchronous_commit=on` | A | 300 | 262 | 10.2 | 1242.0 | 3556.2 | 816.0 | 2 | 974 | 1,521 | 2,111 | 114 |
| `synchronous_commit=on` | B | 300 | 582 | 8.5 | 646.6 | 2892.7 | 676.2 | 5 | 3 | 3 | 2,982 | 3 |
| Autovacuum 6 workers, cost limit 2000 | A | 300 | 1,129 | 4.5 | 52.2 | 3434.1 | 85.6 | 8 | 3,790 | 5,867 | 8,552 | 285 |
| Autovacuum 6 workers, cost limit 2000 | B | 300 | 2,397 | 3.8 | 10.1 | 1494.3 | 7.8 | 3 | 13 | 18 | 4,372 | 3 |
| B: GIN on (space_id, await_keys) | B | 120 | 2,950 | 3.9 | 10.5 | 807.0 | 7.8 | 0 | 7 | 7 | 1,757 | 3 |
| B: sequential scans allowed | B | 120 | 4,515 | 4.0 | 7.5 | 37.0 | 6.5 | 0 | 6 | 8 | 3,301 | 3 |

### 4,096 spaces

#### Catalog and space creation

| Layout | pg_class rows | pg_attribute rows | Catalog MiB | Database MiB | Setup wall s (12 threads) | Create p50 ms (one at a time, idle) | Create p99 ms | Create WAL KiB |
|---|---|---|---|---|---|---|---|---|
| A | 176,549 | 969,893 | 757 | 12,854 | 254 | 47.6 | 139.1 | 801 |
| B | 464 | 3,497 | 8 | 10,853 | 328 | 6.8 | 185.9 | 1 |

#### Sustained run

24 workers, 600 s, statement cache `none`, `synchronous_commit=off`.

| Metric | A | B |
|---|---|---|
| Commits/s | 1,234 | 762 |
| Non-empty claims/s | 154 | 95 |
| Recipients completed/s | 0 | 0 |
| Serialization retries | 4,780 | 236,701 |
| Gave up after 8 tries | 249 | 1,873 |
| Errors | 0 | 0 |

| Operation | A n | A p50 ms | A p99 ms | A p99.9 ms | B n | B p50 ms | B p99 ms | B p99.9 ms |
|---|---|---|---|---|---|---|---|---|
| Claim instances | 9,520 | 3.6 | 604.1 | 8124.2 | 3,836 | 4.1 | 25.8 | 171.8 |
| Claim, first touch of space | 36,973 | 4.7 | 633.7 | 8043.5 | 24,765 | 4.6 | 228.2 | 6189.0 |
| Commit: start + intent | 371,944 | 4.7 | 96.2 | 2091.3 | 228,808 | 6.9 | 49.4 | 846.8 |
| Commit: receipt | 0 | 0.0 | 0.0 | 0.0 | 0 | 0.0 | 0.0 | 0.0 |
| Commit: complete + enrolment end | 0 | 0.0 | 0.0 | 0.0 | 0 | 0.0 | 0.0 | 0.0 |
| Claim effects | 46,492 | 3.3 | 158.3 | 4331.4 | 28,597 | 4.0 | 28.4 | 399.1 |
| Commit: effect + wake | 371,815 | 5.3 | 49.2 | 1937.5 | 228,767 | 16.1 | 275.3 | 2673.1 |
| Admission chunk | 0 | 0.0 | 0.0 | 0.0 | 0 | 0.0 | 0.0 | 0.0 |
| Retention sweep | 2,924 | 5.1 | 1434.3 | 7985.2 | 1,793 | 8.0 | 5307.5 | 18014.9 |

#### Growth and vacuum during the run

| Layout | Commits (M) | Heap MiB start | Heap MiB end | Index MiB start | Index MiB end | Heap MiB per M commits | Index MiB per M commits | Dead tuples end | Autovacuums | Autovacuum s | Autoanalyzes | Autoanalyze s | Worker-seconds busy (of 1,800) | Autovacuum CPU s (log) | Autovacuum WAL MiB (log) | WAL bytes/commit | Catalog autovacuums |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A | 0.74 | 8,480 | 10,769 | 2,656 | 2,962 | 3,077 | 411 | 2,398,993 | 2,302 | 254 | 3,000 | 73 | 1,377 | 0 | 436 | 7,199 | 0 |
| B | 0.46 | 8,571 | 9,894 | 2,271 | 2,488 | 2,892 | 474 | 2,113,297 | 12 | 133 | 15 | 47 | 353 | 3 | 121 | 8,832 | 0 |

##### Autovacuum by table

| Layout | Table | Runs | Elapsed s | CPU s | Pages scanned | Tuples removed | WAL MiB |
|---|---|---|---|---|---|---|---|
| A | effects | 782 | 113.1 | 0.0 | 62,255 | 72,897 | 219 |
| A | idem | 176 | 2.9 | 0.0 | 713 | 17,757 | 6 |
| A | instances | 381 | 66.5 | 0.0 | 43,352 | 63,432 | 175 |
| A | requests | 237 | 10.4 | 0.0 | 6,111 | 99,517 | 11 |
| A | seq_counter | 815 | 58.1 | 0.0 | 815 | 74,254 | 25 |
| B | effects | 2 | 116.2 | 2.4 | 196,586 | 267,512 | 87 |
| B | idem | 1 | 3.8 | 0.4 | 9,057 | 117,298 | 34 |
| B | seq_counter | 9 | 13.2 | 0.0 | 1,042 | 60,654 | 0 |

#### Backend memory at end of run

| Layout | Spaces touched per backend | Mean backend MiB | Max backend MiB | Mean cached plans MiB | Mean relcache MiB | Prepared statements per backend | All 24 backends MiB |
|---|---|---|---|---|---|---|---|
| A | 1,541 | 217 | 227 | 0 | 189 | 1 | 5,209 |
| B | 1,032 | 2 | 2 | 0 | 1 | 1 | 54 |

#### B-tree indexes: size and leaf density before and after the run

| Index | A MiB before | A MiB after | A density % before | A density % after | B MiB before | B MiB after | B density % before | B density % after |
|---|---|---|---|---|---|---|---|---|
| effects_claim | 32 | 73 | 0 | 26 | 0 | 18 | 0 | 40 |
| effects_key | 128 | 166 | 52 | 42 | 64 | 65 | 62 | 73 |
| effects_pkey | 64 | 115 | 74 | 56 | 52 | 68 | 64 | 61 |
| effects_terminal | 64 | 80 | 74 | 73 | 52 | 70 | 64 | 56 |
| enrolment_pkey | 256 | 256 | 54 | 54 | 270 | 270 | 41 | 41 |
| idem_expires | 64 | 80 | 74 | 73 | 49 | 71 | 68 | 52 |
| idem_pkey | 128 | 158 | 52 | 44 | 65 | 66 | 65 | 75 |
| instances_claim | 128 | 196 | 66 | 50 | 83 | 146 | 63 | 47 |
| instances_key | 256 | 256 | 54 | 60 | 218 | 221 | 51 | 53 |
| instances_pkey | 160 | 183 | 82 | 69 | 140 | 144 | 79 | 79 |
| instances_terminal | 128 | 128 | 86 | 83 | 106 | 106 | 74 | 73 |
| queue_state_pkey | 64 | 64 | 1 | 1 | 0 | 0 | 88 | 88 |
| requests_pkey | 448 | 459 | 58 | 59 | 500 | 511 | 57 | 58 |
| requests_recorded | 256 | 261 | 82 | 86 | 263 | 286 | 84 | 82 |
| seq_counter_pkey | 64 | 64 | 0 | 0 | 0 | 0 | 88 | 46 |
| timeline_pkey | 352 | 357 | 85 | 88 | 400 | 423 | 86 | 85 |

#### Heap after the run (dead + free space as % of table)

| Table | A MiB | A dead+free % | B MiB | B dead+free % |
|---|---|---|---|---|
| effects | 2,910 | 41 | 2,275 | 30 |
| enrolment | 352 | 9 | 354 | 1 |
| idem | 182 | 27 | 142 | 9 |
| instances | 4,126 | 25 | 3,904 | 20 |
| queue_state | 32 | 99 | 1 | 32 |
| requests | 877 | 9 | 906 | 7 |
| seq_counter | 32 | 94 | 2 | 81 |
| timeline | 2,231 | 2 | 2,311 | 3 |

#### Plan cache and relation cache, one connection touching every space

| Layout | Statement cache | Spaces | Cold p50 ms | Cold p99 ms | Warm p50 ms | Warm p99 ms | Backend MiB at start | Backend MiB at end | Plans MiB | Prepared statements |
|---|---|---|---|---|---|---|---|---|---|---|
| A | cache | 4096 | 45.3 | 1225.0 | 6.7 | 123.8 | 2 | 1,721 | 1,216 | 81,921 |
| A | none | 4096 | 29.0 | 124.9 | 5.8 | 24.5 | 2 | 686 | 0 | 1 |
| B | cache | 4096 | 14.1 | 138.6 | 5.5 | 9.8 | 2 | 3 | 1 | 21 |
| B | none | 4096 | 8.5 | 19.8 | 10.0 | 21.5 | 2 | 2 | 0 | 1 |

#### Retiring a standard space (idle server, one at a time)

| Method | Spaces | p50 ms | p99 ms | WAL KiB per space | Dead tuples after (layout tables) | Dead catalog tuples after | Manual VACUUM ms | VACUUM WAL MiB |
|---|---|---|---|---|---|---|---|---|
| A drop | 64 | 117.4 | 872.3 | 54 | 468,055 | 73,110 | 1010 | 45 |
| B delete, one txn | 64 | 29.2 | 33.7 | 424 | 2,331,774 | 317 | 37647 | 1,325 |
| B delete, 5k batches | 64 | 72.0 | 80.6 | 452 | 1,823,373 | 317 |  |  |

#### Retiring a full-size shard (125,000 recipients, about 935,000 rows), idle server

| Layout | Method | Load ms | Retire ms | Retire WAL MiB | Dead tuples after | Manual VACUUM ms | VACUUM WAL MiB | B-tree MiB before | B-tree MiB after vacuum | B-tree MiB after refill | Second retire ms |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A | drop | 18078.1 | 425.6 | 0 | 467,903 | 164 | 0 | 2,949 | 2,903 | 2,949 | 13747.2 |
| B | delete | 534830.4 | 2511.5 | 345 | 935,131 | 3448 | 44 | 2,572 | 2,572 | 2,588 | 855.7 |

#### Retiring a full-size shard under load

| Layout | Method | Retire s | Retire WAL MiB | Commit p99 ms before (mean of windows) | Worst window commit p99 ms during | Max commit ms during | Worst window commit p99 ms after | Commits/s before | Commits/s during |
|---|---|---|---|---|---|---|---|---|---|
| A | drop | 3.5 | 8 | 115.7 | 208.6 | 2144.5 | 1080.0 | 1,138 | 939 |
| B | batched | 40.9 | 742 | 23.4 | 27.7 | 2288.5 | 54.9 | 2,515 | 2,138 |

#### Space churn under load (retire one space and create one every 2 s)

| Layout | Retire | Cycles | Retire p50 ms | Retire p99 ms | Create p50 ms | Create p99 ms | Seed p50 ms | Commits/s | Commit start p99 ms | Claim p99 ms | First-touch claim p99 ms | Stale-space errors | Other errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A | drop | 48 | 1695.0 | 10664.0 | 1345.2 | 10790.6 | 1325.7 | 587 | 616.7 | 368.7 | 2229.8 | 0 | 0 |
| B | batched | 58 | 1551.4 | 13425.9 | 22.2 | 1768.2 | 624.8 | 1,173 | 31.9 | 257.4 | 304.0 | 0 | 0 |

## Findings

### FINDING 1: Retiring a space costs A catalog work and B vacuum work, and both grow with the space count

**Layout A.** `DROP SCHEMA … CASCADE` removes about 43 relations. It writes
little WAL (52–54 KiB for a standard space, under 1 MiB for a full-size
shard), leaves no dead rows in the space's tables and needs no table vacuum.
Its time grows with the catalog: on an idle server a standard space took
16 ms at p50 and 19 ms at p99 with 1,024 spaces, and 117 ms and 872 ms with
4,096. Under load at 1,024 spaces it took 0.83 s at p50 and 4.5 s at p99
(churn phase). Each drop leaves dead catalog rows (23,776 after 64 drops at
1,024; 73,110 at 4,096) for the catalog's own vacuum, and the catalog keeps
its size afterwards: 254 MiB at 1,024 and 786 MiB at 4,096 after vacuum,
up from 207 and 757 MiB at setup.

**Layout B.** `DELETE … WHERE space_id = $1` is proportional to the
space's rows, and its dead rows sit in tables every space shares. The delete
itself is quick for a standard space (21 ms at p50 with 1,024 spaces, 29 ms
with 4,096, in one transaction; 56 and 72 ms in 5,000-row batches). The
dead rows then need a vacuum of the shared tables, and every vacuum pass
reads every index of the table end to end (B-tree bulk delete), so its I/O
follows the size of the shared indexes, not the size of what was deleted.
After 64 standard retirements a manual `VACUUM` took 3.3 s and wrote 56 MiB
of WAL at 1,024 spaces, and 37.6 s and 1.3 GiB at 4,096; these also cleared
the dead rows the main run had left (about 2.1 million at 4,096), so they
are upper bounds for the retirements. The full-size shard measurement ran
right after that vacuum and isolates one retire:

| Full-size shard, idle server | 1,024 spaces | 4,096 spaces |
|------------------------------|--------------|--------------|
| A `DROP SCHEMA` | 0.20 s, under 1 MiB WAL | 0.43 s, under 1 MiB WAL |
| A drop of a second shard loaded afterwards | 0.11 s | 13.7 s (not investigated) |
| B `DELETE`, one transaction | 0.79 s, 50 MiB WAL | 2.5 s, 345 MiB WAL |
| B dead rows left | 935,003 | 935,131 |
| B `VACUUM` of the shared tables afterwards | 4.1 s, 428 MiB WAL | 3.4 s, 44 MiB WAL |

Autovacuum does not start on its own after a retire. Its trigger is 20% of
a table's rows (`autovacuum_vacuum_scale_factor`); one full-size shard is
about 10% of `instances` at 1,024 spaces and less at 4,096. The dead rows
wait for the next vacuum that the rest of the workload triggers, or for an
explicit one.

Under load the batched delete of a full-size shard took 95 s at 1,024
spaces (0.3 s for A's drop). In the churn phase, which retires a space and
creates one every 2 s, B's batched delete took 15 s at p50, so B completed
17 cycles in 300 s against A's 99.

At 4,096 spaces, with each layout on its own server, the gap closed: under
churn A's drop took 1.7 s at p50 and 10.7 s at p99, B's batched delete
1.6 s and 13.4 s, and B completed 58 cycles to A's 48. Retiring a full-size
shard under load took A 3.5 s and B 41 s; throughput dipped 18% in A and 15%
in B while it ran, and B's commit p99 stayed at 23–28 ms against A's
116–209 ms (1.1 s in the windows after the drop). B's 15 s deletes at 1,024
spaces ran on a server whose shared tables carried a large vacuum backlog
from the earlier phases (see Limitations).

**Index bloat after retire.** After the vacuum, B's freed index pages are
reused: the B-tree indexes measured 1,263 MiB before a full-size shard was
retired, 1,263 MiB after the vacuum, and 1,278 MiB after a new full-size
shard was loaded. A retire leaves no lasting index bloat once vacuumed; it
leaves vacuum work.

### FINDING 2: Steady-state index growth and bloat do not differ much

Per million commits in the 1,024-space main runs, heap grew 1,219 MiB in A
and 901 MiB in B, and indexes 266 and 246 MiB; at 4,096 spaces, heap 3,077
and 2,892 MiB, indexes 411 and 474 MiB. Leaf density of the claim index fell
to 27% in A and 32% in B over the 1,024-space run; the other indexes stayed
within a few points of each other. Layout A pays a fixed floor per space:
every index is at least two pages and every table at least one, so at 1,024
spaces the empty `effects_claim` indexes take 8 MiB in A and under 1 MiB in
B, and the one-row `queue_state` and `seq_counter` tables are 94–99% empty
space. Shared indexes did not bloat more than per-space indexes under the
same churn.

### FINDING 3: Layout A's per-connection memory makes a shared statement cache impossible and a large pool expensive

In layout A each space has its own statement text, so a connection holds
one prepared statement per space per statement, and it caches the relation
descriptors of every space it touches. One connection touching every space:

| Spaces | A, cached statements | A, no statement cache | B (either) |
|--------|----------------------|-----------------------|------------|
| 1,024 | 522 MiB (304 MiB plans, 20,481 statements) | 179 MiB | 2–3 MiB |
| 4,096 | 1,721 MiB (1,216 MiB plans, 81,921 statements) | 686 MiB | 2–3 MiB |

At the end of the 1,024-space main run the 24 worker backends held 402 MiB
each, 9.6 GiB in all; B's held 3 MiB each. With no statement cache, every
request in A is parsed and planned. First touch of a space by a connection
(the relation cache filled from the catalog) cost 12.9 ms at p50 for the 20
statements at 1,024 spaces and 45 ms (p99 1.2 s) at 4,096; B's was 5–14 ms.
A connection pool for layout A needs space affinity (each connection serving
a bounded set of spaces) to keep memory and first-touch cost down.

### FINDING 4: Layout A turns autovacuum into thousands of small jobs, and the analyzes stall every backend

| | A, 1,024 | B, 1,024 | A, 4,096 | B, 4,096 |
|---|---|---|---|---|
| Autovacuums in the 600 s main run | 13,437 | 35 | 2,302 | 12 |
| Autoanalyzes | 24,113 | 42 | 3,000 | 15 |
| Autovacuum time (s) | 138 | 139 | 254 | 133 |
| Worker-seconds busy, of 1,800 | 682 | 179 | 1,377 | 353 |

Small per-space tables cross autovacuum's thresholds (50 rows plus 20%)
constantly, so A's three workers run thousands of short jobs and walk
44,000 or 177,000 relations each cycle. Each analyze invalidates the table's
cached relation descriptor and every cached plan that uses it, in every
backend. In A's 1,024-space main run, 26 of 60 ten-second windows contained
a commit over 5 s (the longest 45 s); B had none. Sampling wait events each
second showed those windows in two forms: all backends on CPU with
throughput down five to twenty times (rebuilding caches and re-planning),
or backends in `IO:DataFileWrite`, writing dirty pages spread over tens of
thousands of files. Checkpoints in A synced 14,356 to 39,686 files, with
sync phases of 13 to 52 s. Giving autovacuum six workers and a cost limit of
2000 made B faster (2,397 commits/s, start-commit p99 10 ms) and A slower
(1,129 commits/s, 8 stall windows): more analyzes, more invalidation. The
cause is inferred from wait events and these runs; `perf` could not profile
the server on this host.

In layout B, vacuum is a few large jobs. Each pass over a shared table scans
all of its indexes, so the cost of a pass follows total data: at 1,024
spaces, 37 passes in 600 s scanned 1.77 million pages and wrote 1 GiB of
WAL. Default autovacuum did not keep up with this write rate in either
layout; dead rows reached 0.2–2.4 million.

### FINDING 5: Under SERIALIZABLE, layout B shares predicate locks across spaces

PostgreSQL's serializable checking records reads as predicate locks on
tuples, index pages or whole relations. In layout A those locks never cross
a space. In layout B they cross spaces wherever a read covers a shared page
or relation:

- A sequential scan locks the whole relation. With 16 spaces the planner
  read the one-page shared `seq_counter` table by sequential scan, and every
  commit in every space conflicted with every other. With 1,024 spaces the
  table is several pages and the planner used the index anyway (the
  "sequential scans allowed" ablation: 4,515 commits/s, no harm).
- A GIN scan locks the whole index while the index has a pending list
  (`fastupdate`, on by default).
- A read of a range of a shared index locks its pages, and more than 32 page
  locks in one relation become a lock on the relation
  (`max_pred_locks_per_relation`). At 4,096 spaces with no statement cache,
  the planner answered the await-key lookup in B with a `BitmapAnd` of the
  GIN index and the claim index's range for the space (A's plan used the GIN
  index alone). B's main run then retried 236,701 commits on read/write
  dependency failures, about half of all commits, against 4,780 in A, and
  committed 762 per second against A's 1,234.

That rate did not reproduce. Two 150 s runs on the same database after the
other 4,096-space phases, sampling SIRead locks every 30 s, gave:

| B at 4,096, no statement cache | Await lookup plan | SIRead page locks on the shared claim index | Commits/s | Dependency retries | Start-commit p99 | Effect-commit p99 |
|---|---|---|---|---|---|---|
| GIN on `await_keys` (as in the main run) | `BitmapAnd` of GIN and claim-index range | 172–253 pages held | 725 | 325 of 110,055 | 68 ms | 155 ms |
| `btree_gin (space_id, await_keys)` | GIN alone | none | 1,086 | 390 of 163,117 | 26 ms | 36 ms |

So the `BitmapAnd` plan does put predicate locks on pages of a shared index,
and replacing it cut commit p99 by two to four times. What drove half the
main run's commits into retries is not explained: that run's wait samples
show `LWLock:PredicateLockManager` and `LWLock:SerializableXactHash` among the
top waits, which points at SSI's shared bookkeeping, but this spike did not
isolate it. It is a risk for layout B under `SERIALIZABLE` that a
PostgreSQL lowering should test for before it ships.

At 1,024 spaces with the mitigations in place (index scans in commits, GIN
`fastupdate = off`), both layouts retried about 4.5% of commits on
serialization failures, mostly the per-space timeline counter row. The
`btree_gin (space_id, await_keys)` variant of the GIN index ran 2,950
commits/s with 1,757 dependency retries in 120 s, so including the space id
in the GIN index is safe once `fastupdate` is off.

A compiler targeting layout B must therefore control plans inside
serializable groups: no sequential scans of shared tables, no range reads of
shared indexes where a key lookup will do, `fastupdate = off` on GIN
indexes. Layout A gets this isolation from the table boundary.

### FINDING 6: Creating a space

On an idle server, created one at a time: A took 21 ms at p50 (34 ms p99)
and 640 KiB of WAL with 1,024 spaces, and 48 ms (139 ms p99) and 801 KiB
with 4,096. B registers a row and its control rows: 5–7 ms, almost all of it
the commit's WAL flush, and 1–5 KiB of WAL. Under the churn load at 1,024
spaces A's create took 238 ms at p50 and 3.0 s at p99; B's 18 ms and 2.1 s.

### FINDING 7: Catalog size

| Spaces | A `pg_class` rows | A `pg_attribute` rows | A catalog | B `pg_class` rows | B catalog |
|--------|-------------------|-----------------------|-----------|-------------------|-----------|
| 1,024 | 44,453 | 244,901 | 207 MiB | 464 | 8 MiB |
| 4,096 | 176,549 | 969,893 | 757 MiB | 464 | 8 MiB |

Layout A's catalog grows by about 43 relations and 185 KiB per space.
Tools that walk the catalog slow with it: the index-density scan in this
harness took 73 s at 4,096 spaces in A and 3 s in B, and
`pg_relation_size` over A's relations had to be split into 16 transactions
because one transaction cannot hold locks on 176,549 relations
(`max_locks_per_transaction` × connections). `pg_dump`, logical replication
setup and any tool that lists tables inherit the same cost.

### FINDING 8: Throughput and latency

| Run | A commits/s | B commits/s | A start-commit p99 | B start-commit p99 | 10 s windows with a commit over 5 s (A / B) |
|-----|-------------|-------------|--------------------|--------------------|-----------------------------------------------|
| 1,024, fresh, statement cache | 1,788 | 4,155 | 68 ms | 8.8 ms | 26 / 0 |
| 4,096, fresh, no statement cache | 1,234 | 762 | 96 ms | 49 ms | 20 / 15 |
| 1,024, later, no statement cache | 1,628 | 1,282 | 33 ms | 20 ms | 4 / 7 |
| 1,024, later, `synchronous_commit=on` | 262 | 582 | 1,242 ms | 647 ms | 2 / 5 |
| 1,024, later, autovacuum tuned | 1,129 | 2,397 | 52 ms | 10 ms | 8 / 3 |

Claim latency at 1,024 spaces in the main run: A 4.0 ms at p50 and 37 ms
at p99; B 3.2 and 7.1 ms. Under `synchronous_commit=on` both layouts wait on
WAL flush (92–94% of sampled waits) and this host's disk sets the numbers.
B's 4,096-space main run is the serialization-retry storm of Finding 5. In
the two other 4,096-space phases that ran both layouts, B was faster with a
lower tail: under load during a shard retire, 2,515 commits/s against A's
1,138 (commit p99 23 against 116 ms); under churn, 1,173 against 587
(start-commit p99 32 against 617 ms). At 4,096 spaces neither
layout reached the receipt and completion transitions in 600 s (1.2
million seeded instances), so those runs exercise the start and effect
commits only.

## Trade-offs

| Concern | Layout A: tables per space | Layout B: shared tables |
|---------|----------------------------|-------------------------|
| Retire a space | `DROP SCHEMA`: no dead rows, no table vacuum; slows with catalog size (p99 0.9 s idle at 4,096, 4.5 s under load at 1,024) and bloats the catalog | `DELETE` by space id: cost proportional to the space's rows, then a vacuum pass that reads every shared index (3.4–4.1 s per full-size shard here); autovacuum does not trigger on one retire |
| Index bloat | Per-space floor of two pages per index; no cross-space effect | Same steady-state growth; freed pages reused after vacuum |
| Vacuum and analyze | Thousands of small jobs; analyzes invalidate caches in every backend and stall the workload | Few large jobs; each pass scans every shared index; must be scheduled after retires |
| Memory per connection | Grows with spaces touched: 179–686 MiB without statement cache, up to 1.7 GiB with one | 2–3 MiB |
| Prepared statements | One per space per statement; unusable at thousands of spaces without space affinity | One per statement |
| Catalog | 43 relations per space; 757 MiB at 4,096 | Fixed: 464 relations |
| Checkpoint and file handles | One file set per space; checkpoints sync tens of thousands of files | Fixed file count |
| Serializable isolation | Predicate locks never cross spaces | The compiler must keep reads off shared pages and relations |
| Create a space | 21–48 ms and 0.6–0.8 MiB WAL of DDL | One row insert |
| Different schema versions | Natural: each space has its own DDL | One table set per schema version; a space on a new version uses that version's tables |

## Retiring a run inside a workflow's space (D50)

### Method

One database holds one workflow's queue, built with the shapes and
statements of the PostgreSQL executor in `crates/fireweed-dsl-postgres`
(commit c4f9df67 on `claude/fireweed-interface-definition-0a54e5`):

- **Table**: `id`, `key`, `state`, `priority`, `due_at`, `attempts`,
  `version`, lease owner and token, created, updated and finished times, a
  `jsonb` body (about 0.7 KiB), and the run as an indexed field `f_run`;
  `fillfactor = 80`.
- **Indexes**: primary key; unique `key`; the claim index
  `(due_at, priority, id) WHERE state IN ('pending', 'leased')`; `finished_at`
  where set; `due_at` where leased (the sweep); `(f_run, id)`.
- **Claim**: the executor's CTE, `ORDER BY due_at, priority, id LIMIT 8 FOR
  UPDATE SKIP LOCKED`, then `UPDATE … FROM` the CTE.
- **Settle**: `UPDATE … FROM jsonb_to_recordset(…)` guarded by lease token.
- **Execution**: statements unprepared (`query_typed`), at READ COMMITTED.

The queue holds about 1 million items: one finished run of 300,000
completed items (run 1, loaded first, as the oldest run would be) and four
live runs of 175,000 items each, 25,000 of them pending. Sixteen workers
loop: claim up to 8 due items; settle the batch, four in five back to
pending with a 1–10 s delay and one in five completed and replaced by a new
pending item in a random live run; read one live item by key. Workers use
`synchronous_commit = off`, as in the space-count runs. A third server,
`fw-layout-pg-wq`, has the same image and settings; the other two were
stopped during these runs.

| Variant | Table | Retire run 1 at 120 s | Run length |
|---------|-------|-----------------------|------------|
| Plain | One table | `WITH m AS (SELECT id … WHERE f_run = 1 ORDER BY id LIMIT 1000 FOR UPDATE) DELETE … USING m`, repeated until empty | 600 s, then manual `VACUUM` |
| LIST, 5 partitions | `PARTITION BY LIST (f_run)`, one partition per run | `ALTER TABLE q DETACH PARTITION q_1 CONCURRENTLY`; `DROP TABLE q_1` | 600 s, then manual `VACUUM` |
| LIST, 50 and 500 partitions | The same 1 million items over 50 or 500 runs | none | 180 s |
| Plain and narrow, steady | One table, or a narrow `q_lease (id, state, priority, due_at, attempts, lease_token, lease_owner)` holding the claim and sweep indexes beside a wide `q` | none | 300 s each, fresh load |

A partitioned table's primary key and unique key must include the
partition key, so in the LIST variants they are `(id, f_run)` and
`(key, f_run)`, and statements carry `f_run` wherever they look an item up
(the settle and the read).

### Results

**Retiring a 300,000-item run under load**

| | Plain: stepwise `DELETE` | LIST: detach and drop |
|---|---|---|
| Time to retire | 18.6 s (301 steps; step p50 23 ms, p99 1.2 s, max 4.5 s) | 0.23 s (detach 47 ms, drop 180 ms) |
| Claim batches/s, before / during / next 60 s | 650 / 797 / 810 | 769 / 493 / 523 |
| Claim p99, mean of 5 s windows, before / during / next 60 s | 28 / 550 / 14 ms | 25 / 33 / 28 ms |
| Worst claim during the retire | 2.2 s (one 5 s window: 952 claims, waits on `LWLock:BufferContent` and WAL) | 41 ms |
| WAL rate, before / during | 8.0 / 23.5 MB/s | 9.5 MB/s / none |
| Dead tuples, peak | 1.34 million (churn plus the run) | 0.84 million (churn) |
| Autovacuum on the queue during the run | 9 passes, 52 s in total | 40 passes (per partition), 42 s in total |
| Manual `VACUUM` after the run | 0.55 s | 0.43 s |

The plain table's claim latency also follows a sawtooth with a period of
about a minute (p50 5 to 12 ms) whether or not a run is being deleted:
every claim and settle moves `due_at`, so it is never a HOT update and adds
an entry to every index, and the claim index's leaf density was 23–54% at the
end of the plain runs. That churn, not the run delete, produced most of the dead
tuples.

**What LIST partitioning by run costs claims** (1 million items in every
case; claim planning and execution measured with `EXPLAIN ANALYZE`, three
times each, on an idle server)

| Partitions | Claim batches/s | Claim p50 / p99 | Settle p50 / p99 | Planning one claim | Executing it |
|------------|-----------------|-----------------|------------------|--------------------|--------------|
| none (plain) | 995 (retire run), 662 (steady run) | 6.9 / 21.6 ms | 5.2 / 33.9 ms | 1.6–1.7 ms | 0.9–1.3 ms |
| 5 | 571 | 8.3 / 30.1 ms | 10.5 / 62.4 ms | 4.4–5.0 ms | 1.5–2.3 ms |
| 50 | 205 | 42.9 / 92.8 ms | 30.1 / 63.4 ms | 30–33 ms | 5.9–7.3 ms |
| 500 | 24 | 401 / 704 ms | 246 / 413 ms | 234–239 ms | 34–42 ms |

**Narrow lease table (question 40)**, 300 s each from a fresh load

| | Plain | Narrow lease table |
|---|---|---|
| Claim batches/s | 662 | 710 |
| Claim p50 / p99 | 8.9 / 21.2 ms | 8.5 / 22.0 ms |
| Settle p50 / p99 | 9.6 / 59.7 ms | 9.1 / 54.9 ms |
| Point read by key p50 / p99 | 0.70 / 3.9 ms | 1.21 / 4.7 ms (join) |
| WAL per claim and settle of a batch | 13.3 KB | 10.4 KB |
| Index growth / heap growth in 300 s | 106 / 380 MiB | 110 / 371 MiB |

### Findings

**FINDING 9: A stepwise delete by run is a modest cost.** Deleting 300,000
items in 1,000-row steps took 18.6 s while claims ran. Claims slowed badly
once, for about 5 s (p99 2.1 s), while the delete tripled the WAL rate and
backends queued on buffer-content locks; for the rest of the delete and
afterwards, claim latency was no worse than before. The deleted rows became
dead tuples beside the much larger number the claim churn leaves, and the
same autovacuum passes reclaimed both. Retirement does not need its own
mechanism; it needs autovacuum settings sized for the queue's churn, and
steps small enough (and possibly paced) that one step does not hold buffer
locks for seconds.

**FINDING 10: Partitioning by run makes retirement free and claims expensive.**
Detaching and dropping a run's partition took 0.23 s with no effect on
claims and nothing to vacuum. But a claim cannot name a run, so the planner
cannot prune partitions: each claim plans and runs a merge over every
partition's claim index. Claim throughput fell 43% with 5 partitions, 79%
with 50 and 98% with 500, and planning alone took 236 ms at 500. Preparing
the statement would remove the planning but leave execution growing about
35-fold from one table to 500 partitions. HASH partitioning would not help
retirement either, because a hash partition holds many runs and a run
could not be detached alone. A workflow that keeps tens of runs would pay
more for claims every second than it saves at retirement.

**FINDING 11: A narrow lease table saves WAL but not much else.** Moving the
lease columns and claim indexes into a narrow table cut WAL per claim and
settle by 22% and raised claim throughput by 7%, while point reads that join
the two tables were 0.5 ms slower at p50. Index growth was the same: since
PostgreSQL 14, bottom-up index deletion removes the version churn that
non-HOT updates leave in indexes whose keys did not change, so the wide
table's other indexes were not bloating much to begin with. One run per
variant on this host cannot separate a 7% difference from noise.

## The workflow space under D53: 64 open runs

The owner then reaffirmed one space per workflow, holding all its versions
and runs, with a limit on open runs (D53, draft limit 64), and named one
space per run as the alternative if a workflow outgrows a space. This set
measures that unit.

### Method

The same harness, table shapes, statements, workload and settings as the
D50 set, on a fourth server (`fw-layout-pg-d53`, same image and settings),
with 80 runs in one workflow queue:

| Queue | Open runs | Finished runs awaiting retirement | Items |
|-------|-----------|-----------------------------------|-------|
| 1M | 64 × 12,000 items (1,500 pending each) | 16 × 15,000 | 1.01 million |
| 4M | 64 × 50,000 items (1,500 pending each) | 16 × 50,000 | 4.0 million |

Each queue ran as one plain table and as a table LIST-partitioned by run
(80 partitions). Sixteen workers ran for 420 s; from 60 s, one finished run
was retired every 15 s, by stepped `DELETE` (1,000 rows per step) or by
`DETACH PARTITION CONCURRENTLY` and `DROP`. A manual `VACUUM` followed each
run.

### Results

| | Plain, 1M | LIST 80, 1M, first run | LIST 80, 1M, repeat | Plain, 4M | LIST 80, 4M |
|---|---|---|---|---|---|
| Claim batches/s (8 items each) | 884 | 47 | 286 | 913 | 289 |
| Claim p50 / p99 | 6.9 / 24 ms | 37 ms / 4.6 s | 30 / 74 ms | 7.8 / 26 ms | 31 / 63 ms |
| Claim p99 before / during retirements (mean of 5 s windows) | 14 / 14 ms | 3.2 / 3.3 s | 52 / 57 ms | 12 / 19 ms | 70 / 56 ms |
| Settle p50 / p99 | 5.5 / 52 ms | 28 ms / 2.3 s | 20 / 50 ms | 5.1 / 47 ms | 19 / 40 ms |
| Retiring one finished run | 0.36 s p50, 0.42 s max (15 steps) | detach 14–44 s, drop up to 17 s; 11 of 16 retired in the run | detach 42–122 ms, drop up to 53 ms | 1.3 s p50, 2.6 s max (50 steps) | detach 39–269 ms, drop up to 69 ms |
| Delete step p50 / p99 / max | 22 / 51 / 58 ms | — | — | 27 / 78 / 103 ms | — |
| Dead tuples, peak | 1.30 million | 0.15 million | 0.28 million | 1.78 million | 0.81 million |
| Autovacuum passes / time in the run | 6 / 35 s | 54 / 99 s | 432 / 17 s | 5 / 52 s | 115 / 9 s |
| Manual `VACUUM` afterwards | 1.8 s | 46.6 s | 0.8 s | 1.1 s | 0.75 s |

Planning one claim on the 4M partitioned queue after its retirements (64
partitions): 20 ms, and executing it 5 ms; on a plain table, 1.6 ms and
under 1.3 ms (D50 set). In the plain queues, throughput fell in the last
two minutes of each run (to about 520 batches/s) as claim churn built up
dead tuples (claim index density 34–47%); that happened in both sizes and
after the retirements were done.

### Findings

**FINDING 12: In the D53 unit a stepped delete retires a run in seconds
and claims do not notice.** A 15,000-item run took 0.36 s and a 50,000-item
run 1.3 s; the slowest delete step was 103 ms. Mean claim p99 was 14 ms
before and during the retirements at 1M items, and 12 and 19 ms at 4M.
The only stall seen in any stepped delete was the single 5 s window in the
D50 set's 300,000-item run.

**FINDING 13: At 64–80 run partitions, partitioning costs claims far more
than it saves at retirement.** With 80 partitions claims ran at 286–289 batches/s
against 884–913 for the same items in one table, at four times the median
latency, and every claim spent 20 ms planning over all partitions. Detach
and drop then took under 0.3 s per run. The first 1M partitioned run went
much worse: claims fell to 47 batches/s with p99 over 3 s before any
retirement began, waiting mostly on buffer-content locks (36% of samples)
and WAL writes (20%), and each `DETACH PARTITION CONCURRENTLY` waited 14–44 s
for the claims holding the partition. A repeat on a fresh load did not
reproduce it (waits almost all CPU); it is not explained, and it shows that
a partition detach is only as quick as the slowest claim it must wait for.

**FINDING 14: A workflow did not outgrow one space between 1M and 4M items.**
Quadrupling the queue left claim throughput, claim latency and retirement
latency close to unchanged (Finding 12): a claim reads the claim index, which
holds only pending and leased items, so its cost follows the pending count
and the churn, not the total. What grows with size is the time of each
vacuum pass and of a stepped delete, which is proportional to the run being
retired (18.6 s for 300,000 items in the D50 set). Signs that a workflow
had outgrown its space would be a queue whose churn outruns autovacuum
(dead tuples climbing across passes) or runs so large that their stepped
delete takes minutes; neither appeared here. One space per run would make
retirement a `DROP SCHEMA` but multiply the space count by up to 64 open
runs per workflow: 16 workflows would already be 1,024 spaces, where
per-space tables showed multi-second stalls and hundreds of MiB per
connection (Findings 3 and 4).

## Recommendation

The summary gives the recommendation. The reasoning follows.

### Layout

At 1,024 spaces and more, **layout B**, with these conditions.

Layout A's costs scale with the number of spaces on every connection and
every maintenance cycle: memory per backend, catalog size, autovacuum and
autoanalyze jobs and the cache invalidations they send to every backend,
checkpoint file counts, and the first touch of a space. They are properties
of PostgreSQL with hundreds of thousands of relations; a compiler can bound
them (space affinity per connection, autovacuum and analyze thresholds per
table) but not remove them. They produced the worst latency in this spike:
26 of 60 ten-second windows with a commit over 5 s at 1,024 spaces. A
prepared-statement cache, which the compiler would otherwise rely on, is
impractical in layout A at thousands of spaces.

Layout B's costs sit in two places the engine controls:

1. **Retirement.** A retire is a batched `DELETE` by space id followed by a
   vacuum pass over every shared table it touched. The engine must schedule
   that vacuum (autovacuum will not start for one retire), give shared
   tables per-table autovacuum settings sized for the write rate
   (`autovacuum_vacuum_scale_factor`, `autovacuum_vacuum_threshold`), and
   rate-limit retires so their deletes and vacuums do not crowd out live
   traffic.
2. **SERIALIZABLE plans.** Group commits must not read shared pages beyond
   their keys: no sequential scans of shared tables, no range reads of
   shared indexes where a key lookup will do (use
   `btree_gin (space_id, …)` for multi-valued fields), GIN indexes with
   `fastupdate = off`. The lowering should be tested for serialization
   failure rates at thousands of spaces, because the retry storm in the
   4,096-space main run is not explained.

Partitioning shared tables by retire unit, proposed here before D50, was
measured under D50 (Finding 10): partitioning a queue by run makes every
claim scale with the number of partitions, so it is not recommended.

**What would change this.** Below 1,024 spaces per database (not measured
here), layout A's per-space costs shrink in proportion, its `DROP SCHEMA`
retire of a whole workflow stays cheap, and it keeps serializable
isolation inside the space without plan rules. Under D50, where a space is
a workflow, a few hundred spaces per database is plausible, and there
layout A, as the executor implements it, is a reasonable choice.

### Retiring a run (D50, D53)

Use one table per queue and the executor's bounded `DELETE` by run
(question 42's `retire`), with autovacuum settings sized for the queue's
churn and steps paced if a step's latency grows (Findings 9 and 12). Do
not partition by run (Findings 10 and 13). Keep one space per workflow
rather than one per run (Finding 14).

### Question 40

Keep the lease columns in the item table (Finding 11). Revisit if WAL
volume, rather than latency, becomes the limit.

## Reproduction

The harness is `scripts/pg-layout-spike/` (a standalone Cargo project, not a
workspace member). It was removed after commit 41a6adf4, with the raw results
below; `git checkout 41a6adf4 -- scripts/pg-layout-spike` restores both.
PostgreSQL queue throughput through the DSL is now measured by
`scripts/perf/run.sh`.

```bash
cd scripts/pg-layout-spike
cargo build --release
./measure.sh container                       # PostgreSQL 18, settings above, port 55440
docker logs -f -t fw-layout-pg > pg.log &    # keep the server log (docker rotates it)
PGLOG=$PWD/pg.log ./measure.sh phase 1024 setup stats0 run stats1 plancost createretire big bigload churn
PGLOG=$PWD/pg.log ./ablate.sh 1024 diag noprep durable tuned btreegin seqscan

# 4,096 spaces: layout B on its own server so the layouts do not share autovacuum.
./measure.sh container fw-layout-pg-b 55441
docker logs -f -t fw-layout-pg-b > pg-b.log &
docker exec fw-layout-pg psql -U postgres -d layout -c "DROP DATABASE layout_b"
PGLOG=$PWD/pg.log CONTAINER_B=fw-layout-pg-b URL_B=postgres://postgres:fw@127.0.0.1:55441 \
  PGLOG_B=$PWD/pg-b.log PREP=none SIZES=off \
  ./measure.sh phase 4096 setup stats0 run stats1 plancost createretire big bigload churn

python3 summarize.py results 1024
```

The D50 measurements use the `wq-setup` and `wq-run` commands (source in
`src/wq.rs`) against a third server:

```bash
./measure.sh container fw-layout-pg-wq 55442
B=target/release/pg-layout-spike; big="--runs 5 --run-items 175000"
$B wq-setup --mode plain $big --pending 25000 --retire-items 300000
$B wq-run --mode plain $big --secs 600 --threads 16 --retire-at 120 --step 1000 --vacuum-after --out retire-plain.json
$B wq-setup --mode list $big --pending 25000 --retire-items 300000
$B wq-run --mode list $big --secs 600 --threads 16 --retire-at 120 --vacuum-after --out retire-list5.json
$B wq-setup --mode list --runs 500 --run-items 2000 --pending 200 --retire-items 2000
$B wq-run --mode list --runs 500 --run-items 2000 --secs 180 --threads 16 --out steady-list500.json
$B wq-setup --mode narrow $big --pending 25000 --retire-items 300000
$B wq-run --mode narrow $big --secs 300 --threads 16 --out steady-narrow.json
```

Their raw results are in `scripts/pg-layout-spike/data/results-d50.tar.gz`.
The D53 runs add `--runs 80 --finished 16` and retire every 15 s:

```bash
$B wq-setup --mode plain --runs 80 --finished 16 --run-items 12000 --pending 1500 --retire-items 15000
$B wq-run --mode plain --runs 80 --finished 16 --run-items 12000 --secs 420 --threads 16 \
  --retire-at 60 --retire-every 15 --vacuum-after --out run-plain-1m.json
```

with `--mode list` for the partitioned queue and `--run-items 50000
--retire-items 50000` for 4M items. Raw results:
`scripts/pg-layout-spike/data/results-d53.tar.gz`.

The raw results of the space-count measurements (every JSON file the harness wrote, the
SIRead-lock samples and query plans of the Finding 5 follow-up, and the
autovacuum log summaries) are in `scripts/pg-layout-spike/data/results.tar.gz`.
The Finding 5 follow-up ran `pg-layout-spike run --url … --layout b --secs
150 --prep none --sizes off` twice, sampling `pg_locks` for `SIReadLock`
every 30 s, before and after replacing the GIN index with
`btree_gin (space_id, await_keys)`.

The 1,024-space main runs used `SIZES=on` (relation sizes in every 15 s
sample); a repeat without them gave the same throughput (1,697 against
1,788 commits/s for A).
