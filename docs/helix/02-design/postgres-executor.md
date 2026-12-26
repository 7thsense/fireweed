---
ddx:
  id: design-postgres-executor
  depends_on:
    - adr-data-plane-interface-implementation-boundary
    - api-data-plane-dsl
  status: accepted
---

# PostgreSQL 18 executor (`fireweed-postgres`)

**Target:** PostgreSQL 18 (ADR-027 D44).
**Contract:** [API-008](contracts/API-008-data-plane-dsl.md).
**Related:** [ADR-027](adr/ADR-027-data-plane-interface-is-the-implementation-boundary.md),
[API-009](contracts/API-009-umf-space-documents.md).

`fireweed_postgres::PgExecutor` implements `fireweed_dsl::Executor` over a
pool of connections; the same five operations are free functions over one
`tokio_postgres::Client`. It holds no state in the process between calls:
every call reads what it needs from the database.

## Column types

| DSL type | PostgreSQL column |
|----------|-------------------|
| `text` | `text COLLATE "C"` |
| `int` | `bigint` |
| `float` | `double precision` |
| `bool` | `boolean` |
| `timestamp` | `timestamptz` |
| `json` | `jsonb` |
| `text_set` | `text[]` (sorted in code-point order via `fireweed.text_set`) |

## Catalog and schema layout

- **Catalog.** `fireweed.spaces` maps `(tenant, space)` to the PostgreSQL
  schema holding the space, the stored schema document and the space's
  request horizon. `fireweed.catalog_revision()` states the catalog's
  revision and records the SHA-256 of the `fireweed.json_set` installed with
  it. When the two do not match, an older build has put its own functions
  back, and the catalog counts as revision 0. A program on an older catalog
  than its build needs is refused (API-008, Upgrading a PostgreSQL
  deployment).
- **One PostgreSQL schema per space.** Each space schema holds:
  - one table per queue (`q_<name>`, created with `fillfactor = 80`) and
    one per table (`t_<name>`), with declared fields as columns `f_<name>`;
  - `fw_requests` (request records, indexed by `issued_at`);
  - `fw_queue_state` (paused flags);
  - `fw_sequences` (sequenced-table counters);
  - the sequence `fw_versions`, from which every write takes a version.

  Whether spaces should instead share tables is ADR-027 question 31
  ([SPIKE-002](spikes/SPIKE-002-postgres-space-layout.md)).

- **Indexes per queue:**
  - unique index on `key`;
  - partial claim index `(due_at, priority [DESC], id) WHERE state IN ('pending', 'leased')`;
  - partial retention index `(finished_at) WHERE finished_at IS NOT NULL`;
  - btree `(state, due_at, attempts)` (`q_<name>_state`), for sweeps and
    counts by state;
  - per declared indexed field: btree `(f_<field>, id)` for scalar fields,
    or GIN for `text_set`.

- **Page fillfactor.** `fillfactor = 80` leaves 20% free space per page so
  updates of unindexed fields — including lease-fenced `renew` patches that
  omit `lease` — can take PostgreSQL's HOT update path without rewriting
  indexes. Claims, settles and deadline-extending renews modify indexed
  columns and therefore update every index on the item (ADR-027 Q40).

Queue and table DDL matches what UMF's `umf.tables` compiler renders for
the same objects (API-009): text columns use `COLLATE "C"`, and partial
predicates match UMF's rendering. `text_set` values are kept in code-point
order (`fireweed.text_set` sorts with `COLLATE "C"`).

## Running a program

1. `BEGIN`.
2. In one pipelined flight: set transaction settings (`TimeZone = 'UTC'`,
   `statement_timeout = '5s'`, `enable_seqscan = off`, and `synchronous_commit = off`
   for `fire_and_forget`), set a savepoint, call
   `fireweed.open_space(tenant, space, request_id, fingerprint, issued_at)`
   (reads the schema row; when `request_id` is present, refuses expired
   requests and writes/replays the request record), and set a second
   savepoint.
3. Check the program against the schema in Rust (`fireweed-dsl`).
4. Run each statement as one SQL statement.
5. Write the response (when `request_id` is set) and `COMMIT`.

Queries are sent unprepared with every parameter typed `text` and cast in
SQL, so each costs one round trip and nothing is prepared or cached per
connection. `enable_seqscan = off` ensures the planner uses the index path
the checker required even on small tables. `apply_schema` runs under
`SET LOCAL lock_timeout = '4s'` so `ALTER TABLE` never stalls claims behind
an unbounded lock wait.

For `execute_batch`, space and schema lookup are amortized once per batch
and sub-program setup is pipelined inside one transaction with one commit.

## Runtime telemetry

With `telemetry` enabled, direct and pooled calls emit API-008 runtime events.
`contention_retry` identifies the failed load, program or commit phase and
SQLSTATE `40001` or `40P01` only when another attempt will run. Batch item
retry events wait for a successful transaction commit; a retryable commit
supersedes the pending item details, and savepoint cleanup errors abort.
`statement_canceled` fires once per mapped PostgreSQL error with SQLSTATE
`57014` or `55P03`. SQLSTATE `55P03` on the blocking `apply_schema` catalog
`FOR UPDATE` lookup reports `lock_timeout` with `configured_limit_ms` equal
to that transaction's lock timeout. Every other `57014` or `55P03` reports
`cancel_cause_unknown` with limit 0, including statement timeouts configured
by Fireweed. Events omit diagnostics and SQL. Execute, batch, sweep and schema
apply set a 5 s statement timeout. Schema apply also sets a 4 s lock timeout.

## Time and durability

- **Time.** `fireweed.now()` defaults to `now()` (the transaction start
  time). PostgreSQL conformance tests override the session setting
  `fireweed.now`. When a host supplies a clock through
  `fireweed::open_with_clock`, the executor sets `fireweed.now` locally for
  each program, batch, or sweep transaction. Transaction end clears the
  override before the executor reuses the connection. In a scope (API-008
  §Scopes) `fireweed.now` is set again for each program, to the host's clock or
  to `clock_timestamp()`, so a lease runs from the program that takes it and not
  from the opening of the scope.
- **Durability.** PostgreSQL is assumed fully replicated (ADR-027 D14).
  A transaction reporting `durable` raises `synchronous_commit` from `off`
  to `on` and preserves settings that already wait for a flush. Each program
  reporting `durable` emits a transactional WAL record with
  `pg_catalog.pg_logical_emit_message(true, 'fireweed', '')`. The commit
  flushes earlier WAL even for a read, replay, or claim that matches no rows.
  If the server refuses to emit the record, the program fails. In a batch
  its savepoint limits the rollback to that program.
  When the batch has no durable programs, `fire_and_forget` sets
  `SET LOCAL synchronous_commit = off`.

## Statement SQL lowering

Literals and parameters are always bound, never spliced into SQL text.
Identifiers are validated DSL names and quoted.

| Statement | SQL shape |
|-----------|-----------|
| `insert` | `INSERT … SELECT … FROM jsonb_to_recordset($rows) … ON CONFLICT … DO NOTHING / DO UPDATE … WHERE <expired or merge rules hold> RETURNING`, joined back to input rows |
| `claim` | `UPDATE q SET … FROM (SELECT id FROM q WHERE <claimable> AND <where> ORDER BY due_at, priority, id LIMIT $n FOR UPDATE SKIP LOCKED) c WHERE q.id = c.id RETURNING …` |
| `settle`, `renew` | `UPDATE q SET … FROM jsonb_to_recordset($items) i WHERE q.id = i.id AND q.lease_token = i.token AND (i.version IS NULL OR q.version = i.version) AND (<unexpired>) IS TRUE RETURNING q.id, q.version`. `IS TRUE` keeps the lease test out of the `(state, due_at, attempts)` index, so items are found by id even when statistics predate a burst of claims. Per-item `params` are further columns of `i` |
| `update` | `WITH m AS (SELECT id, <old merge fields> … ORDER BY id LIMIT $limit + 1 FOR UPDATE), total AS (…), u AS (UPDATE … FROM <first $limit of m> WHERE <count passes> RETURNING <merge checks>) SELECT …` |
| `delete` | The same shape with `DELETE … USING` (and optional `on_limit: step` / `leased: skip`) |
| `assert` | `SELECT count(*) FROM (SELECT 1 … LIMIT $max + 1 FOR SHARE)` |
| `select`, `read` | `SELECT jsonb_build_object(…) FROM … WHERE … [GROUP BY …] [ORDER BY …] LIMIT $n` (exact percentiles via `percentile_disc`) |
| `pause`, `resume` | `INSERT … ON CONFLICT DO UPDATE` on `fw_queue_state` |
