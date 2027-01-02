# Changelog

Releases are cut by pushing a tag `vX.Y.Z` from `main`; `.github/workflows/release.yml`
tests the crates against PostgreSQL 18, publishes `fireweed-dsl`, `fireweed-postgres`,
`fireweed-umf`, `fireweed-turso` and `fireweed` to crates.io with Trusted Publishing, and
creates the GitHub Release. All share one version. Before 0.38.0, `fireweed-postgres` was
`fireweed-dsl-postgres` and `fireweed-turso` was `fireweed-dsl-local`.

## [Unreleased]

- `fireweed`, `fireweed-postgres`: a host can lend its PostgreSQL pool. `PgPool::borrow` returns a `PgLoan` holding one connection. `fireweed::open_postgres_pool` and `upgrade_postgres_revision_with_pool` use that pool and open no connection. The host owes connections with no open transaction and no session setting that changes how names or values are read. `Backend::release` and `Backend::close` leave the pool open. Opening by address (`open`, `open_with_clock`, `upgrade_postgres_revision`, `PgExecutor::new`) stays and keeps its own small pool; `max_idle` still limits how many of those connections are kept.

- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`: a table can be declared
  `no_revision: true`. No write to it touches a revision counter, so on PostgreSQL
  writers of different rows no longer wait for each other. A standalone `page` over
  such a table is refused with the new `Error::NoRevision` (`no_revision`), before its
  order is judged. Any `page` inside a scope is `not_in_scope` first, as §Scopes and
  the error table already say. A page over another table may look into it with `exists`;
  the revision that page reports does not cover it. `apply_schema` refuses to change the declaration of
  an existing table. Breaking for Rust code that builds a `TableDecl` field by field
  (new field `no_revision`). See API-008 §Tables.
- **Breaking:** the PostgreSQL revision upgrade works on one named space and takes the
  schema the space is to have. Call it once for each space; it no longer goes through
  all spaces of the database:
  - `fireweed_postgres::upgrade_revision(client, tenant, space, schema, runtime_roles)`,
    before `upgrade_revision(client, runtime_roles)`;
  - `fireweed::upgrade_postgres_revision(config, tenant, space, schema, runtime_roles)`,
    before `upgrade_postgres_revision(config, runtime_roles)`.

  `schema` may differ from the stored one only in a version that is not lower and in
  tables that gain `no_revision`; the upgrade takes their counters away, stores `schema`
  and keeps every row. Any other difference is `invalid`, and an unknown space is
  `space_not_found`. Discard cursors of pages that looked into a table that loses its
  counter. A Turso space made before the declaration is not upgraded and runs as it is.

- `fireweed-postgres`: body paths address JSON array elements by canonical index, as `fireweed-turso` does. `set`, `append`, `remove` and body path reads step into an array with a segment such as `0` or `12` and treat `01`, `-1` or `x` on an array as invalid for writes and absent for reads; objects keep every segment as a literal key. A write at an index at or past the end of an array appends, and a path through an index past the end is skipped. The catalog moves to revision 4.
  **Upgrading PostgreSQL is a stop-the-world step, in this order:** stop every writer of the
  old build, run `fireweed_postgres::upgrade_revision(client, tenant, space, schema, runtime_roles)` or
  `fireweed::upgrade_postgres_revision(config, tenant, space, schema, runtime_roles)` as the role that owns the
  `fireweed` schema, then start the new build. Until then the new build refuses every program
  and every scope with `Error::CatalogOutdated`, which names both revisions, and stores nothing.
- `fireweed-postgres`, `fireweed`: `upgrade_revision` and `upgrade_postgres_revision` install
  the catalog of the build where it is missing or older, then restore the named space’s counters, in one
  transaction. The result has a new field, `catalog_revision`. A role that may not replace the
  catalog gets `Error::PermissionDenied` with the missing right, and nothing changes. Neither
  call, nor `apply_schema`, puts an older catalog over a newer one. The call also grants the
  runtime roles `EXECUTE` on the catalog's functions, for databases that give `PUBLIC` none.
  When an older build puts its own catalog back after the upgrade, programs are refused again.
- `fireweed-dsl`: added `Error::CatalogOutdated { installed, needed }` and
  `Error::PermissionDenied`. Neither is retryable.
- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`, `fireweed`: added scopes (API-008 §Scopes).
  `Executor::open_scope` opens one transaction in a space. The caller runs any number of programs in
  it and commits once, under a request id of its own, and on PostgreSQL `fireweed::scope_sql` runs the
  host's own SQL in it. `Executor::scope_support` says what an executor offers. In a scope, `lock`
  takes due items without storing a lease, and `mark`, `defer`, `finish` and `change` each write a
  whole list of items in one statement and answer per item (API-008 §Statements of a scope). New
  errors: `busy`, `not_in_scope` and `scope_ended`. Breaking for code that matches every `Error`,
  `Statement` or `StatementResult`.

- Capped `sweep` batch at `MAX_SWEEP_BATCH` (10,000) rows per object per call on
  both executors; a larger batch does at most that many and reports the number
  done, so callers sweep again to finish: loop until `sweep` returns zero and do
  not stop when the number deleted is below `batch`. On Turso a call now commits
  in chunks of at most 1,000 rows, so a sweep that returns an error can leave
  earlier chunks committed without reporting their count; sweep again to
  continue. See API-008 §Time.

- The `fireweed` command now refuses an input line longer than 16 MiB instead
  of reading it whole; earlier requests are answered before the run fails.
- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`: added `Executor::next_due` (API-008 §Next due), which takes a list of queues, each named by tenant, space and queue (`QueueAddress`), and answers for each the earliest time a claim would get an item, or none. PostgreSQL answers 1 to 50 queues with two read statements and one more per further 100 queues, and writes nothing. Breaking for code that implements `Executor`.
- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`, `fireweed-umf`, `fireweed-cli`: added typed retirement of finished run and campaign data (API-008 §Retiring finished data). A schema declares its types under `retire`, each an indexed field and the queues and tables it covers (an object belongs to one type at most), and `Executor::retire` removes the rows of one value in bounded, repeatable steps. It refuses work with pending or leased items (`Error::Unfinished`) and undeclared types (`Error::UnknownRetireType`). An open scope that has written holds a retirement off until it ends. Breaking for code that implements `Executor` or builds a `Schema` literal. A build older than this one cannot read the stored schema of a space that declares `retire`. On PostgreSQL a program or batch that both writes and has a `page` now takes two more round trips to start, and programs without a `page` always run at READ COMMITTED, also where the server or role sets another default.

- `fireweed-dsl`, `fireweed-postgres`: a PostgreSQL database holds at most 512 spaces (`fireweed_postgres::MAX_SPACES`). `apply_schema` for a further new space fails with the new `Error::SpaceLimitReached { limit }` (`space_limit_reached`) and creates nothing. Existing spaces, also in a database that already holds more, keep working and can still change their schemas. `PgExecutor::max_spaces(n)`, `apply_schema_limited` and `max_spaces` in the facade's `PostgresConfig` lower the limit; a number above 512 counts as 512.

- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`: added `Executor::list_spaces` (API-008 §List spaces), which names every space of the store once. Breaking for code that implements `Executor`.

- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`: a `page` whose only condition is a range on the indexed column that leads its order (an `index: true` field, or the row `id`) is served in the order of that column and then the row `id`, using the indexes the space already has (API-008 §Seek paging, Range pages). There is no new index and no upgrade.

- `fireweed-dsl`: added `Error::code()`, which returns the stable code API-008 lists for each error, such as `space_limit_reached`.

- **Changed behaviour:** `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`: only a table has a
  `page` revision. A page of only a queue reports revision 0, and a page that reads a queue and a
  table reports the table's revision, so an equal revision says nothing about whether the queue
  changed.
- **Removed guarantee:** a page's revision no longer detects changes to a queue, neither for a page
  of the queue nor for a page whose `where` reads one. Queue inserts, updates, deletes, claims,
  settles, renewals, pause changes and sweeps move no revision. `sweep` still updates the space's
  shared request horizon separately.

## [0.46.0] - 2026-12-24

- `fireweed`: added `upgrade_postgres_revision(config, runtime_roles)` and `PostgresRevisionUpgrade`, which run `fireweed_postgres::upgrade_revision` over the connection a `PostgresConfig` describes, with the same `url`, `sslmode` and `tls` rules as `open`. A caller that depends only on `fireweed` can now run the 0.45.0 upgrade step.
- `fireweed-umf` accepts a `leased` policy on a portable `set` or `delete` effect as
  `extensions."fireweed.actions" = {"kind": "queue_policy", "leased": ...}` on that
  effect, and nowhere else: `set` takes `skip`, `preserve` or `break` (default `skip`),
  `delete` takes `skip` or `any`. A bare `leased` member, `extensions.queue_policy`, a
  payload without its `kind`, a misspelling, or a value the kind does not accept is
  refused with `QUEUE_POLICY_INVALID`. A portable `delete` that targets a queue must state
  its policy, or it is refused with `QUEUE_POLICY_REQUIRED`. `step_by` is still refused
  with `QUEUE_POLICY_UNSUPPORTED`.
- `fireweed-umf` now refuses `queue_policy` in an action or action program with
  `QUEUE_POLICY_UNSUPPORTED`. A `queue_policy` member or extension payload was
  previously dropped and the program ran without it.

## [0.45.0] - 2026-12-23

- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`: added the `page` statement, a
  keyset page of rows after a key tuple in a total order (the `order_by` fields, then the row
  `id`), with a cost that does not grow with depth. A page returns `{rows, revision}`. An order
  no stored index serves as an ordered seek is refused with `Error::UnservableOrder`, and the
  order is judged before every other fault of the page. There is no offset. A page whose
  `where` reads `now`, a queue's `state`, or an expiring table through a lookup is refused
  (`Error::Invalid`): its rows would change with the clock while the revision stood still.
- Release gate, `page` revision. The revision is per object: a counter for each queue and table,
  moved once, last, by each committing transaction that writes that object (a bulk load moves it
  once per transaction, not per row). A page reports the revision of the objects it reads, summed
  (its table, and any object its `where` looks into). Queue claims, settles and writes to other
  tables of the space do not move a table's revision, so a workflow queue kept in the space of an
  audience table does not make the audience's pages stale; a committed write to the table does,
  whether or not it matched a row. A page inside a writing transaction reports the pending
  revision (committed plus one for each object it reads that the transaction wrote); a write to
  an object after a page that read its pending revision is refused. On PostgreSQL a page runs at
  REPEATABLE READ and reads the counters with its rows in one snapshot.
  **Upgrading PostgreSQL is a stop-the-world step, in this order:** drain or stop every
  writer of the old build, run `fireweed_postgres::upgrade_revision(client, runtime_roles)` as
  the schema owner, then start the new build. An old writer that slips through after the
  upgrade fails closed: its unqualified bump reaches every counter of a multi-object space,
  fails its exactly-one-row check and rolls back, so no counter changes. The upgrade waits out
  an old writer's in-flight transaction on a space (the table rename takes an exclusive
  lock). It creates
  `fw_revision` and seeds a counter for every queue and table of every existing space, and grants
  `SELECT` and `UPDATE` on it to the runtime roles; it is idempotent and changes no schema
  version. Without it, an untouched existing space fails its first page or write. A Turso space
  needs nothing. A Turso store made before the per-object counters carries its one space-wide
  revision into each object's counter on first use, so an old cursor's revision is not
  reused for a different state. A page on a space with no visible counter row for an object it reads, and a
  write whose bump does not update exactly one row, fail (the write rolls back) instead of
  reading or skipping it; a committed write statement moves the object's revision by one even
  when it matches no row on both engines; `upgrade_revision` validates role names before it
  looks for a catalog.
- `fireweed-turso`: a `page` seek is a real index range (PostgreSQL keeps its tuple
  comparison, which it seeks as a range). The position `(a, b) > (x, y)` is
  read as `a = x AND b > y`, then `a > x`, not a tuple filter from the start of the index, and
  the order has no `NULLS` clause where Turso would sort the range; a page reads about its
  size in index entries at any depth, in key, id and `index: true` orders, ascending or
  descending.
- `fireweed-dsl`: when a page's order is judged against a `where` that fails to resolve,
  each top-level conjunct `eq [column, operand]` binds the column only if its operand
  resolves to a non-null value; a null (including `{value: null}` or a null parameter) or
  unresolvable operand binds nothing, and another conjunct's fault does not unbind a valid one.
  Still to come, outside this crate: Snorri's ordered table API and propagation of the
  revision; Cayce's binding of query, position and the audience/stops pair to a cursor, with a
  stale cursor mapped to a 409 `audience_changed`.
- `fireweed-postgres`: `fireweed.json_set` keeps array parents, so patch paths
  can set and append through array elements instead of replacing the array with
  `{}`. An array index past the end appends at the next index, like
  `jsonb_set` with `create_missing`; indices below zero, non-integers, and
  further past the end are refused. `apply_schema` reads the catalog revision
  from the installed `fireweed.json_set` body rather than a separate marker
  function, so a database left with an older catalog by an earlier build is
  upgraded on its next `apply_schema`.
- Added default-off `telemetry` features to PostgreSQL and Turso executors and
  the `fireweed` facade, emitting anonymous runtime tracing events to a
  host-installed subscriber. PostgreSQL cancellation telemetry is locale-independent.
  SQLSTATE `55P03` on the blocking `apply_schema` catalog `FOR UPDATE` lookup
  reports `lock_timeout` with `configured_limit_ms` equal to that transaction's
  lock timeout. Every other `57014` or `55P03` reports `cancel_cause_unknown`
  with limit 0, including statement timeouts configured by Fireweed. See
  API-008 for the event schema and boundaries.
- Measured evidence for the `page` statement, measured on 7ee9ab97 on bragi (a shared host,
  load 13 to 20; one run each). The replay test passed 20 of 20 times. Turso, one million rows:
  zero wrong rows and zero order violations across one million rows; the walk-only peak memory
  was 59 MB against the 500 MB budget and the walk took 3.7 s. The seed peak, stated separately
  because seeding is not the bounded measurement, was 782 MB. PostgreSQL 18.7, one million rows:
  zero wrong rows and zero order violations across one million rows; the backend peak memory was
  162 MB and the walk took 13.2 s.

## [0.44.0] - 2026-12-16

- `fireweed`: added `fireweed::open_with_clock` to supply a shared clock for program and
  sweep transactions on PostgreSQL and Turso.
- `fireweed-umf`: refuse bounded set and delete actions with limits outside `0..=u32::MAX`;
  corrected API-010 function signatures and the outbox table name. (#74)

## [0.43.0] - 2026-12-11

- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`, `fireweed-conformance`:
  - Allowed keyed tables to declare a user field named `id` (stored in `f_id`,
    shadowing internal row `id` in DSL expressions; sequenced tables continue
    to reserve `id`).
  - Added `step_by: id | key` and `AffectedResult.last_key` on `update` and
    `delete` statements with `on_limit: step`, enabling single-transaction
    key-ordered cursor pagination on keyed tables across both PostgreSQL and
    Turso.
  - Generalized JSON patching (`Update.patches`) to any declared `json` column
    on keyed tables and queues (using the same `set`, `remove`, `append` +
    `keep_last`, and `replace` operations as queue `body`).
- `fireweed-umf`:
  - Bumped `umf-core` and `umf-codegen` to `0.10.18`, added the
    `fireweed.actions` (`0.1.0`) host extension (`ADR-028`), switched
    `fireweed_umf::actions` to decode UMF actions natively through
    `umf_codegen::actions::ir` supporting all seven portable profiles (`tx/2`,
    `sets/1`, `emit/1`, `insert/1`, `read/1`, `patch/1`, `merge/1`), and
    qualified all seven canonical UMF `actions-tx` fixtures on PostgreSQL 18
    and Turso.
  - Promoted full UMF `actions.tx/2` + `sets/1` + `emit/1` translation into the
    public `fireweed_umf::actions` API (`schema_from_records`,
    `action_requirements`, `lower_predicate`, `lower_expect`, `lower_action`,
    `decode_action_response`, `OUTBOX_TABLE`).
  - Removed test-only field renaming (`ext_id`), out-of-transaction row-id
    cursor queries, pre-sorted initial rows, and hand-coded fixture schemas
    from `crates/fireweed-umf/tests/actions_tx.rs`; fixtures now declare their
    own UMF `records` and step over out-of-order rows in canonical key order.
  - Updated `fireweed-umf` `export` / `load` / `deployment` to map internal row
    identity to `<object>.fw_id` -> SQL `id` whenever a keyed table declares
    user field `id` -> SQL `f_id`.
- `fireweed-postgres`, `fireweed-umf`, `fireweed`, CI/release workflows:
  - Marked all PostgreSQL-dependent integration tests `#[ignore = "requires FIREWEED_PG_TEST_URL"]`
    (and `postgres_tls` `#[ignore = "requires FIREWEED_PG_TLS_TEST_URL"]`) and
    made them panic if invoked without the required URL, eliminating silent
    false `ok` results when running `cargo test` without Postgres. Updated
    `ci.yml` and `release.yml` to run the ignored PostgreSQL suites explicitly.
- `fireweed-turso`:
  - Fixed a drop/reopen lock-release race in `Session::transaction` where a
    non-checkpointing write could wake the caller before the space lane thread
    dropped its `Arc<Shared>` / `Arc<Mutex<OpenSpace>>` handles, causing an
    immediate reopen of the same directory (`tracked_survives_reopen`) to see
    `Error::NotOwner`.

## [0.42.0] - 2026-12-09

- `fireweed-turso`: moved Turso MVCC checkpointing off the commit path by
  disabling automatic in-commit checkpoints (`mvcc_checkpoint_threshold = -1`),
  running concurrent background `Passive` checkpoints every 4 MiB on a shared
  worker pool via a custom `DurableStorage` wrapper that keeps shipped logical
  logs intact, deferring generation-cutting `Truncate` checkpoints until after
  the committing caller receives its reply (`Lane::run_reply`), raising the
  default shipped generation threshold (`checkpoint_bytes`) from 4 MiB to
  16 MiB to reduce image write amplification, and scaling default
  `upload_threads` to `max(8, CPU count)`.
- Perf harness: appended `db_bytes_per_item`, `ship_bytes_per_item`, and
  `bytes_per_item` (`/proc/<pid>/io` `wchar` on Linux) to
  `scripts/perf/queue.py`.
- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso`, `fireweed-conformance`:
  added `insert ... on_conflict: merge` for keyed tables (`add_only` set union,
  `non_decreasing` greatest, and monotonic plain-field updates), making ADR-027
  §14 out-of-order suppression propagation expressible in one batched statement
  and verified across PostgreSQL, Turso, and Turso with shipping.
- `fireweed-turso`: added real subprocess `SIGKILL` crash tests (after local
  `Tracked` commit before ack, mid-upload, and mid-checkpoint image upload) plus
  torn/corrupted log-object restore refusal tests (`crates/fireweed-turso/tests/crash.rs`).
- Perf harness: added multi-space `--spaces N|auto` support to
  `scripts/perf/queue.py` (`SPACES` in `scripts/perf/run.sh`) and added
  `scripts/perf/gates.py` for §3.8 gates B3, B4, P3, and B6 (idle RSS and epoch
  takeover).

## [0.41.0] - 2026-12-09

- `fireweed-umf`: bumped `umf-core` and `umf-codegen` to `0.10.17`, added
  `fireweed_umf::actions` (`pg_capabilities`, `turso_capabilities`,
  `check_admission`, `validate_sets_where`, `validate_sets_effect`,
  `parse_issued_at_ms`, `indexed_fields_for_table`) for `umf.actions.tx/2`,
  `umf.actions.sets/1`, and `umf.actions.emit/1` (`CONTRACT-911`–`913`, API-010),
  and qualified `fireweed-turso`, `fireweed-turso` with shipping, and
  `fireweed-postgres` against all four canonical UMF `actions-tx` fixtures.
- Accepted API-009 (`docs/helix/02-design/contracts/API-009-umf-space-documents.md`,
  ADR-027 Q39) and added API-010 (`docs/helix/02-design/contracts/API-010-umf-actions-qualification.md`).
- `fireweed-postgres`:
  - Materialized the `sweep` selection CTE (`WITH s AS MATERIALIZED (...)`) so PostgreSQL respects `batch` when expiring leases and deleting expired rows instead of re-evaluating the subquery per outer row.
  - Skipped re-running `CATALOG` DDL in `apply_schema` once the catalog is already installed so creating/migrating one space never queues `ACCESS EXCLUSIVE` locks on `fireweed.spaces` behind concurrent `execute` calls on other spaces.
- `fireweed`: added PostgreSQL TLS support (`PostgresConfig.tls` with
  `mode: disable | require | verify` and optional PEM `ca_cert`, using `rustls`
  and `tokio-postgres-rustls`).
- `fireweed-turso`, `fireweed-conformance`: tightened `ScanProbe` to catch
  non-covering whole-index walks (`SCAN ... USING INDEX`), wired `StatementMetrics`
  into `Conn::index_reads` on Turso, asserted per-arm `Response.durability` and
  `fire_and_forget` across all conformance arms, and added contract-rule coverage
  for API-008 limits, schema refusals, `issued_at` conflicts/future-skew recovery,
  concurrent same-`request_id` replay, `leased: break`, `max_attempts: unlimited`,
  multi-call bounded sweeps, PostgreSQL deadlock retries → `Contention`, guard
  races, and mid-transaction call cancellation.
- CI & docs: added an S3 RustFS job in `.github/workflows/ci.yml` executing
  `fireweed-turso --features s3` and `fireweed --features s3`, and documented
  Turso executor differences and ownership/shipping rules directly in `API-008`
  and `ADR-027 §10`.
## [0.40.0] - 2026-12-08

Breaking for `fireweed-dsl` (`Response.durability` is now `Option<Durability>` and
`Renew.lease` is `Option<Duration>`), for `fireweed-turso`, for `fireweed` configs
that ship the log, and for programs whose timestamps are not RFC 3339.

- `fireweed-turso`, `fireweed-postgres`: enforce the 5 s statement timeout
  (API-008 §Limits) on Turso (`turso_core` query timeout, disabled during
  checkpoints) and in PostgreSQL `sweep` and `apply_schema`.
- Microsite (`docs/site/`): added the interactive DSL reference (`api/index.html`),
  the Performance page (`performance.html`) with measured NVMe/S3 throughput and
  per-pattern benchmarks (`scripts/perf/dsl_patterns.py`), per-example performance
  profiles, and the `batch-dispatch` worked example; updated `get-started`, `embed.rs`,
  `long-work`, `concepts`, and `support` for v0.40.

- `fireweed-dsl`, `fireweed-postgres`, `fireweed-turso` (ADR-027 D71–D73, API-008):
  - Unified `renew` with optional `lease`, `set`, and `body`, returning each applied
    item's new `version`; added optional `version` checks and per-item `params` to
    `settle` and `renew` items, requiring unique item `id`s per statement.
  - Made `request_id` optional when every writing statement is `claim`, `settle`, or
    a lease-only `renew` (skipping SHA-256 fingerprinting and `fw_requests` reads/writes
    when omitted); checked `MAX_PROGRAM_BYTES` once via `check::request` +
    `check::resolve_checked`.
  - Changed `Response.durability` to `Option<Durability>`, ordered `Durability`
    (`FireAndForget < Tracked < Durable`), and added `Response::committed_at_least`
    and `Response::statement_result` (preserving wire JSON). Unrecorded read-only
    programs wait for nothing by default (`durability: None`, no fsync/checkpoint/S3
    wait) unless they explicitly ask for `durability: durable`.
  - Added `leased: any | skip` and `on_limit: reject | step` (`more`, `last`) to
    `delete` symmetrically with `update`.
  - `fireweed-postgres`: amortized space/schema lookup once per `execute_batch`
    transaction and skipped `fireweed.open_space` for unrecorded batch sub-programs.

- `fireweed-dsl`: the checker requires every timestamp to be RFC 3339, as API-008 says, and
  gives executors the instant in UTC. Before, each database read the text by its own rules.
  PostgreSQL accepted `now`, `tomorrow`, `infinity` and dates alone; an `issued_at` of `now`
  is never older than the horizon, so a retry after its record was swept could run the
  program twice (ADR-027 D61). Both backends accepted a date alone and a time without an
  offset; these are now `invalid`, in programs and in a schema's reads. A stored read can't
  change or be removed, so a space with a read that has such a time written into it (not
  passed as a param) can't run that read or change its schema after this.
- `fireweed-dsl`: `check::request` replaces `check::fingerprint`. It returns the fingerprint
  and the parsed `issued_at`. The new `time` module parses and formats timestamps.
- `fireweed-postgres`: a `request_id` without `issued_at` is `invalid`. It was `unavailable`,
  which `is_retryable` tells the caller to send again.
- `fireweed-postgres`: `settle` and `renew` find their items by id. When the planner's
  statistics were older than the leases, each one read every leased item in the queue.
- `fireweed-postgres` (data loss): a body patch `{set: /path, value: null}` writes a JSON null at
  the path. It emptied the item's whole body, as did a null param, a null field or a `{path}`
  that isn't there. Upgrading the executor is enough; no schema change is needed.
- `fireweed-postgres` (behaviour change): body patches apply in list order, as API-008 says and
  Turso does. A patch whose value is a `{path}`, `{field: body}` or a `json` field that `set`
  changes now reads the result so far. It read the item as it was before the statement.
- `fireweed-turso`: a patch that creates a parent from the value it reads, such as
  `{set: /s/t, value: {path: /s, type: json}}`, writes that value. It wrote `{}`.
- `fireweed-turso`: a timestamp with a non-ASCII offset no longer panics. The panic left the
  space's transaction open, so every later request to the space failed.
- `scripts/perf` (fireweed-397e4ee5): `queue.py` records the durability each claim reached and fails a
  `durable` run in which a claim downgraded or errored (status `failed`, exit 1); payloads default to the
  §3.8 sizes (400 B item body, 1 KB audit row; `--payload 200 --audit-payload 0` for older runs); durable runs
  default to 4 workers and `run.sh` sweeps them at 4 and 8. The CSV gains columns at the end; `turso-ship` takes
  `DURABLE_WAIT_MS`.
- `fireweed-turso` (ADR-027 §10): each space carries its own ownership epoch.
  `Shipping::new` takes an `Ownership`: `Granted` serves only the spaces granted with
  `TursoExecutor::acquire(key, epoch)` (which now takes the epoch), and `All(epoch)` owns
  every space at one epoch, as before. A request for an ungranted space fails with
  `NotOwner` and writes no takeover record, so it can't fence the owner. The new
  `TursoExecutor::release(key)` ships one space's log and closes it; its later requests
  and unfinished `durable` waits fail with `NotOwner` while the other spaces keep serving.
- `fireweed`: `ship.epoch` is optional. With it, the engine owns every space at that
  epoch; without it (the new default, previously `epoch: 1`), call the new
  `Backend::acquire(tenant, space, epoch)` for each space the control plane grants, and
  `Backend::release` when the grant ends. Both do nothing for PostgreSQL.
- `fireweed-turso`, shipping (performance): a commit no longer reads the log or the database
  file. The engine queues the log's new byte range and uploads it from the file in chunks.
  After a `TRUNCATE` checkpoint, an uploader thread hashes the database file and stores the
  changed pages (or a full base) beside the log, and a small log object (new kinds `BaseRef`
  and `DeltaRef`, which also carry the new generation's first frames) references them; older
  logs restore unchanged. Uploads run on a pool of threads (`Shipping::upload_threads`,
  default 8): a space's puts stay in order, but another space's slow put no longer delays it,
  and a put starts as soon as `interval` has passed since the space's last one instead of
  after a fixed wait, or at once while a `durable` request waits (so the interval gathers
  `tracked` commits but no longer adds to a `durable` request's latency). New `LogStore::put_if_absent_body` (default: buffer and call
  `put_if_absent`), implemented streaming for `DirLogStore` and `S3LogStore`.
- `fireweed-cli`: `acquire` (with `epoch`) and `release` ops.
  `scripts/perf/configs/turso-ship.yaml` sets `epoch: 1`.
- `fireweed-turso`: a program writes its request record once, with its response, instead of
  inserting it and updating it; a duplicate is found by a read. Stored responses are about a
  quarter of their size (id columns that count up and repeated statuses are stored once; the
  request id, durability and `replayed` are not stored), and a program reuses the space's
  parsed schema while `fw_space` holds the same version. Records in the earlier form still
  replay.
- `fireweed-turso` (perf): a queue table drops its `claim_at` column. The claim index is
  now the partial `(due_at, priority, id) WHERE state IN ('pending', 'leased')` and the
  retention index the partial `(finished_at) WHERE finished_at IS NOT NULL`, so a state
  change writes one fewer column and inserts, claims and renewals no longer write the
  retention index. A space made by an earlier release is upgraded when it opens (it
  builds the two indexes, drops the old `_claim` and `_fin`, and leaves `claim_at`
  unused).
- `fireweed-turso` (perf): each open space runs its transactions on one thread of its own
  (idle threads exit after 30 s), and a request still waits for its own commit and response.
  Before, concurrent requests took the space's connection lock from different pool threads, and the
  same single-connection work cost 1.8x the CPU with 16 workers as with one (Turso's version
  skiplists went cold in each core's cache). Settling 100 items at a time on one space with 16
  workers now costs the same CPU per item as with one worker.
- `fireweed-turso`: an insert statement looks up its batch's keys with one query and
  writes its rows with one multi-row `INSERT ... VALUES`, instead of a lookup and an
  INSERT per row. A 1,000-row insert no longer runs about 2,000 SQL statements; the
  count doesn't grow with the rows (a batch past 32,766 bound parameters is split).
  Results and rejections are unchanged.
- `fireweed-turso` (fix): a panic inside a space's transaction rolls it back, and the space keeps
  serving. Before, the transaction stayed open and every later request to the space failed with
  `cannot start a transaction within a transaction`. If the rollback fails, or the panic came from
  inside Turso or after the program ran (`COMMIT`, checkpoint), the space's database is closed and
  the next request opens it again from the local files; with shipping, the log continues at the
  same epoch with a new base.

## [0.39.0] - 2026-12-03

No breaking changes; the other published crates' code is unchanged from 0.38.0
(`fireweed-turso` drops its `throughput` example).

- `fireweed` (new; ADR-027 D70): `Config` reads a backend config (`backend: postgres`
  with `url`, or `backend: turso` with `dir` and an optional `ship` to a directory or
  S3) and `open` returns a `Backend` whose `executor()` is an `Arc<dyn Executor>` and
  whose `close()` ships what Turso holds. Features `turso` and `postgres` (default) and
  `s3`. The owner published its first version, 0.38.0, by hand (D66); from 0.39.0 it is
  released with the others.
- `fireweed-cli` (not published): the `fireweed --config FILE` command opens a
  `fireweed::Config`, runs `Executor` requests read as JSON lines from stdin (each with
  an optional `tenant`, default `default`), and writes each response, with the
  executor's time, to stdout. Feature `s3` enables `ship.s3`.
- `scripts/perf/run.sh` builds `fireweed` once and runs `scripts/perf/queue.py` (fill,
  then claim and settle; gates B1, B2 and B5) over backend configs, item counts, worker
  counts and claim durability. It replaces `fireweed-turso`'s `throughput` example and
  the standalone `spikes/turso-mvcc-s3` and `scripts/pg-layout-spike` harnesses, which
  remain at commit 41a6adf4.

## [0.38.0] - 2026-12-01

Breaking: the executor crates are named for their database (ADR-027 D69). There is one
DSL, `fireweed-dsl`; the executors run it. The published crates' code is otherwise
unchanged from 0.37.0.

- `fireweed-dsl-postgres` is now `fireweed-postgres`; `fireweed_dsl_postgres::PgExecutor`
  is `fireweed_postgres::PgExecutor`.
- `fireweed-dsl-local` is now `fireweed-turso`; `fireweed_dsl_local::Local` is
  `fireweed_turso::TursoExecutor`.
- `fireweed-dsl-conformance` (not published) is now `fireweed-conformance`.
- The old crates stay on crates.io at 0.37.0 and get no new versions. To move, change
  the dependency and the `use` paths; nothing else changes.
- The microsite has worked examples from creating a queue to operating it: create a
  queue, enqueue exactly once, schedule work, keep a lease while working, retry, fail
  and release, filtered claims, pause, reschedule and cancel, and a schema change,
  besides the three it had. Every page names both executors, the new crate names and
  0.38, and `embed.rs` runs on PostgreSQL or Turso.
- `fireweed-conformance` (not published) runs each worked example as its own case
  (`site_*`) on PostgreSQL 18, Turso, and Turso with its log shipped, and checks what
  its page says.

## [0.37.0] - 2026-12-01

Breaking. Executors share what API-008 defines once and expose nothing of their storage;
the local executor is Turso only; refusals are typed (ADR-027 D68). `Executor` (D67) is
unchanged.

- `fireweed-dsl`: `Error` gains `NotOwner` (another engine holds the space, or a later
  owner fenced it) and `RetryLater { after_ms }` (shipping is behind), and is
  `#[non_exhaustive]`. They replace `unavailable` messages with fixed prefixes, and the
  `fireweed_dsl::unavailable` module is gone. `is_superseded` and `is_busy` are true for
  `NotOwner`, `is_rate_limited` for `RetryLater`; `is_retryable` is true for
  `contention`, `retry_later` and `unavailable`.
- `fireweed-dsl`: `exec` holds what API-008 defines once for every executor: statement
  outcomes, `expect` handling, the response, the claimed-item columns, and how a request
  record keeps claims.
- `fireweed-dsl`: each `check::RStatement` variant is a named struct (`RClaim`,
  `RUpdate`, …) and names a `QueueObj` or `TableObj` carrying its declaration.
  `Selection`'s key lists are one `Keys` enum. `Resolved` no longer has a
  `fingerprint`; take it from `check::fingerprint`.
- `fireweed-dsl-postgres`: `CATALOG` and the `Swept` re-export are no longer public
  (`Swept` is `fireweed_dsl::Swept`).
- `fireweed-dsl-local`: Turso only. SQLite, `rusqlite` and `Backend` are gone;
  `Config::new(dir)`. The `sql`, `ddl` and `time` modules, `DataPlaneError`, the
  `is_busy`, `is_superseded` and `is_rate_limited` functions and the `Swept` re-export
  are no longer public. `Session` implements `Executor` too, with its own clock setting;
  its `blocking_*` methods (`blocking_execute`, `blocking_sweep`, …) run on the calling
  thread, and `Local`'s inherent DSL methods are gone. A program that names no
  durability asks for `durable`, as on PostgreSQL. The scan probe is behind feature
  `probe`. The crate forbids `unsafe` code.
- `fireweed-dsl-conformance` (not published): every case runs through the backend's
  `Executor`; the suite's own harness trait is `Harness`. The microsite's `embed.rs` is
  compiled as one of its examples.

## [0.36.0] - 2026-12-01

One interface for every backend (ADR-027 D67): a consumer depends on `fireweed-dsl`
alone and runs against PostgreSQL or Turso with its log in S3, chosen at startup.

- `fireweed-dsl`: the `Executor` trait (`apply_schema`, `get_schema`, `execute`,
  `execute_batch`, `sweep` as boxed `Send` futures) and the shared `Swept` type.
- `fireweed-dsl`: `Error::is_retryable`, `is_rate_limited`, `is_busy` and `is_superseded`
  classify errors the same on every backend; the prefixes are in
  `fireweed_dsl::unavailable`. `fireweed-dsl-local`'s free functions of the same names
  call them.
- `fireweed-dsl-postgres`: `PgExecutor` implements `Executor` over a pool of connections
  (`new` without TLS, `with_connector` for TLS). `Swept` is now the shared type.
- `fireweed-dsl-local`: `Local` implements `Executor`, running each call on Tokio's
  blocking pool. `tokio` (feature `rt`) is now a regular dependency. `Swept` is now the
  shared type.
- The conformance suite runs the same programs through `Arc<dyn Executor>` on
  PostgreSQL, SQLite, Turso and Turso with shipping, and adds a fenced renew case.

## [0.35.0] - 2026-12-01

- `fireweed-dsl-local` is published to crates.io for the first time: the in-process
  SQLite and Turso MVCC executor described under 0.34.0, with feature `s3` for the S3 log
  store. Its code is unchanged from 0.34.0. The other three crates are unchanged.
- `fireweed-dsl-conformance` stays unpublished; it is the executors' test suite.

## [0.34.0] - 2026-12-01

The local executor and a conformance suite shared by every executor (ADR-027 §4, API-008
§Conformance). The published crates' code is unchanged from 0.33.0.

- `fireweed-dsl-local` (not published to crates.io): the DSL executor for one
  SQLite or Turso MVCC database per space on local disk, with the same five functions as
  the PostgreSQL executor. Each statement compiles to indexed SQL; nothing is held in
  memory between calls. Turso's log can ship to a directory or S3 (feature `s3`), with
  restore, takeover and an epoch fence.
- `fireweed-dsl-conformance` (not published): the executor tests, rewritten so any
  executor can run them, plus the microsite's examples. PostgreSQL, SQLite, Turso, and
  Turso with log shipping each pass all 25 cases. On the local executor, a case fails if a
  statement's query plan scans a whole table.
- `deny.toml` waives RUSTSEC-2026-0543 (`chrono` unmaintained), which reaches the build
  only through `turso_core` 0.8.3.
- The release packages only the three published crates.

## [0.33.0] - 2026-11-30

First release of the data-plane DSL (ADR-027, API-008).

- `fireweed-dsl`: schema and program documents in YAML or JSON, and the checker that
  resolves a program against a schema: name and type checks, the index rule, and limits.
- `fireweed-dsl-postgres`: the PostgreSQL 18 executor. `apply_schema` creates real tables
  and indexes; `execute` and `execute_batch` run programs as plain SQL in one transaction
  each, with request-id replay, a request horizon, token-fenced leases and versions that
  never repeat; `sweep` writes back expired leases and deletes what retention expired.
- `fireweed-umf`: space schemas as UMF core 0.10 documents with the `fireweed.space`
  extension (API-009), on UMF 0.10.15.
