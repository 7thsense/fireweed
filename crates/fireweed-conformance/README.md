# `fireweed-conformance`

Backend-neutral conformance test suite for the
[API-008](../../docs/helix/02-design/contracts/API-008-data-plane-dsl.md)
data-plane DSL contract. Not published to crates.io.

Every executor (`fireweed-postgres`, `fireweed-turso`, and `fireweed-turso`
with log shipping) runs the same programs through `Arc<dyn fireweed_dsl::Executor>`
and verifies both statement results and resulting storage state. Checks that
inspect query execution (no sequential scans, bounded index reads) use
PostgreSQL table/index statistics on PostgreSQL and query-plan inspection
(`ScanProbe`) on Turso.

## Core contract coverage

- Schema DDL, indexes, and additive-only schema changes (plus refusals).
- Every statement (`insert`, `claim`, `settle`, `renew`, `update`, `delete`,
  `assert`, `select`, `read`, `pause`, `resume`).
- Rejections rolling back all writes while keeping the request record when
  `request_id` is set.
- Idempotent replay, fingerprint conflicts (`request_id_conflict`), and
  horizon expiry (`request_expired`) including after sweep and clock rewind;
  `issued_at` too far ahead refused as `invalid`.
- Concurrent claims from multiple connections/tasks never leasing an item
  twice.
- Lease expiry, reclaim, and attempt exhaustion under a fixed clock.
- Merge rules (`add_only`, `non_decreasing`, `override_merge`), `expect`
  guards (`reject` and `report`), and stepped updates (`on_limit: step`).
- Index discipline: claims, indexed selects, filtered claims, grouped
  counts, sweeps, and keyed updates over 5,000 items perform zero sequential
  scans; a claim on 5,000 sleeping items and 3 due ones reads fewer than 50
  index entries.
- Updates leaving no matched item holding a lapsed lease.
- Racing same-key inserts reporting the winner's id.
- Counts by `state` and by an indexed field over 5,000 items reading only an
  index, with expired leases counted as `pending` or `failed`.
- Space-wide monotonic versions: a key's version after delete and reinsert
  exceeds its previous version.
- `execute_batch`: independent commit, rejection, failure, and replay inside
  one batch transaction.
- Microsite worked examples (`site_*` cases): every example under
  `docs/site/examples/src/` runs on every executor and matches its notes.
- Replayed claims re-reading current item fields while storing no bodies in
  `fw_requests`.
- Round-trip fidelity for every scalar, `json`, `text_set`, and UTC
  `timestamp` type.
- Aggregates (`count`, `sum`, `min`, `max`, `avg`, exact `percentile`).
- Body paths read by type, and patches creating missing parents and
  enforcing `keep_last`.
- Sweep deleting finished items past retention and expired table rows, and
  inserts reclaiming expired keys before sweep runs.
- Descending priority, relative `eligible_at`, and timely renewal.
- Trait-level parity across all backends through `Arc<dyn Executor>`.

## Pending 2026-12-07 contract revision coverage

- Unified `renew` with `set`/`body` preserving `due_at` when `lease` is
  omitted and extending it when `lease` is present, preserving `state`,
  `lease_owner`, `lease_token` and `attempts` and advancing `version` once.
- Optional `version` checks on `ItemRef` in both `settle` and `renew`,
  reporting `stale` under `require_all: false` and rolling back with
  `stale_lease` under `require_all: true`.
- Writing programs without `request_id` committing with no `fw_requests`
  row written.
- Read-only programs completing without fsync, checkpointing or S3 shipping
  waits even while shipping is paused.
- A `durable` write whose below-minimum committed response fails
  `committed_at_least`, and a replay that meets `durable` once **that
  original commit's** log sequence ships (even while newer commits remain
  unshipped), without reapplying writes.
- Native typed `StatementResult` values on `Response` for all statements
  (preserving wire JSON), including `claim` with `fields` projections and
  replays with changed or deleted items.
- `state_index: false` queues using the partial leased-only index for sweeps
  and rejecting unindexed whole-queue `state` aggregates.
- `delete` with `on_limit: step` and `leased: skip`.
