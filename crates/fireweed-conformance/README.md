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

The checker's own rules are tested without a database, each refusal by its
message (`crates/fireweed-dsl/tests/check.rs`).

## Core contract coverage

- Schema DDL, indexes, and additive-only schema changes (plus refusals).
- Every statement (`insert`, `claim`, `settle`, `renew`, `update`, `delete`,
  `assert`, `select`, `read`, `pause`, `resume`).
- Rejections rolling back all writes while keeping the request record when
  `request_id` is set.
- Idempotent replay, fingerprint conflicts (`request_id_conflict`), and
  horizon expiry (`request_expired`) including after sweep and clock rewind;
  `issued_at` too far ahead refused as `invalid`.
- A time that isn't RFC 3339, or a request id without `issued_at`, refused as
  `invalid`, and only for its own program in a batch.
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
- Body paths read by type, and patches creating missing parents, enforcing
  `keep_last`, and writing nulls without losing the rest of the body.
- `set` reading the old item, then each patch reading the result so far.
- Sweep deleting finished items past retention and expired table rows, and
  inserts reclaiming expired keys before sweep runs.
- Descending priority, relative `eligible_at`, and timely renewal.
- Trait-level parity across all backends through `Arc<dyn Executor>`.

## 2026-12-07 contract revision coverage (ADR-027 D71–D73)

- **`renew`:** with `set`/`body`, keeps `due_at` when `lease` is omitted and
  extends it when present; keeps `state`, `lease_owner`, `lease_token` and
  `attempts`; advances `version` once and returns it.
- **Version checks:** a `version` mismatch in `settle` or `renew` is `stale`
  under `require_all: false` and rejects with `stale_lease` under
  `require_all: true`. The version a heartbeat returns passes the next check;
  the one from the claim doesn't.
- **Per-item `params`:** one `settle` and one `renew` write different `set` and
  `body` values to each item, for every field type and for JSON null. Items
  with differing names, a name that is also a program param, and a repeated
  `id` are `invalid`.
- **Omitted `request_id`:** a `claim`, a `settle` and a lease-only `renew`
  commit and write no `fw_requests` row. Every other write without one is
  `invalid`, including a `renew` with `set` or `body`. A resent `settle`
  reports `stale` and changes nothing.
- **Lost response:** a recorded `renew` with a body `append`, resent after its
  response is discarded, replays and appends nothing.
- **Durable batch with a stale item:** under `require_all: false`, one live and
  one stale item commit with `committed_at_least(Durable) == true`, `Applied`
  and `Stale`.
- **Reads:** while shipping is held, a read that names no level returns at
  once, with no `durability` and `committed_at_least == false` for every
  level. A read that names `durable` reports `tracked` when its wait runs out,
  and `durable` once shipping resumes. On PostgreSQL, a `durable` read flushes
  an earlier `fire_and_forget` commit.
- **Replay recheck:** a `durable` write that returned `tracked` fails
  `committed_at_least(Durable)`. Its replay meets `durable` once the log as of
  the replay ships, even while later commits are unshipped, and applies
  nothing.
- **Fenced after commit:** a `durable` write whose space is fenced during its
  wait fails `not_owner`. Resent to the new owner, it runs if its commit
  didn't survive and replays if it did.
- **`Response::statement_result`:** decodes every statement's result without
  changing the wire JSON, including a replayed claim with a changed item and a
  deleted one.
- **`delete`:** `on_limit: step` and `leased: skip`.
