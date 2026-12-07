---
ddx:
  id: api-data-plane-dsl
  depends_on:
    - adr-data-plane-interface-implementation-boundary
  status: accepted
---

# API-008: The Fireweed data-plane DSL

**Type**: Data-plane contract (schemas, programs, responses and executor interface)
**Version**: v1
**Status**: accepted (ADR-027 D64).
**Related**: [ADR-027](../adr/ADR-027-data-plane-interface-is-the-implementation-boundary.md),
[API-009](API-009-umf-space-documents.md)

This document is the backend-agnostic contract for Fireweed's data-plane
DSL and `Executor` trait. Every executor (`fireweed-postgres`,
`fireweed-turso`, and any future backend) must implement the exact
semantics defined here. Backend internals, consumer usage patterns and test
checklists live in separate documents (§Related documents).

**Implementation status (2026-12-07).** The following interface revisions
specified below are pending implementation across `fireweed-dsl`,
`fireweed-postgres`, `fireweed-turso` and `fireweed-umf`:
- unified `renew` (optional `lease`, `set`, `body`, and optional `version` on
  `ItemRef` for `settle` and `renew`), replacing the earlier `update.leases`
  draft;
- optional `request_id` on writing programs with explicit ambiguous-retry
  rules;
- read-only programs exempted from durability barriers and checkpoints, with
  `committed_at_least` returning `false` for unrecorded read-only programs;
- exact per-request commit-sequence durability recheck on replay;
- `Response::committed_at_least` and typed `Response::statement_result`
  decoding over the existing wire format;
- `claim` field projections (`fields`, always returning `id`, `token` and
  `version` for surviving items), queue `state_index: false` opt-out (with
  API-009 UMF mapping), and symmetric `delete` (`on_limit: step`, `leased`).

A consumer interacts with a space through two kinds of documents:
- a **schema** declares a space's queues, tables, indexes and named reads;
- a **program** is a list of typed statements that run in order as one
  atomic transaction over that space.

## Documents

Both documents are YAML or JSON (ADR-027 D37), decoded into the same Rust
types in `fireweed-dsl`. Unknown keys are refused.

**Names.** Space and tenant ids are any non-empty UTF-8 string. Object,
field, parameter and read names match `[a-z][a-z0-9_]{0,47}`.

**Types.**

| Type | Semantics |
|------|-----------|
| `text` | UTF-8 string, compared and ordered in Unicode code-point order. |
| `int` | Signed 64-bit integer. |
| `float` | Finite IEEE-754 64-bit floating-point number (`NaN` and `±Inf` refused). |
| `bool` | `true` or `false`. |
| `timestamp` | UTC instant in RFC 3339 format, stored to microsecond precision. |
| `json` | Any valid JSON value. |
| `text_set` | Array of strings, stored deduplicated and sorted in code-point order. |

Every declared field may be `null` except table key fields, which are
required and non-null.

**Timestamps** are full RFC 3339: a date, a time with seconds, and `Z` or an
offset (`2026-11-16T09:30:00Z`, `2026-11-16T10:30:00.5+01:00`), in the years
1 to 9999. Digits past the microsecond are dropped. This holds for
`issued_at`, for every literal and parameter of type `timestamp`, and on
every backend: the checker reads the time and gives the executor the instant
in UTC. Anything else, such as `now`, `tomorrow`, a date alone or a time
without an offset, is `invalid`. For the request time, use the operand
`{now: {}}` (§Operands).

**Durations** are a non-negative string with a unit (`250ms`, `30s`, `5m`,
`2h`, `7d`) or a non-negative integer number of milliseconds.

## Schema documents

```yaml
version: 2                 # increases with every change
request_retention: 1d      # how long request ids are remembered (default 1d)
queues:
  instances:
    max_attempts: unlimited  # positive integer or "unlimited" (default 10)
    retention: 31d           # finished items expire this long after finishing (default 7d)
    priority: asc            # asc (default) or desc: breaks ties among items due at the same instant
    state_index: true        # true (default) for whole-queue state counts; false for leased-only sweep index
    fields:
      campaign: {type: text, index: true}
      awaits:   {type: text_set, index: true}
      step:     {type: int}
tables:
  suppression:
    key: [account, channel, address]
    fields:
      account:   {type: text}
      channel:   {type: text}
      address:   {type: text}
      reasons:   {type: text_set, merge: add_only}
      lifted_at: {type: timestamp}
  chunks:
    key: [run, chunk]
    fields:
      run:    {type: text}
      chunk:  {type: int}
      cursor: {type: int, merge: non_decreasing}
  timeline:
    sequenced: true
    expire_after_write: 31d
    fields:
      instance: {type: int, index: true}
      event:    {type: json}
reads:
  - name: awaiting
    version: 1
    params: {wait: text}
    select:
      from: instances
      where: {contains: [awaits, {param: wait}]}
      fields: [id, key, campaign]
      limit: 500
```

### Queues

A queue holds work items. Every item has these system fields, which
programs may read. Only `claim`, `settle` and `renew` write lease columns
(`lease_owner`, `lease_token`, `attempts`); `update` may also set
`priority`, `due_at` and `state` on items that aren't leased (or clear
leases under `leased: break`):

| Column | Type | Meaning |
|--------|------|---------|
| `id` | `int` | Assigned at insert; never reused in the queue. |
| `key` | `text` | Optional client key, unique in the queue while the item is live. |
| `state` | `text` | Effective state: `pending`, `leased`, `complete` or `failed` (§Time). |
| `priority` | `int` | Orders items due at the same instant (`asc` or `desc`). |
| `due_at` | `timestamp` | When the item next needs attention: claimable time when `pending`, lease expiry when `leased`. |
| `attempts` | `int` | Claims charged so far. |
| `version` | `int` | Strictly increasing per-space version on every change; never repeats for a key even across delete and reinsert (ADR-027 D61). |
| `lease_owner` | `text` | Worker name holding the active lease, or `null`. |
| `created_at`, `updated_at`, `finished_at` | `timestamp` | Lifecycle timestamps. |
| `body` | `json` | Optional JSON document. |

Declared fields are additional typed columns. Setting `index: true` on a
field maintains an index over it (`json` fields cannot be indexed).

Every queue guarantees indexed access for:
- client `key` uniqueness and lookup;
- claiming active (`pending` or `leased`) items in `(due_at, priority, id)`
  order without scanning sleeping or finished items (ADR-027 D39, D42);
- retention cleanup of finished items by `finished_at`;
- expired-lease sweeps: when `state_index: true` (the default), an index
  covering `(state, due_at, attempts)` supports both sweeps and whole-queue
  counts by `state`; when `state_index: false`, only active leased items are
  indexed for sweeps, avoiding a full secondary-index write on every queue
  transition;
- each declared `index: true` field: ordered `(field, id)` access for
  scalar fields (supporting range-scanned stepping) and membership lookup
  for `text_set` fields.

`max_attempts: unlimited` disables automatic attempt exhaustion
(ADR-027 D30).

### Tables

A table holds keyed or sequenced rows. Every row has system columns `id`,
`version` (from the space's monotonic version sequence), `created_at`,
`updated_at` and, when `expire_after_write` is set, `expires_at`.

- **Keyed tables** declare `key: [field, …]`. Key fields are non-null and
  uniquely identify a live row.
- **Sequenced tables** declare `sequenced: true` and no `key`. Ids are
  assigned gaplessly in commit order (ADR-027 D16). Rows of a sequenced
  table are immutable (no `update`).

Field `merge` rules (tables only, ADR-027 D20):
- `add_only` (`text_set`): updates may add elements, never remove them;
- `non_decreasing` (`int`, `float` or `timestamp`): updates may not lower
  the value.

An update or conflict-update that breaks a merge rule rejects the program
with `merge_violation`, unless `override_merge: true` is set.

### Reads

A declared read is a named, versioned `select` with typed `params`
(ADR-027 D10). A `(name, version)` pair is immutable once declared; a new
version is a new entry.

### Changing a schema

`apply_schema(tenant, space, schema, expected)` creates a space
(`expected: None`) or applies an additive change (`expected: Some(v)`).
Changes may only add (ADR-027 D22):
- new queues and tables (with any indexes);
- new unindexed fields on existing queues and tables;
- new reads and new read versions;
- higher `request_retention` or queue `retention`.

Existing fields never change, a queue's `state_index` setting never
changes, and fields added to a live object cannot be indexed (avoiding
blocking index builds). Anything else is refused. Submitting a schema
identical to the stored one succeeds with `changed: false`.

## Programs

```yaml
request_id: transition-r1-7      # optional: enables idempotent replay
issued_at: 2026-11-16T09:30:00Z  # required when request_id is set
durability: durable              # optional (writes only): fire_and_forget, tracked or durable
params:
  inst: 41
  token: "6f1c…"
statements:
  - settle:
      queue: instances
      outcome: complete
      items: [{id: {param: inst}, token: {param: token}}]
      set: {step: 3}
      body:
        - {set: /node, value: "send_welcome"}
        - {append: /audit, value: {at: "2026-11-16T10:00:00Z"}, keep_last: 16}
      require_all: true
  - insert:
      into: effects
      rows: [{key: "r1-send-1", body: {template: "welcome"}}]
      on_conflict: reject
  - update:
      target: chunks
      keys: [{run: "r1", chunk: 3}]
      where: {eq: [version, 7]}
      set: {cursor: 1200}
      expect: {min: 1, max: 1}
```

Statements run in order in one transaction; later statements see earlier
ones' effects. The response carries one result per statement.

### Operands

| Form | Meaning |
|------|---------|
| `"name"` (first operand of a comparison) | A column of the target object. |
| literal (second operand) | A value of the other operand's type. |
| `{field: name}` | A column, in any operand position. |
| `{param: name}` | A program parameter. |
| `{value: v}` | Explicit literal, used where a bare object would parse as an operand (e.g., a `json` value `{param: 1}`). |
| `{now: {}}` or `{now: "-5m"}` | The request time, optionally shifted by a signed duration. |
| `{path: /a/b, type: text}` | Value inside a queue item's JSON `body`, read as `type`. |

There are no implicit casts. Type mismatches are refused at check time.

### Predicates (`where`)

`{and: [p, …]}`, `{or: [p, …]}`, `{not: p}`;
`{eq|ne|lt|le|gt|ge: [a, b]}`; `{in: [a, [v, …]]}` (at most 1,000 values);
`{contains: [set_field, v]}`; `{is_null: a}`; `{not_null: a}`;
`{exists: {in: object, match: {…}, where: …}}`.

Comparisons with `null` evaluate to false.

### Lookups (`exists`)

```yaml
where:
  not:
    exists:
      in: suppression                    # another queue or table in the same space
      match: {address: {field: email}}   # inner field = literal, param, or outer field
      where: {is_null: lifted_at}        # optional predicate over the inner object
```

`exists` is true when at least one live row of `in` satisfies every `match`
equality and the optional inner `where`. At least one matched field must be
indexed in `in`. Lookups test existence only; there are no joins
(ADR-027 §14).

### Index rule

Every `where` in `select`, `update`, `delete`, `assert` and `claim` must
contain, directly or inside a top-level `and`, an **access term**: an `eq`,
`in` or `contains` comparing an indexed column with a value (literal,
parameter or `now`). Indexed columns are:
- `id` (and `key` on a queue);
- the first key field of a table;
- any `index: true` field.

Exceptions and rules:
- Selections by `ids` or `keys` need no `where`.
- A `claim` with no `where`, or a `where` composed solely of `not exists`
  exclusions, uses the claim index directly and needs no separate access
  term.
- Ranges (`lt`, `le`, `gt`, `ge`) and `due_at` are not access terms; they
  may narrow an access term (for example `{gt: [id, last]}` when stepping).
- A `select` with `aggregate` needs no access term when a single ordered
  index covers every column read in `where`, `group_by` and `aggregate`:
  `id`, queue `key`, queue `(state, due_at, attempts)` when
  `state_index: true`, table key fields, or scalar `(field, id)` indexes.
  Expiring tables (`expire_after_write`) have no covering index because
  every read checks `expires_at`. When `state_index: false`, an unindexed
  whole-queue aggregate over `state` is refused.
- A `select` with `order_by` or `aggregate` reads all rows matched by its
  indexed `where` and caps returned rows at `limit`; without them, `limit`
  bounds rows read. The statement timeout bounds every statement.

Programs violating the index rule are refused with `invalid`.

### Assignments (`set`)

A map from field name to a literal, `null`, an operand, or one of:
`{add: [a, b]}`, `{sub: [a, b]}`, `{coalesce: [a, b]}`,
`{set_add: [values]}`, `{set_remove: [values]}`.

System columns cannot be assigned, except that `update` may set a queue
item's `priority`, `due_at` and `state` (`pending`, `complete` or `failed`)
when `leased` is not `preserve`.

### Body patches (`body`, queues only)

Applied in list order:

| Patch | Effect |
|-------|--------|
| `{set: /a/b, value: v}` | Sets the value at the JSON pointer path, creating object parents as needed. |
| `{remove: /a/b}` | Removes the key at the path. |
| `{append: /a, value: v, keep_last: n}` | Appends to the array at the path (creating one if absent), optionally retaining only the last `n` elements. |
| `{replace: v}` | Replaces the entire body. |

## Statements

Every statement targets one object. "Rejects" means every write in the
program rolls back and the response reports the rejecting statement index
and reason (§Transactions).

### `insert`

```yaml
insert:
  into: <queue or table>
  rows: [ {…}, … ]
  on_conflict: skip        # skip (default), reject, or update (tables only)
```

- **Queue rows** may specify `key`, `priority` (default `0`), `due`
  (timestamp) or `after` (duration from now; default due now), `body`, and
  declared fields.
- **Table rows** specify declared fields and must include all key fields.
- **Keys.** A key may appear at most once within one `insert`.
- **Conflicts.** Under `skip`, an existing live key is skipped and reported
  `exists` with the existing row's `id`. Under `reject`, any conflict
  rejects the program with `key_conflict`. Under `update` (tables only),
  every row must name the same fields; conflicting rows are updated under
  merge rules (violation rejects with `merge_violation`) and reported
  `updated`.
- **Expired keys.** A finished queue item past `retention`, or a table row
  past `expires_at`, yields its key to a new insert even before `sweep`
  runs.
- **Sequenced tables.** Inserts into a sequenced table must appear after
  all other writing statements in the program so sequence assignment does
  not block concurrent writers across earlier statements.

Result: `[{id, key?, status: inserted | exists | updated}]` in input order.

### `claim`

```yaml
claim:
  from: <queue>
  limit: 10
  lease: 30s
  worker: w1
  where: <pred>
  eligible_at: <timestamp>
  fields: [id, key, version, campaign]   # optional: omit for all claim columns and declared fields
```

Leases up to `limit` claimable items in claim order (`due_at`, then
`priority` per the queue's `asc`/`desc` setting, then `id`), skipping items
held by concurrent transactions without waiting. Each claimed item becomes
`leased`, receives a fresh random lease `token`, `lease_owner = worker`,
`due_at = now + lease`, `attempts = attempts + 1`, and a new `version`.

- `where` filters candidates under the index rule (or pure `not exists`
  exclusions).
- `eligible_at` replaces `now` only when checking whether a `pending` item
  is due; lease expiry, attempt exhaustion and lease deadlines always use
  `now`.
- A paused queue returns `[]`.
- `fields` optionally selects which columns are returned alongside `id`,
  `token` and `version` (all three are always included for every fresh or
  surviving replayed item). Always returning `version` on surviving items
  lets a replayed claim unambiguously distinguish a surviving item
  (`{id, token, version, …}`) from a deleted item (`{id, token}` with no
  `version`), even when `fields: []` is requested. Omitting `fields` returns
  `id`, `key`, `token`, `attempts`, `priority`, `version`, `body`, and all
  declared fields.

Result: `[{id, token, version, …}]` in claim order (on replay, deleted items
return `{id, token}`).

### `settle`

```yaml
settle:
  queue: <queue>
  outcome: retry           # complete | fail | retry | release
  items: [{id, token, version?}, …]
  after: 1m                # optional delay for retry / release (default 0)
  set: {…}                 # optional declared field assignments
  body: […]                # optional body patches
  require_all: false
```

Each entry in `items` takes `id`, `token` and optional expected `version`
(each a literal or `{param}`). An item matches only if it is currently
leased with that exact `token`, an unexpired lease, and (when provided)
that exact `version`; otherwise it is left unchanged and reported `stale`
(ADR-027 D6). Under `require_all: true`, any mismatch rejects the program
with `stale_lease`.

| `outcome` | Resulting state |
|-----------|-----------------|
| `complete` | `complete`, `finished_at = now`, lease cleared |
| `fail` | `failed`, `finished_at = now`, lease cleared |
| `retry` | `pending` due after `after`, or `failed` if `attempts >= max_attempts`; lease cleared |
| `release` | `pending` due after `after`, `attempts` decremented by 1 (non-charging wait, ADR-027 D39); lease cleared |

`set` and `body` apply atomically in the same write, advancing `version`
once.

Result: `[{id, status: ok | stale}]` in input order.

### `renew`

```yaml
renew:
  queue: <queue>
  items: [{id, token, version?}, …]
  lease: 30s               # optional: extends due_at to now + lease; omitted keeps deadline
  set: {…}                 # optional declared field assignments
  body: […]                # optional body patches
  require_all: false
```

Atomically verifies and updates up to 1,000 distinct leased items in one
queue. At least one of `lease`, `set` or `body` is required.

Matched items are locked in `id` order through commit and checked for
matching `token`, unexpired lease and any expected `version`. Mismatches
are left unchanged and reported `stale`; under `require_all: true`, any
mismatch rejects the program with `stale_lease`.

For each matched item, `renew` preserves `state`, `lease_owner`,
`lease_token` and `attempts`, applies `set` and `body`, and advances
`version` once (ADR-027 D18). When `lease` is present, `due_at` becomes
`now + lease`; when omitted, `due_at` is unchanged (avoiding claim-index
writes).

Result: `[{id, status: ok | stale}]` in input order. Commit durability is
separate from per-item success: a durable batch with `require_all: false`
can commit durably while still reporting `stale` for individual items.
Callers that gate side effects on an item write must verify both the
item's `ok` (`Applied`) status and the commit's durability, or set
`require_all: true` for all-or-nothing rejection.

### `update`

```yaml
update:
  target: <queue or table>
  where: <pred>                 # and/or:
  ids: [1, 2]                   #   row/item ids
  keys: [{k1: v, k2: v}]        #   table keys, or queue client keys as strings
  set: {…}
  body: […]                     # queues only
  leased: skip                  # queues: skip (default), preserve, or break
  limit: 1000                   # default 1000, max 10000
  on_limit: reject              # reject (default) or step
  expect: {min: 1, max: 1}      # optional; on_unmet: reject (default) or report
  override_merge: false
```

Locks up to `limit + 1` matching rows in `id` order, checks `limit` and
`expect`, and applies `set` and `body`. For lease-fenced updates (checking
`token` and optionally extending the lease), use [`renew`](#renew).

- **Queue `leased` policy** (for unexpired leased items): `skip` excludes
  them; `preserve` mutates fields/body while keeping the lease; `break`
  clears the lease and returns items to `pending` (operator repair).
- **Limits:** if more than `limit` rows match, `reject` rejects with
  `limit_exceeded`; `step` updates the first `limit` rows in `id` order and
  returns `more: true` and `last` (the caller resumes with `{gt: [id, last]}`
  in a new program).
- **`expect`:** bounds the matched count (`min` and/or `max`). If unmet,
  `on_unmet: reject` (default) rejects with `expect_unmet`;
  `on_unmet: report` changes nothing for this statement, reports
  `met: false`, and lets the rest of the program commit. When `expect` is
  present, results carry `met: true | false`.

Result: `{matched, met?, more?, last?}`.

### `delete`

```yaml
delete:
  target: <queue or table>
  where: <pred>                 # and/or ids or keys
  leased: any                   # queues: any (default), or skip
  limit: 1000                   # default 1000, max 10000
  on_limit: reject              # reject (default) or step
  expect: {min: 1, max: 1}      # optional; on_unmet: reject (default) or report
```

Symmetric with `update`: locks up to `limit + 1` matching rows in `id`
order, checks `limit` and `expect`, and deletes them. On queues,
`leased: any` (default) deletes items in any state; `leased: skip` leaves
items with unexpired leases alone. `on_limit: step` deletes the first
`limit` rows in `id` order and returns `more: true` and `last`, so bulk
deletes and run retirement never stall claims behind one large write.

Result: `{matched, met?, more?, last?}`.

### `assert`

```yaml
assert: {target: …, where | ids | keys, expect: {min: 0, max: 0}}
```

Counts matching live rows (holding shared locks on matched rows until
commit) and checks `expect` without writing (ADR-027 D20). Respects
`on_unmet: reject | report`.

Result: `{matched, met}`.

### `select`

```yaml
select:
  from: <queue or table>
  where: <pred>
  fields: [id, key, state, campaign]          # or:
  aggregate: {n: count, total: {sum: amount}, p95: {percentile: [latency, 0.95]}}
  group_by: [campaign]
  order_by: [{field: due_at, desc: false}]
  limit: 100                                  # required, max 10000
```

Supported aggregates: `count`, `{sum|min|max|avg: field}`, and exact
discrete percentile `{percentile: [field, p]}` (`0 <= p <= 1`).

Result: array of row objects.

### `read`

```yaml
read: {name: awaiting, version: 1, params: {wait: "evt:42"}}
```

Executes a declared read from the space's schema with typed `params`.

Result: array of row objects.

### `pause`, `resume`

```yaml
pause: {queue: <queue>}
resume: {queue: <queue>}
```

Pauses or resumes claims on the named queue. Result: `{}`.

## Transactions and request ids

A program runs as one atomic transaction:

- **Isolation.** Read-committed isolation with row-level locking on guarded
  rows: `update` and `delete` lock matched rows exclusively through commit;
  `assert` holds shared locks on matched rows so concurrent updates/deletes
  wait. A concurrent `insert` of a previously nonexistent row cannot be
  locked in advance and orders as if the guard ran first. Multi-writer
  executors retry deadlocks up to 5 times before returning `contention`.
- **Opt-in idempotency (`request_id`) and ambiguous retries.** `request_id`
  (paired with `issued_at`) is optional on all programs, including writes.
  Callers must distinguish a **confirmed rollback** from an **ambiguous
  commit outcome**:
  - **Confirmed rollback:** a `Rejected` response, or an error returned
    before commit (`invalid`, `space_not_found`, `schema_conflict`,
    `request_id_conflict`, `request_expired`, `contention`, `not_owner`,
    `retry_later`), guarantees that nothing committed.
  - **Ambiguous outcome:** a dropped connection, client timeout, or
    `unavailable` error after submitting a write leaves whether the program
    committed unknown.
  - **When to include `request_id` + `issued_at`:** include them whenever
    the caller needs guaranteed idempotent replay after an ambiguous write,
    needs to recheck durability after a commit returned below `durable`,
    runs a multi-statement transition, or applies a non-idempotent mutation.
    Do **not** omit `request_id` solely by statement name: for example, a
    token-fenced `renew` that appends to `body` (or increments a field)
    without a `version` check can apply twice if retried after a lost
    response while the same lease token is still live. To retry an ambiguous
    recorded write safely, resend the identical program with the same
    `request_id` and `issued_at`.
  - **When `request_id` may be omitted:** omit `request_id` only when the
    specific program's semantics make duplicate execution or a lost response
    safe for the caller (for example, an idempotent overwrite, an
    `on_conflict: skip` keyed insert whose result needs no replay, a pure
    deadline-extending `renew` with no non-idempotent patches, a `claim`
    poll where lease expiry recovers a lost response, or a `version`-fenced
    single-item CAS where the caller handles `stale` on retry). When
    omitted, the executor computes no fingerprint and reads/writes no
    request record.
  - **When present**, the program is recorded with its SHA-256 canonical
    JSON fingerprint (computed in the same pass as the size check) and
    response:
    - A duplicate `request_id` with a matching fingerprint replays the
      recorded response (`replayed: true`) without re-executing writes; a
      mismatched fingerprint fails with `request_id_conflict`.
    - A concurrent program with the same `request_id` waits for the first
      to finish (bounded by the statement timeout), then replays.
    - Claim records store only `id` and `token` (no bodies). Replay
      re-reads current item fields — always including `version` for
      surviving items — and returns them with the original tokens; an item
      that no longer exists returns only its recorded `id` and `token`.
      Replaying a claim grants no new lease.
    - `issued_at` is when the caller minted the id, resent unchanged on
      every retry (part of the fingerprint). An `issued_at` more than 5
      minutes ahead of the store clock fails with `invalid`.
    - Each space maintains a monotonically advancing **horizon**. `sweep`
      advances it to `now - request_retention` and deletes older records.
      Requests issued before the horizon or `now - request_retention` fail
      with `request_expired` so pruned ids can never run twice (ADR-027 D61).
    - Records are never overwritten or taken over.
- **Rejections.** A rejection rolls back all statements in the program; if
  `request_id` is set, the rejection is recorded and replayed (ADR-027 D19).
  Rejection reasons: `key_conflict`, `stale_lease`, `limit_exceeded`,
  `expect_unmet`, `merge_violation`.

### Response and errors

Wire response:

```yaml
request_id: transition-r1-7
status: committed          # or rejected
rejected: {statement: 2, reason: expect_unmet}   # when rejected
results: [ … ]             # empty when rejected
durability: durable
replayed: false
```

Errors are never recorded and change nothing:

| Error | Retryable? | Meaning |
|-------|------------|---------|
| `invalid` | No | Schema/program validation failure (carries reason). |
| `space_not_found` | No | Space does not exist. |
| `schema_conflict` | No | `expected` version did not match current schema version. |
| `request_id_conflict` | No | Same `request_id` reused with a different program/fingerprint. |
| `request_expired` | No | `issued_at` is older than the space's horizon or `request_retention`. |
| `contention` | Yes | Lock/deadlock contention persisted after retries. |
| `not_owner` | Recheck placement | This executor does not hold the space or was fenced by a newer owner (local/sharded executors, ADR-027 §10). |
| `retry_later` | Yes (after `after_ms`) | Backpressure: log shipping is behind. |
| `unavailable` | Yes | Storage or transport failure. |

### Batches

Prefer **statement-level batching** (`insert`, `claim`, `settle` and `renew`
up to 1,000 items in one statement) whenever items share a mutation: it
minimizes round trips, index writes, WAL bytes and S3 PUT cost per item.

When independent items need distinct per-item payloads or independent
guards, `execute_batch(tenant, space, programs)` runs up to 64 independent
programs in one space inside one transaction with one commit, one fsync and
one S3 log frame (ADR-027 D62). Each program runs under its own savepoint:
- committed, rejected or replayed programs return their `Response`;
- errored programs (`invalid`, `request_id_conflict`, `request_expired`)
  roll back their own savepoint and return their `Error` without affecting
  siblings;
- deadlocked programs roll back and retry up to 5 times.

Executors amortize space/schema lookup once per batch and commit once. The
batch waits for WAL flush unless every writing program is `fire_and_forget`,
and waits for S3 shipping only when at least one writing program asks for
`durable`.

## Time

Each space has one authoritative clock (the executor's storage clock; tests
may fix an instant per session, ADR-027 D2). All statements in a program
observe the same transaction timestamp `now`.

Time-driven transitions are lazy predicates over stored timestamps — no
caller drives a clock (ADR-027 D1):
- A `pending` item is claimable when `due_at <= now` (or `<= eligible_at`
  when passed to `claim`).
- A `leased` item with `due_at <= now` is claimable again if it has
  attempts remaining, or effectively `failed` if `attempts >= max_attempts`
  (ADR-027 D17).
- Expired table rows (`expires_at <= now`) are invisible to reads and yield
  their keys to inserts.
- `sweep(tenant, space, batch)` materializes expired lease states and
  deletes up to `batch` rows per object past retention/expiry/horizon.
  Correctness never depends on when `sweep` runs.

## Durability

Fireweed's local storage model pairs two complementary tiers: **local
NVMe** (high throughput, low latency, low cost, occasional local-storage
loss) and **object storage / S3** (high throughput, high durability, low
cost, higher per-PUT latency amortized across batched frames). Choosing the
lowest durability level an operation requires is the primary lever for
throughput per cost per queue.

A writing program that omits `durability` asks for `durable` on every
executor (ADR-027 D68).

| Level | Guarantee | Typical use |
|-------|-----------|-------------|
| `fire_and_forget` | Visible locally; may be lost on process or machine failure. | Ephemeral or best-effort writes. |
| `tracked` | Survives process crash and local storage reopen; streamed asynchronously to durable object storage in batched frames. Unshipped tail may be lost on local-disk loss. | High-frequency, lease-recoverable or re-derivable writes (`claim`, heartbeat `renew`, intermediate retries). |
| `durable` (default) | Survives loss of local storage (replicated DB commit, or log frame and all prior frames persisted in S3). | Irreversible or externally visible boundaries (external ingress `insert`, at-most-once dispatch intent, terminal completion). |

**Read-only programs.** A program with no writing statements (`select`,
`read`, `assert`) and no `request_id` establishes **no write durability**:
executors must not fsync, trigger a checkpoint or wait on S3 shipping, and
`Response::committed_at_least` returns `false` for it for every `Durability`
level.

For writing and recorded programs, the response's `durability` reports the
level achieved, ordered `fire_and_forget < tracked < durable`. A backend
that satisfies `tracked` at `durable` (such as replicated PostgreSQL)
reports `durable`. A `durable` write on a local engine may return
`status: committed` with `durability: tracked` when shipping is disabled or
the wait times out.

In Rust, `Response::committed_at_least(&self, minimum: Durability) -> bool`
returns `true` iff the program committed a write (or recorded request) and
achieved `durability >= minimum`. It returns `false` for rejected programs,
for unrecorded read-only programs, and for writes that committed below
`minimum`.

**Commit durability vs. per-item success.** `committed_at_least` reports
only that the transaction committed at or above `minimum`; it does **not**
imply that every item in a `settle` or `renew` batch succeeded. Under
`require_all: false`, a durable commit can contain `Stale` items alongside
`Applied` items. Any caller gating an external side effect on a batch item
must confirm all three: that item's status is `Applied` (wire `ok`),
`committed_at_least(required)` is `true`, and the lease still holds.

**Durability recheck on replay.** For a recorded write (`request_id`), the
executor associates the request with **that commit's log sequence** (never
the space's moving head watermark). If a `durable` write returned
`tracked`, or its response was lost after commit, resending the identical
program with the same `request_id` and `issued_at` while replayable waits
only until that original commit's sequence reaches durable storage —
without reapplying writes, mutating state, triggering a checkpoint, or
blocking on newer unrelated commits — and reports the achieved level.

## Limits

| Limit | Value |
|-------|-------|
| Statements per program | 64 |
| Rows per `insert`; items per `settle` or `renew` | 1,000 |
| Items per `claim` | 1,000 |
| `update` and `delete` limit | 10,000 |
| `select` limit | 10,000 |
| Values per `in` predicate | 1,000 |
| Program size (canonical JSON) | 8 MiB |
| Programs per `execute_batch` | 64 |
| Statement timeout | 5 s |

## Rust interface (`fireweed-dsl`)

Application code depends only on `fireweed-dsl` and holds an
`Arc<dyn Executor>`; host startup chooses the executor (ADR-027 D67, D70).

```rust
pub trait Executor: Send + Sync {
    fn apply_schema<'a>(&'a self, tenant: &'a str, space: &'a str,
        schema: &'a Schema, expected: Option<i64>) -> BoxFuture<'a, Result<Applied>>;
    fn get_schema<'a>(&'a self, tenant: &'a str, space: &'a str)
        -> BoxFuture<'a, Result<Option<Schema>>>;
    fn execute<'a>(&'a self, tenant: &'a str, space: &'a str,
        program: &'a Program) -> BoxFuture<'a, Result<Response>>;
    fn execute_batch<'a>(&'a self, tenant: &'a str, space: &'a str,
        programs: &'a [Program]) -> BoxFuture<'a, Result<Vec<Result<Response>>>>;
    fn sweep<'a>(&'a self, tenant: &'a str, space: &'a str, batch: u32)
        -> BoxFuture<'a, Result<Swept>>;
}
```

Calls may run concurrently across Tokio tasks. Dropping a future mid-call
must never leave a leaked transaction or poisoned connection.

### Error classification

`fireweed_dsl::Error` is `#[non_exhaustive]` and exposes backend-neutral
classifiers:
- `is_retryable()` — `contention`, `retry_later`, `unavailable`
- `is_rate_limited()` — `retry_later` (wait `after_ms`)
- `is_busy()` / `is_superseded()` — `not_owner` (stop serving the space and
  recheck placement)

### Typed results (`Response::statement_result`)

The existing wire format is preserved (`Response.results` remains
`Vec<Value>`). In Rust, `Response::statement_result(&self, program:
&Program, statement_index: usize) -> Result<StatementResult>` decodes
`self.results[statement_index]` using `program.statements[statement_index]`
(returning a decoding error if the index is out of range, the program was
rejected, or the result is malformed). Commit status and achieved
durability remain on `Response`.

| Statement | `StatementResult` variant |
|-----------|---------------------------|
| `insert` | `Insert(Vec<InsertItem>)` — `id`, optional `key`, `InsertStatus` (`Inserted`, `Exists`, `Updated`) |
| `claim` | `Claim(ClaimResult)` — distinguishes fresh grants (`replayed == false`, each item carrying `id`, `token`, typed `version` and requested/full metadata + JSON `body`/fields) from replays (`replayed == true`, each item carrying `id`, `token` and `Option<ClaimSnapshot>`, where presence of `version` identifies a surviving item and its absence identifies a deleted item) |
| `settle`, `renew` | `LeaseItems(Vec<LeaseItemResult>)` — `id`, `LeaseStatus` (`Applied` — wire `ok` — or `Stale`) |
| `update`, `delete`, `assert` | `Affected { matched, met, more, last }` |
| `select`, `read` | `Rows(Vec<BTreeMap<String, Value>>)` |
| `pause`, `resume` | `Empty` (wire `{}`) |

## Worked example: at-most-once dispatch (Snorri)

These rules apply to any queue consumer that executes external side
effects; Snorri's effect dispatch illustrates how they fit together:

1. **Claim a batch** at NVMe speed (`durability: tracked`, omitting
   `request_id` because lease expiry recovers a lost claim response, and
   optionally passing `fields` to skip large payloads while still receiving
   `id`, `token` and `version`). Decode the result with
   `Response::statement_result`.
2. **Record dispatch intent at `durability: durable` with `request_id` +
   `issued_at`:**
   - When items share an intent patch and have no per-item guards, submit
     one batched `renew` (`items: [{id, token, version}, …]`, `set`/`body`,
     optional `lease`). Because `require_all` defaults to `false`, the
     commit may succeed durably while individual items come back `Stale`.
   - When items carry distinct per-item payloads or per-item dispatch
     guards, submit one program per item via `execute_batch`, each using
     `renew` with `items: [{id, token, version}]` and `require_all: true`
     followed by its guards, amortizing one commit, fsync and S3 PUT across
     the batch.
3. **Verify before calling the external handler:** for each item, invoke
   the handler **only** when all three hold:
   - the item's `LeaseItemResult` status is `Applied` (never `Stale`),
   - `response.committed_at_least(Durability::Durable)` is `true`, and
   - the worker still holds the active lease.
4. **Recover from `tracked` or ambiguous outcomes:** if the intent commit
   returned `durability: tracked`, or the response was lost after commit,
   resend the identical program with the same `request_id` and `issued_at`.
   Replay waits only on that original commit's log sequence without
   reapplying writes (preventing duplicate `body` appends or side effects),
   then re-checks the three conditions above before dispatch.
5. **Heartbeats and settlement:** pure deadline-extending heartbeats
   (`renew` with `lease` only, no non-idempotent patches) run at
   `durability: tracked` without `request_id`. Any `renew` that appends to
   `body` or mutates non-idempotently without a `version` check must carry
   `request_id` + `issued_at` (or a `version` guard when replay isn't
   needed). Once the handler completes, settle the item under its lease
   token (with `request_id` + `issued_at` whenever the settle shares a
   program with cross-object workflow writes).

## Not in v1

Deferred out of v1:
- cohorts (ADR-027 Q37);
- group keys and per-group ordering;
- dynamic gates and metadata blockers;
- recurrence beyond `release` with `after`;
- joins;
- maintained counts by state.

## Related documents

- [ADR-027](../adr/ADR-027-data-plane-interface-is-the-implementation-boundary.md):
  architectural decision and owner rulings (D1–D70).
- [API-009](API-009-umf-space-documents.md): UMF representation of space
  schemas (`fireweed-umf`).
- [PostgreSQL 18 executor](../postgres-executor.md): PostgreSQL catalog,
  DDL, round-trip profile, and SQL lowering (`fireweed-postgres`).
- [Turso local executor plan](../../04-build/turso-queue-implementation-plan.md):
  Turso MVCC layout, single-writer lanes, S3 log shipping, and epoch
  fencing (`fireweed-turso`).
- [Consumer mappings](../consumer-mappings.md): how Snorri and Cayce model
  workflows and campaigns on API-008.
- [Conformance suite](../../../../crates/fireweed-conformance/README.md):
  backend-neutral contract verification across executors.
