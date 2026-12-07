---
ddx:
  id: api-data-plane-dsl
  depends_on:
    - adr-data-plane-interface-implementation-boundary
  status: accepted
---

# API-008: The Fireweed data-plane DSL

**Type**: Document language (schemas and programs) and executor contract
**Version**: v1
**Status**: accepted (ADR-027 D64).
**Related**: ADR-027

This is the contract for DSL programs and their results across executors.
[API-009](API-009-umf-space-documents.md) defines the UMF representation
of space schemas.

**Implementation status (2026-12-07).** The following interface revisions
specified below are pending implementation across `fireweed-dsl`,
`fireweed-postgres` and `fireweed-turso`:
- unified `renew` (optional `lease`, `set`, `body`, and optional `version` on
  `ItemRef` for `settle` and `renew`), replacing the earlier `update.leases`
  draft;
- optional `request_id` on writing programs;
- read-only programs exempted from durability barriers and checkpoints;
- exact per-request commit-sequence durability recheck on replay;
- `Response::committed_at_least` and native typed `StatementResult` values on
  `Response`;
- `claim` field projections (`fields`), queue `state_index: false` opt-out,
  and symmetric `delete` (`on_limit: step`, `leased`).

A consumer works with Fireweed in two kinds of documents:
- a **schema** declares a space's queues, tables and reads, and the
  executor creates real tables and indexes from it;
- a **program** is a list of typed statements that run against those tables
  as one transaction.

Each executor turns each statement into plain SQL. The Rust types are in
the crate `fireweed-dsl`, with the `Executor` trait every executor implements
(§Executors). The PostgreSQL executor is `fireweed-postgres`; it keeps
no state in the process: everything it needs to run a program is in the
database. The Turso executor (`fireweed-turso`, ADR-027 §4) runs the
same programs on Turso.

## Documents

Both kinds of document are YAML or JSON (ADR-027 D37), read into the same
types. Unknown keys are refused.

**Names.** Space ids are any non-empty text. Object, field, parameter and
read names match `[a-z][a-z0-9_]{0,47}`.

**Types.**

| Type | Values | PostgreSQL column |
|------|--------|-------------------|
| `text` | string | `text COLLATE "C"` |
| `int` | 64-bit integer | `bigint` |
| `float` | finite 64-bit float | `double precision` |
| `bool` | true or false | `boolean` |
| `timestamp` | RFC 3339 string, stored to the microsecond | `timestamptz` |
| `json` | any JSON value | `jsonb` |
| `text_set` | array of strings, kept sorted and without duplicates | `text[]` |

Every declared field may be null.

**Timestamps** are full RFC 3339: a date, a time with seconds, and `Z` or an
offset (`2026-11-16T09:30:00Z`, `2026-11-16T10:30:00.5+01:00`), in the years
1 to 9999. Digits past the microsecond are dropped. This holds for
`issued_at`, for every literal and parameter of type `timestamp`, and on
every backend: the checker reads the time and gives the executor the instant
in UTC. Anything else, such as `now`, `tomorrow`, a date alone or a time
without an offset, is `invalid`. For the request time, use the operand
`{now: {}}` (§Operands).

**Durations** are a string with a unit (`250ms`, `30s`, `5m`, `2h`, `7d`) or
an integer number of milliseconds.

## Schema documents

```yaml
version: 2                 # increases with every change
request_retention: 1d      # how long request ids are remembered (default 1d)
queues:
  instances:
    max_attempts: unlimited  # or an integer; default 10
    retention: 31d           # finished items are deleted this long after they finish (default 7d)
    priority: asc            # asc (default) or desc: breaks ties among items due at the same instant
    state_index: true        # true (default) for whole-queue state counts; false keeps a partial leased-only sweep index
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

A queue holds work items. Every item has these system columns, which
programs can read. Only `claim`, `settle` and `renew` write lease columns
(`lease_owner`, `lease_token`, `attempts`); `update` may also set `priority`,
`due_at` and `state` on items that aren't leased (or break leases under
`leased: break`):

| Column | Meaning |
|--------|---------|
| `id` | Assigned at insert; never reused in the queue. |
| `key` | Optional client key, unique in the queue while the item exists. |
| `state` | `pending`, `leased`, `complete` or `failed` (see Time). |
| `priority` | Integer; orders items due at the same instant. |
| `due_at` | When the item next needs attention. For a pending item, when it becomes claimable. For a leased item, when its lease expires. |
| `attempts` | Claims charged so far. |
| `version` | A new value on every change to the item, from a sequence per space, so a key's versions never repeat, even after a delete and a reinsert (ADR-027 D61). |
| `lease_owner` | The worker holding the lease. |
| `created_at`, `updated_at`, `finished_at` | Times. |
| `body` | Optional JSON document. |

Declared fields are further columns. `index: true` creates an index on a
field (a GIN index for a `text_set`).

The executor creates for each queue:
- the table;
- a unique index on `key`;
- the claim index `(due_at, priority, id) WHERE state IN ('pending', 'leased')`,
  which leads with due time (ADR-027 D39) and is the claim order;
- an index on `finished_at` for retention (`WHERE finished_at IS NOT NULL`);
- when `state_index: true` (the default), an index on `(state, due_at,
  attempts)`, from which the sweep finds expired leases and a whole-queue
  count by `state` computes each item's effective state; when
  `state_index: false`, a partial index `(due_at, attempts) WHERE state =
  'leased'` instead, which keeps expired-lease sweeps indexed while avoiding
  secondary index writes on inserts, completions and non-leased updates;
- one index per indexed field: `(field, id)` for a btree, so stepping
  through a field's matches with one `eq` is a range scan.

A queue table is created with `fillfactor = 80`. That keeps updates of
unindexed fields (including lease-fenced `renew` patches that omit `lease`)
on their page. Claims, settles and deadline-extending renews change indexed
columns, so they write every index (ADR-027 question 40); setting
`state_index: false` on high-throughput queues that don't need whole-queue
state counts eliminates one full secondary index from every transition.

`max_attempts: unlimited` turns off the store's redelivery bound
(ADR-027 D30).

### Tables

A table holds rows. Every row has `id` (assigned), `version` (as for
queue items),
`created_at`, `updated_at` and, with `expire_after_write`, `expires_at`.
`key` lists the fields that identify a row; they must be non-null and get
a unique index. A **sequenced** table has no `key`: `id` is assigned from a
counter row in the same transaction, so ids are gapless and in commit
order (ADR-027 D16). Rows of a sequenced table are never updated.

`merge` on a field (ADR-027 D20):
- `add_only` (a `text_set`): an update may add values, never remove them;
- `non_decreasing` (an `int`, `float` or `timestamp`): an update may not
  lower it.

An update that would break a merge rule rejects the program, unless it
sets `override_merge: true`.

### Reads

A declared read is a named, versioned `select` (below) with typed
parameters (ADR-027 D10). A name and version, once declared, never change;
a new version is a new entry.

### Changing a schema

`apply_schema` takes a schema and the version the caller expects to
replace (none for a new space). Changes may only add (ADR-027 D22). They
can add:
- queues and tables, with any indexes;
- unindexed fields on existing queues and tables;
- reads and new read versions.

An existing field never changes, a queue's `state_index` setting never
changes, and a field added to a live object can't be indexed: building an
index blocks the object's writes.

They can also raise `request_retention` and a queue's `retention`. Anything
else is refused. A schema identical to the stored one is accepted
unchanged.

## Programs

```yaml
request_id: transition-r1-7      # optional: enables idempotent replay via fw_requests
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

Statements run in order, and each sees the effects of those before it.
The response has one result per statement.

### Operands

| Form | Meaning |
|------|---------|
| `"name"` (first operand of a comparison) | A column of the target object. |
| a literal (second operand) | A value of the other operand's type. |
| `{field: name}` | A column, anywhere. |
| `{param: name}` | A program parameter. |
| `{value: v}` | A literal, written out where a bare object would read as an operand (a `json` value such as `{param: 1}`). |
| `{now: {}}` or `{now: "-5m"}` | The request time, optionally shifted. |
| `{path: /a/b, type: text}` | A value inside a queue item's body, read as `type`. |

There are no implicit casts. An operand whose type does not match is
refused when the program is checked.

### Predicates (`where`)

`{and: [p, …]}`, `{or: [p, …]}`, `{not: p}`;
`{eq|ne|lt|le|gt|ge: [a, b]}`; `{in: [a, [v, …]]}`;
`{contains: [set_field, v]}`; `{is_null: a}`; `{not_null: a}`;
`{exists: {in: object, match: {…}, where: …}}` (below).

### Lookups (`exists`)

```yaml
where:
  not:
    exists:
      in: suppression                    # another queue or table in the same space
      match: {address: {field: email}}   # its field = a value or the outer row's field
      where: {is_null: lifted_at}        # optional, over the other object
```

`exists` is true when a row of `in` matches every `match` pair and passes
its own `where`. A `match` value is a literal, a `{param}` or a `{field}`
of the statement's own object. One `match` field must be indexed in the
other object. A lookup tests existence only: it returns no columns, and
there are no joins (ADR-027 §14).

A claim's `where` made only of `not exists` exclusions needs no access
term. Its claim reads past the few items it excludes.

A comparison with a null is false, as in SQL.

**Index rule.** A `where` in `select`, `update`, `delete` and `assert` must
contain, directly or inside a top-level `and`, an **access term**: an
`eq`, `in` or `contains` between an indexed column and a value (a literal,
parameter or `now`). The indexed columns are:
- `id`, and `key` on a queue;
- the first key field of a table;
- an `index: true` field.

Ranges are not access terms, because a range alone can match the whole
object. They can still narrow an access term, as in a stepped update. Nor
is `due_at`, which leads only the partial claim index. Selecting by
`ids` or `keys` needs no `where`. A program that breaks the rule is
refused.

A `select` with `aggregate` needs no access term, and no `where` at all,
when one btree index holds every column it reads: its `where`, its
`group_by` and its aggregate arguments. The database then reads that
index, not the table. The btree indexes are:
- `id`, and `key` on a queue;
- a queue's `(state, due_at, attempts)` when `state_index: true` (the
  default), which serves `state`, because an item's effective state is
  computed from those three; when `state_index: false`, an unindexed
  aggregate over `state` is refused;
- a table's key fields;
- `(field, id)` for each indexed field that isn't a `text_set`.

An expiring table has no such index, because every read of it also tests
the row's expiry. So a queue's depth by state, or its items per campaign,
is one indexed aggregate, with no cap on the rows counted.

A `select` with `order_by` or `aggregate` reads every row its `where`
matches, and its `limit` bounds the rows returned. Without them, its
`limit` also bounds the rows read. The statement timeout bounds both.

### Assignments (`set`)

A map from declared field to a value: a literal, `null`, an operand, or
`{add: [a, b]}`, `{sub: [a, b]}`, `{coalesce: [a, b]}`,
`{set_add: [values]}`, `{set_remove: [values]}`. System columns can't be
set, except that an `update` may set a queue item's `priority`, `due_at`
and `state` (`pending`, `complete` or `failed`) when it doesn't preserve
leases.

### Body patches (`body`, queues only)

A list applied in order:

| Patch | Effect |
|-------|--------|
| `{set: /a/b, value: v}` | Sets the value at the path, creating parents. |
| `{remove: /a/b}` | Removes it. |
| `{append: /a, value: v, keep_last: n}` | Appends to the array at the path, keeping the last `n` elements. |
| `{replace: v}` | Replaces the whole body. |

## Statements

Every statement names one object. "Rejects" means the whole program rolls
back and the response reports the statement and reason (see Transactions).

### `insert`

```yaml
insert:
  into: <queue or table>
  rows: [ {…}, … ]
  on_conflict: skip        # skip (default), reject, or update (tables only)
```

- **Queue rows** may have `key`, `priority` (default 0), `due` (a timestamp)
  or `after` (a duration from now; default due now), `body`, and declared
  fields.
- **Table rows** have declared fields, and must include the key fields.
- **Keys.** A key may appear only once in one `insert`.
- **Conflicts.** A row whose key exists is skipped and reported `exists`.
  With `reject`, the program rejects with `key_conflict`. With `update` on
  a table, the row's given fields are set under merge rules, and it is
  reported `updated`. Every row must give the same fields, and a
  merge-rule break rejects with `merge_violation`.
- **Expired rows.** A finished item past its queue's `retention`, or a table
  row past `expires_at`, gives up its key. The new row replaces it.
- **Sequenced tables.** An insert into a sequenced table holds the table's
  counter row until commit. So it must come after every other write in its
  program.

Result: `[{id, key?, status: inserted | exists | updated}]` in row order.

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

Leases up to `limit` claimable items in claim order: `due_at`, then
priority, then `id`. This is the claim index's order, so a claim reads about
`limit` index entries whether most items are due or most are sleeping.
Priority breaks ties among items due at the same instant (ADR-027 D42). Each one becomes `leased`, gets a new random lease
token, `due_at` = now + `lease`, one more attempt, and a new version.
Items that other transactions hold are skipped, not waited for. `where`
filters further and follows the index rule, so a rare value narrows
through its index. Exclusions written as `not exists` are allowed without
an access term (§Lookups). `eligible_at` replaces now only when
testing whether a pending item is due (Snorri CONTRACT-005); leases use
now. A paused queue returns no items.

`fields` optionally projects which columns are returned beside `id` and
`token` (which are always included). Omitting `fields` returns the full
item (`id`, `key`, `token`, `attempts`, `priority`, `version`, `body`, and
every declared field). Projecting only routing fields avoids reading,
serializing and copying large `body` payloads on high-throughput dispatch
paths.

Result: `[{id, token, ...requested fields}]` (or `[{id, key, token, attempts, priority, version, body, <fields>}]` when `fields` is omitted).

### `settle`

```yaml
settle:
  queue: <queue>
  outcome: retry
  items: [{id, token, version?}, …]
  after: 1m
  set: {…}
  body: […]
  require_all: false
```

Each item in `items` takes an `id`, a `token` and an optional expected
`version` (each a literal or `{param}`). Each item must be leased with that
token, an unexpired lease and (when given) that exact `version`; otherwise it
is reported `stale` and left alone (ADR-027 D6). With `require_all: true`, a
stale item rejects the program with `stale_lease`. The lease ends and the
item's version increases.

| `outcome` | Result state |
|-----------|--------------|
| `complete` | `complete`, `finished_at` = now |
| `fail` | `failed`, `finished_at` = now |
| `retry` | `pending`, due after `after` (default now); `failed` instead if attempts are used up |
| `release` | `pending`, due after `after`, with the claim's attempt given back (a timer that charges nothing, ADR-027 D39) |

`set` and `body` apply in the same step. Result: `[{id, status: ok | stale}]`
in input order.

### `renew`

```yaml
renew:
  queue: <queue>
  items: [{id, token, version?}, …]
  lease: 30s                 # optional: extends due_at to now + lease; omitted keeps the deadline
  set: {…}                   # optional: declared fields
  body: […]                  # optional: body patches
  require_all: false
```

Checks and updates up to 1,000 distinct leased items in one queue under
their active leases. At least one of `lease`, `set` or `body` is required.

The executor locks the selected items in `id` order through commit and
verifies each item's `token`, unexpired lease and any expected `version`.
Items that fail a check are left alone and reported `stale`; with
`require_all: true`, any mismatch rejects the whole program with
`stale_lease`.

For each matched item, `renew` preserves `state`, `lease_owner`,
`lease_token` and `attempts`, applies `set` and `body`, and advances
`version` once (ADR-027 D18). When `lease` is present, it sets `due_at` =
now + `lease`. When `lease` is omitted, `due_at` stays unchanged, avoiding
writes to the claim index (and allowing in-page updates when only unindexed
fields or `body` change). Combining `set`/`body` and `lease` in one `renew`
statement replaces the older two-statement `update` + `renew` pattern with
one SQL statement, one index pass and one version bump.

Result: `[{id, status: ok | stale}]` in input order.

### `update`

```yaml
update:
  target: <queue or table>
  where: <pred>                 # and/or one of:
  ids: [1, 2]                   #   ids
  keys: [{k1: v, k2: v}]        #   table keys, or queue client keys as strings
  set: {…}
  body: […]                     # queues only
  leased: skip                  # queues: skip (default), preserve, or break
  limit: 1000                   # default 1000
  on_limit: reject              # reject (default) or step
  expect: {min: 1, max: 1}      # optional; on_unmet: reject (default) or report
  override_merge: false
```

Matches the rows, locks them in `id` order, and applies `set` and `body`.
To change a leased item only while a specific lease token (and optional
version) holds, use [`renew`](#renew) instead of `update`. On queues, leased
items with unexpired leases are:
- skipped (`skip`);
- included, keeping the lease (`preserve`);
- included and returned to `pending` with the lease cleared (`break`, for
  operator repair).

If more than `limit` rows match:
- `reject` rejects with `limit_exceeded`;
- `step` changes the first `limit` rows and returns `more: true` and
  `last`, the last id it changed. The caller sends the next step as a new
  program, adding `{gt: [id, last]}` to its `where`.

The whole update is one SQL statement. It locks up to `limit + 1` matching
rows in id order, counts them, and updates the first `limit` only if the
count passes `limit` and `expect`.

`expect` bounds the number of matched rows; outside it, the program rejects
with `expect_unmet`. This gives compare-and-set (`where: {eq: [version,
7]}`, `expect: {min: 1, max: 1}`) and conditional increments.

**`on_unmet`.** An `expect` may say `on_unmet: report`. When the count
misses, that statement changes nothing and its result says `met: false`,
and the rest of the program runs and commits. This gives a batch of
guards in one program a result per guard. With the default `reject`, a
miss rejects the whole program. `assert` and `delete` take it too. With
an `expect`, a result carries `met: true` or `met: false`.

Result: `{matched, met?, more?, last?}`.

### `delete`

```yaml
delete:
  target: <queue or table>
  where: <pred>                 # and/or ids or keys
  leased: any                   # queues: any (default), or skip
  limit: 1000                   # default 1000
  on_limit: reject              # reject (default) or step
  expect: {min: 1, max: 1}      # optional; on_unmet: reject (default) or report
```

Deletes matching rows, locking up to `limit + 1` in `id` order before
deleting, symmetric with `update`. On queues, `leased: any` (the default)
deletes items in any state; `leased: skip` leaves items with unexpired
leases alone. With `on_limit: step`, deleting more than `limit` rows removes
the first `limit` in `id` order and returns `more: true` and `last`, so bulk
run retirement never stalls single-writer NVMe claims behind one huge delete.

Result: `{matched, met?, more?, last?}`.

### `assert`

```yaml
assert: {target: …, where | ids | keys, expect: {min: 0, max: 0}}
```

Counts matching rows and rejects with `expect_unmet` outside `expect`,
or reports `met: false` with `on_unmet: report`. Writes nothing (ADR-027
D20). Result: `{matched, met}`.

### `select`

```yaml
select:
  from: <queue or table>
  where: <pred>
  fields: [id, key, state, campaign]          # or:
  aggregate: {n: count, total: {sum: amount}, p95: {percentile: [latency, 0.95]}}
  group_by: [campaign]
  order_by: [{field: due_at, desc: false}]
  limit: 100                                   # required, at most 10000
```

Aggregates: `count`, `{sum|min|max|avg: field}`, and
`{percentile: [field, p]}`, which is exact (`percentile_disc`). Result: a
list of row objects.

### `read`

```yaml
read: {name: awaiting, version: 1, params: {wait: "evt:42"}}
```

Runs a declared read. Result: a list of row objects.

### `pause`, `resume`

```yaml
pause: {queue: <queue>}
```

A paused queue's claims return nothing. Result: `{}`.

## Transactions and request ids

A program runs in one database transaction:
- **Isolation.** Programs run at `READ COMMITTED`.
  - Guards lock what they count: `update` and `delete` lock their matched
    rows `FOR UPDATE`, and `assert` locks them `FOR SHARE`. So no counted
    row changes or leaves before commit.
  - A guard can't lock rows that don't exist yet. A concurrent insert can
    therefore raise a count past any `max`, and the two order as if the
    guard ran first.
  - A program retries a deadlock up to 5 times, then fails with
    `contention`.
- **Request records (opt-in idempotency).** `request_id` (paired with
  `issued_at`) is optional on all programs, including writes.
  - **When `request_id` is omitted**, the executor does not hash the program
    or read/write `fw_requests`. Operations that are already naturally fenced
    or idempotent (`settle` and `renew` fenced by lease token and optional
    version, keyed `insert` with `on_conflict: skip`, worker `claim` loops
    recovered by lease expiry, stepped bulk `update`/`delete`) should omit
    `request_id` to avoid request-table index writes, extra NVMe WAL and S3
    log bytes, extra round trips and sweep work.
  - **When `request_id` is present**, the program is recorded in
    `fw_requests` with a fingerprint (SHA-256 of the program's canonical
    JSON, computed in the same pass that checks program size) and its
    response. Use `request_id` for non-idempotent state transitions and
    at-most-once dispatch intents.
  - A program whose id has a record returns the recorded response, if its
    fingerprint matches, without running again. Otherwise it fails with
    `request_id_conflict`.
  - A program running concurrently with the same id waits for the first
    to commit, under the statement timeout, then returns its record.
  - A claim's items are recorded as ids and tokens. A replay re-reads
    their current fields and returns them with the original tokens. An
    item that no longer exists comes back as its recorded id and token.
    Replaying a claim grants no lease.
  - `issued_at` is when the caller created the request id. The caller
    takes it once, keeps it with the id, and resends both unchanged on
    every retry. It is part of the fingerprint, so the same id with a
    different `issued_at` is `request_id_conflict` while the record exists.
  - An `issued_at` more than 5 minutes ahead of the database clock is
    `invalid`, and the same id may be sent again later.
  - Each space has a **horizon**, which only moves forward. The sweep moves
    it to `now - request_retention` and deletes the records issued before
    it. A request issued before the horizon, or before
    `now - request_retention`, fails with `request_expired`, with no
    effect. So a request whose record may be gone is refused, never run a
    second time, even if the clock goes back (ADR-027 D61).
  - A record is never taken over by a new run.
- **Rejections.** A rejection rolls back every statement; when the program
  carries a `request_id`, it keeps the request record so a replay returns
  the same rejection (ADR-027 D19). Rejection reasons: `key_conflict`,
  `stale_lease`, `limit_exceeded`, `expect_unmet` and `merge_violation`.

Response:

```yaml
request_id: transition-r1-7
status: committed          # or rejected
rejected: {statement: 2, reason: expect_unmet}   # when rejected
results: [ … ]             # empty when rejected
durability: durable
replayed: false
```

Errors are not recorded and change nothing:
- `invalid` (the program doesn't check against the schema; carries the
  reason);
- `space_not_found`, `schema_conflict`, `request_id_conflict`,
  `request_expired` and `contention`;
- `not_owner`: this process doesn't hold the space, because another owner
  does or a later one fenced it; the caller rechecks placement (ADR-027
  §10);
- `retry_later` (carries `after_ms`): the backend can't take writes now,
  because its log is behind;
- `unavailable` (database errors).

Only the Turso executor returns `not_owner` and `retry_later`. Callers
handle every error above whatever the backend.

### Batches

Prefer **statement-level batching** (`insert`, `claim`, `settle` and `renew`
take up to 1,000 items in one SQL pass) whenever items share a mutation: it
minimizes round trips, index churn, WAL bytes and S3 PUT cost per item.

When independent items need distinct per-item payloads or independent guards
(for example, per-effect dispatch guards), `execute_batch(tenant, space,
programs)` runs up to 64 independent programs in one space as one
transaction with one commit, one fsync and one S3 log frame (ADR-027 D62).
Each program runs under its own savepoint:
- a program that commits, rejects or replays gets its response;
- a program that fails (`invalid`, `request_id_conflict`,
  `request_expired`) is rolled back to its savepoint and gets its error;
- a program that hits a deadlock is rolled back and run again in a new
  transaction, up to 5 times.

Executors amortize space and schema lookup once per batch (never per
sub-program), and on PostgreSQL pipeline setup across sub-programs rather
than paying full per-program round-trip overhead. The commit waits for the
WAL flush unless every writing program is `fire_and_forget`, and waits for
shipping only when at least one writing program asks for `durable`. A
program holds its locks until the batch commits, so a batch should hold
programs that don't wait on each other.

## Time

The request time is the database's: `fireweed.now()`, which returns the
transaction's start time (`now()`). Tests set the session setting
`fireweed.now` to an instant to fix it. There is one time authority per
database (ADR-027 D2).

Time-driven changes are conditions on stored times, so no caller drives a
clock (ADR-027 D1):

- A `pending` item is claimable when `due_at <= now`.
- A `leased` item whose `due_at` (its lease expiry) is past is claimable
  again if it has attempts left. If it has none, it counts as `failed`
  (ADR-027 D17).
- Every statement that reads `state` sees this effective state.
  `fireweed.sweep(space)` writes it back and deletes three things:
  - finished items past `retention`;
  - table rows past `expires_at`;
  - request records issued before the space's horizon, after moving
    the horizon to `now - request_retention`.
  It works in bounded batches. Results don't depend on when it runs:
  every statement already applies these conditions.

## Durability

Fireweed's local engine exploits two complementary storage tiers: **local
NVMe** (high throughput, low latency, low cost, with occasional local-disk
durability loss) and **object storage / S3** (high throughput, high
durability, low cost, with higher per-PUT latency amortized across batched
frames). Choosing the lowest durability level an operation actually requires
is the primary lever for throughput per cost per queue.

A writing program that names no level asks for `durable`, on every backend
(ADR-027 D68).

| Level | PostgreSQL | Turso (NVMe + S3 log) | Typical use |
|-------|------------|-----------------------|-------------|
| `fire_and_forget` | `SET LOCAL synchronous_commit = off`. | Commits without fsync; lost on process/machine crash. | Best-effort or ephemeral updates where loss is harmless. |
| `tracked` | Satisfied at `durable`. | Commits after local NVMe fsync; streamed asynchronously to S3 in batched frames. Sub-millisecond latency; survives process restart; unshipped tail can be lost on local NVMe failure. | High-frequency, lease-recoverable or re-derivable ops (`claim`, heartbeat `renew`, intermediate retries). |
| `durable` (default) | Normal commit (server assumed fully replicated, ADR-027 D14). | Commits to NVMe and waits until its log frame and every earlier frame is stored in S3 (amortized across concurrent writers and batches). | Irreversible or externally visible boundaries (external ingress `insert`, at-most-once dispatch intent, terminal completion). |

**Read-only programs.** A program with no writing statements (`select`,
`read`, `assert`) and no `request_id` has no durability barrier: executors
must not toggle fsync, trigger a checkpoint or wait on S3 shipping for a
read-only program.

The response's `durability` reports the level reached. The levels are
ordered `fire_and_forget < tracked < durable`. On Turso, a `durable` write
can return `status: committed` with `durability: tracked` when no log is
shipped or the shipping wait runs out (ADR-027 §Durability).

In Rust, `Response::committed_at_least(&self, minimum: Durability) -> bool`
is true when the program committed and the level reached is at least the
minimum. A committed result below the minimum still records the writes.

**Rechecking durability on replay.** For a recorded write (`request_id`),
the executor associates the request with the commit's log sequence (its own
commit watermark, not the space's moving head). A caller whose `durable`
request returned `tracked` can recheck durability by sending the identical
program with the same `request_id` and `issued_at` while the request is
replayable: the executor waits only for **that original commit's sequence**
to reach S3 — without reapplying writes, mutating storage, triggering a
checkpoint, or blocking on newer unrelated commits — and reports the
achieved level. A backend without shipping keeps reporting `tracked`.

## Limits

| Limit | Value |
|-------|-------|
| Statements per program | 64 |
| Rows per `insert`, items per `settle` or `renew` | 1,000 |
| Items per `claim` | 1,000 |
| `update` and `delete` limit | 10,000 |
| `select` limit | 10,000 |
| Program size | 8 MiB |
| Programs per `execute_batch` | 64 |
| Statement timeout | 5 s |

## Executors

A consumer depends on `fireweed-dsl` only and calls the five functions
through its `Executor` trait, so the same code runs on any backend
(ADR-027 D67):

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

The consumer holds an `Arc<dyn Executor>`. The host picks the backend when
it starts:

| Backend | Crate and type | Constructed from |
|---------|----------------|------------------|
| PostgreSQL 18 | `fireweed_postgres::PgExecutor` | `PgExecutor::new(config)` (no TLS), or `with_connector` for TLS. Calls share a pool of connections. |
| Turso MVCC, log in S3 | `fireweed_turso::TursoExecutor` | `TursoExecutor::open(Config::new(dir))` with `Shipping` over `S3LogStore` (feature `s3`); without shipping, for tests, in a temporary directory |

A binary can instead read a config and call `fireweed::open` (ADR-027 D70),
which builds either from `backend: postgres` with `url`, or `backend: turso`
with `dir` and an optional `ship` to a directory or S3.

Calls may run concurrently from many tasks; each is its own transaction.
The implementations need a Tokio runtime. The Turso executor runs each call
on Tokio's blocking pool, because it waits on fsync and, for `durable`, on
shipping. A call dropped part way never hands back a PostgreSQL connection
with an open transaction.

Errors are `fireweed_dsl::Error` on every backend (§Responses); connection
and pool failures are `unavailable`. `Error` classifies them without naming
a backend:

| Method | True for | What the caller does |
|--------|----------|----------------------|
| `is_retryable` | `contention`, `retry_later` and `unavailable` | Sends the same program again, with the same request id and `issued_at`; a replay never runs a committed program twice |
| `is_rate_limited` | `retry_later` (shipping is behind) | Retries after `after_ms` |
| `is_busy`, `is_superseded` | `not_owner` (another engine holds the space, or a later owner fenced it) | Stops serving the space and rechecks placement |

The other errors (`invalid`, `space_not_found`, `schema_conflict`,
`request_id_conflict`, `request_expired`) don't succeed on a retry.

Maintenance beyond `sweep` is each executor's own (ADR-027 §12): the local
executor also manages ownership and log shipping. `fireweed_dsl::exec`
holds what this document defines once for every executor: statement
outcomes, `expect` handling, the response, and how a request record keeps
claims (ADR-027 D68).

### Typed results in Rust

`Response.results` carries a typed `Vec<StatementResult>` directly in Rust,
so callers match on every statement's result without re-parsing
`serde_json::Value` or passing `&Program` back in. Wire serialization
(`serde`) preserves the exact JSON/YAML representation each statement
specifies above.

| Statement | `StatementResult` variant |
|-----------|---------------------------|
| `insert` | `Insert(Vec<InsertItem>)` — row `id`, optional `key`, and `InsertStatus` (`Inserted`, `Exists`, `Updated`) in input order. |
| `claim` | `Claim(Vec<ClaimItem>)` — fresh grants carry `id`, `token` and a typed item snapshot (`key`, `attempts`, `priority`, `version`, JSON `body` and declared fields, respecting `claim.fields`); a replay carries the recorded `id` and `token` with `Option<ClaimSnapshot>` (`None` if the item no longer exists). |
| `settle`, `renew` | `LeaseItems(Vec<LeaseItemResult>)` — shared per-item `id` and `LeaseStatus` (`Applied` — wire value `ok` — or `Stale`) in input order. |
| `update`, `delete`, `assert` | `Affected { matched, met, more, last }` — matched count, optional guard result and optional stepping cursor. |
| `select`, `read` | `Rows(Vec<BTreeMap<String, Value>>)` — result rows in order. |
| `pause`, `resume` | `Empty` — wire value `{}`. |

Item bodies and declared fields stay JSON. Executors record compact claim
references (`id` and `token` only) in `fw_requests` and rehydrate typed
snapshots on replay.

## The PostgreSQL executor

The target is PostgreSQL 18 (ADR-027 D44).

`fireweed_postgres::PgExecutor` is its `Executor`, over a pool of
connections; the same five operations are free functions over one
`tokio_postgres::Client`. It holds no state between calls. Each call reads
what it needs from the database.

**Layout.**
- **Catalog.** `fireweed.spaces` maps (tenant, space) to the PostgreSQL
  schema holding the space, the stored schema document and the space's
  request horizon.
- **One PostgreSQL schema per space.** It holds:
  - one table per queue (`q_<name>`) and per table (`t_<name>`), with
    declared fields as columns named `f_<name>`;
  - `fw_requests` (request records, indexed by `issued_at`);
  - `fw_queue_state` (paused flags);
  - `fw_sequences` (sequenced-table counters);
  - the sequence `fw_versions`, from which every write takes a version.

  Whether spaces should instead share tables is ADR-027 question 31.

  Queue and table DDL matches what UMF's `umf.tables` compiler renders for
  the same objects (API-009): text columns use `COLLATE "C"`, and partial
  predicates are written as UMF writes them. `text_set` values are kept in
  code-point order (`fireweed.text_set` sorts with `COLLATE "C"`), which is
  UMF's canonical set order.

**Running a program.**
1. BEGIN.
2. In one pipelined flight, set the timeouts, set a savepoint, call
   `fireweed.open_space(tenant, space, request_id, fingerprint,
   issued_at)`, which reads the schema row, refuses an expired request
   and writes the request record, and set a second savepoint.
3. Check the program against the schema in Rust.
4. Run each statement as one SQL statement.
5. Write the response, and commit.

Queries are sent unprepared, with every parameter typed `text`, so each
is one round trip and nothing is cached per connection. A program's
transaction sets `enable_seqscan = off`: the checker admits only
statements with an index path, and the planner must take it even where
it judges a small table cheaper to read whole. `apply_schema`
sets a 5 s lock timeout, so an `ALTER TABLE` never leaves claims queued
behind an unbounded lock wait.

Each statement's SQL:

| Statement | SQL |
|-----------|-----|
| `insert` | `INSERT … SELECT … FROM jsonb_to_recordset($rows) … ON CONFLICT … DO NOTHING / DO UPDATE … WHERE <expired or merge rules hold> RETURNING`, joined back to the input rows |
| `claim` | `UPDATE q SET … FROM (SELECT id FROM q WHERE <claimable> AND <where> ORDER BY due_at, priority, id LIMIT $n FOR UPDATE SKIP LOCKED) c WHERE q.id = c.id RETURNING …` |
| `settle`, `renew` | `UPDATE q SET … FROM jsonb_to_recordset($items) i WHERE q.id = i.id AND q.lease_token = i.token AND (i.version IS NULL OR q.version = i.version) AND <unexpired> RETURNING q.id` |
| `update` | `WITH m AS (SELECT id, <old merge fields> … ORDER BY id LIMIT $limit + 1 FOR UPDATE), total AS (…), u AS (UPDATE … FROM <first $limit of m> WHERE <count passes> RETURNING <merge checks>) SELECT …` |
| `delete` | The same shape with `DELETE … USING` (and `on_limit: step` / `leased` filtering) |
| `assert` | `SELECT count(*) FROM (SELECT 1 … LIMIT $max + 1 FOR SHARE)` |
| `select`, `read` | `SELECT jsonb_build_object(…) FROM … WHERE … [GROUP BY …] [ORDER BY …] LIMIT $n` |

Literals and parameters are always bound, never spliced into SQL text.
Names in SQL are validated object and field names, and quoted.

## Consumer mapping

### Snorri (TD-012 revision 6 §3.7)

| # | State | In the DSL |
|---|-------|-----------|
| 1 | Instance body | Item in an `instances` queue with a `json` body. A transition is one program: a `settle` of the head item with `body` patches and `set`. |
| 2 | Consumed inputs | Items in an `inputs` queue, settled `complete` in the transition's program. |
| 3 | Waits and routing | `awaits: text_set, index: true`; changed with `set_add` and `set_remove`; routed by a read with `contains`. |
| 4 | Effects | Items in an `effects` queue, inserted in the transition's program, which uses `durability: durable`. |
| 5 | Handler idempotency | Table keyed by idempotency key, with `expire_after_write`. |
| 6 | External events, 31-day dedupe | Items keyed by provider event id in a queue with `retention: 31d`; `insert` with `on_conflict: skip`. |
| 7 | Timeline | A sequenced table, inserted last in each transition's program. Full history goes to Niflheim. |
| 8 | Definitions (up to 256 KiB, D31) | Table row keyed by digest, with a `text` field. |
| 9 | Admission chunk | Table row keyed by run and chunk: `insert` with `on_conflict: reject`, then `update` by keys with `where: {eq: [version, v]}` and `expect: {min: 1, max: 1}`. |
| 10 | Send-rate counters | Not Fireweed's (ADR-027 D49). |
| 11 | Re-entry across runs (D29) | Table in the workflow's space, keyed by subject, with `non_decreasing` timestamps, updated with `expect`. Admission and the re-entry check share one program, so one transaction (ADR-027 D51). |

Snorri's queues declare `max_attempts: unlimited` (D30). A Snorri space is one
workflow with all its runs (ADR-027 D50). Its queues and tables carry an
indexed `run` field, so run-scoped selects, cancels and retirement meet the
index rule and step through `(run, id)`.

**At-most-once effect dispatch.** Snorri claims batches of effects at
NVMe speed (`durability: tracked`, omitting `request_id` since lease expiry
recovers lost claim responses, and optionally projecting `fields`), then
records dispatch intent at `durability: durable` before invoking external
handlers:

- When claimed effects share a mutation with no per-effect guards, Snorri
  batches them into one `renew` statement (`items: [{id, token, version}, …]`,
  `set`/`body`, optional `lease`).
- When effects need distinct per-item intent payloads or per-effect dispatch
  guards, Snorri submits one intent program per effect through
  `execute_batch`, amortizing the single commit, fsync and S3 PUT across the
  whole batch. Each program uses `renew` with `items: [{id, token, version}]`,
  `set`/`body`, `lease` and `require_all: true`, followed by its dispatch
  guards in the same program so a rejected guard rolls back the intent.

Snorri calls the external handler only when
`committed_at_least(Durability::Durable)` is true and it still holds the
lease. If an intent committed below `durable` (for example, `tracked` during
a slow S3 PUT), the live attempt replays the identical `request_id` to wait
on that original commit's log sequence without reapplying writes, and
verifies its lease before dispatch. After a restart, an existing unsent or
unconfirmed intent follows Snorri's at-most-once recovery path. Periodic
heartbeat renewals run with `durability: tracked` and no `request_id`. On a
handler answer, Snorri settles the effect (fenced by `token`, omitting
`request_id` when no cross-object transition needs replay) and joins the
result to its owner when the owner awaits it.

### Cayce (draft)

| State | In the DSL |
|-------|-----------|
| Per-recipient lifecycle | Queue items with indexed fields (campaign, step, domain, status) |
| Suppression | A copy in each workflow space (ADR-027 D54): a `suppression` table (`reasons` add_only, `lifted_at`, `seq` non_decreasing) and a `host_cursors` table, kept current by Cayce's background propagation (ADR-027 §14). A send's claim excludes suppressed contacts with `not exists`, or a send's program runs `assert` on the address with `expect: {max: 0}`. |
| Dedupe by resolved entity | Cayce stamps an indexed `entity` field at admission. Guard: `not exists` an item with the same entity in a done state (ADR-027 §14). |
| Caps and rate windows | Not Fireweed's (ADR-027 D49) |
| Delivery and engagement events | Queue items keyed by provider id; a sequenced table for timelines |
| UI counts and lists | Declared reads |

## Not in v1

These are left out of v1:
- cohorts (ADR-027 question 37);
- group keys and per-group ordering;
- dynamic gates and metadata blockers;
- recurrence beyond `release` with `after`;
- joins;
- maintained counts by state (an aggregate over a whole queue needs an
  index-backed condition).

Each can be added as a statement or schema option when a consumer needs
it.

## Conformance

The checker's own rules are tested without a database, each refusal by its
message (`crates/fireweed-dsl/tests/check.rs`).

The conformance cases (crate `fireweed-conformance`) run programs
against every executor and check results and the resulting rows: PostgreSQL,
and the Turso executor with and without its log shipped (ADR-027
§4). Every program goes through the backend's `Executor`. A check that reads
backend counters (sequential scans, index entries read) uses PostgreSQL's
statistics there and each statement's query plan on Turso. The PostgreSQL tests also check the indexes each
schema creates and an insert racing a same-key insert. They cover:
- the DDL each schema creates, its indexes, and additive changes;
- every statement;
- rejections rolling back while keeping the request record;
- replay and fingerprint conflicts;
- concurrent claims from several connections never leasing an item twice;
- lease expiry, reclaim and attempt exhaustion under a fixed `fireweed.now`;
- merge rules, expectations and stepping;
- that claims, indexed selects and keyed updates over 5,000 items add
  nothing to PostgreSQL's sequential-scan count for the table;
- that a claim on a queue of 5,000 sleeping items and 3 due ones reads
  fewer than 50 index entries;
- that a filtered claim, a grouped count and a sweep over 5,000 items do no
  sequential scans;
- that an update leaves no matched item holding a lapsed lease;
- that an insert waiting on a same-key insert reports the winner's id;
- that counts by state and by an indexed field over 5,000 items read an
  index, with expired leases counted as pending;
- that a request issued before the horizon is refused, also after its
  record is swept and the clock goes back, and one issued far ahead is
  invalid;
- that a time that isn't RFC 3339, or a request id without `issued_at`, is
  `invalid`, and only for its own program in a batch;
- that a key's version after a delete and a reinsert exceeds its old one;
- that programs in a batch commit, reject or fail independently, and
  replay;
- that the microsite's example documents run as their pages describe, one
  case per worked example (`site_*`), each in its own space;
- that a replayed claim re-reads its items, and its record holds no bodies;
- that every type reads back as written, timestamps in UTC;
- grouped counts, sums, minimums, maximums, averages and exact percentiles;
- body paths read by type, and patches that build missing parents;
- that the sweep deletes finished items past retention and expired rows,
  and an insert takes over such a key before it runs;
- descending priority, a relative `eligible_at`, and a renew in time.
- the same programs through `Arc<dyn Executor>` on every backend: a
  schema, an insert, claims from four concurrent tasks that never lease an
  item twice, a settle, a batch and a sweep (§Executors).

Conformance for the 2026-12-07 interface revisions must cover:

- `renew` with `set`/`body` preserving the lease deadline when `lease` is
  omitted, and extending it when `lease` is present, while preserving
  `state`, `lease_owner`, `lease_token` and `attempts` and advancing
  `version` once;
- optional `version` checks on `ItemRef` in both `settle` and `renew`,
  reporting `stale` under `require_all: false` and rolling back the whole
  program with `stale_lease` under `require_all: true`;
- writing programs without `request_id` committing with no `fw_requests`
  row written;
- read-only programs running without fsync, checkpointing or S3 shipping
  waits even when shipping is held;
- a `durable` request whose below-minimum committed response fails
  `committed_at_least`, and a replay that meets `durable` once **that
  commit's** log sequence ships (even while newer commits remain unshipped),
  without reapplying writes;
- native typed `StatementResult` values on `Response` for all statements
  (preserving exact wire JSON), including `claim` with `fields` projections
  and replays with a changed or deleted item;
- `state_index: false` queues using the partial leased-only index for sweeps
  and rejecting unindexed whole-queue `state` aggregates;
- `delete` with `on_limit: step` and `leased: skip`.
