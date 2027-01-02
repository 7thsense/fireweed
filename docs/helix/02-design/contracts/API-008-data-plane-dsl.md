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
[ADR-028](../adr/ADR-028-umf-native-actions-dsl.md),
[API-009](API-009-umf-space-documents.md),
[API-010](API-010-umf-actions-qualification.md)

This document is the backend-agnostic contract for Fireweed's data-plane
DSL and `Executor` trait. Every executor (`fireweed-postgres`,
`fireweed-turso`, and any future backend) must implement the exact
semantics defined here. Backend internals, consumer usage patterns and test
checklists live in separate documents (§Related documents).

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
- expired-lease sweeps and whole-queue counts by `state`, through an index
  on `(state, due_at, attempts)`;
- each declared `index: true` field: ordered `(field, id)` access for
  scalar fields (supporting range-scanned stepping) and membership lookup
  for `text_set` fields.

`max_attempts: unlimited` disables automatic attempt exhaustion
(ADR-027 D30).

### Tables

A table holds keyed or sequenced rows. Every row has system columns `id`,
`version` (from the space's monotonic version sequence), `created_at`,
`updated_at` and, when `expire_after_write` is set, `expires_at`.

- **Tables without a revision counter.** A table declared `no_revision: true`
  has no revision counter: no write to it touches one, on either engine, so
  writers of different rows never wait for each other on a counter. A standalone
  `page` whose `from` is such a table is refused with `no_revision`, as nobody could
  notice a change of it. Any `page` inside a scope is `not_in_scope` first, as
  §Scopes and the error table already say. A `page` over another table may read it in an
  `exists`; the revision that page reports covers the tables the page reads
  that have a counter, not the one without. Every other table keeps its
  counter. `no_revision` is part of how a table is declared, so `apply_schema`
  refuses to change it on an existing table. In a PostgreSQL space that exists,
  `upgrade_revision` makes the change (§Upgrading a PostgreSQL deployment). A
  Turso space made before this declaration is not upgraded and runs as it is;
  a new Turso space has the new shape.

- **Keyed tables** declare `key: [field, …]`. Key fields are non-null and
  uniquely identify a live row. Because declared columns are stored separately
  (`f_<name>`), a keyed table may declare a user field named `id` (for example
  as its business key); in DSL predicates, `set`, `fields`, and `insert` rows
  that declared field shadows the internal integer row `id`.
- **Sequenced tables** declare `sequenced: true` and no `key`. Ids are
  assigned gaplessly in commit order (ADR-027 D16), so `id` remains a reserved
  system column. Rows of a sequenced table are immutable (no `update`).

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

### Retire types

`retire` declares, by name, the kinds of finished data the space may remove
with [`Executor::retire`](#retiring-finished-data):

```yaml
retire:
  campaign: {field: campaign, objects: [sends, audience]}
  run:      {field: run, objects: [instances, chunks]}
```

- `field` names the run or campaign. Every listed object declares it with the
  same type, `text` or `int`, and indexes it: `index: true`, or the first
  field of the table's key.
- `objects` lists 1 to 32 queues and tables. A call removes rows from these
  only, so leave out an object whose rows must outlive the run.
- An object belongs to at most one type; a schema that lists it in two is
  invalid. Each type judges only its own queues, so a shared object could lose
  rows that unfinished work of the other type still needs. Work that shares an
  audience is one type, with all of its queues in `objects`.
- At least one object is a queue: its items say whether the work is finished.

### Changing a schema

`apply_schema(tenant, space, schema, expected)` creates a space
(`expected: None`) or applies an additive change (`expected: Some(v)`).
Changes may only add (ADR-027 D22):
- new queues and tables (with any indexes);
- new unindexed fields on existing queues and tables;
- new reads and new read versions;
- higher `request_retention` or queue `retention`;
- new retire types, and more objects in an existing one.

Existing fields never change, and fields added to a live object cannot be
indexed (avoiding blocking index builds). Anything else is refused.
Submitting a schema identical to the stored one succeeds with
`changed: false`.

## Programs

```yaml
request_id: transition-r1-7      # enables replay; some programs may omit it (§Transactions)
issued_at: 2026-11-16T09:30:00Z  # required when request_id is set
durability: durable              # optional: fire_and_forget, tracked or durable (§Durability)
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
| `{param: name}` | A program parameter, or an item's own value in `settle` and `renew` (§Items of `settle` and `renew`) and in the lists of a scope (§Statements of a scope). |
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

Every `where` in `select`, `page`, `update`, `delete`, `assert` and `claim` must
contain, directly or inside a top-level `and`, an **access term**: an `eq`,
`in` or `contains` comparing an indexed column with a value (literal,
parameter or `now`). Indexed columns are:
- `id` (and `key` on a queue);
- the first key field of a table;
- any `index: true` field.

Exceptions and rules:
- Selections by `ids` or `keys` need no `where`.
- A `page` with no `where` needs no access term: it reads one index range.
  A `page` whose only condition is a range (`gt`, `ge`, `lt`, `le`) on the
  indexed column that leads its `order_by`, a declared field or the row `id`,
  needs none either (§`page`, Range pages). No other statement takes a range
  alone.
- A `claim` with no `where`, or a `where` composed solely of `not exists`
  exclusions, uses the claim index directly and needs no separate access
  term.
- Ranges (`lt`, `le`, `gt`, `ge`) and `due_at` are not access terms; they
  may narrow an access term (for example `{gt: [id, last]}` when stepping).
- A `select` with `aggregate` needs no access term when a single ordered
  index covers every column read in `where`, `group_by` and `aggregate`:
  `id`, queue `key`, queue `(state, due_at, attempts)`, table key fields, or
  scalar `(field, id)` indexes. Expiring tables (`expire_after_write`) have
  no covering index because every read checks `expires_at`.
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

### JSON patches (`body` on queues; `patches` on `update`)

Queue statements (`settle`, `renew`, `update`) accept `body: [Patch, …]` to
patch the queue item's `body` column. `update` also accepts
`patches: {<json_field>: [Patch, …]}` to patch any declared `json` field on a
keyed table or queue (or a queue's `body` column) using the exact same patch
operations. A field cannot appear in both `set` and `patches`, `body` cannot be
patched in both `body` and `patches`, and each patch list must be non-empty.

Applied in list order:

| Patch | Effect |
|-------|--------|
| `{set: /a/b, value: v}` | Sets the value at the JSON pointer path, creating object parents as needed. |
| `{remove: /a/b}` | Removes the key at the path. |
| `{append: /a, value: v, keep_last: n}` | Appends to the array at the path (creating one if absent), optionally retaining only the last `n` elements. |
| `{replace: v}` | Replaces the entire JSON document. |

**Array paths.** On an object, every segment is a literal key. On an array,
a segment must be a zero-based index written as `0` or ASCII decimal digits
without a leading zero. A read through any other segment finds no value.
A patch that uses any such segment to address an array fails with `invalid`,
including at an intermediate step. For `set` and `append`, a final index at
or beyond the array length writes a single new element at the end. An
intermediate index equal to the length adds an object parent at the end.
If an intermediate index exceeds the length, the patch leaves the document
unchanged.

**Order.** A statement's `set` applies first, with every value read from the
row or item as it was. Then each patch applies in turn. For `body`, its value
reads the fields as `set` left them and the body as the patches before it left
it: after `{set: /a, value: 2}`, the value `{path: /a, type: json}` is 2.

**Nulls.** A null value in `set` or `append`, including a `{path}` that isn't there, is
written as a JSON null and leaves the rest of the document alone. `{replace: null}`
clears the field.

## Statements

Every statement targets one object. "Rejects" means every write in the
program rolls back and the response reports the rejecting statement index
and reason (§Transactions).

### `insert`

```yaml
insert:
  into: <queue or table>
  rows: [ {…}, … ]
  on_conflict: skip        # skip (default), reject, update, or merge (update/merge: tables only)
```

- **Queue rows** may specify `key`, `priority` (default `0`), `due`
  (timestamp) or `after` (duration from now; default due now), `body`, and
  declared fields.
- **`on_conflict: merge`** (keyed tables only) merges conflicting live rows
  monotonically without raising `merge_violation`: `add_only` `text_set`
  fields take the canonical set union (`existing ∪ incoming`),
  `non_decreasing` fields take the greater value (`max(existing, incoming)`),
  and plain fields update only when every given `non_decreasing` field
  advances or stays equal (or unconditionally when none is given). Expired
  rows start fresh from the incoming row. Every row in a `merge` insert
  names the same fields, allowing up to 1,000 events (such as ADR-027 §14
  suppression propagation) to converge in one statement regardless of arrival
  order.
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

Result: `[{id, key, token, attempts, priority, version, body, …}]` with every
declared field, in claim order. On replay, an item that no longer exists
returns only `{id, token}`.

### Items of `settle` and `renew`

Both statements take up to 1,000 `items` of one queue:

```yaml
items:
  - {id: 41, token: "6f1c…", params: {digest: "a1", attempt: 1}}
  - {id: 42, token: "90be…", params: {digest: "c7", attempt: 3}}
set: {digest: {param: digest}}
body: [{append: /intents, value: {param: attempt}}]
```

- `id` and `token` address the item. `version` is optional and adds a
  compare-and-set. Each is a literal or a program `{param}`, and an `id`
  appears at most once.
- **Matching.** An item matches if it is leased with that exact `token`, its
  lease is unexpired and, when given, its `version` is equal. Any other item
  is left unchanged and reported `stale` (ADR-027 D6). Under
  `require_all: true`, one stale item rejects the program with
  `stale_lease`.
- **Per-item values.** `{param: name}` in `set` and `body` reads the item's
  own `params`, so one statement writes a different value to each item
  (ADR-027 D71). Every item carries the same names, and none of them is also
  a program param; otherwise the program is `invalid`. Values are
  type-checked where they're used, as program params are.
- **Cost.** Items are found by `id`, so the work follows the number of items
  in the statement, not the number leased in the queue.
- **Locks.** Matched items stay locked until commit.

### `settle`

```yaml
settle:
  queue: <queue>
  outcome: retry           # complete | fail | retry | release
  items: [{id, token, version?, params?}, …]
  after: 1m                # optional delay for retry / release (default 0)
  set: {…}                 # optional declared field assignments
  body: […]                # optional body patches
  require_all: false
```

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
  items: [{id, token, version?, params?}, …]
  lease: 30s               # optional: extends due_at to now + lease; omitted keeps deadline
  set: {…}                 # optional declared field assignments
  body: […]                # optional body patches
  require_all: false
```

At least one of `lease`, `set` or `body` is required.

For each matched item, `renew` preserves `state`, `lease_owner`,
`lease_token` and `attempts`, applies `set` and `body`, and advances
`version` once (ADR-027 D18). When `lease` is present, `due_at` becomes
`now + lease`; when omitted, `due_at` is unchanged (avoiding claim-index
writes).

Result: `[{id, status: ok, version} | {id, status: stale}]` in input order.
`version` is the item's new version. Every `renew` changes it, a heartbeat
included, so a later `version` check uses the one returned last.

Commit durability is separate from per-item success: a batch with
`require_all: false` can commit durably while still reporting `stale` for
individual items. Callers that gate side effects on an item write must
verify both the item's `ok` (`Applied`) status and the commit's durability,
or set `require_all: true` for all-or-nothing rejection.

### `update`

```yaml
update:
  target: <queue or table>
  where: <pred>                 # and/or:
  ids: [1, 2]                   #   row/item ids
  keys: [{k1: v, k2: v}]        #   table keys, or queue client keys as strings
  set: {…}
  body: […]                     # queues only
  patches: {<json_field>: […]}  # declared json fields on keyed tables or queues (and queue body)
  leased: skip                  # queues: skip (default), preserve, or break
  limit: 1000                   # default 1000, max 10000
  on_limit: reject              # reject (default) or step
  step_by: id                   # id (default) or key (keyed tables with on_limit: step)
  expect: {min: 1, max: 1}      # optional; on_unmet: reject (default) or report
  override_merge: false
```

Locks up to `limit + 1` matching rows in `id` order (or declared `key` order
when `step_by: key`), checks `limit` and `expect`, and applies `set`, `body`,
and `patches`.
For lease-fenced updates (checking `token` and optionally extending the lease),
use [`renew`](#renew).

- **Queue `leased` policy** (for unexpired leased items): `skip` excludes
  them; `preserve` mutates fields/body while keeping the lease; `break`
  clears the lease and returns items to `pending` (operator repair).
- **Limits:** if more than `limit` rows match, `reject` rejects with
  `limit_exceeded`; `step` updates the first `limit` rows in `step_by` order
  and returns `more: true`, `last` (row id), and — when `step_by: key` on a
  keyed table — `last_key` (scalar key value for a single-column key or key
  object for a composite key). The caller resumes with `{gt: [id, last]}` (for
  `step_by: id`) or the key-order predicate past `last_key` (for `step_by: key`)
  in a new program. `step_by: key` requires `on_limit: step` and a keyed table;
  text key columns compare in canonical UTF-8 byte order (`COLLATE "C"` /
  `BINARY`).
- **`expect`:** bounds the matched count (`min` and/or `max`). If unmet,
  `on_unmet: reject` (default) rejects with `expect_unmet`;
  `on_unmet: report` changes nothing for this statement, reports
  `met: false`, and lets the rest of the program commit. When `expect` is
  present, results carry `met: true | false`.

Result: `{matched, met?, more?, last?, last_key?}`.

### `delete`

```yaml
delete:
  target: <queue or table>
  where: <pred>                 # and/or ids or keys
  leased: any                   # queues: any (default), or skip
  limit: 1000                   # default 1000, max 10000
  on_limit: reject              # reject (default) or step
  step_by: id                   # id (default) or key (keyed tables with on_limit: step)
  expect: {min: 1, max: 1}      # optional; on_unmet: reject (default) or report
```

Symmetric with `update`: locks up to `limit + 1` matching rows in `step_by`
order (`id` by default, or declared `key` order when `step_by: key`), checks
`limit` and `expect`, and deletes them. On queues, `leased: any` (default)
deletes items in any state; `leased: skip` leaves items with unexpired leases
alone. `on_limit: step` deletes the first `limit` rows and returns `more: true`,
`last` (and `last_key` when `step_by: key`), so bulk deletes and run retirement
never stall claims behind one large write.

Result: `{matched, met?, more?, last?, last_key?}`.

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
  order_by: [{field: campaign, desc: false}]
  limit: 100                                  # required, max 10000
```

Supported aggregates: `count`, `{sum|min|max|avg: field}`, and exact
discrete percentile `{percentile: [field, p]}` (`0 <= p <= 1`).

Each `order_by` entry must name a built-in or schema-declared field on the
source queue or table. The field must appear in `fields` for a row query
or in `group_by` for an aggregate query. Sorting by an aggregate result,
by a whole `json` field or a path into one, or by a `text_set` field returns
`Error::Invalid`: JSON values have no single order across the backends. Both
backends place nulls last in ascending order (the default) and first in
descending order (`desc: true`).

Result: array of row objects.

### `page` (seek paging)

```yaml
page:
  from: <queue or table>
  where: <pred>                               # optional
  fields: [id, rank]                          # must include every order key column
  order_by: [{field: rank, desc: false}]
  after: [3, 812]                             # optional: the key tuple to continue after
  limit: 100                                  # required, max 10000
```

Returns the next `limit` rows strictly after a position in a total order,
at a cost that does not depend on how many rows come before it. There is no
offset; a `page` with an `offset` is refused by the parser.

- **Total order.** The order is the `order_by` fields, then the row `id`
  as the unique, immutable tiebreak, in the same direction. When the
  `order_by` fields are already a table's whole unique key, no `id` is added.
  `id` may be named in `order_by` only as the last field. Nulls follow the
  `select` rule: last ascending, first descending.
- **Position.** `after` is the key tuple of the last row of the previous
  page: one value per order column (the `order_by` fields, then `id` if it
  was added), each a literal or a param. Every key column must be in
  `fields`, so the caller reads the next `after` from the last row. Only a
  declared field in the first position can be null in `after`; other key
  columns are never null. Without `after` the page is the first.
- **Served by an index, or refused.** The order must be exactly the
  columns of one ordered index, read in one direction (every `order_by`
  field ascending, or every one descending), starting after any leading
  index columns that the `where` equates to a value: `id`; a table's key
  fields; or an `index: true` field followed by `id`. A unique key whose
  leading fields the `where` equates is served from its next field: with
  key `[tenant, email]`, `where: {eq: [tenant, a]}` and `order_by: [email]`
  is a seek on the key, and no `id` is added or needed in `fields`. The
  same holds for any equality prefix of a key (`domain`, then
  `subject_key`). A `where` equality on a column that leads a stored index
  must be held by the index that serves the order: `where` `domain = x`
  with `order_by: [name]` is refused when no index holds `domain` then
  `name`, because it would walk the `name` index and discard rows. When no
  index serves the order, the statement is refused with
  `Error::UnservableOrder` (wire code `unservable_order`), and the executor
  emits no statement for it that orders by anything but the index. What the
  executor guarantees is the statement it emits: a keyset predicate and an
  `ORDER BY` that are the index's own columns and direction, with a `LIMIT`.
  Which plan the database runs for it is the planner's choice. The
  PostgreSQL executor runs a page with `enable_seqscan = off`, and the suite
  (`page_plan_is_an_ordered_index_scan_without_a_sort`) shows on a
  20,000-row table, with hand-written statements of the shape the executor
  emits and not the executor's own parameterized text, that the planner reads
  the index in order and does not sort; it does not show that every plan of
  every statement the executor emits is so. A standalone page whose `from` is a table
  declared `no_revision` is refused with `no_revision` before anything else
  about the page is judged, its order included. Any page inside a scope is
  `not_in_scope` first, as §Scopes and the error table already say. For every other page the
  order is judged first, whatever the page's shape: a page whose order no index serves is
  `unservable_order` even when its `fields` are empty, omit a key column or
  name a field that does not exist, its order field is a `json` or
  `text_set` field, a declared field shadows `id`, its `limit` or `after` is
  malformed, or its `where` does not resolve. A `where` that does not
  resolve counts only for the columns it equates, read per top-level
  conjunct: `eq [column, operand]` binds the column when the operand
  resolves to a non-null value, and a conjunct whose operand is null (bare,
  `{value: null}` or a null parameter) or does not resolve binds nothing;
  another conjunct's fault does not unbind a valid one. Once an index serves the order, those faults are
  `Error::Invalid`. Tables with `expire_after_write` have no such index,
  so they cannot be paged, and a table expiry sweep cannot change a page.
- **No membership that turns on the clock.** The revision moves only with
  writes to the tables it covers, so a page whose rows could change with time alone is refused with
  `Error::Invalid`: a `where` that reads `now`, a queue's `state` (its
  effective state turns from `leased` to `pending` or `failed` when a lease
  runs out, before any sweep writes that back), or a `lookup` (`exists`)
  into a table with `expire_after_write` or whose own `where` reads such a
  thing. Pass a timestamp as a param instead, and page the stored state.
  A `select` takes them as before. What a page projects is a value read at
  that moment: the effective `state` of a queue item, if `fields` asks for
  it, is not covered by the revision.
- **The index rule for `where`.** A `where` is still bound by the index
  rule: it needs a top-level condition on an indexed column, and a `page`
  whose `where` has none is `Error::Invalid` even when the order has an
  index (`where: {eq: [note, x]}` on an unindexed field). That is a
  decision, not an oversight: a filter with no access term would read the
  order's whole index range and skip every row it excludes, a cost that
  depends on how selective the filter is, not on `limit`. A `page` with no
  `where` reads one index range. Terms of the `where` other than the
  equalities that fix the index prefix are residual filters on that
  range, so rows they exclude are read and skipped.
- **Range pages.** A `page` whose `where` is only range bounds on one
  indexed column, the column that leads `order_by`, is an ordinary page.
  The column is an `index: true` field (`where: {and: [{ge: [tier, 2]}, {lt: [tier, 5]}]}`
  with `order_by: [tier]` or `order_by: [tier, id]`) or the row `id`
  (`where: {ge: [id, 2]}` with `order_by: [id]`). The rows come in the order
  of that column and then the row `id`, as every other page does. The
  `(field, id)` index serves a field's bounds, the order and the continuation;
  the row `id` serves a range on `id`. `order_by` names the range field alone,
  or the field and `id`, or `id` alone when the range is on `id`. Key fields
  after a field that is not part of the key are `unservable_order`, as for any
  order that no index serves: `order_by: [tier, email]` on a table whose key
  is `email` is refused. A range on the first field of the key, with the key
  as the order, is served by the key's own index. A range excludes rows with
  a null field, so the page has no null segment and `after` takes no null. A
  page inside a scope is refused, as every page is.

  A range on another column than the one that leads the order, a range mixed
  with other conditions when the page has no access term, an empty `and`, a
  filter on a column without an index, and an order no index serves are
  refused, `invalid` or `unservable_order` as for any page. A range mixed with
  a valid access term is an ordinary page: the access term chooses the index
  and the range narrows it. A range alone stays `invalid` on a `select`,
  `update`, `delete`, `assert` or `claim`.

  **What a range page reads.** The seek uses the keyset predicate, the
  index's column order and direction, and a `LIMIT`. The range bounds sit
  on the leading column of the `(field, id)` index, on the key's leading
  column when the order is the key, or on `id` when the order is the row
  `id`. The cost does not depend on the rows outside the range.
- **Indexes the order check does not offer.** A seek is served by `id`, a
  table's unique key, and the `(field, id)` index of each `index: true`
  field that is not a text set (a table's first key field has no such index;
  the key leads with it). The checker omits these physical indexes, so no
  `order_by` is served by them and ordering by one is `unservable_order`: a
  queue's unique `key` index (the column is nullable, and its nulls would
  not be a unique order), the queue claim index `(due_at, priority, id)`
  (partial: pending and leased items only), `(state, due_at, attempts)`, the
  partial `finished_at` index, the partial `expires_at` indexes of tables,
  the gin index of a text-set field, and the request-record index.

- **Result.** An object `{rows: [...], revision: N}`. The revision is the
  revision of the counted tables the page reads: its `from` table, and any
  table its `where` looks into (`exists`); for the usual page, the one table
  it pages. **Only a counted table has a revision**: a table not declared
  `no_revision` (§Tables). Its revision is a counter row
  of the space, one per counted table, that each committing transaction which writes
  the table advances once, last: after every statement of every program and
  after the request records of the transaction, when it has nothing left to
  run (`insert`, `update`, `delete`, each for the table it writes). A queue
  has no counter: no write to a queue (`insert`, `update`, `delete`, `claim`,
  `settle`, `renew`, `pause`, `resume`, the sweep of leases and retention)
  touches a counter row, so queue writers never wait for each other on one.
  The same holds for a table declared `no_revision`: no write to it touches a
  counter row.
  A page that reads a queue still seeks by key, and reports no revision for
  the queue part: a page of only a queue reports revision 0, and a page that
  reads a queue and a counted table reports the table's. **Such a page does
  not notice changes** to the queue. In the same way a page that looks into a
  table declared `no_revision` with `exists` does not notice changes to that
  table, even when they change which rows the page returns. A program that
  writes a counted table, or a batch with a
  writing program that did not reject or fail, moves that table's revision
  by one however many statements and programs write it; a rejected or failed
  program moves nothing. A page that reads several counted tables reports the
  sum of their revisions, which changes exactly when one of them does. A write
  to anything else in the space, a queue or a table declared `no_revision`
  included, leaves it where it was: a
  workflow queue kept in the space of an audience table does not make the
  audience's pages stale.
  The new value becomes visible only when the transaction commits, and
  writers of one counted table take its counter's lock in commit order. On
  PostgreSQL a transaction with a `page` runs at REPEATABLE READ (every other
  one at READ COMMITTED, whatever default the server or role sets), so the
  revision and every row range of the page come from one snapshot: of the
  counted tables it reads, a page that reports revision N holds exactly what
  was committed up to N. On Turso
  the space has one writer, and the counters are written with the
  transaction's commit.
  A caller keeps the revision of the first page. For a range page on a table,
  following the cursors at one revision returns each matching row exactly
  once when every object the page reads has a revision counter. A committed
  write to a counted table the page reads advances the next page's revision,
  including an update that moves a row within the range. If a later page
  reports a different revision, discard that walk and start again with the
  first page. An equal revision says nothing about a queue or a table
  declared `no_revision` that the page reads.
  **A page inside a writing transaction** reads the transaction's own rows,
  and the transaction has not moved the revision yet. It is defined to report
  the *pending revision*: the committed revision plus one for each counted
  table it reads that the transaction has written, which is the value the
  transaction publishes if it commits. This holds for a page after a write to
  a counted table it reads in its program, and for a page of a batch after a program of the
  batch that wrote it; the response is only a result if its program committed
  (a rejected program reports no results). A page that comes before every
  write to the counted tables it reads reports the committed revision, and the
  commit then supersedes it: a cursor taken from it is stale, never wrong. A
  write to a counted table that such a pending page read, after it, is
  refused, as
  `Error::Invalid` for that program (`a write to <object> after a page that
  read its pending revision`): the page would not hold it while its revision
  already stood for it. Put the writes first, or page in another program. A
  write to a table the page did not read is not affected. A queue and a table
  declared `no_revision` have no pending revision: a write to one before the
  page adds nothing to what the page reports, though the page reads the
  written rows, and a write to one after a pending page that read it is
  allowed.
  Because the counter is a row per counted table, writing transactions of one
  counted table serialize on it for the length of their commit; transactions
  that write different tables, a queue, or a table declared `no_revision`, do
  not. A bulk load moves it once per transaction, not per
  row.
  **The revision signals more than the ordered result changing.** It moves
  for a committed write statement of any kind on a counted table the page
  reads: an update
  of a field that no order reads, and an update that matches no row (both
  engines move it, the same way, as a statement that runs a write). It is a
  per-table change signal by contract, not a per-query one. A consumer that
  binds a cursor to it, such as a 409 `audience_changed` on a changed
  revision, will fire on any write to a counted table the page reads; to tell "my audience
  changed" from "the table changed" it must compare the rows or a digest, not
  the revision. It does not fire on writes to objects the page does not read
  (the page's object and any object its `where` looks into are the ones it
  reads), nor on writes to a table declared `no_revision` that it does read.
  Queue work moves no revision: claims, settles, renewals,
  inserts, pause changes and sweeps of a queue leave every page's revision as
  it was.
  **Faults outside the checker.** A page whose wire form is malformed in type
  (`limit: 'bad'`, a scalar `after`) fails at deserialization, before any
  order is judged, and is outside the order-first rule and the `no_revision`
  refusal.
  **A seek statement.** On Turso the position `(a, b) > (x, y)` is emitted as
  disjoint ranges read in order, `a = x AND b > y` then `a > x` (`<`
  descending), each a prefix-equality range with one bound that the index
  seeks, because Turso evaluates a tuple comparison as a filter from the
  start of the index. PostgreSQL keeps the tuple comparison, which its
  planner seeks as an index range. A descending order is the same index read backward on both engines;
  no reverse index is stored. Turso's seek orders by the plain direction
  within each range (a range holds no nulls in its first column, or the
  column cannot be null), since `NULLS LAST` is not the index's order there
  and the planner would sort the range.
  **Turso's counter rows** are `revision:<object>` rows of the space's
  counters, one for each counted table written so far. They
  are written in name order (`revision:<object>` before `version`) in
  the transaction's one commit, with one writer per space, so the physical
  order is invisible to any reader and has no effect.
  A PostgreSQL role that runs programs needs `SELECT` and `UPDATE` on the
  space's `fw_revision` table, like its other space tables, and no more.
  **Upgrading a PostgreSQL deployment.** A space made before the counters has
  no `fw_revision`, so its first `page` and its first write fail, and a role
  granted the space's tables one by one has no grant on a table made later.
  **The upgrade is a stop-the-world step, in this order:** (1) drain or stop
  every writer of the old build; (2) call
  `fireweed_postgres::upgrade_revision(client, tenant, space, schema, runtime_roles)`
  (`fireweed::upgrade_postgres_revision` takes the configuration and
  `fireweed::upgrade_postgres_revision_with_pool` takes the host's pool instead of
  the client) as the role that owns the `fireweed` catalog and space schemas, once for each
  space, with the schema the space is to have; (3) start the new build.
  The call first installs the catalog (the `fireweed` schema: `fireweed.spaces`
  and the functions every program calls) where it is missing or older than the
  build's, then restores the counters, all in one transaction. An unknown
  space rolls back the upgrade with `space_not_found`. It leaves a newer catalog as it is, and so does `apply_schema`, which installs a missing or
  older catalog under the same rights. The result's `catalog_revision` is the
  revision now installed. A role without `CREATE` on the database or
  ownership of the catalog gets `Error::PermissionDenied`, which names the
  missing right, and nothing changes. The call grants each runtime role
  `EXECUTE` on the catalog's functions, so programs also run in a database
  that gives `PUBLIC` no default `EXECUTE`. `apply_schema` knows no runtime
  roles and grants nothing: in such a database, call `upgrade_revision` after
  an `apply_schema` that installed the catalog.
  A program that meets a catalog older than its build needs is refused with
  `Error::CatalogOutdated { installed, needed }`, reads and writes alike, and
  nothing is stored. A scope (§Scopes) is refused the same way when it is
  opened, and a retire (§Retiring finished data) is refused the same way
  before it removes anything. The same calls work after the upgrade.
  `installed` is 0 for a catalog from before revisions were
  recorded. A build of 0.46.0 or earlier that runs `apply_schema` after the
  upgrade puts its own catalog back, and the new build refuses programs again
  until the call is repeated or the new build runs `apply_schema`. Call it again after an
  `apply_schema` that adds a space or changes a pre-counter one. For the named space it creates the
  `fw_revision` table if it is missing and seeds one counter at 0 for each
  table of `schema` that has none and is not declared `no_revision`, removes
  the counter rows of queues (a space made by 0.46.0 has them) and of tables
  `schema` declares `no_revision`, and grants
  `SELECT` and `UPDATE` on it (not `INSERT`) to each runtime role. `schema`
  may differ from the stored one only in a version that is not lower and in
  tables that gain `no_revision`; anything else is `invalid`, and so is a
  table that would get its counter back. The upgrade stores `schema` as the
  space's schema, so rows and tables stay as they are and no space is
  recreated, and a repeat changes nothing. A name that is no space is
  `space_not_found`. `apply_schema` seeds the counter of a table it adds,
  unless the table is declared `no_revision`, and none for a queue, so a space
  made by this build needs no upgrade.
  **A table that loses its counter ends the cursors of pages that read it.**
  The revision of a page that looks into it with `exists` no longer includes
  that counter, so it drops, and later writes to the other tables can bring
  it back to a value from before. Discard every such cursor with the upgrade;
  do not compare its revision with a later one.
  The upgrade validates the role names first, so a database with no catalog yet still
  refuses an unknown role. A space with the old one-row counter is converted
  with `ALTER TABLE ... RENAME`, which takes an exclusive lock and so waits
  out any transaction of an old writer still holding the table; an old writer
  that starts after it reaches the converted table and fails closed, as
  below. **Drain writers that predate the counters before new cursors are
  served.** A snapshot taken before the upgrade, or a writer
  of the old build, cannot see the seeds: a `page` that finds no counter row
  for a counted table it reads refuses (`Error::Unavailable`, naming
  `upgrade_revision`) instead of reading a row that is not there, and a write
  whose bump updates other than exactly one row fails and rolls back, leaving
  its rows and request record out. An old build's writer that slips through
  after the swap runs its unqualified bump, which reaches every counter of a
  multi-object space and not one row: it rolls back on its exactly-one-row
  check, and no counter changes. An old writer moves no per-object revision
  when it commits before the swap, so a cursor taken while one runs could be
  stale without a changed revision.
  A Turso space needs nothing: a space without the counters reads 0 and
  starts each table's on its first committed write, never reads or writes a
  queue's counter row again, and a store of the space-wide
  build carries its one `revision` row into each object's counter on first
  use, so an old cursor's revision is not reused for a different state.
  **What a consumer still has to build.** The revision is a fact about the
  objects a page reads; it is not a cursor. Fireweed does not tie a revision
  to a query, a position, or the audience a caller means (the `where` and
  order of a page, and the set of stops it pages with); a consumer that wants
  a cursor stores and checks those itself. The ordered table API and the
  propagation of a table's revision to a consumer are not part of this
  contract (Snorri). The binding layer that ties query, position and the
  audience/stops pair to a cursor and maps a stale one to a 409
  `audience_changed` belongs to the consumer's service (Cayce).

`StatementResult::Page { rows, revision }` decodes the result in Rust. A
`page` is not valid in a declared `read`.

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

### Statements of a scope

Five statements run only in a scope (§Scopes); in any other program they are
`invalid`. `lock` takes due items without storing anything. The others each
write a whole list in one statement: `mark`, `defer` and `finish` what a `lock`
took, `finish` and `change` any row by its key.

#### `lock`

```yaml
lock:
  from: <queue>
  limit: 50                # 1 to 1,000
  where: <pred>            # as in claim
  eligible_at: <timestamp> # as in claim
```

Takes the items that a `claim` would take, in the same order, and skips what
other transactions hold. It stores no lease, no attempt and no version: a scope
that ends without a write to an item leaves it as it was, and the item is due
again as soon as the scope has ended, also when its process has died. Until
then nobody else gets it. A second `lock` in the same scope returns further
items, never one that the scope has taken already. A program has at most one
`lock` per queue.

Result: `[{id, handle, key, attempts, priority, version, body, …}]` with every
declared field, in claim order. A queue with a declared field named `handle`
can't be locked. A `handle` is valid in the scope that gave it out and
nowhere else. Any other scope refuses it with `not_in_scope`, and that ends the
scope like every error.

#### Lists

```yaml
items:
  - {handle: "…", params: {attempt: 3}}            # an item that a lock took
  - {key: "r1-send-1", params: {attempt: 3}}       # a queue item by its key
  - {key: {run: "r1", chunk: 3}, params: {n: 7}}   # a table row by its key
where: {eq: [attempt, {param: attempt}]}
set: {attempt: {param: attempt}}
body: [{set: /note, value: "held back"}]
```

- A list has 1 to 1,000 `items`, all by handle or all by key, none of them
  twice. Keys are compared as values of their declared types, so `1` and `1.0`
  name the same row under a `float` key. The number of statements that reach the database does not depend on
  the number of items.
- **Per-item values** work as in §Items of `settle` and `renew`, and `{param}`
  reads them in `where` too.
- **`where`** is a condition on the row itself, so it takes no `exists`. It
  needs no indexed column.
- **An item that does not fit** is left as it is, and the others are written.
  An item fits if its row exists, its `where` holds, no merge rule of the table
  is broken, and no assigned `due_at` or `priority` is null. `mark`, `defer`
  and `finish` also need an item that is neither complete nor failed. A value
  that cannot be computed at all, such as text in the `body` read as an `int`
  on PostgreSQL, is an error and ends the scope.
- **Locks.** Every list locks its rows in the order of their ids, whatever
  the order of its items, so two lists cannot block each other. A list
  locks every row it names, also one that turns out not to fit. It waits for a
  row that another transaction holds, up to the scope's `lock_wait`, and then
  judges the row as that transaction left it. Rows of several lists are
  locked list by list. Scopes that write the same rows with several lists
  should lock something of their own first, or take the lists in the same
  order.
- **Result:** one entry per item, in the order given:
  `{changed: true, id, version}` or `{changed: false}`.
- None of the four touches `attempts`.

#### `mark`

```yaml
mark: {queue: <queue>, items: [{handle, params?}, …], lease: 30s, worker: w1, where?, set?, body?}
```

Leases the items: `leased`, a fresh `token`, `lease_owner = worker` and
`due_at = now + lease`. The entry of a marked item also has its `token`, so
that `renew` and `settle` can follow once the scope has committed. Only a
`claim` counts an attempt. An item whose lease ended without a result is
therefore due again and never runs out of attempts through marks.

#### `defer`

```yaml
defer: {queue: <queue>, items: [{handle, params?}, …], due: {param: at}, where?, set?, body?}
```

Makes the items `pending` without a lease, each due at `due`: a time, a param,
`now` with an offset, or a column.

#### `finish`

```yaml
finish: {queue: <queue>, items: [{handle or key, params?}, …], outcome: complete, where?, set?, body?}
```

Settles the items as `complete` or `fail`. `outcome` can be a param, so one
list can hold both. By key it needs neither a handle nor a lease, and it also
settles an item that somebody else has leased: use `where` to say which items
you mean, for example those of your own attempt.

#### `change`

```yaml
change: {target: <queue or table>, items: [{key, params?}, …], where?, set?, body?, patches?, leased: skip}
```

Updates rows by key, with the assignments, `patches` and `leased` policy of
[`update`](#update). Under `leased: skip` an item with a running lease does not
fit. A finished item can be changed, and its `state` set. A key field can't be
set, and the rows of a sequenced table have no key.

## Transactions and request ids

A program runs as one atomic transaction:

- **Isolation.** Read-committed isolation with row-level locking on guarded
  rows: `update` and `delete` lock matched rows exclusively through commit;
  `assert` holds shared locks on matched rows so concurrent updates/deletes
  wait. A concurrent `insert` of a previously nonexistent row cannot be
  locked in advance and orders as if the guard ran first. Multi-writer
  executors retry deadlocks up to 5 times before returning `contention`.
- **Request ids.** A program with a `request_id` (and its `issued_at`) is
  recorded, so resending it returns the first response instead of running it
  again.
  - **Who may omit it.** Read-only programs, and programs whose every
    writing statement is a `claim`, a `settle`, or a `renew` with neither
    `set` nor `body`. Any other writing program without a `request_id` is
    `invalid` (ADR-027 D72). Omitting it skips the fingerprint and the
    request record.
  - **Resending without one.** A resend of such a program never repeats a
    change to a field or body, but it doesn't recover the first response:
    - a `claim` leases further items; the first batch waits for its leases
      to expire, with an attempt charged;
    - a `settle` reports `stale` for items the first send settled (or
      rejects, under `require_all`), so `stale` after a resend doesn't mean
      the settle failed;
    - a `renew` extends the lease again, from the later time.

    A caller that needs the original response sends a `request_id`.
  - **Known and unknown outcomes.** A `rejected` response, and every error
    except `not_owner` and `unavailable`, means nothing committed. After
    `not_owner`, `unavailable`, a dropped connection or a client timeout, the
    program may have committed. To settle the question, resend the identical
    program with the same `request_id` and `issued_at`. After `not_owner`,
    send it to the space's current owner, which replays the commit if it
    survived and runs the program if it didn't.
  - **When present**, the program is recorded with its SHA-256 canonical
    JSON fingerprint (computed in the same pass as the size check) and
    response:
    - A duplicate `request_id` with a matching fingerprint replays the
      recorded response (`replayed: true`) without re-executing writes; a
      mismatched fingerprint fails with `request_id_conflict`.
    - A concurrent program with the same `request_id` waits for the first
      to finish (bounded by the statement timeout), then replays.
    - Claim records store only `id` and `token` (no bodies). Replay
      re-reads current item fields and returns them with the original
      tokens; an item that no longer exists returns only its recorded `id`
      and `token`. Replaying a claim grants no new lease.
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
durability: durable        # absent when a read asked for no level (§Durability)
replayed: false
```

Errors are never recorded. All but `not_owner` and `unavailable` mean nothing
committed (§Transactions and request ids):

| Error | Retryable? | Meaning |
|-------|------------|---------|
| `invalid` | No | Schema/program validation failure (carries reason). |
| `unservable_order` | No | A `page` whose order no stored index serves as an ordered seek (§`page`). |
| `no_revision` | No | A `page` over a table declared `no_revision` (§Tables). Judged before the page's order and its other faults; in a scope every `page` is `not_in_scope` first. |
| `space_not_found` | No | Space does not exist. |
| `space_limit_reached` | No | PostgreSQL only: `apply_schema` would create a space in a database that already holds 512 (or the lower `max_spaces` the executor was opened with: `PgExecutor::max_spaces(n)`, `postgres.max_spaces` in the facade's `PostgresConfig`; a number above 512 counts as 512). Nothing is created. Existing spaces keep working and can still change their schemas. |
| `schema_conflict` | No | `expected` version did not match current schema version. |
| `request_id_conflict` | No | Same `request_id` reused with a different program/fingerprint. |
| `request_expired` | No | `issued_at` is older than the space's horizon or `request_retention`. |
| `unknown_retire_type` | No | `retire` named a type the schema does not declare. |
| `unfinished` | No | `retire` of work with a pending or leased item; carries the queue. |
| `catalog_outdated` | No | PostgreSQL: the installed catalog is older than this build needs. Names both revisions; run `upgrade_revision` (§`page`, Upgrading a PostgreSQL deployment). |
| `permission_denied` | No | PostgreSQL: the role may not install the catalog. Names the missing right. |
| `contention` | Yes | Lock/deadlock contention persisted after retries. |
| `not_owner` | Recheck placement | This executor does not hold the space or was fenced by a newer owner (local/sharded executors, ADR-027 §10). A `durable` write can fail this way after committing locally, so its outcome is unknown. |
| `retry_later` | Yes (after `after_ms`) | Backpressure: log shipping is behind. |
| `unavailable` | Yes, as §Transactions and request ids describes | Storage or transport failure. The outcome of a write is unknown. |
| `busy` | Yes | In a scope: another transaction held a lock, or the space, for longer than the caller's limit (§Scopes). |
| `not_in_scope` | No | A scope refuses this program or statement (§Scopes). |
| `scope_ended` | No | The scope had ended before this call (§Scopes). |

### Batches

Prefer **statement-level batching** (`insert`, `claim`, `settle` and `renew`
up to 1,000 items in one statement): it minimizes round trips, WAL bytes and
S3 PUT cost per item. Items that need different values still share one
`settle` or `renew` through per-item `params`.

When items need their own guards, or must commit or reject independently,
`execute_batch(tenant, space, programs)` runs up to 64 independent
programs in one space inside one transaction with one commit, one fsync and
one S3 log frame (ADR-027 D62). Each program runs under its own savepoint:
- committed, rejected or replayed programs return their `Response`;
- errored programs (`invalid`, `request_id_conflict`, `request_expired`)
  roll back their own savepoint and return their `Error` without affecting
  siblings;
- deadlocked programs roll back and retry up to 5 times.

Executors amortize space/schema lookup once per batch and commit once. The
batch waits for WAL flush unless every writing program is `fire_and_forget`,
and waits for S3 shipping only when at least one program asks for `durable`,
by name or as a write's default.

### Scopes

A scope is one transaction in one space that the caller opens, fills with as
many programs as it needs, and commits once. On PostgreSQL the host can write
its own tables in the same transaction. A caller asks `scope_support()` first:

| `ScopeSupport` | Executor | A scope takes |
|---|---|---|
| `HostSql` | PostgreSQL | programs and the host's own SQL |
| `Programs` | Turso | programs |
| `None` | an executor that does not implement scopes | nothing: `open_scope` answers `invalid` |

```rust
let options = ScopeOptions::new(number, issued_at, digest);
match executor.open_scope(tenant, space, &options).await? {
    Opened::Stored { answer, .. } => { /* done before: use the answer */ }
    Opened::Fresh(mut scope) => {
        let r = scope.execute(&program).await?;
        if let Some(mut sql) = fireweed::scope_sql(&mut *scope) {
            sql.execute_typed("UPDATE …", &[…]).await?;
        }
        scope.commit(answer).await?;
    }
}
```

- **All or nothing.** The first error and the first rejected program end the
  scope, and nothing of it is stored, the rejection included. Later calls
  answer `scope_ended`. There is no savepoint per program. `rollback()`,
  dropping the scope and dropping an `execute` or a statement of the host part
  way end it too. A `commit` that is dropped part way may still be stored (see
  the lost answer below). Fireweed does not repeat a scope by itself: after `contention` or `busy` the caller opens
  it again.
- **Programs** need no `request_id`, whatever they write. A program that
  carries a `request_id` or a `durability` is refused with `not_in_scope`,
  because both belong to the scope. So is a `page`: it needs one snapshot for
  the whole transaction, and a scope has none. Each program reads the clock
  once, when it starts (§Time). A program sees what the scope wrote before it.
  Its response has no `durability`; `commit` returns the level reached.
- **Claim and write in one commit.** `lock`, `mark`, `defer`, `finish` and
  `change` (§Statements of a scope) handle any number of items in one scope
  with a number of statements that does not grow with them. On PostgreSQL two
  scopes that are open at the same time never hold the same item.
- **Isolation.** On PostgreSQL a scope runs in read committed, whatever the
  connection's default is. A caller can take a lock in one statement and see
  in the next what the holder of the lock committed.
- **Table revisions** move once per scope, at the commit, by one for each
  counted table that a program wrote (§`page`). A table declared `no_revision`
  has none to move, whichever statement of the scope writes it (§Tables). A
  `page` of such a table is `not_in_scope` in a scope, as every `page` is.
- **Options.** `ScopeOptions::limits` holds three limits, each from 1 ms to 24
  hours: `lock_wait` (2 s), `statement` (5 s) and `idle` (5 s), the time between
  two calls. A lock that is not free in time gives `busy`. A statement that
  takes too long and a scope that was idle for too long give `unavailable`.
  `ScopeOptions::durability` is the durability of the commit, `durable` unless
  set.
- **The number.** The caller opens a scope with a `request_id`, its
  `issued_at` and a `digest` of what the scope is going to do (1 to 1,024
  bytes). One request record covers the scope, and at the commit the caller
  gives the answer stored with it (JSON, up to 8 MiB). Scopes and programs of
  a space share one set of numbers: a number of the other kind fails with
  `request_id_conflict`. Age and retention are as in §Transactions and request
  ids, so a caller that keeps trying has until `request_retention` is over.
- **A lost answer to the commit.** After `unavailable` or `not_owner` from
  `commit`, and after a `commit` that the caller dropped part way (a timeout, a
  cancelled task), nobody can tell by looking whether it was stored: the first
  transaction may still be committing. Open the scope again with the same
  options. It waits for the first one, up to `lock_wait`. If that one was
  stored, the answer is `Opened::Stored` with the stored answer. If it was not,
  the scope is fresh and does the work now. The same number with another digest
  fails with `request_id_conflict`. An error from a program or from the host's
  SQL, `unavailable` included, means that nothing of this scope is stored.
- **The host's own SQL.** `fireweed::scope_sql(&mut *scope)` returns a
  `ScopeSql` for a PostgreSQL scope and `None` for any other. It runs one
  statement per call, with parameters. It refuses with `not_in_scope` what
  begins, ends or divides a transaction (`COMMIT`, `END`, `ROLLBACK`, `ABORT`,
  `BEGIN`, `START`, `SAVEPOINT`, `RELEASE`, `PREPARE TRANSACTION`), and `SET`,
  `RESET`, `DISCARD`, `PREPARE` and `DEALLOCATE`, whose effect could outlive
  it: the connection goes back to a pool. The host's statements run with the
  time zone UTC and with `enable_seqscan` off, as Fireweed's own do. An error
  ends the scope. One that another try cannot cure, such as a violated
  constraint, is `invalid` with the SQLSTATE in front.
- **One at a time on Turso.** A space has one writer, so a second scope waits
  for the first one, up to its `lock_wait`, and then gets `busy`. Programs,
  sweeps, retirements, `next_due`, `get_schema`, `release` and `close` wait for
  an open scope without that limit. A scope that nobody uses frees the space
  after its `idle` limit.

## Time

Each space uses the executor's storage clock by default (ADR-027 D2).
Hosts can supply a clock at startup through
`fireweed::open_with_clock(&config, clock)` on PostgreSQL or Turso.
`fireweed::Clock` is an `Arc` wrapping a thread-safe callback that returns
an RFC 3339 timestamp. A program, batch, sweep, or retire samples the callback
once per transaction attempt. All statements in the transaction observe
the same `now`, including claim eligibility, insert timestamp defaults,
and the future and retention limits on `issued_at`. Callers using a shared
clock should stamp `issued_at` from that clock too.
A host that already holds a PostgreSQL pool opens that backend with
`fireweed::open_postgres_pool(pool, clock, max_spaces)` instead of a URL.
`clock` is the same callback as `open_with_clock`, or none for the database
clock, and `max_spaces` lowers the limit of spaces the way `PostgresConfig`
does. Fireweed then opens no connection. The host owes connections with no
open transaction and no session setting that changes how names or values are
read. `release` and `close` leave that pool open.
`upgrade_postgres_revision_with_pool` runs the same revision upgrade on it.
Opening by address, with `open`, `open_with_clock` and
`upgrade_postgres_revision`, stays.

Time-driven transitions are lazy predicates over stored timestamps
(ADR-027 D1):
- A `pending` item is claimable when `due_at <= now` (or `<= eligible_at`
  when passed to `claim`).
- A `leased` item with `due_at <= now` is claimable again if it has
  attempts remaining, or effectively `failed` if `attempts >= max_attempts`
  (ADR-027 D17).
- Expired table rows (`expires_at <= now`) are invisible to reads and yield
  their keys to inserts.
- `sweep(tenant, space, batch)` materializes expired lease states and
  deletes up to `batch` rows per object past retention/expiry/horizon, capped
  at `MAX_SWEEP_BATCH` (10,000) rows per object per call; a larger batch does
  at most that many and reports the number done, so callers sweep again to
  finish. Loop until `sweep` returns zero; do not stop when the number deleted
  is below `batch`, because a `batch` above 10,000 is clamped.
  PostgreSQL sweeps in one transaction. Turso commits a call in chunks of at
  most 1,000 rows, so when a Turso sweep returns an error, earlier chunks can
  already be committed; the error does not carry how many rows they covered,
  and no `sweep_finished` event is emitted. That work stays done, and calling
  `sweep` again continues with what is left.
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

Ruling of the design owner, 25 December 2026: stored work wins at every epoch
(the same one and a higher one), and unstored local files are set aside rather
than deleted. Tracked work survives a crash and a reopen only while this host's
confirmed record still fits the end of the log; otherwise the local space
folder is moved aside under a fresh path with a warning and the space is
restored from the log.

**Read-only programs.** A program with no writing statement and no
`request_id` waits for nothing by default: no fsync, checkpoint or S3 wait
(ADR-027 D73). Its response has no `durability`. Naming `fire_and_forget` or
`tracked` is the same as naming no level.

A read-only program that names `durable` waits until every commit it could
have read is durable, then reports the level reached. This is how a caller
checks the durability of a write that has no request record: read the item
at `durable` and look at its state or `version`.

**Level reached.** Otherwise the response's `durability` reports the level
achieved, ordered `fire_and_forget < tracked < durable`. A backend that
satisfies `tracked` at `durable` (such as replicated PostgreSQL) reports
`durable`. A `durable` program on a local engine may return
`status: committed` with `durability: tracked` when shipping is disabled or
the wait times out.

In Rust, `Response::committed_at_least(&self, minimum: Durability) -> bool`
returns `true` iff `status` is `committed` and `durability` is present and at
least `minimum`. So it is `false` for a rejected program, for a read that
asked for no level, and for a commit that reached less than `minimum`.

**Commit durability vs. per-item success.** `committed_at_least` reports
only that the transaction committed at or above `minimum`; it does **not**
imply that every item in a `settle` or `renew` batch succeeded. Under
`require_all: false`, a durable commit can contain `Stale` items alongside
`Applied` items. Any caller gating an external side effect on a batch item
must confirm all three: that item's status is `Applied` (wire `ok`),
`committed_at_least(required)` is `true`, and the lease still holds.

**Durability recheck on replay.** If a `durable` write returned `tracked`, or
its response was lost, resend the identical program with the same
`request_id` and `issued_at`. The replay applies nothing. It waits until the
log as it stood when the replay ran is durable, which includes the original
commit, and reports the level reached. Commits made after the replay started
never extend the wait.

## Limits

| Limit | Value |
|-------|-------|
| Statements per program | 64 |
| Rows per `insert`; items per `settle` or `renew` | 1,000 |
| Items per `claim` or `lock`; items per list in a scope | 1,000 |
| `update` and `delete` limit | 10,000 |
| `select` limit | 10,000 |
| Values per `in` predicate | 1,000 |
| Program size (canonical JSON) | 8 MiB |
| Programs per `execute_batch` | 64 |
| Statement timeout | 5 s; in a scope its `statement` limit |
| Programs per scope | none |
| Digest of a scope | 1,024 bytes |
| Answer of a scope | 8 MiB |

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
    fn retire<'a>(&'a self, tenant: &'a str, space: &'a str, kind: &'a str,
        value: &'a Value, batch: u32) -> BoxFuture<'a, Result<Retired>>;
    fn next_due<'a>(&'a self, queues: &'a [QueueAddress])
        -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>>;
    fn list_spaces(&self) -> BoxFuture<'_, Result<Vec<SpaceAddress>>>;
    fn scope_support(&self) -> ScopeSupport;                 // default: None
    fn open_scope<'a>(&'a self, tenant: &'a str, space: &'a str,
        options: &'a ScopeOptions) -> BoxFuture<'a, Result<Opened>>;
}

pub trait Scope: Any + Send {
    fn execute<'a>(&'a mut self, program: &'a Program) -> BoxFuture<'a, Result<Response>>;
    fn commit(self: Box<Self>, answer: Value) -> BoxFuture<'static, Result<Durability>>;
    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
}
```

Calls may run concurrently across Tokio tasks. Dropping a future mid-call
must never leave a leaked transaction or poisoned connection.

### Retiring finished data

`retire(tenant, space, kind, value, batch)` removes a finished run's or
campaign's rows. `kind` is one of the schema's
[retire types](#retire-types) and `value` is the run or campaign, matched
against the type's `field`. It serves data that no `retention` or
`expire_after_write` removes, and removes the type's queue items ahead of their
retention. The caller invokes it when it closes the run.

- **Finished.** Work is finished when no queue of the type holds a `pending` or
  `leased` item for the value, by effective state (§Time). Otherwise the call
  removes nothing and fails with `Error::Unfinished { queue }`. A type the
  schema does not declare fails with `Error::UnknownRetireType`.
- **Atomic with the work.** The check reads all queues of the type at one
  moment, and the call removes rows only if the work is still finished after
  its deletes. A worker that settles an item and inserts its successor in one
  program, in the same or another queue of the type, therefore keeps the run
  unfinished throughout. A program that commits an item while a call runs
  either makes the call fail with `Unfinished` and remove nothing, or takes
  effect after it: its item and the rows it inserted are kept. A writing
  program that takes effect after it also reads after it, with a `select` or a
  `page`, so nothing is committed on the strength of a row the call removed.
  An `apply_schema` that adds an object to the type takes effect before the
  call, which then judges and removes by the new declaration, or after it.
  On PostgreSQL a call that has rows to remove therefore holds off the writing
  programs and schema changes of the space during its last check and its
  commit. It waits at most half a second for each lock that one already
  running holds, then starts over, and fails with `Error::Contention` after
  five tries. An open [scope](#scopes) that has written holds a retirement off
  until it ends; opening a scope records its request, which is a write. A
  program that reads with `select`, `page` or declared reads and writes nothing
  takes no row lock and never waits for a retirement. An [`assert`](#assert)
  locks the rows it matches, so a program with one, read-only or not, can wait
  until the transaction of that one call ends (a retirement of much data is many
  calls); the `assert` then sees its result. On Turso a space runs one
  transaction at a time, so every program of the space, reads included, waits
  while a call's transaction runs, and a call waits while a scope is open.
- **Bounded steps.** One call is one transaction. It checks every queue again
  and deletes at most `batch` rows (1 to 10,000) from each object of the type.
  It returns `Retired { deleted, more }`; the caller repeats the same call
  while `more` is true.
- **Idempotent.** It takes no `request_id`. A repeat after a crash or an
  `unavailable` continues where the last commit stopped, and a repeat after
  everything is gone returns `deleted: 0, more: false`. So does a value that
  never existed.
- **Scope.** Rows of other values, of objects the type does not list, and of
  other spaces are untouched.
- **After it.** Reads no longer see the rows, and their keys are free: an
  insert with the key of a retired item is a new item. Request records stay
  until `request_retention`.
- **Close the run first.** Once its work is finished, a run can be retired at
  any moment. A worker that settles the last item in one program and inserts
  the successor in a later one leaves the run finished in between, and an item
  inserted into a finished run does not bring back rows retired before it.
- **Page revision.** A call that removes rows from a counted table moves that table's
  revision by one, as any committed write does; a table that lost nothing keeps
  its revision. A queue or a table declared `no_revision` has none, so retiring its rows leaves every counted table's
  revision unchanged. Retiring audience rows advances the audience table's revision,
  and a cursor taken before it is stale.
- **Durability.** The call returns once the removal is `durable`, or `tracked`
  on Turso without shipping. If shipping does not confirm it in time, the call
  fails with `unavailable`, and a repeat waits again.

The `fireweed` command takes it as
`{"op": "retire", "space": "s", "type": "campaign", "value": "c16", "batch": 1000}`
and answers `{"deleted": 1000, "more": true}`.

### List spaces

`list_spaces()` answers every space of the store once, as
`SpaceAddress { tenant, space }`, ordered by tenant and then space id.
A store without a space answers an empty list, and so does a PostgreSQL
database without Fireweed's catalog.

- PostgreSQL reads `fireweed.spaces` in one statement.
- Turso reads the marks in the store's local space directories. Directory
  names are the hex encodings of tenant and space id. Opening or creating a
  space records in its lock file whether a stored schema exists. The list
  includes directories marked as holding a space regardless of ownership
  and skips those marked as having no schema, such as a failed creation.
  A space that exists only in the shipped log appears once it has been
  opened here with `get_schema`.
- Turso changes no files and opens no spaces when it lists. It takes no space
  lock, waits for none, and never makes another engine wait for one.
- An unreadable directory or a directory without a valid mark causes the
  whole call to fail with `unavailable` and the path. Opening the space once
  writes its mark. If a restore was interrupted, opening the space also
  finishes the restore.

### Next due

`next_due(queues)` takes a list of `QueueAddress { tenant, space, queue }` and
answers, in the same order, the earliest time a `claim` on that queue would get
an item, as RFC 3339, or `None`. A service that runs many campaigns asks all
their queues in one call instead of one transaction per space.

- A `pending` item counts at its `due_at`; a `leased` item counts at the end of
  its lease (`due_at`) unless it has used up its attempts. `complete` and
  `failed` items, and leased items at `max_attempts`, do not count.
- A paused queue, an empty queue and a queue with nothing countable answer
  `None`.
- The time is the earliest `due_at` among the counted items, even when it is
  already past: a claim made at that time (or any later time) gets an item, and
  a claim made earlier gets none. `claim` options (`where`, `eligible_at`) are
  not considered.
- The answer is the eligibility seen at read time. A PostgreSQL `claim` skips
  rows another transaction has locked, even after their due time, so a claim
  made at or after the answer can still get nothing while those rows are held;
  the lock holder's commit or rollback decides whether the item becomes
  claimable.
- The call only reads: it records no request, takes no lease and moves no
  revision.
- A space that does not exist answers `SpaceNotFound` for its own queues; a
  queue its schema does not declare, or an empty tenant or space id, answers
  `Invalid`. The other queues still get their time.
- PostgreSQL reads the schema names of the whole list with one statement, then
  looks at the claim index of each queue, up to 100 queues per statement: 1 or
  50 queues cost two statements. Turso answers queue by queue.

### Runtime telemetry

The PostgreSQL and Turso executor crates offer a default-off `telemetry` Cargo
feature; the `fireweed` facade forwards it to the enabled backends. Enable the
feature and install a process-wide `tracing` subscriber in the host to receive
Turso worker-thread events. Fireweed installs no subscriber. The default build
emits no events and compiles out telemetry work. Events are synchronous on the
emitting thread: keep subscribers fast and do not re-enter executors from their
callbacks. No executor interface or wire format changes are required.

Events are explicit roots on target `fireweed::runtime`. Each has a `backend`
string (`postgres` or `turso`); the remaining fields are listed below. Strings
are fixed labels. Events exclude tenant and space IDs, rows, keys, request IDs,
SQL, user values, error text, paths, object names, and epochs.

| Event (level; backend) | Additional fields | Boundary |
|---|---|---|
| `execute_finished` (INFO; both) | `elapsed_us: u64`, `outcome: &str` (`committed`, `rejected`, `error`, `not_owner`) | Normal return from execute, including validation, retries and durability waits; timing starts after PostgreSQL checkout or Turso blocking-pool dispatch. |
| `execute_batch_finished` (INFO; both) | `elapsed_us: u64`, `outcome: &str` (`ok`, `error`, `not_owner`), `program_count: u64`, `item_errors: u64` | One per normal batch return, with the same timing boundary. `ok` means the outer result succeeded; `item_errors` counts errors in its returned vector, or zero without a vector. DSL rejections are responses. |
| `contention_retry` (WARN; PostgreSQL) | `operation: &str` (`execute`, `execute_batch`), `phase: &str` (`load`, `program`, `commit`), `sqlstate: &str` (`40001`, `40P01`), `next_attempt: u64` | A retry that will actually run; the next attempt is one-based (2–5). Batch item retries are reported after successful commit. |
| `statement_canceled` (WARN; PostgreSQL) | `reason: &str` (`lock_timeout`, `cancel_cause_unknown`), `configured_limit_ms: u64` | Once per mapped PostgreSQL error with SQLSTATE `57014` or `55P03`. The limit is zero for `cancel_cause_unknown`. |
| `sweep_finished` (INFO; both) | `expired_leases: u64`, `deleted: u64` | After successful sweep commit, including zero counts. On Turso, after the last chunk commits; a sweep that fails part way emits none. |
| `shipping_backlog` (DEBUG; Turso) | `unshipped_bytes: u64`, `max_unshipped_bytes: u64`, `change: &str` (`captured`, `stored`) | After a nonzero byte change and release of the ship-state lock; samples may arrive out of mutation order. |
| `checkpoint_finished` (DEBUG; Turso) | `mode: &str` (`passive`, `truncate`), `elapsed_us: u64`, `ok: bool` | Once for the full checkpoint sequence on success or error. Shipped truncate includes capture and image queueing; upload is asynchronous. |
| `ownership_fenced` (WARN; Turso) | `reason: &str` (`newer_owner`) | Once after a conflicting upload fences the writer, notifies waiters and releases the ship-state lock. |

SQLSTATE `55P03` on the blocking `apply_schema` catalog `FOR UPDATE` lookup
reports `lock_timeout` with `configured_limit_ms` equal to that transaction's
lock timeout. Every other `57014` or `55P03` reports `cancel_cause_unknown`
with limit 0, including statement timeouts configured by Fireweed. PostgreSQL
uses `57014` for statement timeouts and external cancellations such as
`pg_cancel_backend`. Session settings and database code such as a trigger
using `NOWAIT` can also produce `55P03`. Classification uses SQLSTATE and the
scope of the failed statement.

### Error classification

`fireweed_dsl::Error` is `#[non_exhaustive]`. `code()` returns the stable code
from the table in §Response and errors, such as `space_limit_reached`; the
`Display` text is for people and may change. The backend-neutral classifiers
are:
- `is_retryable()` — `contention`, `retry_later`, `unavailable`, `busy`:
  resending may succeed. After `unavailable`, the first send may have committed
  (§Transactions and request ids)
- `is_rate_limited()` — `retry_later` (wait `after_ms`)
- `is_busy()` / `is_superseded()` — `not_owner` (stop serving the space and
  recheck placement). False for the error `busy`: the space is served here, and
  trying again is enough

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
| `claim` | `Claim(Vec<ClaimItem>)` — `id`, `token` and `Option<ClaimSnapshot>` (the item's other fields); the snapshot is `None` only when a replayed claim's item no longer exists. `Response::replayed` tells a replay from a fresh grant |
| `lock` | `Lock(Vec<LockedItem>)` — `id`, `handle` and `ClaimSnapshot` |
| `mark`, `defer`, `finish`, `change` | `ListItems(Vec<ListItemResult>)` — `changed`, and the `id`, `version` and (from `mark`) `token` of an item that was changed |
| `settle`, `renew` | `LeaseItems(Vec<LeaseItemResult>)` — `id`, `LeaseStatus` (`Applied` — wire `ok` — or `Stale`), and the new `version` of an item `renew` applied to |
| `update`, `delete`, `assert` | `Affected { matched, met, more, last, last_key }` |
| `select`, `read` | `Rows(Vec<BTreeMap<String, Value>>)` |
| `page` | `Page { rows, revision }` |
| `pause`, `resume` | `Empty` (wire `{}`) |

## Worked example: at-most-once dispatch (Snorri)

These rules apply to any queue consumer that executes external side
effects; Snorri's effect dispatch illustrates how they fit together:

1. **Claim a batch** at `durability: tracked`, without a `request_id`: lease
   expiry recovers a lost claim response.
2. **Record the dispatch intent** at `durability: durable`, with a
   `request_id` and `issued_at`:
   - Without per-item guards, send one `renew` for the whole batch with
     `set`/`body`, an optional `lease`, and per-item `params` for values that
     differ. `require_all` defaults to `false`, so the batch can commit while
     some items come back `Stale`.
   - With per-item guards, send one program per item through
     `execute_batch`: a `renew` with `require_all: true`, then its guards. The
     batch still shares one commit, fsync and S3 PUT, but costs several times
     more per item than one `renew`.
3. **Verify before calling the external handler.** Invoke it for an item only
   when all three hold:
   - the item's status is `Applied`;
   - `response.committed_at_least(Durability::Durable)` is `true`;
   - the worker still holds the active lease.
4. **Recover an intent** that returned `tracked` or whose response was lost:
   resend the identical program with the same `request_id` and `issued_at`,
   then make the three checks again. The replay applies nothing.
5. **Heartbeat and settle.** A heartbeat is a `renew` with `lease` only, at
   `tracked` and without a `request_id`. A `settle` on its own may omit the
   `request_id` if the caller treats `stale` after a resend as unknown. A
   `settle` in a program with other writes, such as a workflow transition,
   carries one.

## Turso executor specifics

`fireweed-turso` runs the same API-008 programs and passes the shared
conformance suite (`crates/fireweed-conformance`) alongside
`fireweed-postgres`. Its internal storage layout and runtime differ in six
observable ways (ADR-027 §4, §10):

1. **Single writer per space.** Programs on one space serialize behind a
   per-space file lock and mutex (`BEGIN CONCURRENT` on Turso MVCC), so
   deadlocks do not occur and guards cannot observe concurrent writes within
   the same space. Different spaces run in parallel.
2. **Integer-microsecond timestamps.** Timestamps are stored internally as
   signed 64-bit Unix microseconds (`INTEGER`) and formatted back to UTC
   RFC 3339 on read, matching PostgreSQL `timestamptz` microsecond precision.
3. **Partial claim index.** Queue tables carry a
   partial claim index `q_<name>_due` on `(due_at, priority [DESC], id)
   WHERE state IN ('pending', 'leased')`, mirroring PostgreSQL's claim
   index; a claim repeats that predicate and names the index, so Turso's
   planner uses it. Earlier layouts materialized a `claim_at` column under a
   full index; `layout_upgrade` replaces those indexes with the current ones
   but leaves the old `claim_at` column in place, unused and null for new
   rows (`crates/fireweed-turso/src/ddl.rs`).
4. **Indexed `text_set` side tables.** Each indexed `text_set` field stores
   its normalized elements in a companion `(value, id)` table, keyed
   `PRIMARY KEY (value, id)` with an index on `id` (`x_q_<name>_<field>` for
   queues and `x_t_<name>_<field>` for tables),
   instead of a PostgreSQL GIN array index; `contains` predicates join
   through that side table.
5. **Monotonic version bump per statement.** Version counters live in the
   `fw_counters` table (one row per counter, including the row named
   `version`) and advance monotonically across updates, settlements,
   renewals, and reinserts; each statement takes a single fresh version from
   the counter and writes that one statement version on every row it
   modifies, so a multi-item statement stamps all of its rows with the same
   value rather than allocating a version per row.
6. **Durability ceiling without shipping.** Without an object-storage log
   configured (`Config::shipping == None`), commits reach `tracked` (local
   fsync) even when a program asks for `durable`; `Response.durability`
   reports `tracked`. With shipping enabled, `durable` waits until the
   commit's log frames are uploaded with `If-None-Match: *` (ADR-027 §10).

## Not in v1

Deferred out of v1:
- cohorts (ADR-027 Q37);
- group keys and per-group ordering;
- dynamic gates and metadata blockers;
- recurrence beyond `release` with `after`;
- joins;
- maintained counts by state;
- choosing which fields a `claim` returns (ADR-027 D74);
- leaving out a queue's `(state, due_at, attempts)` index (ADR-027 D74).

## Related documents

- [ADR-027](../adr/ADR-027-data-plane-interface-is-the-implementation-boundary.md):
  architectural decision and owner rulings (D1–D74).
- [ADR-028](../adr/ADR-028-umf-native-actions-dsl.md): UMF-native actions DSL
  and `fireweed.actions` host extension (`adr-umf-native-actions-dsl`).
- [API-009](API-009-umf-space-documents.md): UMF representation of space
  schemas (`fireweed-umf`).
- [API-010](API-010-umf-actions-qualification.md): UMF transactional actions
  qualification across Fireweed executors.
- [PostgreSQL 18 executor](../postgres-executor.md): PostgreSQL catalog,
  DDL, round-trip profile, and SQL lowering (`fireweed-postgres`).
- [Turso local executor plan](../../04-build/turso-queue-implementation-plan.md):
  Turso MVCC layout, single-writer lanes, S3 log shipping, and epoch
  fencing (`fireweed-turso`).
- [Consumer mappings](../consumer-mappings.md): how Snorri and Cayce model
  workflows and campaigns on API-008.
- [Conformance suite](../../../../crates/fireweed-conformance/README.md):
  backend-neutral contract verification across executors.
