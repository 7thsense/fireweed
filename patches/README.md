# Turso index key comparison (fireweed-fe066933)

## What was slow

In turso_core 0.8.3 every skip-list step in the MVCC index
(`SortableIndexKey::compare`) built a record iterator for each key, decoded
every column into a `ValueRef`, and went through `compare_immutable` and
`cmp_in_column` for each column, with a collation and NULLS-order check per
value. The skip list compares keys several times per insert, delete and seek.
Re-profiled on 13977f79 (30k items, `scripts/perf/queue.py`, 1 worker, fill plus
claim/settle), with the narrowed indexes: `SortableIndexKey::compare` 22% self,
and with `read_value_serial_type`, `cmp_in_column` and `ValueRef::cmp` about 31%
of CPU. The indexes' first column is an integer (`due_at`, `finished_at`), so
most comparisons are decided by the first column.

## The fix: already upstream

turso_core 0.9.0-pre.8 has it. `SortableIndexKey::compare` is `#[inline(always)]`
with a first-integer fast path that reads the first integer straight out of the
record payloads and returns without a call when they differ. `compare_columns`
compares two integers (and two BINARY texts) from the raw payload without
building a `ValueRef`. Index order is unchanged. No local patch was written, so
there is no `turso_core-0.8.3-index-compare.patch`.

0.9.0-pre.8 is not a drop-in bump. Two changes touched fireweed-turso
(`crates/fireweed-turso/src/sql.rs`):

- `SqliteDialect` moved out of `turso_core` into the new crate
  `turso_sqlite` (`turso_sqlite::SqliteDialect`), added as a dependency pinned
  to `=0.9.0-pre.8`.
- `Database::connect` now takes `ConnectOpts`; fireweed passes
  `ConnectOpts::new(SessionRole::Superuser)`.

Risk: it is a pre-release; the file format and MVCC checkpoint code changed
between 0.8.3 and 0.9 (the checkpoint state machine moved). Existing databases
were not tested for upgrade in place beyond fireweed's own `upgrade_test`.

## Measured

Same binaries, back to back (A B), `bench.py --reps 2`, 100k items, shared
machine. CPU us/item is the number to read.

| case | 0.8.3 cpu us/item | 0.9.0-pre.8 cpu us/item | 0.8.3 items/s | 0.9.0-pre.8 items/s |
|---|---|---|---|---|
| turso-w1  | 406, 425 | 350, 338 | 2382, 2584 | 2369, 2402 |
| turso-w16 | 812, 867 | 425, 418 | 969, 1277 | 2722, 2737 |

`queue.py` 30k items, 1 worker: 3881/3941 items/s on 0.8.3, 4925/5382 on
0.9.0-pre.8 (fill 2.3s to 1.8s, pass 7.7s to 5.6-6.1s). Written MB per run is
about the same (607 to 582).

Re-profile on 0.9.0-pre.8: `compare_columns` 10.9% plus `Ord::cmp` 7.2% self,
about 18% against 31% before. What is left is skip-list depth times compare,
not decoding.

`cargo test -p fireweed-turso` passes (5 + 70 + 14 tests).

## Upstream issue draft (tursodatabase/turso)

Title: Backport the MVCC index key compare fast path to 0.8.x, or publish 0.9.0

Body:

On turso_core 0.8.3, `mvcc::database::SortableIndexKey::compare` was 22% self
time (about 31% with `read_value_serial_type`, `cmp_in_column` and
`ValueRef::cmp`) in a queue workload: one table with a partial index on
`(due_at, priority, id)` and one on `(finished_at)`, MVCC mode, inserting and
updating 30k rows. Each skip-list step built two record iterators and decoded
every column into a `ValueRef`.

0.9.0-pre.8 fixes this (first-integer fast path, raw integer and BINARY text
comparison in `compare_columns`): CPU per item fell 14-18% with one writer and
about 50% with 16 writers. Is a 0.8.x backport planned? If not, an ETA for a
stable 0.9.0 would help downstream crates that cannot pin a pre-release.

Related upgrade friction, for the 0.9 release notes: `SqliteDialect` is now in
`turso_sqlite`, and `Database::connect` takes `ConnectOpts`.
