//! Scratch acceptance harness for seek paging (`page`) at 1M rows: cases
//! A1 to A6 plus selective-filter cost. Not part of the suite. Each backend's
//! `tests/accept.rs` calls [`run`], which reads `FIREWEED_ACCEPT` (a comma
//! list of: `seed`, `a1`, `a2`, `rest`). Lines that start `ACCEPT` are the
//! report.
//!
//! The walk can run in its own process, so its peak RSS (`VmHWM` in
//! `/proc/<pid>/status`) is free of the seeding. Measure the prebuilt test
//! binary directly, not under `cargo` (its process tree inflates RSS).
//! Build once, find the binary, run exactly one test (`--exact accept`), and
//! set `FIREWEED_ACCEPT_DIR` to a directory that outlives the process. Each
//! test works in its own subdirectory of it (`accept/` here, `depth/` for
//! the depth test), so one test never seeds or deletes another's data:
//!
//! ```text
//! cargo test --release -p fireweed-turso --test accept --no-run   # prints the binary path
//! BIN=$(ls -t target/release/deps/accept-* | grep -v '\.d$' | head -1)
//! export FIREWEED_ACCEPT_DIR=/var/tmp/fw-accept FIREWEED_ACCEPT_ROWS=1000000
//! FIREWEED_ACCEPT=seed $BIN --ignored --exact accept --nocapture
//! FIREWEED_ACCEPT=a1 FIREWEED_ACCEPT_WALK_ONLY=1 $BIN --ignored --exact accept --nocapture
//! ```
//!
//! (With `CARGO_TARGET_DIR` set, look there instead of `target/`.) The
//! walk's verifier keeps O(1) state, so the walk's RSS does not grow with the
//! row count.
//!
//! `seed` alone seeds and stops. With `FIREWEED_ACCEPT_WALK_ONLY=1` the
//! process neither clears the directory nor seeds: it opens the seeded space
//! and runs the listed cases. Without it, every run seeds first, as before.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Instant;

use fireweed_dsl::{Error, Schema, from_yaml};
use serde_json::{Value, json};

use crate::{Conn, Harness, TENANT, program, run as run_doc, space, try_run};

const SCHEMA: &str = r#"
version: 1
queues:
  work:
    max_attempts: 3
    fields:
      n: {type: int}
tables:
  items:
    key: [account, seq]
    fields:
      account: {type: text}
      seq:     {type: int}
      kind:    {type: text}
      tag:     {type: text}
      val:     {type: int, index: true}
      note:    {type: text}
  log:
    sequenced: true
    fields:
      src: {type: int}
      n:   {type: int}
"#;

const ACCOUNTS: usize = 100;
const SIZE: usize = 100;

fn rows_total() -> usize {
    std::env::var("FIREWEED_ACCEPT_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000)
}

fn per_account() -> usize {
    rows_total() / ACCOUNTS
}

fn val_of(i: usize) -> i64 {
    ((i as u64 * 7919) % 100_003) as i64
}

fn say(s: String) {
    eprintln!("ACCEPT {s}");
}

fn row_yaml(i: usize) -> String {
    let (a, s) = (i / per_account(), i % per_account());
    format!(
        "{{account: a{a:04}, seq: {s}, kind: c{}, tag: g{}, val: {}, note: n{i}}}",
        s % 10,
        s % 1000,
        val_of(i)
    )
}

fn seed<C: Conn>(c: &mut C, sp: &str) {
    let t = Instant::now();
    let total = rows_total();
    for (n, start) in (0..total).step_by(1000).enumerate() {
        let batch: Vec<String> = (start..(start + 1000).min(total)).map(row_yaml).collect();
        run_doc(
            c,
            sp,
            &format!(
                "request_id: seed-{n}\nstatements:\n  - insert: {{into: items, rows: [{}]}}\n",
                batch.join(", ")
            ),
        );
    }
    let import = t.elapsed().as_secs_f64();
    let f = Instant::now();
    c.analyze(TENANT, sp);
    let finalize = f.elapsed().as_secs_f64();
    let all = import + finalize;
    say(format!(
        "seed rows={total} secs={import:.1} import_rows_per_s={:.0} finalize_secs={finalize:.1} rows_per_s_incl_finalize={:.0}",
        total as f64 / import,
        total as f64 / all
    ));
}

/// The migration case: seeds a 1M-row space, then `pre_counter` turns it
/// into one from before the revision counters (the engine's own step),
/// `migrate` runs the upgrade, and the first page and the first write after
/// it are timed. Reports `MIGRATE` lines.
pub fn migration<E: Harness>(
    e: &E,
    pre_counter: impl FnOnce(&mut E::Conn, &str),
    migrate: impl FnOnce(&mut E::Conn) -> Result<(), String>,
) {
    let mut c = e.connect();
    let sp = space("accept-migrate");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    seed(&mut c, &sp);
    pre_counter(&mut c, &sp);
    let head = "from: items, where: {eq: [account, a0001]}, fields: [account, seq], order_by: [{field: account}, {field: seq}]";
    let before = try_run(&mut c, &sp, &page_doc(head, &None, 10));
    say(format!(
        "MIGRATE before the upgrade a page fails={} a write fails={}",
        before.is_err(),
        try_run(
            &mut c,
            &sp,
            "request_id: mig-pre\nstatements:\n  - update: {target: items, where: {eq: [account, nobody]}, set: {kind: z}}\n"
        )
        .is_err()
    ));
    let t = Instant::now();
    let r = migrate(&mut c);
    say(format!(
        "MIGRATE upgrade secs={:.3} ok={}",
        t.elapsed().as_secs_f64(),
        r.is_ok()
    ));
    r.unwrap();
    let t = Instant::now();
    let (rows, r0) = page(&mut c, &sp, &page_doc(head, &None, 10));
    say(format!(
        "MIGRATE first page ms={:.2} rows={} revision={r0}",
        t.elapsed().as_secs_f64() * 1000.0,
        rows.len()
    ));
    let t = Instant::now();
    run_doc(
        &mut c,
        &sp,
        "request_id: mig-first-write\nstatements:\n  - insert: {into: items, rows: [{account: a0001, seq: 5000000, kind: c0, tag: g0, val: 1, note: new}]}\n",
    );
    say(format!(
        "MIGRATE first write ms={:.2}",
        t.elapsed().as_secs_f64() * 1000.0
    ));
    let (_, r1) = page(&mut c, &sp, &page_doc(head, &None, 10));
    say(format!(
        "MIGRATE {} revision after the first write: {r0} then {r1}",
        if r1 == r0 + 1 { "PASS" } else { "FAIL" }
    ));
    assert_eq!(r1, r0 + 1);
}

fn page_doc(head: &str, after: &Option<Vec<Value>>, size: usize) -> String {
    let a = after
        .as_ref()
        .map(|a| format!(", after: {}", Value::Array(a.clone())))
        .unwrap_or_default();
    format!("statements:\n  - page: {{{head}{a}, limit: {size}}}\n")
}

fn page<C: Conn>(c: &mut C, sp: &str, doc: &str) -> (Vec<Value>, i64) {
    let r = run_doc(c, sp, doc);
    let p = &r.results[0];
    (
        p["rows"].as_array().cloned().unwrap(),
        p["revision"].as_i64().unwrap(),
    )
}

const VAL_HEAD: &str = "from: items, fields: [id, val], order_by: [{field: val}]";

/// The order a full-table walk uses: `FIREWEED_ACCEPT_ORDER` = key | id | val.
#[derive(Clone, Copy)]
enum Order {
    Key,
    Id,
    Val,
}

impl Order {
    fn get() -> Order {
        match std::env::var("FIREWEED_ACCEPT_ORDER").as_deref() {
            Ok("key") => Order::Key,
            Ok("id") => Order::Id,
            _ => Order::Val,
        }
    }
    fn name(self) -> &'static str {
        match self {
            Order::Key => "key (account, seq): the table's unique key index",
            Order::Id => "id: the row id",
            Order::Val => "val, id: an index: true field then id",
        }
    }
    fn head(self) -> &'static str {
        match self {
            Order::Key => {
                "from: items, fields: [id, account, seq], order_by: [{field: account}, {field: seq}]"
            }
            Order::Id => "from: items, fields: [id], order_by: [{field: id}]",
            Order::Val => VAL_HEAD,
        }
    }
    /// The head of the A1 walk: the fields the verifier checks against the seed.
    fn walk_head(self) -> &'static str {
        match self {
            Order::Key => {
                "from: items, fields: [id, account, seq, val], order_by: [{field: account}, {field: seq}]"
            }
            Order::Id => "from: items, fields: [id, val], order_by: [{field: id}]",
            Order::Val => VAL_HEAD,
        }
    }
    /// The head of a page that walks the order downward.
    fn head_desc(self) -> &'static str {
        match self {
            Order::Key => {
                "from: items, fields: [id, account, seq], order_by: [{field: account, desc: true}, {field: seq, desc: true}]"
            }
            Order::Id => "from: items, fields: [id], order_by: [{field: id, desc: true}]",
            Order::Val => "from: items, fields: [id, val], order_by: [{field: val, desc: true}]",
        }
    }
    /// The position after a returned row.
    fn after(self, r: &Value) -> Vec<Value> {
        match self {
            Order::Key => vec![r["account"].clone(), r["seq"].clone()],
            Order::Id => vec![r["id"].clone()],
            Order::Val => vec![r["val"].clone(), r["id"].clone()],
        }
    }
    /// A comparable key of a row, to check the order.
    fn sort_key(self, r: &Value) -> (String, i64, i64) {
        let id = r["id"].as_i64().unwrap();
        match self {
            Order::Key => (
                r["account"].as_str().unwrap().into(),
                r["seq"].as_i64().unwrap(),
                0,
            ),
            Order::Id => (String::new(), id, 0),
            Order::Val => (String::new(), r["val"].as_i64().unwrap(), id),
        }
    }
    /// The `(position tuple, id)` of every row in order, for depths.
    fn expected(self, total: usize) -> Vec<(Vec<Value>, i64)> {
        let n = per_account();
        let mut v: Vec<(Vec<Value>, i64, (i64, i64))> = (0..total)
            .map(|i| {
                let id = i as i64 + 1;
                match self {
                    Order::Key => (
                        vec![json!(format!("a{:04}", i / n)), json!((i % n) as i64)],
                        id,
                        (0, 0),
                    ),
                    Order::Id => (vec![json!(id)], id, (0, 0)),
                    Order::Val => (vec![json!(val_of(i)), json!(id)], id, (val_of(i), id)),
                }
            })
            .collect();
        if matches!(self, Order::Val) {
            v.sort_by_key(|x| x.2);
        }
        v.into_iter().map(|x| (x.0, x.1)).collect()
    }
}

fn size_env() -> usize {
    std::env::var("FIREWEED_ACCEPT_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(SIZE)
}

/// The walk verifier: O(1) state. Each returned row must be the row the seed
/// wrote for its id (`val_of(id - 1)`, and for the key order the account and
/// seq of that id), keys must be strictly increasing (so no id repeats), the
/// count must be `total` and every id in `1..=total`: together exactly the
/// ids 1..=total, each once, with the seeded values. The revision must be the
/// first page's on every page.
struct Walk {
    order: Order,
    total: usize,
    per_account: usize,
    count: usize,
    bad_row: usize,
    bad_order: usize,
    prev: Option<(String, i64, i64)>,
    first_rev: Option<i64>,
    rev_changed: bool,
}

impl Walk {
    fn new(order: Order, total: usize, per_account: usize) -> Walk {
        Walk {
            order,
            total,
            per_account,
            count: 0,
            bad_row: 0,
            bad_order: 0,
            prev: None,
            first_rev: None,
            rev_changed: false,
        }
    }
    fn page(&mut self, rows: &[Value], rev: i64) {
        if *self.first_rev.get_or_insert(rev) != rev {
            self.rev_changed = true;
        }
        for r in rows {
            let id = r["id"].as_i64().unwrap();
            let good = usize::try_from(id).is_ok_and(|id| {
                (1..=self.total).contains(&id) && {
                    let i = id - 1;
                    r["val"].as_i64() == Some(val_of(i))
                        && (!matches!(self.order, Order::Key)
                            || (r["account"].as_str()
                                == Some(&format!("a{:04}", i / self.per_account))
                                && r["seq"].as_i64() == Some((i % self.per_account) as i64)))
                }
            });
            if !good {
                self.bad_row += 1;
            }
            let k = self.order.sort_key(r);
            if self.prev.as_ref().is_some_and(|p| *p >= k) {
                self.bad_order += 1;
            }
            self.prev = Some(k);
            self.count += 1;
        }
    }
    fn ok(&self) -> bool {
        self.count == self.total && self.bad_row == 0 && self.bad_order == 0 && !self.rev_changed
    }
}

/// A1: walk the whole table in one order.
fn a1<C: Conn>(c: &mut C, sp: &str) -> bool {
    let total = rows_total();
    let order = Order::get();
    let size = size_env();
    let cap: f64 = std::env::var("FIREWEED_ACCEPT_CAP_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(f64::MAX);
    let mut w = Walk::new(order, total, per_account());
    let (mut pages, mut after) = (0usize, None);
    let t = Instant::now();
    let mut capped = false;
    loop {
        let (rows, rev) = page(c, sp, &page_doc(order.walk_head(), &after, size));
        w.page(&rows, rev);
        pages += 1;
        if let Some(l) = rows.last() {
            after = Some(order.after(l));
        }
        if rows.len() < size {
            break;
        }
        if pages % 1000 == 0 {
            say(format!(
                "A1 progress pages={pages} rows={} secs={:.0}",
                w.count,
                t.elapsed().as_secs_f64()
            ));
        }
        if t.elapsed().as_secs_f64() > cap {
            capped = true;
            break;
        }
    }
    let ok = !capped && w.ok();
    say(format!(
        "A1 {} order=[{}] page_size={size} rows_seen={} total={total} pages={pages} wrong_rows={} order_violations={} revision_changed={} walk_secs={:.1}{}",
        if ok { "PASS" } else { "FAIL" },
        order.name(),
        w.count,
        w.bad_row,
        w.bad_order,
        w.rev_changed,
        t.elapsed().as_secs_f64(),
        if capped { " STOPPED_AT_TIME_CAP" } else { "" }
    ));
    ok
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The walk over the first eight seed values, in pages of three, as the
    /// engine would serve it: `(val, id)` order.
    fn seeded(total: usize) -> Vec<(i64, i64)> {
        let mut v: Vec<(i64, i64)> = (0..total).map(|i| (val_of(i), i as i64 + 1)).collect();
        v.sort();
        v
    }

    fn walk(rows: &[(i64, i64)], total: usize) -> bool {
        let mut w = Walk::new(Order::Val, total, total);
        for p in rows.chunks(3) {
            let page: Vec<Value> = p
                .iter()
                .map(|&(v, id)| json!({"id": id, "val": v}))
                .collect();
            w.page(&page, 7);
        }
        w.ok()
    }

    #[test]
    fn a1_rejects_swapped_ids_keeping_values() {
        let good = seeded(8);
        assert!(walk(&good, 8));
        // Replace ids {1,4,6,7} by {2,3,5,8} at their original value positions:
        // range, count, both moments and strict order are all kept.
        let swap = |id: i64| match id {
            1 => 2,
            4 => 3,
            6 => 5,
            7 => 8,
            x => x,
        };
        let bad: Vec<(i64, i64)> = good.iter().map(|&(v, id)| (v, swap(id))).collect();
        let ids: Vec<i64> = bad.iter().map(|x| x.1).collect();
        let at: Vec<usize> = (0..8).filter(|&i| ids[i] == 3).collect();
        assert_eq!(at.len(), 2, "id 3 repeats");
        assert_ne!(at[0] / 3, at[1] / 3, "the repeat straddles a page boundary");
        assert!(bad.windows(2).all(|w| w[0] < w[1]), "order stays strict");
        assert!(!walk(&bad, 8));
    }

    #[test]
    fn a1_rejects_id_offset_by_32_bits() {
        let value = val_of(0);
        assert!(walk(&[(value, 1)], 1));
        assert!(!walk(&[(value, 1 + (1_i64 << 32))], 1));
    }

    #[test]
    fn a1_rejects_a_changed_revision_without_keeping_them() {
        let good = seeded(8);
        let mut w = Walk::new(Order::Val, 8, 8);
        for (n, p) in good.chunks(3).enumerate() {
            let page: Vec<Value> = p
                .iter()
                .map(|&(v, id)| json!({"id": id, "val": v}))
                .collect();
            w.page(&page, 7 + n as i64);
        }
        assert!(!w.ok());
    }
}

struct Cost {
    ms: f64,
    reads: Option<i64>,
    returned: usize,
}

/// Median time of `reps` runs of a page, and the index entries one run reads.
fn measure<C: Conn>(c: &mut C, sp: &str, doc: &str, reps: usize) -> (Cost, Vec<Value>) {
    let mut samples = vec![];
    let mut last = vec![];
    for _ in 0..reps {
        let p = program(c, sp, doc);
        let t = Instant::now();
        let r = c.execute(TENANT, sp, &p).unwrap();
        samples.push(t.elapsed().as_secs_f64() * 1000.0);
        last = r.results[0]["rows"].as_array().cloned().unwrap();
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p = program(c, sp, doc);
    let before = c.index_reads(TENANT, sp);
    c.execute(TENANT, sp, &p).unwrap();
    let after = c.index_reads(TENANT, sp);
    let reads = before.zip(after).map(|(b, a)| a - b);
    (
        Cost {
            ms: samples[samples.len() / 2],
            reads,
            returned: last.len(),
        },
        last,
    )
}

fn a2<C: Conn>(c: &mut C, sp: &str) -> bool {
    let total = rows_total();
    let order = Order::get();
    let exp = order.expected(total);
    let mut costs = vec![];
    let mut ok = true;
    for depth in [0, total / 2, total - SIZE] {
        let after = (depth > 0).then(|| exp[depth - 1].0.clone());
        let (cost, rows) = measure(c, sp, &page_doc(order.head(), &after, SIZE), 15);
        let want: Vec<i64> = exp[depth..(depth + SIZE).min(total)]
            .iter()
            .map(|x| x.1)
            .collect();
        let got: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        ok &= got == want;
        say(format!(
            "A2 order=[{}] depth={depth} median_ms={:.3} index_reads={:?} returned={} matches_expected_rows={}",
            order.name(),
            cost.ms,
            cost.reads,
            cost.returned,
            got == want
        ));
        costs.push(cost);
    }
    let ms: Vec<f64> = costs.iter().map(|c| c.ms).collect();
    let (mx, mn) = (
        ms.iter().cloned().fold(0.0, f64::max),
        ms.iter().cloned().fold(f64::MAX, f64::min),
    );
    let rd: Vec<i64> = costs.iter().filter_map(|c| c.reads).collect();
    let factor = mx / mn;
    let reads_factor = (rd.len() == 3)
        .then(|| *rd.iter().max().unwrap() as f64 / (*rd.iter().min().unwrap()).max(1) as f64);
    // A page costs about its size at any depth. A depth-to-depth ratio of
    // reads is no measure when a rowid range (the `id` order) reads no index
    // entries past the seek, so bound the reads themselves.
    let bounded = rd.iter().all(|r| *r <= 3 * SIZE as i64);
    ok &= factor <= 5.0 && bounded;
    say(format!(
        "A2 {} order=[{}] time_factor_max_over_min={factor:.2} index_reads_per_depth={rd:?} reads_factor={reads_factor:?}; per-page reads should be ~page size ({SIZE}) if the page is a range seek, not the table size ({total})",
        if ok { "PASS" } else { "FAIL" },
        order.name(),
    ));
    ok
}

/// Selective filters at depth 0 and deep. The account has `per_account()`
/// rows; `after` is a key position inside it.
fn selective<C: Conn>(c: &mut C, sp: &str) {
    let n = per_account();
    let deep = n - 1100;
    let cases = [
        (
            "eq-account (leading equality, 1% of table)",
            "where: {eq: [account, a0050]}, ",
        ),
        (
            "eq-account + residual eq kind (10% of the account)",
            "where: {and: [{eq: [account, a0050]}, {eq: [kind, c3]}]}, ",
        ),
        (
            "eq-account + residual eq tag (0.1% of the account)",
            "where: {and: [{eq: [account, a0050]}, {eq: [tag, g7]}]}, ",
        ),
    ];
    for (what, w) in cases {
        let head = format!(
            "from: items, {w}fields: [account, seq], order_by: [{{field: account}}, {{field: seq}}]"
        );
        for (label, after) in [
            ("0", None),
            ("deep", Some(vec![json!("a0050"), json!(deep as i64)])),
        ] {
            let (cost, _) = measure(c, sp, &page_doc(&head, &after, SIZE), 15);
            let pos = match &after {
                None => "0".to_string(),
                Some(_) => format!("{deep} of {n} in the account ({label})"),
            };
            say(format!(
                "SEL {what}; start={pos}: median_ms={:.3} index_reads={:?} returned={}",
                cost.ms, cost.reads, cost.returned
            ));
        }
    }
}

fn a3<C: Conn>(c: &mut C, sp: &str) -> bool {
    let head = "from: items, where: {eq: [account, a0001]}, fields: [account, seq], order_by: [{field: account}, {field: seq}]";
    let first = |c: &mut C| page(c, sp, &page_doc(head, &None, 10));
    let next = |c: &mut C, rev_first: i64| -> (bool, i64) {
        let after = Some(vec![json!("a0001"), json!(9)]);
        let (_, rev) = page(c, sp, &page_doc(head, &after, 10));
        (rev != rev_first, rev)
    };
    let mut ok = true;
    let mut check = |what: &str, expect_signal: bool, signalled: bool, rev0: i64, rev1: i64| {
        let pass = expect_signal == signalled;
        ok &= pass;
        say(format!(
            "A3 {} {what}: expect_signal={expect_signal} signalled={signalled} first_rev={rev0} next_rev={rev1}",
            if pass { "PASS" } else { "FAIL" }
        ));
    };
    let mut step = |c: &mut C, what: &str, doc: &str, expect: bool| {
        let (_, r0) = first(c);
        if !doc.is_empty() {
            run_doc(c, sp, doc);
        }
        let (sig, r1) = next(c, r0);
        check(what, expect, sig, r0, r1);
    };
    // The revision is that of the paged table (`items`): a committed write to
    // it moves it, whether or not it matched a row, and nothing else does.
    step(c, "no write between pages", "", false);
    step(
        c,
        "write to the table that matches no row (update where account=none)",
        "request_id: a3-noop-update\nstatements:\n  - update: {target: items, where: {eq: [account, nobody]}, set: {kind: z}}\n",
        true,
    );
    step(
        c,
        "write to the table that matches no row (delete where account=none)",
        "request_id: a3-noop-delete\nstatements:\n  - delete: {target: items, where: {eq: [account, nobody]}}\n",
        true,
    );
    step(
        c,
        "idempotent replay of an earlier write (same request id and body): nothing is written",
        "request_id: a3-noop-update\nstatements:\n  - update: {target: items, where: {eq: [account, nobody]}, set: {kind: z}}\n",
        false,
    );
    step(
        c,
        "update of a non-order field (kind) of a row in the paged range",
        "request_id: a3-edit-kind\nstatements:\n  - update: {target: items, where: {and: [{eq: [account, a0001]}, {eq: [seq, 3]}]}, set: {kind: edited}}\n",
        true,
    );
    step(
        c,
        "write to an unrelated row of the table (other account, non-order field)",
        "request_id: a3-edit-other\nstatements:\n  - update: {target: items, where: {and: [{eq: [account, a0002]}, {eq: [seq, 3]}]}, set: {kind: edited}}\n",
        true,
    );
    step(
        c,
        "insert of a row into the paged range (order-changing)",
        "request_id: a3-insert\nstatements:\n  - insert: {into: items, rows: [{account: a0001, seq: 5000000, kind: c0, tag: g0, val: 1, note: new}]}\n",
        true,
    );
    step(
        c,
        "delete of a row in the paged range (order-changing)",
        "request_id: a3-delete\nstatements:\n  - delete: {target: items, where: {and: [{eq: [account, a0001]}, {eq: [seq, 5000000]}]}}\n",
        true,
    );
    // Writes that are not to the paged table move nothing of its revision,
    // whatever else they touch in the same space.
    step(
        c,
        "write to another table of the space (log)",
        "request_id: a3-log\nstatements:\n  - insert: {into: log, rows: [{src: 1, n: 1}, {src: 1, n: 2}]}\n",
        false,
    );
    step(
        c,
        "queue enqueue in the same space",
        "request_id: a3-q-enq\nstatements:\n  - insert: {into: work, rows: [{key: w1, n: 1}, {key: w2, n: 2}, {key: w3, n: 3}]}\n",
        false,
    );
    step(
        c,
        "queue claim in the same space",
        "request_id: a3-q-claim\nstatements:\n  - claim: {from: work, limit: 2, lease: 5m, worker: w}\n",
        false,
    );
    step(
        c,
        "queue update of a pending item (delivery state) in the same space",
        "request_id: a3-q-upd\nstatements:\n  - update: {target: work, keys: [w3], set: {n: 4}}\n",
        false,
    );
    step(
        c,
        "rolled-back write (the program is rejected after an insert into the paged table)",
        "request_id: a3-rolled-back\nstatements:\n  - insert: {into: items, rows: [{account: a0001, seq: 5000002, kind: c0, tag: g0, val: 3, note: rb}]}\n  - insert: {into: items, rows: [{account: a0001, seq: 3, kind: c0, tag: g0, val: 3, note: dup}], on_conflict: reject}\n",
        false,
    );
    // A queue claim and settle between pages of a walk: the walk is not stale.
    let (_, r0) = first(c);
    let claimed = run_doc(
        c,
        sp,
        "request_id: a3-q-claim2\nstatements:\n  - claim: {from: work, limit: 1, lease: 5m, worker: w}\n",
    );
    let item = &claimed.results[0].as_array().unwrap()[0];
    run_doc(
        c,
        sp,
        &format!(
            "request_id: a3-q-settle\nstatements:\n  - settle: {{queue: work, outcome: complete, items: [{{id: {}, token: \"{}\"}}]}}\n",
            item["id"],
            item["token"].as_str().unwrap()
        ),
    );
    let (sig, r1) = next(c, r0);
    say(format!(
        "A3 {} queue claim and settle between pages of a walk: signalled={sig} (expect false) first_rev={r0} next_rev={r1}",
        if !sig { "PASS" } else { "FAIL" }
    ));
    ok &= !sig;
    // The caller rule, end to end: keep the first revision, refuse a changed one.
    let (_, r0) = first(c);
    run_doc(
        c,
        sp,
        "request_id: a3-rule\nstatements:\n  - insert: {into: items, rows: [{account: a0001, seq: 5000001, kind: c0, tag: g0, val: 2, note: new}]}\n",
    );
    let (sig, _) = next(c, r0);
    say(format!(
        "A3 caller rule (keep first revision, refuse a changed one) refuses: {sig}"
    ));
    ok &= sig;
    say(format!("A3 {}", if ok { "PASS" } else { "FAIL" }));
    ok
}

fn a4<C: Conn>(c: &mut C, sp: &str) -> bool {
    say("A4 token layer: the branch has no position token (no signature, expiry or filter binding): `after` is the plain key tuple. Tampered/expired/wrong-filter token is NOT testable here (Cayce layer). Seek-position validation tested instead:".into());
    let head = "from: items, where: {eq: [account, a0001]}, fields: [account, seq], order_by: [{field: account}, {field: seq}]";
    let val_head = VAL_HEAD;
    let mut ok = true;
    let mut refused = |what: &str, head: &str, after: Value| {
        let doc = format!("statements:\n  - page: {{{head}, after: {after}, limit: 5}}\n");
        let r = match from_yaml::<fireweed_dsl::Program>(&doc) {
            Err(e) => Err(e),
            Ok(_) => try_run(c, sp, &doc).map(|_| ()),
        };
        let pass = matches!(r, Err(Error::Invalid(_)));
        ok &= pass;
        say(format!(
            "A4 {} {what}: after={after} -> {}",
            if pass { "PASS" } else { "FAIL" },
            match &r {
                Ok(_) => "accepted".to_string(),
                Err(e) => e.to_string(),
            }
        ));
    };
    refused("too few values", head, json!(["a0001"]));
    refused("too many values", head, json!(["a0001", 3, 4]));
    refused(
        "null in a non-leading key column",
        val_head,
        json!([5, null]),
    );
    refused("wrong type (text where int)", val_head, json!(["x", 1]));
    refused("wrong type (int where text)", head, json!([7, 3]));
    refused("object value", val_head, json!([{"a": 1}, 1]));
    refused("array value", val_head, json!([[1], 1]));
    refused("not an array", val_head, json!("tampered"));
    // A position taken under another filter is a valid key tuple: report what happens.
    let r = try_run(
        c,
        sp,
        &format!("statements:\n  - page: {{{head}, after: [\"a0005\", 3], limit: 5}}\n"),
    );
    let n = r
        .map(|r| r.results[0]["rows"].as_array().map(|a| a.len()))
        .ok()
        .flatten();
    say(format!(
        "A4 NOTE wrong-filter position (from account a0005 used under account a0001): not detectable at this layer; accepted, returned {n:?} rows"
    ));
    say(format!(
        "A4 {} (position validation only)",
        if ok { "PASS" } else { "FAIL" }
    ));
    ok
}

fn a5<C: Conn>(c: &mut C, sp: &str, h: &impl Harness<Conn = C>) -> bool {
    const WRITERS: usize = 3;
    const BATCHES: usize = 100;
    const PER: usize = 20;
    let done = AtomicI64::new(0);
    let stop = AtomicBool::new(false);
    let _ = &stop;
    let mut seen: Vec<(i64, i64, i64)> = vec![];
    let t = Instant::now();
    std::thread::scope(|s| {
        for w in 0..WRITERS {
            let (done, sp) = (&done, sp.to_owned());
            s.spawn(move || {
                let mut c = h.connect();
                for b in 0..BATCHES {
                    let rows: Vec<String> = (0..PER)
                        .map(|k| format!("{{src: {w}, n: {}}}", b * PER + k))
                        .collect();
                    run_doc(
                        &mut c,
                        &sp,
                        &format!(
                            "request_id: log-{w}-{b}\nstatements:\n  - insert: {{into: log, rows: [{}]}}\n",
                            rows.join(", ")
                        ),
                    );
                }
                done.fetch_add(1, Ordering::SeqCst);
            });
        }
        let head = "from: log, fields: [id, src, n], order_by: [{field: id}]";
        let mut after: Option<Vec<Value>> = None;
        let mut idle_after_done = false;
        loop {
            let finished = done.load(Ordering::SeqCst) == WRITERS as i64;
            let (rows, _) = page(c, sp, &page_doc(head, &after, 37));
            for r in &rows {
                seen.push((
                    r["id"].as_i64().unwrap(),
                    r["src"].as_i64().unwrap(),
                    r["n"].as_i64().unwrap(),
                ));
            }
            if let Some(l) = rows.last() {
                after = Some(vec![l["id"].clone()]);
            }
            if finished && rows.len() < 37 {
                idle_after_done = true;
            }
            if idle_after_done {
                break;
            }
        }
    });
    let total = WRITERS * BATCHES * PER;
    let ids: Vec<i64> = seen.iter().map(|s| s.0).collect();
    let uniq: BTreeSet<i64> = ids.iter().cloned().collect();
    let strictly_up = ids.windows(2).all(|w| w[0] < w[1]);
    let keys: BTreeSet<(i64, i64)> = seen.iter().map(|s| (s.1, s.2)).collect();
    let all = keys.len() == total;
    let gapless = uniq.iter().cloned().eq(1..=total as i64);
    let ok = ids.len() == total && uniq.len() == total && strictly_up && all && gapless;
    say(format!(
        "A5 {} appended={total} seen={} distinct_ids={} strictly_increasing={strictly_up} every_appended_row_seen={all} ids_1_to_n_gapless={gapless} secs={:.1}",
        if ok { "PASS" } else { "FAIL" },
        ids.len(),
        uniq.len(),
        t.elapsed().as_secs_f64()
    ));
    ok
}

fn a6<C: Conn>(c: &mut C, sp: &str) -> bool {
    let mut ok = true;
    let scans0 = c.table_scans(TENANT, sp);
    let reads0 = c.index_reads(TENANT, sp);
    for (what, page) in [
        (
            "unindexed field (kind)",
            "from: items, fields: [id, kind], order_by: [{field: kind}], limit: 5",
        ),
        (
            "unindexed field (note)",
            "from: items, fields: [id, note], order_by: [{field: note}], limit: 5",
        ),
        (
            "two non-key-aligned fields (val, kind)",
            "from: items, fields: [id, val, kind], order_by: [{field: val}, {field: kind}], limit: 5",
        ),
        (
            "mixed directions (val asc, id desc)",
            "from: items, fields: [id, val], order_by: [{field: val}, {field: id, desc: true}], limit: 5",
        ),
        (
            "id before another field",
            "from: items, fields: [id, val], order_by: [{field: id}, {field: val}], limit: 5",
        ),
        (
            "key suffix without its leading column bound (seq alone)",
            "from: items, fields: [id, account, seq], order_by: [{field: seq}], limit: 5",
        ),
    ] {
        let t = Instant::now();
        let r = try_run(c, sp, &format!("statements:\n  - page: {{{page}}}\n"));
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        let code = match &r {
            Err(Error::UnservableOrder(_)) => "unservable_order",
            Err(Error::Invalid(_)) => "invalid",
            Err(_) => "other error",
            Ok(_) => "SERVED",
        };
        let pass = matches!(r, Err(Error::UnservableOrder(_)));
        ok &= pass;
        say(format!(
            "A6 {} {what}: {code} in {ms:.2} ms",
            if pass { "PASS" } else { "FAIL" }
        ));
    }
    let scans = c.table_scans(TENANT, sp) - scans0;
    let reads = c.index_reads(TENANT, sp).zip(reads0).map(|(a, b)| a - b);
    let clean = scans == 0 && reads.is_none_or(|r| r == 0);
    ok &= clean;
    say(format!(
        "A6 {} table_scans_during_refusals={scans} index_reads_during_refusals={reads:?}",
        if clean { "PASS" } else { "FAIL" }
    ));
    // Case 7: the order by seq under an equality on account is the key's tail
    // after its leading column, so it is served by the key index, not refused.
    {
        let t = Instant::now();
        let r = try_run(
            c,
            sp,
            "statements:\n  - page: {from: items, where: {eq: [account, a0001]}, fields: [id, seq], order_by: [{field: seq}], limit: 5}\n",
        );
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        let seqs: Vec<i64> = r
            .as_ref()
            .ok()
            .map(|r| {
                r.results[0]["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|x| x["seq"].as_i64().unwrap())
                    .collect()
            })
            .unwrap_or_default();
        let pass = r.is_ok() && seqs.len() == 5 && seqs.windows(2).all(|w| w[0] < w[1]);
        ok &= pass;
        say(format!(
            "A6 {} case 7 order by seq under an equality on account is served (key tail after an equated leading column): seqs={seqs:?} in {ms:.2} ms",
            if pass { "PASS" } else { "FAIL" }
        ));
    }
    ok
}

/// Depth independence at the full size: for each order, upward and downward,
/// and for a leading-equality prefix, a page at depth 0, in the middle and at
/// the end returns the rows that follow the position and reads about a
/// page's worth of index entries and takes a time that does not grow with the
/// depth. Not asserted for engines that report no read counts beyond the
/// rows and the time. Run through each backend's `#[ignore]` test
/// `page_cost_is_independent_of_depth_at_one_million_rows`.
pub fn depth_independence<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("accept-depth");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    seed(&mut c, &sp);
    let total = rows_total();
    let mut failures = vec![];
    let mut check = |what: String, costs: Vec<Cost>, ok_rows: bool| {
        let ms: Vec<f64> = costs.iter().map(|c| c.ms).collect();
        let (mx, mn) = (
            ms.iter().cloned().fold(0.0, f64::max),
            ms.iter().cloned().fold(f64::MAX, f64::min),
        );
        let reads: Vec<i64> = costs.iter().filter_map(|c| c.reads).collect();
        say(format!(
            "DEPTH {what}: median_ms={ms:.3?} index_reads={reads:?} rows_ok={ok_rows}"
        ));
        if !ok_rows {
            failures.push(format!("{what}: wrong rows"));
        }
        if let Some(r) = reads.iter().find(|r| **r > 3 * SIZE as i64) {
            failures.push(format!("{what}: a page read {r} index entries"));
        }
        if mx > 5.0 * mn.max(1.0) {
            failures.push(format!("{what}: time {ms:?} grows with depth"));
        }
    };
    for order in [Order::Key, Order::Id, Order::Val] {
        for desc in [false, true] {
            let mut exp = order.expected(total);
            if desc {
                exp.reverse();
            }
            let head = if desc {
                order.head_desc()
            } else {
                order.head()
            };
            let mut costs = vec![];
            let mut ok = true;
            for depth in [0, total / 2, total - SIZE] {
                let after = (depth > 0).then(|| exp[depth - 1].0.clone());
                let (cost, rows) = measure(&mut c, &sp, &page_doc(head, &after, SIZE), 9);
                let want: Vec<i64> = exp[depth..(depth + SIZE).min(total)]
                    .iter()
                    .map(|x| x.1)
                    .collect();
                let got: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
                ok &= got == want;
                costs.push(cost);
            }
            check(format!("order={} desc={desc}", order.name()), costs, ok);
        }
    }
    // A leading equality: one account's rows, ascending and descending.
    let n = per_account();
    for desc in [false, true] {
        let dir = if desc { ", desc: true" } else { "" };
        let head = format!(
            "from: items, where: {{eq: [account, a0050]}}, fields: [account, seq], order_by: [{{field: seq{dir}}}]"
        );
        let mut costs = vec![];
        let mut ok = true;
        for start in [0, n / 2, n - SIZE.min(n)] {
            let after = (start > 0).then(|| {
                let last = if desc { n - start } else { start - 1 };
                vec![json!(last as i64)]
            });
            let (cost, rows) = measure(&mut c, &sp, &page_doc(&head, &after, SIZE), 9);
            let first = if desc { n - 1 - start } else { start };
            ok &= rows
                .first()
                .is_some_and(|r| r["seq"].as_i64() == Some(first as i64))
                && rows.len() == SIZE.min(n - start);
            costs.push(cost);
        }
        check(format!("eq-account prefix desc={desc}"), costs, ok);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The walk-only process: the space was seeded by an earlier `seed` run.
pub fn walk_only() -> bool {
    std::env::var_os("FIREWEED_ACCEPT_WALK_ONLY").is_some()
}

pub fn run<E: Harness>(e: &E) {
    let cases: Vec<String> = std::env::var("FIREWEED_ACCEPT")
        .unwrap_or_else(|_| "a1".into())
        .split(',')
        .map(str::to_owned)
        .collect();
    let want = |k: &str| cases.iter().any(|c| c == k);
    let mut c = e.connect();
    let split = walk_only() || cases == ["seed"];
    // A split run finds the space by a fixed name.
    let sp = if split {
        "accept-split".to_owned()
    } else {
        space("accept")
    };
    if !walk_only() {
        let s: Schema = from_yaml(SCHEMA).unwrap();
        c.apply_schema(TENANT, &sp, &s, None).unwrap();
        seed(&mut c, &sp);
    }
    let mut ok = true;
    if want("a1") {
        ok &= a1(&mut c, &sp);
    }
    if want("a2") {
        ok &= a2(&mut c, &sp);
        selective(&mut c, &sp);
    }
    if want("rest") {
        ok &= a6(&mut c, &sp);
        ok &= a4(&mut c, &sp);
        ok &= a5(&mut c, &sp, e);
        ok &= a3(&mut c, &sp);
    }
    assert!(ok, "an acceptance case failed");
}
