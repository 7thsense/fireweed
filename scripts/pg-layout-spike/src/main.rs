//! pg-layout-spike: measures ADR-025 open question 31.
//!
//! Layout A: every space gets its own tables, in its own PostgreSQL schema
//! (`s<id>`). Layout B: spaces on one schema version share tables (schema
//! `b`) with the space id leading every key and index.
//!
//! Each layout lives in its own database (`layout_a`, `layout_b`), so
//! catalog and statistics numbers do not mix.
//!
//! Commands (all take `--layout a|b`; `--url` overrides the server URL):
//!   setup    --spaces N [--threads 12]           create spaces 1..N and seed them
//!   create   --count K [--big]                   create K more spaces one at a time (timed)
//!   retire   --count K | --space ID  --mode drop|delete|batched [--vacuum]
//!   run      --secs S --threads T --prep cache|none [--churn-ms X --retire-mode M] --out F
//!   stats    [--bloat] --out F
//!   plancost --spaces N --prep cache|none --out F
//!   wq-setup / wq-run: one workflow's queue under ADR-025 D50 (see wq.rs)

mod sql;
mod wq;

use postgres::error::SqlState;
use postgres::types::{ToSql, Type};
use postgres::{Client, GenericClient, IsolationLevel, NoTls, Row, Statement, Transaction};
use sql::*;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------- args

struct Args(HashMap<String, String>);
impl Args {
    fn parse() -> (String, Args) {
        let mut it = std::env::args().skip(1);
        let cmd = it.next().expect("command");
        let mut m = HashMap::new();
        let v: Vec<String> = it.collect();
        let mut i = 0;
        while i < v.len() {
            let k = v[i].trim_start_matches("--").to_string();
            if i + 1 < v.len() && !v[i + 1].starts_with("--") {
                m.insert(k, v[i + 1].clone());
                i += 2;
            } else {
                m.insert(k, "true".into());
                i += 1;
            }
        }
        (cmd, Args(m))
    }
    fn s(&self, k: &str, d: &str) -> String {
        self.0.get(k).cloned().unwrap_or_else(|| d.to_string())
    }
    fn n(&self, k: &str, d: i64) -> i64 {
        self.0.get(k).map(|v| v.parse().unwrap()).unwrap_or(d)
    }
    fn has(&self, k: &str) -> bool {
        self.0.contains_key(k)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn base_url(a: &Args) -> String {
    a.s("url", "postgres://postgres:fw@127.0.0.1:55440")
}
fn db_url(a: &Args, layout: Layout) -> String {
    format!("{}/layout_{}", base_url(a), layout.name())
}
fn connect(url: &str) -> Client {
    Client::connect(url, NoTls).unwrap_or_else(|e| panic!("connect {url}: {e}"))
}

// ---------------------------------------------------------------- statement execution

#[derive(Clone, Copy, PartialEq)]
enum Prep {
    /// Prepare each distinct statement once per connection and keep it
    /// (unbounded cache). In layout A that is one statement per space.
    Cache,
    /// Parse and plan every execution (unnamed statement, one round trip).
    /// Stands in for a bounded LRU cache that misses.
    None,
}

struct Ctx {
    layout: Layout,
    prep: Prep,
    rendered: HashMap<(i32, usize), Rendered>,
    stmts: HashMap<(i32, usize), Statement>,
}

impl Ctx {
    fn new(layout: Layout, prep: Prep) -> Ctx {
        Ctx {
            layout,
            prep,
            rendered: HashMap::new(),
            stmts: HashMap::new(),
        }
    }
    fn key(&self, sid: i32, id: usize) -> (i32, usize) {
        (if self.layout == Layout::B { -1 } else { sid }, id)
    }
    fn forget(&mut self, sid: i32) {
        self.rendered.retain(|k, _| k.0 != sid);
        self.stmts.retain(|k, _| k.0 != sid);
    }
}

type P<'a> = [(&'a str, &'a (dyn ToSql + Sync))];

fn lookup<'a>(p: &P<'a>, n: &str) -> &'a (dyn ToSql + Sync) {
    p.iter()
        .find(|(k, _)| *k == n)
        .map(|(_, v)| *v)
        .unwrap_or_else(|| panic!("missing param {n}"))
}

fn q<C: GenericClient>(
    c: &mut C,
    cx: &mut Ctx,
    tpl: &'static str,
    sid: i32,
    p: &P,
) -> Result<Vec<Row>, postgres::Error> {
    let id = stmt_id(tpl);
    let k = cx.key(sid, id);
    let layout = cx.layout;
    let r = cx
        .rendered
        .entry(k)
        .or_insert_with(|| render(tpl, layout, sid));
    let vals: Vec<&(dyn ToSql + Sync)> = r.names.iter().map(|n| lookup(p, n)).collect();
    match cx.prep {
        Prep::Cache => {
            let st = match cx.stmts.get(&k) {
                Some(s) => s.clone(),
                None => {
                    let types: Vec<Type> = r.names.iter().map(|n| param_type(n)).collect();
                    let s = c.prepare_typed(&r.sql, &types)?;
                    cx.stmts.insert(k, s.clone());
                    s
                }
            };
            c.query(&st, &vals)
        }
        Prep::None => {
            let typed: Vec<(&(dyn ToSql + Sync), Type)> = r
                .names
                .iter()
                .zip(vals.iter())
                .map(|(n, v)| (*v, param_type(n)))
                .collect();
            c.query_typed(&r.sql, &typed)
        }
    }
}

fn retryable(e: &postgres::Error) -> bool {
    matches!(e.code(), Some(c) if *c == SqlState::T_R_SERIALIZATION_FAILURE || *c == SqlState::T_R_DEADLOCK_DETECTED)
}
fn stale_space(e: &postgres::Error) -> bool {
    matches!(e.code(), Some(c) if *c == SqlState::UNDEFINED_TABLE || *c == SqlState::INVALID_SCHEMA_NAME)
}

// ---------------------------------------------------------------- recording

const OPS: &[&str] = &[
    "claim_instances",
    "claim_instances_empty",
    "commit_start",
    "commit_receipt",
    "commit_complete",
    "claim_effects",
    "claim_effects_empty",
    "commit_effect",
    "admit",
    "retention",
    "first_touch_claim",
    "retire_space",
    "create_space",
    "seed_space",
];
const OP_CLAIM_I: u8 = 0;
const OP_CLAIM_I_EMPTY: u8 = 1;
const OP_START: u8 = 2;
const OP_MID: u8 = 3;
const OP_DONE: u8 = 4;
const OP_CLAIM_E: u8 = 5;
const OP_CLAIM_E_EMPTY: u8 = 6;
const OP_EFFECT: u8 = 7;
const OP_ADMIT: u8 = 8;
const OP_RETENTION: u8 = 9;
const OP_FIRST: u8 = 10;
const OP_RETIRE: u8 = 11;
const OP_CREATE: u8 = 12;
const OP_SEED: u8 = 13;

#[derive(Default)]
struct Rec {
    lat: Vec<(u8, u32, u32)>, // (op, ms since run start, µs)
    retries: u64,
    gaveup: u64,
    fenced: u64,
    stale: u64,
    errors: u64,
    completed: u64,
    last_error: Option<String>,
    reasons: HashMap<String, u64>,
}

impl Rec {
    fn reason(&mut self, e: &postgres::Error) {
        let k = match e.as_db_error() {
            Some(d) => format!("{} | {}", d.message(), d.detail().unwrap_or("")),
            None => e.to_string(),
        };
        *self.reasons.entry(k).or_insert(0) += 1;
    }
    fn add(&mut self, op: u8, start: Instant, t0: Instant) {
        let us = start.elapsed().as_micros() as u32;
        let at = start.duration_since(t0).as_millis() as u32;
        self.lat.push((op, at, us));
    }
}

fn pct(v: &mut [u32], p: f64) -> u32 {
    if v.is_empty() {
        return 0;
    }
    let i = ((v.len() as f64 - 1.0) * p).round() as usize;
    v[i]
}

fn summarize(lat: &[(u8, u32, u32)], op: u8) -> String {
    let mut v: Vec<u32> = lat.iter().filter(|r| r.0 == op).map(|r| r.2).collect();
    v.sort_unstable();
    let n = v.len();
    let mean = if n > 0 {
        v.iter().map(|x| *x as u64).sum::<u64>() / n as u64
    } else {
        0
    };
    format!(
        "{{\"n\":{n},\"mean_us\":{mean},\"p50_us\":{},\"p90_us\":{},\"p99_us\":{},\"p999_us\":{},\"max_us\":{}}}",
        pct(&mut v, 0.5), pct(&mut v, 0.9), pct(&mut v, 0.99), pct(&mut v, 0.999), v.last().copied().unwrap_or(0)
    )
}

// ---------------------------------------------------------------- spaces

struct Sizes {
    live: i64,
    done: i64,
    eff: i64,
    tl: i64,
    req: i64,
    idem: i64,
}
const STD: Sizes = Sizes {
    live: 300,
    done: 700,
    eff: 300,
    tl: 3100,
    req: 2000,
    idem: 300,
};
/// A retiring Snorri shard at the inventory's ceiling: 125,000 recipients,
/// four timeline rows each, recent request records and idempotency rows.
const BIG: Sizes = Sizes {
    live: 0,
    done: 125_000,
    eff: 125_000,
    tl: 500_000,
    req: 50_000,
    idem: 10_000,
};

fn ensure_db(a: &Args, layout: Layout) {
    let mut c = connect(&format!("{}/layout", base_url(a)));
    let name = format!("layout_{}", layout.name());
    let exists = !c
        .query("SELECT 1 FROM pg_database WHERE datname = $1", &[&name])
        .unwrap()
        .is_empty();
    if !exists {
        c.batch_execute(&format!("CREATE DATABASE {name}")).unwrap();
    }
    let mut d = connect(&db_url(a, layout));
    d.batch_execute(
        "CREATE EXTENSION IF NOT EXISTS btree_gin; CREATE EXTENSION IF NOT EXISTS pgstattuple;
         CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
         CREATE TABLE IF NOT EXISTS fw_space (space_id int PRIMARY KEY, state text NOT NULL,
           created_at timestamptz NOT NULL DEFAULT clock_timestamp(), retired_at timestamptz)",
    )
    .unwrap();
    if layout == Layout::B {
        let has = !d
            .query("SELECT 1 FROM pg_namespace WHERE nspname = 'b'", &[])
            .unwrap()
            .is_empty();
        if !has {
            d.batch_execute("CREATE SCHEMA b").unwrap();
            d.batch_execute(&render(SPACE_DDL, Layout::B, 0).sql)
                .unwrap();
        }
    }
}

/// Creates one space: in A its schema and tables, in both its registry
/// row and control rows. One transaction. Returns the transaction time.
fn create_space(c: &mut Client, layout: Layout, sid: i32, sz: &Sizes, state: &str) -> Duration {
    let start = Instant::now();
    let mut tx = c.transaction().unwrap();
    if layout == Layout::A {
        tx.batch_execute(&format!("CREATE SCHEMA s{sid}")).unwrap();
        tx.batch_execute(&render(SPACE_DDL, Layout::A, sid).sql)
            .unwrap();
    }
    let r = render(SPACE_ROWS, layout, sid);
    let vals: Vec<&(dyn ToSql + Sync)> = r
        .names
        .iter()
        .map(|_| &sid as &(dyn ToSql + Sync))
        .collect();
    tx.execute(r.sql.trim().trim_end_matches(';'), &vals)
        .unwrap();
    let r = render(SEQ_ROW, layout, sid);
    let tl = sz.tl;
    let vals: Vec<&(dyn ToSql + Sync)> = r
        .names
        .iter()
        .map(|n| {
            if n == "sid" {
                &sid as &(dyn ToSql + Sync)
            } else {
                &tl as &(dyn ToSql + Sync)
            }
        })
        .collect();
    tx.execute(r.sql.as_str(), &vals).unwrap();
    tx.execute(
        "INSERT INTO fw_space (space_id, state) VALUES ($1, $2)",
        &[&sid, &state],
    )
    .unwrap();
    tx.commit().unwrap();
    start.elapsed()
}

fn seed_space(c: &mut Client, layout: Layout, sid: i32, sz: &Sizes, now: i64) -> Duration {
    let start = Instant::now();
    let mut tx = c.transaction().unwrap();
    for tpl in SEED {
        let r = render(tpl, layout, sid);
        let vals: Vec<Box<dyn ToSql + Sync>> = r
            .names
            .iter()
            .map(|n| -> Box<dyn ToSql + Sync> {
                match n.as_str() {
                    "sid" => Box::new(sid),
                    "now" => Box::new(now),
                    "live" => Box::new(sz.live),
                    "done" => Box::new(sz.done),
                    "eff" => Box::new(sz.eff),
                    "tl" => Box::new(sz.tl),
                    "req" => Box::new(sz.req),
                    "idem" => Box::new(sz.idem),
                    x => panic!("seed param {x}"),
                }
            })
            .collect();
        let refs: Vec<&(dyn ToSql + Sync)> = vals.iter().map(|b| b.as_ref()).collect();
        let types: Vec<Type> = r.names.iter().map(|n| param_type(n)).collect();
        let st = tx.prepare_typed(&r.sql, &types).unwrap();
        tx.execute(&st, &refs).unwrap();
    }
    tx.commit().unwrap();
    start.elapsed()
}

fn wal_lsn(c: &mut Client) -> String {
    c.query_one("SELECT pg_current_wal_lsn()::text", &[])
        .unwrap()
        .get(0)
}
fn wal_since(c: &mut Client, lsn: &str) -> i64 {
    c.query_one(
        "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::text::pg_lsn)::int8",
        &[&lsn],
    )
    .unwrap()
    .get(0)
}

/// Retires one space. A: DROP SCHEMA … CASCADE. B: DELETE by space id,
/// either one transaction for the whole space (`delete`) or 5,000-row
/// batches per transaction (`batched`).
fn retire_space(
    c: &mut Client,
    layout: Layout,
    sid: i32,
    mode: &str,
) -> Result<(), postgres::Error> {
    c.execute(
        "UPDATE fw_space SET state = 'retired', retired_at = clock_timestamp() WHERE space_id = $1",
        &[&sid],
    )?;
    match (layout, mode) {
        (Layout::A, _) => {
            c.batch_execute(&format!("DROP SCHEMA s{sid} CASCADE"))?;
        }
        (Layout::B, "delete") => {
            let mut tx = c.transaction()?;
            for t in TABLES {
                tx.execute(&format!("DELETE FROM b.{t} WHERE space_id = $1"), &[&sid])?;
            }
            tx.commit()?;
        }
        (Layout::B, "batched") => {
            for t in TABLES {
                loop {
                    let n = c.execute(
                        &format!(
                            "DELETE FROM b.{t} WHERE ctid = ANY (ARRAY(SELECT ctid FROM b.{t} WHERE space_id = $1 LIMIT 5000))"
                        ),
                        &[&sid],
                    )?;
                    if n == 0 {
                        break;
                    }
                }
            }
        }
        _ => panic!("retire mode {mode}"),
    }
    Ok(())
}

fn live_spaces(c: &mut Client) -> Vec<i32> {
    c.query(
        "SELECT space_id FROM fw_space WHERE state = 'live' ORDER BY space_id",
        &[],
    )
    .unwrap()
    .iter()
    .map(|r| r.get(0))
    .collect()
}
fn max_space(c: &mut Client) -> i32 {
    c.query_one("SELECT coalesce(max(space_id), 0) FROM fw_space", &[])
        .unwrap()
        .get(0)
}

// ---------------------------------------------------------------- stats

fn layout_filter(layout: Layout) -> &'static str {
    match layout {
        Layout::A => r"n.nspname ~ '^s[0-9]+$'",
        Layout::B => "n.nspname = 'b'",
    }
}

/// Runs a grouped statistics query over the layout's relations and sums the
/// result by key. `{F}` in the query is the relation filter. In layout A the
/// query runs in 16 chunks of schemas, each its own transaction:
/// `pg_relation_size` and `pgstatindex` lock every relation they read, and
/// the shared lock table cannot hold all of layout A's relations at once.
/// Key columns come first and are text; the rest are float8.
fn chunked(c: &mut Client, layout: Layout, tpl: &str, keys: usize) -> Vec<(Vec<String>, Vec<f64>)> {
    let filters: Vec<String> = match layout {
        Layout::B => vec!["n.nspname = 'b'".into()],
        Layout::A => (0..16)
            .map(|k| format!("CASE WHEN n.nspname ~ '^s[0-9]+$' THEN substring(n.nspname from 2)::int % 16 = {k} ELSE false END"))
            .collect(),
    };
    let mut acc: Vec<(Vec<String>, Vec<f64>)> = Vec::new();
    for f in filters {
        for r in c.query(&tpl.replace("{F}", &f), &[]).unwrap() {
            let k: Vec<String> = (0..keys).map(|i| r.get::<_, String>(i)).collect();
            let v: Vec<f64> = (keys..r.len())
                .map(|i| r.get::<_, Option<f64>>(i).unwrap_or(0.0))
                .collect();
            match acc.iter_mut().find(|(kk, _)| *kk == k) {
                Some((_, vv)) => vv.iter_mut().zip(v).for_each(|(a, b)| *a += b),
                None => acc.push((k, v)),
            }
        }
    }
    acc.sort_by(|a, b| a.0.cmp(&b.0));
    acc
}

fn i64s(r: &Row, i: usize) -> i64 {
    r.get::<_, Option<i64>>(i).unwrap_or(0)
}
fn f64s(r: &Row, i: usize) -> f64 {
    r.get::<_, Option<f64>>(i).unwrap_or(0.0)
}

/// A cheap sample: table statistics, WAL, and relation sizes.
fn sample(c: &mut Client, layout: Layout, sizes: bool) -> String {
    let f = layout_filter(layout);
    let st = c
        .query_one(
            &format!(
                "SELECT sum(n_live_tup)::int8, sum(n_dead_tup)::int8, sum(autovacuum_count)::int8,
                    sum(autoanalyze_count)::int8, sum(total_autovacuum_time)::float8, sum(total_autoanalyze_time)::float8,
                    sum(vacuum_count)::int8, sum(total_vacuum_time)::float8, sum(n_tup_upd)::int8, sum(n_tup_hot_upd)::int8,
                    count(*)::int8
                 FROM pg_stat_all_tables s JOIN pg_namespace n ON n.nspname = s.schemaname WHERE {f}"
            ),
            &[],
        )
        .unwrap();
    let cat = c
        .query_one(
            "SELECT sum(n_live_tup)::int8, sum(n_dead_tup)::int8, sum(autovacuum_count)::int8,
                sum(total_autovacuum_time)::float8, sum(vacuum_count)::int8
             FROM pg_stat_sys_tables WHERE schemaname = 'pg_catalog'",
            &[],
        )
        .unwrap();
    let wal = c
        .query_one(
            "SELECT wal_bytes::int8, wal_fpi::int8, wal_records::int8 FROM pg_stat_wal",
            &[],
        )
        .unwrap();
    let db = c
        .query_one(
            "SELECT xact_commit::int8, xact_rollback::int8, blks_read::int8, blks_hit::int8, deadlocks::int8
             FROM pg_stat_database WHERE datname = current_database()",
            &[],
        )
        .unwrap();
    let mut s = String::new();
    write!(
        s,
        "{{\"at_ms\":{},\"live_tup\":{},\"dead_tup\":{},\"autovacuum_count\":{},\"autoanalyze_count\":{},\
         \"autovacuum_ms\":{:.0},\"autoanalyze_ms\":{:.0},\"vacuum_count\":{},\"vacuum_ms\":{:.0},\"tup_upd\":{},\"tup_hot_upd\":{},\
         \"user_tables\":{},\"cat_live_tup\":{},\"cat_dead_tup\":{},\"cat_autovacuum_count\":{},\"cat_autovacuum_ms\":{:.0},\
         \"cat_vacuum_count\":{},\"wal_bytes\":{},\"wal_fpi\":{},\"wal_records\":{},\"xact_commit\":{},\"xact_rollback\":{},\
         \"blks_read\":{},\"blks_hit\":{},\"deadlocks\":{}",
        now_ms(),
        i64s(&st, 0), i64s(&st, 1), i64s(&st, 2), i64s(&st, 3), f64s(&st, 4), f64s(&st, 5), i64s(&st, 6), f64s(&st, 7),
        i64s(&st, 8), i64s(&st, 9), i64s(&st, 10),
        i64s(&cat, 0), i64s(&cat, 1), i64s(&cat, 2), f64s(&cat, 3), i64s(&cat, 4),
        i64s(&wal, 0), i64s(&wal, 1), i64s(&wal, 2),
        i64s(&db, 0), i64s(&db, 1), i64s(&db, 2), i64s(&db, 3), i64s(&db, 4)
    )
    .unwrap();
    if sizes {
        let r = chunked(
            c,
            layout,
            "SELECT (sum(pg_relation_size(c.oid)) FILTER (WHERE c.relkind = 'r'))::float8,
                (sum(pg_relation_size(c.oid)) FILTER (WHERE c.relkind = 'i'))::float8,
                (sum(pg_total_relation_size(c.oid)) FILTER (WHERE c.relkind = 'r'))::float8
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE {F}",
            0,
        );
        let v = r
            .first()
            .map(|x| x.1.clone())
            .unwrap_or_else(|| vec![0.0; 3]);
        write!(
            s,
            ",\"heap_bytes\":{:.0},\"index_bytes\":{:.0},\"total_bytes\":{:.0}",
            v[0], v[1], v[2]
        )
        .unwrap();
    }
    s.push('}');
    s
}

/// Full statistics: per-relation sizes, catalog size, optional index
/// density (pgstatindex) and heap bloat (pgstattuple_approx).
fn full_stats(c: &mut Client, layout: Layout, bloat: bool) -> String {
    let mut s = String::from("{");
    write!(
        s,
        "\"layout\":\"{}\",\"sample\":{}",
        layout.name(),
        sample(c, layout, true)
    )
    .unwrap();
    let live: i64 = c
        .query_one("SELECT count(*) FROM fw_space WHERE state = 'live'", &[])
        .unwrap()
        .get(0);
    write!(s, ",\"live_spaces\":{live}").unwrap();
    // Relations by name (summed over schemas in layout A).
    s.push_str(",\"relations\":{");
    let rows = chunked(
        c,
        layout,
        "SELECT c.relname::text, c.relkind::text, count(*)::float8, sum(pg_relation_size(c.oid))::float8,
            sum(c.reltuples)::float8
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE {F} GROUP BY 1, 2",
        2,
    );
    for (i, (k, v)) in rows.iter().enumerate() {
        write!(
            s,
            "{}\"{}\":{{\"kind\":\"{}\",\"count\":{:.0},\"bytes\":{:.0},\"reltuples\":{:.0}}}",
            if i > 0 { "," } else { "" },
            k[0],
            k[1],
            v[0],
            v[1],
            v[2]
        )
        .unwrap();
    }
    s.push('}');
    // Catalog.
    let cat = c
        .query_one(
            "SELECT (SELECT count(*) FROM pg_class)::int8, (SELECT count(*) FROM pg_attribute)::int8,
                (SELECT count(*) FROM pg_depend)::int8, (SELECT count(*) FROM pg_type)::int8,
                (SELECT sum(pg_total_relation_size(c.oid)) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                  WHERE n.nspname = 'pg_catalog' AND c.relkind = 'r')::int8,
                pg_database_size(current_database())::int8",
            &[],
        )
        .unwrap();
    write!(
        s,
        ",\"catalog\":{{\"pg_class\":{},\"pg_attribute\":{},\"pg_depend\":{},\"pg_type\":{},\"catalog_bytes\":{},\"database_bytes\":{}}}",
        i64s(&cat, 0), i64s(&cat, 1), i64s(&cat, 2), i64s(&cat, 3), i64s(&cat, 4), i64s(&cat, 5)
    )
    .unwrap();
    if bloat {
        let t = Instant::now();
        s.push_str(",\"btree\":{");
        let rows = chunked(
            c,
            layout,
            "SELECT c.relname::text, sum(x.leaf_pages)::float8, sum(x.empty_pages)::float8, sum(x.deleted_pages)::float8,
                sum(x.avg_leaf_density * x.leaf_pages)::float8, sum(x.index_size)::float8
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             JOIN pg_am am ON am.oid = c.relam AND am.amname = 'btree'
             CROSS JOIN LATERAL pgstatindex(c.oid) x
             WHERE {F} AND c.relkind = 'i' GROUP BY 1",
            1,
        );
        for (i, (k, v)) in rows.iter().enumerate() {
            write!(
                s,
                "{}\"{}\":{{\"leaf_pages\":{:.0},\"empty_pages\":{:.0},\"deleted_pages\":{:.0},\"avg_leaf_density\":{:.1},\"bytes\":{:.0}}}",
                if i > 0 { "," } else { "" },
                k[0], v[0], v[1], v[2], if v[0] > 0.0 { v[3] / v[0] } else { 0.0 }, v[4]
            )
            .unwrap();
        }
        s.push('}');
        s.push_str(",\"heap\":{");
        let rows = chunked(
            c,
            layout,
            "SELECT c.relname::text, sum(x.table_len)::float8, sum(x.dead_tuple_len)::float8,
                sum(x.approx_free_space)::float8, sum(x.approx_tuple_len)::float8
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             CROSS JOIN LATERAL pgstattuple_approx(c.oid) x
             WHERE {F} AND c.relkind = 'r' GROUP BY 1",
            1,
        );
        for (i, (k, v)) in rows.iter().enumerate() {
            write!(
                s,
                "{}\"{}\":{{\"table_len\":{:.0},\"dead_tuple_len\":{:.0},\"free_space\":{:.0},\"tuple_len\":{:.0}}}",
                if i > 0 { "," } else { "" },
                k[0], v[0], v[1], v[2], v[3]
            )
            .unwrap();
        }
        s.push('}');
        write!(s, ",\"bloat_scan_ms\":{}", t.elapsed().as_millis()).unwrap();
    }
    s.push('}');
    s
}

/// This backend's memory: total, the relation/catalog cache context, and
/// cached plans (prepared statements).
fn backend_memory(c: &mut Client) -> String {
    let r = c
        .query_one(
            "SELECT sum(total_bytes)::int8,
                sum(total_bytes) FILTER (WHERE name = 'CacheMemoryContext')::int8,
                sum(total_bytes) FILTER (WHERE name IN ('index info', 'relation rules', 'partition descriptor', 'RelCache hash table entries', 'Relcache by OID'))::int8,
                sum(total_bytes) FILTER (WHERE name IN ('CachedPlan', 'CachedPlanSource', 'CachedPlanQuery'))::int8,
                count(*) FILTER (WHERE name = 'CachedPlanSource')::int8,
                count(*) FILTER (WHERE name = 'CachedPlan')::int8,
                count(*) FILTER (WHERE name = 'index info')::int8
             FROM pg_backend_memory_contexts",
            &[],
        )
        .unwrap();
    format!(
        "{{\"total\":{},\"cache_ctx\":{},\"relcache_extra\":{},\"plans\":{},\"plan_sources\":{},\"plans_n\":{},\"index_info\":{}}}",
        i64s(&r, 0), i64s(&r, 1), i64s(&r, 2), i64s(&r, 3), i64s(&r, 4), i64s(&r, 5), i64s(&r, 6)
    )
}

// ---------------------------------------------------------------- workload

struct Shared {
    spaces: RwLock<Vec<i32>>,
    stop: AtomicBool,
    t0: Instant,
}

struct Worker {
    id: usize,
    client: Client,
    cx: Ctx,
    rec: Rec,
    rng: u64,
    pending_admit: i64,
    touched: HashSet<i32>,
    pad: String,
    intent: String,
    counter: u64,
    /// Distinguishes this run's admission keys from earlier runs'.
    run_id: i64,
}

impl Worker {
    fn rand(&mut self) -> u64 {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng
    }

    /// Runs one closure as a transaction with retries on serialization
    /// failure. The closure returns false to roll back (fenced).
    fn txn<F>(&mut self, ser: bool, mut f: F) -> Result<bool, postgres::Error>
    where
        F: FnMut(&mut Transaction, &mut Ctx) -> Result<bool, postgres::Error>,
    {
        for _ in 0..8 {
            let iso = if ser {
                IsolationLevel::Serializable
            } else {
                IsolationLevel::ReadCommitted
            };
            let mut tx = self
                .client
                .build_transaction()
                .isolation_level(iso)
                .start()?;
            match f(&mut tx, &mut self.cx) {
                Ok(true) => match tx.commit() {
                    Ok(()) => return Ok(true),
                    Err(e) if retryable(&e) => {
                        self.rec.retries += 1;
                        self.rec.reason(&e);
                        continue;
                    }
                    Err(e) => return Err(e),
                },
                Ok(false) => {
                    tx.rollback()?;
                    self.rec.fenced += 1;
                    return Ok(false);
                }
                Err(e) if retryable(&e) => {
                    drop(tx);
                    self.rec.retries += 1;
                    self.rec.reason(&e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        self.rec.gaveup += 1;
        Ok(false)
    }

    fn timeline(
        tx: &mut Transaction,
        cx: &mut Ctx,
        sid: i32,
        ids: &[i64],
        kind: i32,
        t: i64,
    ) -> Result<(), postgres::Error> {
        let c = ids.len() as i64;
        let last: i64 = q(tx, cx, SEQ_NEXT, sid, &[("sid", &sid), ("c", &c)])?[0].get(0);
        let base = last - c;
        let ids = ids.to_vec();
        q(
            tx,
            cx,
            TL_INS,
            sid,
            &[
                ("sid", &sid),
                ("base", &base),
                ("kind", &kind),
                ("t", &t),
                ("ids", &ids),
            ],
        )?;
        Ok(())
    }

    fn claim(
        &mut self,
        sid: i32,
        effects: bool,
    ) -> Result<Vec<(i64, i64, i32, String)>, postgres::Error> {
        let mut out = Vec::new();
        let w = format!("w{}", self.id);
        let start = Instant::now();
        let first = self.touched.insert(sid);
        let ok = self.txn(false, |tx, cx| {
            out.clear();
            let t = now_ms();
            let qn = if effects { "effects" } else { "instances" };
            q(tx, cx, LOCK_QS, sid, &[("sid", &sid), ("q", &qn)])?;
            let n: i32 = 8;
            let lease: i64 = 30_000;
            let p: &P = &[
                ("sid", &sid),
                ("t", &t),
                ("lease", &lease),
                ("w", &w),
                ("n", &n),
            ];
            if effects {
                for r in q(tx, cx, CLAIM_EFFECTS, sid, p)? {
                    out.push((r.get(0), r.get(1), 0, r.get(2)));
                }
            } else {
                for r in q(tx, cx, CLAIM_INSTANCES, sid, p)? {
                    out.push((r.get(0), r.get(1), r.get(2), r.get(3)));
                }
            }
            Ok(true)
        })?;
        let _ = ok;
        let t0 = SHARED_T0.with(|x| *x.borrow());
        let op = match (first, effects, out.is_empty()) {
            (true, false, _) => OP_FIRST,
            (_, false, false) => OP_CLAIM_I,
            (_, false, true) => OP_CLAIM_I_EMPTY,
            (_, true, false) => OP_CLAIM_E,
            (_, true, true) => OP_CLAIM_E_EMPTY,
        };
        self.rec.add(op, start, t0);
        Ok(out)
    }

    fn commit_instance(
        &mut self,
        sid: i32,
        id: i64,
        tok: i64,
        stage: i32,
        key: String,
    ) -> Result<(), postgres::Error> {
        let start = Instant::now();
        let v = format!("v{}-{}", id, tok);
        let rid = format!("i-{id}-{tok}");
        let intent = self.intent.clone();
        let ok = self.txn(true, |tx, cx| {
            let t = now_ms();
            match stage {
                0 => {
                    let k = format!("aw-{sid}-{id}");
                    let wait: i64 = 3_600_000;
                    let n = q(
                        tx,
                        cx,
                        I_START,
                        sid,
                        &[
                            ("sid", &sid),
                            ("t", &t),
                            ("wait", &wait),
                            ("k", &k),
                            ("v", &v),
                            ("id", &id),
                            ("tok", &tok),
                        ],
                    )?;
                    let _ = n;
                    let ekey = format!("e-{id}-{tok}");
                    q(
                        tx,
                        cx,
                        E_ENQ,
                        sid,
                        &[
                            ("sid", &sid),
                            ("key", &ekey),
                            ("t", &t),
                            ("id", &id),
                            ("k", &k),
                            ("v", &intent),
                        ],
                    )?;
                }
                1 => {
                    q(
                        tx,
                        cx,
                        I_MID,
                        sid,
                        &[
                            ("sid", &sid),
                            ("t", &t),
                            ("v", &v),
                            ("id", &id),
                            ("tok", &tok),
                        ],
                    )?;
                }
                _ => {
                    q(
                        tx,
                        cx,
                        I_DONE,
                        sid,
                        &[
                            ("sid", &sid),
                            ("t", &t),
                            ("v", &v),
                            ("id", &id),
                            ("tok", &tok),
                        ],
                    )?;
                    q(
                        tx,
                        cx,
                        ENR_END,
                        sid,
                        &[("sid", &sid), ("t", &t), ("subj", &key)],
                    )?;
                }
            }
            Self::timeline(tx, cx, sid, &[id], stage + 1, t)?;
            q(
                tx,
                cx,
                REQ_INS,
                sid,
                &[("sid", &sid), ("rid", &rid), ("t", &t)],
            )?;
            Ok(true)
        })?;
        let t0 = SHARED_T0.with(|x| *x.borrow());
        self.rec.add(
            match stage {
                0 => OP_START,
                1 => OP_MID,
                _ => OP_DONE,
            },
            start,
            t0,
        );
        if ok && stage >= 2 {
            self.rec.completed += 1;
            self.pending_admit += 1;
        }
        Ok(())
    }

    fn commit_effect(
        &mut self,
        sid: i32,
        id: i64,
        tok: i64,
        k: String,
    ) -> Result<(), postgres::Error> {
        let start = Instant::now();
        let v = format!("receipt-{id}");
        let rid = format!("e-{id}-{tok}");
        let ikey = format!("idem-{id}-{tok}");
        self.txn(true, |tx, cx| {
            let t = now_ms();
            q(
                tx,
                cx,
                E_DONE,
                sid,
                &[
                    ("sid", &sid),
                    ("t", &t),
                    ("v", &v),
                    ("id", &id),
                    ("tok", &tok),
                ],
            )?;
            q(
                tx,
                cx,
                IDEM_PUT,
                sid,
                &[("sid", &sid), ("key", &ikey), ("t", &t)],
            )?;
            q(tx, cx, WAKE, sid, &[("sid", &sid), ("t", &t), ("k", &k)])?;
            Self::timeline(tx, cx, sid, &[id], 9, t)?;
            q(
                tx,
                cx,
                REQ_INS,
                sid,
                &[("sid", &sid), ("rid", &rid), ("t", &t)],
            )?;
            Ok(true)
        })?;
        let t0 = SHARED_T0.with(|x| *x.borrow());
        self.rec.add(OP_EFFECT, start, t0);
        Ok(())
    }

    fn admit(&mut self, sid: i32, n: i64) -> Result<(), postgres::Error> {
        let start = Instant::now();
        self.counter += 1;
        let run = self.run_id;
        let keys: Vec<String> = (0..n)
            .map(|j| format!("r{run}-{}-{}-{}", self.id, self.counter, j))
            .collect();
        let rid = format!("adm-{run}-{}-{}", self.id, self.counter);
        let pad = self.pad.clone();
        let ok = self.txn(true, |tx, cx| {
            let t = now_ms();
            let put = q(
                tx,
                cx,
                ENR_PUT,
                sid,
                &[("sid", &sid), ("t", &t), ("keys", &keys)],
            )?;
            let _ = put;
            let ids: Vec<i64> = q(
                tx,
                cx,
                I_INS,
                sid,
                &[("sid", &sid), ("t", &t), ("keys", &keys), ("pad", &pad)],
            )?
            .iter()
            .map(|r| r.get(0))
            .collect();
            Self::timeline(tx, cx, sid, &ids, 0, t)?;
            q(
                tx,
                cx,
                REQ_INS,
                sid,
                &[("sid", &sid), ("rid", &rid), ("t", &t)],
            )?;
            Ok(true)
        })?;
        if ok {
            self.pending_admit -= n;
        }
        let t0 = SHARED_T0.with(|x| *x.borrow());
        self.rec.add(OP_ADMIT, start, t0);
        Ok(())
    }

    fn retention(&mut self, sid: i32) -> Result<(), postgres::Error> {
        let start = Instant::now();
        let t = now_ms();
        let cut = t - 300_000;
        for tpl in [RET_INSTANCES, RET_EFFECTS, RET_REQUESTS] {
            q(
                &mut self.client,
                &mut self.cx,
                tpl,
                sid,
                &[("sid", &sid), ("cut", &cut)],
            )?;
        }
        q(
            &mut self.client,
            &mut self.cx,
            RET_IDEM,
            sid,
            &[("sid", &sid), ("t", &t)],
        )?;
        let t0 = SHARED_T0.with(|x| *x.borrow());
        self.rec.add(OP_RETENTION, start, t0);
        Ok(())
    }

    fn iteration(&mut self, sid: i32) -> Result<(), postgres::Error> {
        if self.pending_admit > 0 {
            let n = self.pending_admit.min(32);
            self.admit(sid, n)?;
        }
        for (id, tok, stage, key) in self.claim(sid, false)? {
            self.commit_instance(sid, id, tok, stage, key)?;
        }
        for (id, tok, _, k) in self.claim(sid, true)? {
            self.commit_effect(sid, id, tok, k)?;
        }
        if self.rand() % 16 == 0 {
            self.retention(sid)?;
        }
        Ok(())
    }
}

thread_local! {
    static SHARED_T0: std::cell::RefCell<Instant> = std::cell::RefCell::new(Instant::now());
}

fn run(a: &Args) {
    let layout = Layout::parse(&a.s("layout", "a"));
    let url = db_url(a, layout);
    let secs = a.n("secs", 60) as u64;
    let threads = a.n("threads", 24) as usize;
    let prep = if a.s("prep", "cache") == "none" {
        Prep::None
    } else {
        Prep::Cache
    };
    let churn_ms = a.n("churn-ms", 0) as u64;
    // SSI takes a relation-level predicate lock for every sequential scan
    // (PostgreSQL manual, "Serializable Isolation Level"). Workers steer the
    // planner to index scans unless --seqscan on is given (ablation).
    let seqscan = a.s("seqscan", "off");
    // Commit durability: "on" is API-006's Durable; "off" isolates layout
    // costs from this host's WAL flush latency.
    let sync = a.s("sync", "off");
    let retire_mode = a.s(
        "retire-mode",
        if layout == Layout::A {
            "drop"
        } else {
            "batched"
        },
    );
    let sample_s = a.n("sample-secs", 15) as u64;
    // Relation sizes in the periodic sample (--sizes off drops them: in
    // layout A they stat every relation file of every space).
    let sizes = a.s("sizes", "on") == "on";
    let mut admin = connect(&url);
    let spaces = live_spaces(&mut admin);
    let shared = Arc::new(Shared {
        spaces: RwLock::new(spaces.clone()),
        stop: AtomicBool::new(false),
        t0: Instant::now(),
    });
    let t0 = shared.t0;
    let start_ms = now_ms();
    let samples = Arc::new(Mutex::new(Vec::<String>::new()));
    let av_busy = Arc::new(AtomicU64::new(0));
    samples
        .lock()
        .unwrap()
        .push(sample(&mut admin, layout, true));

    // Sampler.
    let sampler = {
        let shared = shared.clone();
        let samples = samples.clone();
        let url = url.clone();
        std::thread::spawn(move || {
            let mut c = connect(&url);
            let mut last = Instant::now();
            while !shared.stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_secs(sample_s));
                if shared.stop.load(Ordering::Relaxed) {
                    break;
                }
                let s = sample(&mut c, layout, sizes);
                samples.lock().unwrap().push(s);
                let _ = last.elapsed();
                last = Instant::now();
            }
        })
    };
    // Autovacuum worker occupancy, sampled each second.
    let avmon = {
        let shared = shared.clone();
        let av = av_busy.clone();
        let url = url.clone();
        std::thread::spawn(move || {
            let mut c = connect(&url);
            let mut series = Vec::new();
            let mut waits: Vec<HashMap<String, i64>> = Vec::new();
            while !shared.stop.load(Ordering::Relaxed) {
                let n: i64 = c
                    .query_one("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'autovacuum worker'", &[])
                    .unwrap()
                    .get(0);
                av.fetch_add(n as u64, Ordering::Relaxed);
                series.push(n);
                // What active client backends are waiting on, this second.
                let mut m = HashMap::new();
                for r in c
                    .query(
                        "SELECT coalesce(wait_event_type, 'CPU') || ':' || coalesce(wait_event, '-'), count(*)
                         FROM pg_stat_activity WHERE backend_type = 'client backend' AND state = 'active'
                           AND pid <> pg_backend_pid() GROUP BY 1",
                        &[],
                    )
                    .unwrap()
                {
                    m.insert(r.get::<_, String>(0), r.get::<_, i64>(1));
                }
                waits.push(m);
                std::thread::sleep(Duration::from_secs(1));
            }
            (series, waits)
        })
    };
    // Space churn: retire a random live space, create and seed a new one.
    let churn = if churn_ms > 0 {
        let shared = shared.clone();
        let url = url.clone();
        let mode = retire_mode.clone();
        Some(std::thread::spawn(move || {
            let mut c = connect(&url);
            let mut rec = Rec::default();
            let mut rng: u64 = 0x9E3779B97F4A7C15;
            let mut next = max_space(&mut c) + 1;
            while !shared.stop.load(Ordering::Relaxed) {
                let tick = Instant::now();
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let victim = {
                    let mut v = shared.spaces.write().unwrap();
                    let i = (rng % v.len() as u64) as usize;
                    v.swap_remove(i)
                };
                std::thread::sleep(Duration::from_millis(200)); // let in-flight requests drain
                let s = Instant::now();
                if let Err(e) = retire_space(&mut c, layout, victim, &mode) {
                    rec.errors += 1;
                    rec.last_error = Some(e.to_string());
                }
                rec.add(OP_RETIRE, s, shared.t0);
                let s = Instant::now();
                create_space(&mut c, layout, next, &STD, "live");
                rec.add(OP_CREATE, s, shared.t0);
                let s = Instant::now();
                seed_space(&mut c, layout, next, &STD, now_ms());
                rec.add(OP_SEED, s, shared.t0);
                shared.spaces.write().unwrap().push(next);
                next += 1;
                let el = tick.elapsed();
                if el < Duration::from_millis(churn_ms) {
                    std::thread::sleep(Duration::from_millis(churn_ms) - el);
                }
            }
            rec
        }))
    } else {
        None
    };

    let mut handles = Vec::new();
    for i in 0..threads {
        let shared = shared.clone();
        let url = url.clone();
        let seqscan = seqscan.clone();
        let sync = sync.clone();
        handles.push(std::thread::spawn(move || {
            SHARED_T0.with(|x| *x.borrow_mut() = shared.t0);
            let mut pad = String::new();
            let mut intent = String::new();
            let mut x: u64 = 0xA5A5_5A5A_1234_5678 ^ (i as u64 * 0x9E37_79B9);
            for _ in 0..600 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                pad.push(char::from_digit((x % 16) as u32, 16).unwrap());
            }
            for _ in 0..1000 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                intent.push(char::from_digit((x % 16) as u32, 16).unwrap());
            }
            let mut client = connect(&url);
            client
                .batch_execute(&format!(
                    "SET enable_seqscan = {seqscan}; SET synchronous_commit = {sync}"
                ))
                .unwrap();
            let mut w = Worker {
                id: i,
                client,
                cx: Ctx::new(layout, prep),
                rec: Rec::default(),
                rng: x | 1,
                pending_admit: 0,
                touched: HashSet::new(),
                pad,
                intent,
                counter: 0,
                run_id: start_ms,
            };
            let deadline = shared.t0 + Duration::from_secs(secs);
            while Instant::now() < deadline {
                let sid = {
                    let v = shared.spaces.read().unwrap();
                    v[(w.rand() % v.len() as u64) as usize]
                };
                if let Err(e) = w.iteration(sid) {
                    if stale_space(&e) {
                        w.rec.stale += 1;
                        w.cx.forget(sid);
                    } else {
                        w.rec.errors += 1;
                        w.rec.last_error = Some(format!("{e:?}"));
                    }
                    // The connection may be mid-transaction after an error.
                    let _ = w.client.batch_execute("ROLLBACK");
                }
            }
            let mem = backend_memory(&mut w.client);
            (w.rec, mem, w.touched.len())
        }));
    }
    let mut all = Rec::default();
    let mut mems = Vec::new();
    for h in handles {
        let (r, m, touched) = h.join().unwrap();
        all.lat.extend(r.lat);
        all.retries += r.retries;
        all.gaveup += r.gaveup;
        all.fenced += r.fenced;
        all.stale += r.stale;
        all.errors += r.errors;
        all.completed += r.completed;
        for (k, v) in r.reasons {
            *all.reasons.entry(k).or_insert(0) += v;
        }
        if r.last_error.is_some() {
            all.last_error = r.last_error;
        }
        mems.push(format!("{{\"touched\":{touched},\"mem\":{m}}}"));
    }
    let elapsed = t0.elapsed().as_secs_f64();
    shared.stop.store(true, Ordering::Relaxed);
    let churn_rec = churn.map(|h| h.join().unwrap());
    sampler.join().unwrap();
    let (av_series, wait_series) = avmon.join().unwrap();
    samples
        .lock()
        .unwrap()
        .push(sample(&mut admin, layout, true));
    if let Some(r) = &churn_rec {
        all.lat.extend(r.lat.iter().copied());
        all.errors += r.errors;
        if r.last_error.is_some() {
            all.last_error = r.last_error.clone();
        }
    }

    // Report.
    let mut out = String::new();
    write!(
        out,
        "{{\"layout\":\"{}\",\"spaces\":{},\"threads\":{threads},\"secs\":{secs},\"elapsed_s\":{elapsed:.1},\"prep\":\"{}\",\
         \"churn_ms\":{churn_ms},\"seqscan\":\"{seqscan}\",\"sync\":\"{sync}\",\"retire_mode\":\"{retire_mode}\",\"start_ms\":{start_ms},",
        layout.name(),
        spaces.len(),
        if prep == Prep::Cache { "cache" } else { "none" }
    )
    .unwrap();
    out.push_str("\"ops\":{");
    for (i, name) in OPS.iter().enumerate() {
        write!(
            out,
            "{}\"{name}\":{}",
            if i > 0 { "," } else { "" },
            summarize(&all.lat, i as u8)
        )
        .unwrap();
    }
    out.push('}');
    let commits = all
        .lat
        .iter()
        .filter(|r| matches!(r.0, OP_START | OP_MID | OP_DONE | OP_EFFECT | OP_ADMIT))
        .count();
    let claims = all
        .lat
        .iter()
        .filter(|r| matches!(r.0, OP_CLAIM_I | OP_CLAIM_E | OP_FIRST))
        .count();
    write!(
        out,
        ",\"commits_per_s\":{:.0},\"nonempty_claims_per_s\":{:.0},\"recipients_completed_per_s\":{:.1},\
         \"retries\":{},\"gaveup\":{},\"fenced\":{},\"stale\":{},\"errors\":{},\"last_error\":{:?},\"autovacuum_worker_s\":{}",
        commits as f64 / elapsed,
        claims as f64 / elapsed,
        all.completed as f64 / elapsed,
        all.retries, all.gaveup, all.fenced, all.stale, all.errors,
        all.last_error.unwrap_or_default(),
        av_busy.load(Ordering::Relaxed)
    )
    .unwrap();
    // 10 s windows.
    out.push_str(",\"windows\":[");
    let nwin = (elapsed / 10.0).ceil() as u32;
    for w in 0..nwin {
        let lo = w * 10_000;
        let hi = lo + 10_000;
        let inw: Vec<&(u8, u32, u32)> = all.lat.iter().filter(|r| r.1 >= lo && r.1 < hi).collect();
        let mut claim: Vec<u32> = inw
            .iter()
            .filter(|r| matches!(r.0, OP_CLAIM_I | OP_CLAIM_E))
            .map(|r| r.2)
            .collect();
        let mut commit: Vec<u32> = inw
            .iter()
            .filter(|r| matches!(r.0, OP_START | OP_MID | OP_DONE | OP_EFFECT))
            .map(|r| r.2)
            .collect();
        claim.sort_unstable();
        commit.sort_unstable();
        let av: i64 = av_series.iter().skip((w * 10) as usize).take(10).sum();
        write!(
            out,
            "{}{{\"t\":{},\"claim_p50\":{},\"claim_p99\":{},\"commit_p50\":{},\"commit_p99\":{},\"commit_max\":{},\"commits\":{},\"av_workers\":{:.1}",
            if w > 0 { "," } else { "" },
            w * 10,
            pct(&mut claim, 0.5), pct(&mut claim, 0.99), pct(&mut commit, 0.5), pct(&mut commit, 0.99),
            commit.last().copied().unwrap_or(0), commit.len(), av as f64 / 10.0
        )
        .unwrap();
        // Backend-seconds per wait event in this window (top five).
        let mut agg: HashMap<&str, i64> = HashMap::new();
        for m in wait_series.iter().skip((w * 10) as usize).take(10) {
            for (k, v) in m {
                *agg.entry(k.as_str()).or_insert(0) += v;
            }
        }
        let mut top: Vec<_> = agg.into_iter().collect();
        top.sort_by(|a, b| b.1.cmp(&a.1));
        out.push_str(",\"waits\":{");
        for (i, (k, v)) in top.iter().take(5).enumerate() {
            write!(out, "{}{:?}:{}", if i > 0 { "," } else { "" }, k, v).unwrap();
        }
        out.push_str("}}");
    }
    out.push(']');
    write!(out, ",\"samples\":[{}]", samples.lock().unwrap().join(",")).unwrap();
    write!(out, ",\"backends\":[{}]", mems.join(",")).unwrap();
    let mut rs: Vec<_> = all.reasons.iter().collect();
    rs.sort_by(|a, b| b.1.cmp(a.1));
    out.push_str(",\"retry_reasons\":{");
    for (i, (k, v)) in rs.iter().enumerate() {
        write!(out, "{}{:?}:{}", if i > 0 { "," } else { "" }, k, v).unwrap();
    }
    out.push('}');
    out.push('}');
    write_out(a, &out);
}

fn write_out(a: &Args, s: &str) {
    match a.0.get("out") {
        Some(p) => std::fs::write(p, s).unwrap(),
        None => println!("{s}"),
    }
}

// ---------------------------------------------------------------- commands

fn setup(a: &Args) {
    let layout = Layout::parse(&a.s("layout", "a"));
    ensure_db(a, layout);
    let url = db_url(a, layout);
    let target = a.n("spaces", 1024) as i32;
    let threads = a.n("threads", 12) as usize;
    let mut admin = connect(&url);
    let from = max_space(&mut admin) + 1;
    if from > target {
        println!("{{\"already\":{}}}", from - 1);
        return;
    }
    let lsn = wal_lsn(&mut admin);
    let before = full_stats(&mut admin, layout, false);
    let next = Arc::new(AtomicU64::new(from as u64));
    let now = now_ms();
    let t = Instant::now();
    let mut hs = Vec::new();
    for _ in 0..threads {
        let next = next.clone();
        let url = url.clone();
        hs.push(std::thread::spawn(move || {
            let mut c = connect(&url);
            let mut create = Vec::new();
            let mut seed = Vec::new();
            loop {
                let sid = next.fetch_add(1, Ordering::SeqCst) as i32;
                if sid > target {
                    break;
                }
                create.push(create_space(&mut c, layout, sid, &STD, "live").as_micros() as u32);
                seed.push(seed_space(&mut c, layout, sid, &STD, now).as_micros() as u32);
            }
            (create, seed)
        }));
    }
    let mut create = Vec::new();
    let mut seed = Vec::new();
    for h in hs {
        let (c, s) = h.join().unwrap();
        create.extend(c);
        seed.extend(s);
    }
    let wall = t.elapsed().as_secs_f64();
    let wal = wal_since(&mut admin, &lsn);
    admin.batch_execute("ANALYZE").unwrap();
    let after = full_stats(&mut admin, layout, false);
    create.sort_unstable();
    seed.sort_unstable();
    let n = create.len();
    let out = format!(
        "{{\"layout\":\"{}\",\"created\":{n},\"threads\":{threads},\"wall_s\":{wall:.1},\"wal_bytes\":{wal},\
         \"create_p50_us\":{},\"create_p99_us\":{},\"seed_p50_us\":{},\"seed_p99_us\":{},\"before\":{before},\"after\":{after}}}",
        layout.name(),
        pct(&mut create, 0.5), pct(&mut create, 0.99), pct(&mut seed, 0.5), pct(&mut seed, 0.99)
    );
    write_out(a, &out);
}

/// Creates spaces one at a time on an otherwise idle server and measures
/// each creation's time and WAL. `--big` seeds a retiring-shard-sized
/// space instead and parks it (workers do not touch it).
fn create_cmd(a: &Args) {
    let layout = Layout::parse(&a.s("layout", "a"));
    let url = db_url(a, layout);
    let count = a.n("count", 64);
    let big = a.has("big");
    let mut c = connect(&url);
    let mut rows = Vec::new();
    for _ in 0..count {
        let sid = max_space(&mut c) + 1;
        let lsn = wal_lsn(&mut c);
        let dt = create_space(
            &mut c,
            layout,
            sid,
            if big { &BIG } else { &STD },
            if big { "parked" } else { "live" },
        );
        let wal = wal_since(&mut c, &lsn);
        let lsn = wal_lsn(&mut c);
        let ds = seed_space(&mut c, layout, sid, if big { &BIG } else { &STD }, now_ms());
        let swal = wal_since(&mut c, &lsn);
        rows.push(format!(
            "{{\"space\":{sid},\"create_us\":{},\"create_wal\":{wal},\"seed_us\":{},\"seed_wal\":{swal}}}",
            dt.as_micros(),
            ds.as_micros()
        ));
    }
    if big {
        c.batch_execute("ANALYZE").unwrap();
    }
    write_out(
        a,
        &format!(
            "{{\"layout\":\"{}\",\"big\":{big},\"spaces\":[{}]}}",
            layout.name(),
            rows.join(",")
        ),
    );
}

/// Retires spaces one at a time and measures each retire's time and WAL,
/// then (with --vacuum) the manual vacuum that reclaims the space.
fn retire_cmd(a: &Args) {
    let layout = Layout::parse(&a.s("layout", "a"));
    let url = db_url(a, layout);
    let mode = a.s(
        "mode",
        if layout == Layout::A {
            "drop"
        } else {
            "delete"
        },
    );
    let mut c = connect(&url);
    let victims: Vec<i32> = if a.has("space") {
        vec![a.n("space", 0) as i32]
    } else {
        let k = a.n("count", 64);
        c.query(
            "SELECT space_id FROM fw_space WHERE state = 'live' ORDER BY space_id DESC LIMIT $1",
            &[&k],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
    };
    let before = full_stats(&mut c, layout, a.has("bloat"));
    let mut rows = Vec::new();
    let start_ms = now_ms();
    for sid in &victims {
        let lsn = wal_lsn(&mut c);
        let t = Instant::now();
        retire_space(&mut c, layout, *sid, &mode).unwrap();
        let dt = t.elapsed();
        let wal = wal_since(&mut c, &lsn);
        rows.push(format!(
            "{{\"space\":{sid},\"retire_us\":{},\"wal\":{wal}}}",
            dt.as_micros()
        ));
    }
    let end_ms = now_ms();
    let mid = full_stats(&mut c, layout, a.has("bloat"));
    let mut vac = String::from("null");
    let mut after = String::from("null");
    if a.has("vacuum") {
        let targets = match layout {
            Layout::A => "pg_catalog.pg_class, pg_catalog.pg_attribute, pg_catalog.pg_depend, pg_catalog.pg_type, \
                          pg_catalog.pg_index, pg_catalog.pg_constraint, pg_catalog.pg_attrdef, pg_catalog.pg_sequence, \
                          pg_catalog.pg_namespace, pg_catalog.pg_statistic, pg_catalog.pg_init_privs"
                .to_string(),
            Layout::B => TABLES.iter().map(|t| format!("b.{t}")).collect::<Vec<_>>().join(", "),
        };
        let lsn = wal_lsn(&mut c);
        let t = Instant::now();
        c.batch_execute(&format!("VACUUM {targets}")).unwrap();
        vac = format!(
            "{{\"vacuum_ms\":{},\"wal\":{}}}",
            t.elapsed().as_millis(),
            wal_since(&mut c, &lsn)
        );
        after = full_stats(&mut c, layout, a.has("bloat"));
    }
    write_out(
        a,
        &format!(
            "{{\"layout\":\"{}\",\"mode\":\"{mode}\",\"start_ms\":{start_ms},\"end_ms\":{end_ms},\"retired\":[{}],\
             \"before\":{before},\"after_retire\":{mid},\"vacuum\":{vac},\"after_vacuum\":{after}}}",
            layout.name(),
            rows.join(",")
        ),
    );
}

fn stats_cmd(a: &Args) {
    let layout = Layout::parse(&a.s("layout", "a"));
    let mut c = connect(&db_url(a, layout));
    write_out(a, &full_stats(&mut c, layout, a.has("bloat")));
}

/// Per-connection cost of touching many spaces: on a fresh connection,
/// runs every request statement once per space inside a transaction that
/// rolls back, first cold and then warm, and records backend memory as it
/// goes.
fn plancost(a: &Args) {
    let layout = Layout::parse(&a.s("layout", "a"));
    let url = db_url(a, layout);
    let prep = if a.s("prep", "cache") == "none" {
        Prep::None
    } else {
        Prep::Cache
    };
    let mut c = connect(&url);
    let mut spaces = live_spaces(&mut c);
    spaces.truncate(a.n("spaces", 4096) as usize);
    let mut cx = Ctx::new(layout, prep);
    let mem0 = backend_memory(&mut c);
    let mut curve = vec![format!("{{\"spaces\":0,\"mem\":{mem0}}}")];
    let mut cold = Vec::new();
    let mut warm = Vec::new();
    let all = |c: &mut Client, cx: &mut Ctx, sid: i32| -> Result<(), postgres::Error> {
        let mut tx = c.transaction()?;
        let t = now_ms();
        let neg: i64 = -1;
        let zero: i32 = 0;
        let lease: i64 = 30_000;
        let s = "x".to_string();
        let keys: Vec<String> = vec![];
        let ids: Vec<i64> = vec![];
        let p: &P = &[
            ("sid", &sid),
            ("t", &t),
            ("q", &s),
            ("lease", &lease),
            ("w", &s),
            ("n", &zero),
            ("wait", &neg),
            ("k", &s),
            ("v", &s),
            ("id", &neg),
            ("tok", &neg),
            ("subj", &s),
            ("key", &s),
            ("c", &neg),
            ("base", &neg),
            ("kind", &zero),
            ("ids", &ids),
            ("rid", &s),
            ("keys", &keys),
            ("pad", &s),
            ("cut", &neg),
        ];
        for tpl in STMTS {
            if std::ptr::eq(*tpl, E_ENQ)
                || std::ptr::eq(*tpl, REQ_INS)
                || std::ptr::eq(*tpl, IDEM_PUT)
            {
                // These insert one row; the rollback discards it.
            }
            q(&mut tx, cx, tpl, sid, p)?;
        }
        tx.rollback()
    };
    for (i, sid) in spaces.iter().enumerate() {
        let t = Instant::now();
        all(&mut c, &mut cx, *sid).unwrap();
        cold.push(t.elapsed().as_micros() as u32);
        let n = i + 1;
        if n.is_power_of_two() || n % 1024 == 0 || n == spaces.len() {
            curve.push(format!(
                "{{\"spaces\":{n},\"mem\":{}}}",
                backend_memory(&mut c)
            ));
        }
    }
    for sid in &spaces {
        let t = Instant::now();
        all(&mut c, &mut cx, *sid).unwrap();
        warm.push(t.elapsed().as_micros() as u32);
    }
    cold.sort_unstable();
    warm.sort_unstable();
    let out = format!(
        "{{\"layout\":\"{}\",\"prep\":\"{}\",\"spaces\":{},\"statements_per_space\":{},\
         \"cold_p50_us\":{},\"cold_p99_us\":{},\"warm_p50_us\":{},\"warm_p99_us\":{},\"curve\":[{}]}}",
        layout.name(),
        if prep == Prep::Cache { "cache" } else { "none" },
        spaces.len(),
        STMTS.len(),
        pct(&mut cold, 0.5), pct(&mut cold, 0.99), pct(&mut warm, 0.5), pct(&mut warm, 0.99),
        curve.join(",")
    );
    write_out(a, &out);
}

fn main() {
    let (cmd, a) = Args::parse();
    match cmd.as_str() {
        "setup" => setup(&a),
        "create" => create_cmd(&a),
        "retire" => retire_cmd(&a),
        "run" => run(&a),
        "stats" => stats_cmd(&a),
        "plancost" => plancost(&a),
        "wq-setup" => wq::setup(&a),
        "wq-run" => wq::run(&a),
        _ => panic!("unknown command {cmd}"),
    }
}
