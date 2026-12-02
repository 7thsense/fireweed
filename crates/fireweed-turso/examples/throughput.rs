//! Claim throughput of the local executor (Turso-queue plan gates B2, B5).
//!
//! One pass over every item, pipelined the way Snorri batches: a claimer
//! thread claims batches while a transition thread settles the previous
//! batch `complete` and appends an audit row per item to a sequenced table,
//! in one program. At most two claimed batches wait.
//!
//! ```sh
//! cargo run --release -p fireweed-turso --example throughput -- \
//!   --items 20000 --batch 100 --arms turso,ship,ship-durable
//! ```
//!
//! Arms: `turso` (no shipping), `ship` (log shipped to a directory standing
//! in for S3, every program `tracked`), `ship-durable` (the same with
//! durable claims). `--dir` sets where databases go (default: the
//! temp directory).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fireweed_dsl::{Durability, Program, Schema, from_yaml};
use fireweed_turso::ship::{DirLogStore, Shipping};
use fireweed_turso::{Config, Session, TursoExecutor};
use serde_json::{Value, json};

const SCHEMA: &str = r#"
version: 1
queues:
  work:
    max_attempts: unlimited
    fields:
      campaign: {type: text, index: true}
tables:
  audit:
    sequenced: true
    fields:
      item: {type: int}
      step: {type: text}
"#;

fn arg<T: std::str::FromStr>(name: &str, d: T) -> T {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

static SEQ: AtomicU64 = AtomicU64::new(0);

fn program(s: &Session, statements: Value, level: Durability) -> Program {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let mut p: Program = serde_json::from_value(json!({
        "request_id": format!("r{n}"),
        "issued_at": s.now_text(),
        "statements": statements,
    }))
    .unwrap();
    p.durability = Some(level);
    p
}

fn pct(v: &mut [u64], p: f64) -> f64 {
    v.sort_unstable();
    let i = ((v.len() as f64 * p).ceil() as usize).clamp(1, v.len()) - 1;
    v[i] as f64 / 1000.0
}

fn main() {
    let items: usize = arg("--items", 20_000);
    let batch: usize = arg("--batch", 100);
    let arms: String = arg("--arms", "turso,ship,ship-durable".to_string());
    let base: PathBuf = arg("--dir", std::env::temp_dir());
    println!("arm,items,fill_s,pass_s,items_per_s,claim_p50_ms,claim_p99_ms");
    for arm in arms.split(',') {
        let dir = base.join(format!("fw-throughput-{arm}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut cfg = Config::new(dir.join("db"));
        if arm.starts_with("ship") {
            let store = Arc::new(DirLogStore::new(dir.join("store")));
            let mut s = Shipping::new(store, "fleet", 1);
            s.interval = Duration::from_millis(10);
            cfg.shipping = Some(s);
        }
        let claim_level = if arm == "ship-durable" {
            Durability::Durable
        } else {
            Durability::Tracked
        };
        let local = TursoExecutor::open(cfg).unwrap();
        let engine = local.session();
        let schema: Schema = from_yaml(SCHEMA).unwrap();
        engine
            .blocking_apply_schema("t", "s", &schema, None)
            .unwrap();

        let t0 = Instant::now();
        for chunk in (0..items).collect::<Vec<_>>().chunks(1000) {
            let rows: Vec<Value> = chunk
                .iter()
                .map(|i| json!({"key": format!("k{i}"), "priority": i % 10, "campaign": format!("c{}", i % 50), "body": {"pad": "x".repeat(200)}}))
                .collect();
            let p = program(
                &engine,
                json!([{"insert": {"into": "work", "rows": rows}}]),
                Durability::Tracked,
            );
            engine.blocking_execute("t", "s", &p).unwrap();
        }
        let fill = t0.elapsed();

        let t1 = Instant::now();
        let (done, mut claim_us) = std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<Value>>(2);
            let e = &engine;
            let claimer = scope.spawn(move || {
                let mut lat = vec![];
                loop {
                    let c0 = Instant::now();
                    let p = program(
                        e,
                        json!([{"claim": {"from": "work", "limit": batch, "lease": "5m", "worker": "w"}}]),
                        claim_level,
                    );
                    let r = e.blocking_execute("t", "s", &p).unwrap();
                    lat.push(c0.elapsed().as_micros() as u64);
                    let got = r.results[0].as_array().unwrap().clone();
                    if got.is_empty() {
                        return lat;
                    }
                    tx.send(got).unwrap();
                }
            });
            let mut done = 0;
            for claimed in rx {
                done += claimed.len();
                let refs: Vec<Value> = claimed
                    .iter()
                    .map(|i| json!({"id": i["id"], "token": i["token"]}))
                    .collect();
                let audit: Vec<Value> = claimed
                    .iter()
                    .map(|i| json!({"item": i["id"], "step": "done"}))
                    .collect();
                let p = program(
                    &engine,
                    json!([
                        {"settle": {"queue": "work", "outcome": "complete", "items": refs, "require_all": true}},
                        {"insert": {"into": "audit", "rows": audit}},
                    ]),
                    Durability::Tracked,
                );
                let r = engine.blocking_execute("t", "s", &p).unwrap();
                assert_eq!(r.status, fireweed_dsl::Status::Committed);
            }
            (done, claimer.join().unwrap())
        });
        let pass = t1.elapsed();
        assert_eq!(done, items);
        println!(
            "{arm},{items},{:.2},{:.2},{:.0},{:.2},{:.2}",
            fill.as_secs_f64(),
            pass.as_secs_f64(),
            items as f64 / pass.as_secs_f64(),
            pct(&mut claim_us, 0.5),
            pct(&mut claim_us, 0.99)
        );
        local.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
