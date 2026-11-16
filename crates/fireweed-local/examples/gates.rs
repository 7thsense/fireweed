//! Harness for the local engine's durability and space-count gates
//! (Turso-queue plan §3.8, B5 and B6). Everything goes through `DataPlane`.
//!
//! ```text
//! cargo run --release -p fireweed-local --features s3 --example gates -- b5 \
//!     --items 20000 --batch 500 --intervals 10,50,100 --extra 0,10,40 \
//!     [--s3 http://127.0.0.1:59000] [--dir /path/on/nvme]
//! cargo run --release -p fireweed-local --features s3 --example gates -- b6 \
//!     --spaces 1024 --active-pct 5 --takeover-mb 10,100 [--s3 ...] [--dir ...]
//! ```
//!
//! Without `--s3` the log store is a local directory (no network cost).
//! `--checkpoint-kb` sets the engine's checkpoint threshold (default 4 MB).
//! `--extra` adds that many milliseconds before every log put, to model S3
//! Express (+10) and S3 Standard (+40) over local MinIO (the §1.7 arms).
//!
//! B2 here is one pass of claim, transition and finalize over every item:
//! claim a batch, then one group commit that finalizes the batch `Complete`
//! and writes one ~400-byte audit row per item (Snorri's transition shape),
//! with claims pipelined ahead of transitions by up to two batches.
//! B5 is the same pass with `Durable` claims; the transitions stay
//! `Tracked`.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fireweed_interface::*;
use fireweed_local::ship::{DirLogStore, LogStore, Shipping};
use fireweed_local::{Backend, Config, LocalDataPlane};
use futures::executor::block_on;

// ------------------------------------------------------------ arguments

struct Args {
    cmd: String,
    flags: BTreeMap<String, String>,
}

impl Args {
    fn parse() -> Self {
        let mut it = std::env::args().skip(1);
        let cmd = it.next().unwrap_or_else(|| {
            eprintln!("usage: gates b5|b6 [--flag value]...");
            std::process::exit(2)
        });
        let mut flags = BTreeMap::new();
        while let Some(k) = it.next() {
            let k = k.trim_start_matches("--").to_owned();
            let v = it.next().unwrap_or_default();
            flags.insert(k, v);
        }
        Self { cmd, flags }
    }
    fn get<T: std::str::FromStr>(&self, k: &str, d: T) -> T {
        self.flags.get(k).and_then(|v| v.parse().ok()).unwrap_or(d)
    }
    fn list(&self, k: &str, d: &[u64]) -> Vec<u64> {
        match self.flags.get(k) {
            Some(v) => v.split(',').filter_map(|x| x.parse().ok()).collect(),
            None => d.to_vec(),
        }
    }
    fn dir(&self) -> PathBuf {
        let base = self
            .flags
            .get("dir")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        base.join(format!("fireweed-gates-{}", std::process::id()))
    }
}

// ------------------------------------------------------------ log store

/// Counts requests and adds latency to puts.
struct Measured {
    inner: Arc<dyn LogStore>,
    extra: Duration,
    puts: AtomicU64,
    put_bytes: AtomicU64,
    gets: AtomicU64,
    lists: AtomicU64,
}

impl Measured {
    fn requests(&self) -> u64 {
        self.puts.load(Ordering::Relaxed)
            + self.gets.load(Ordering::Relaxed)
            + self.lists.load(Ordering::Relaxed)
    }
}

impl LogStore for Measured {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        if !self.extra.is_zero() {
            std::thread::sleep(self.extra);
        }
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes
            .fetch_add(body.len() as u64, Ordering::Relaxed);
        self.inner.put_if_absent(key, body)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.inner.get(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }
}

fn base_store(a: &Args, dir: &std::path::Path) -> Arc<dyn LogStore> {
    #[cfg(feature = "s3")]
    if let Some(ep) = a.flags.get("s3") {
        let s = fireweed_local::s3::S3LogStore::new(fireweed_local::s3::S3Config {
            bucket: "fireweed-gates".into(),
            region: "us-east-1".into(),
            endpoint: Some(ep.clone()),
            credentials: Some(("spike".into(), "spikespike".into())),
            force_path_style: true,
        })
        .expect("s3");
        s.ensure_bucket().expect("bucket");
        return Arc::new(s);
    }
    #[cfg(not(feature = "s3"))]
    if a.flags.contains_key("s3") {
        panic!("--s3 needs --features s3");
    }
    Arc::new(DirLogStore::new(dir.join("store")))
}

fn measured(inner: &Arc<dyn LogStore>, extra_ms: u64) -> Arc<Measured> {
    Arc::new(Measured {
        inner: inner.clone(),
        extra: Duration::from_millis(extra_ms),
        puts: AtomicU64::new(0),
        put_bytes: AtomicU64::new(0),
        gets: AtomicU64::new(0),
        lists: AtomicU64::new(0),
    })
}

// ------------------------------------------------------------ workload

struct WallClock;

impl Clock for WallClock {
    fn now(&self) -> UtcMillis {
        UtcMillis(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("after 1970")
                .as_millis() as i64,
        )
    }
}

fn schema() -> SpaceSchema {
    let f = |n: &str, ty| FieldDecl::stored(n, ty, false, IndexHint::None);
    SpaceSchema {
        version: 1,
        request_id_retention_ms: 600_000,
        queues: vec![QueueDecl {
            name: ObjectName::new("recipients"),
            spec: QueueSpec::basic(PriorityKind::Int64),
            body: BodyKind::Json,
            fields: vec![],
        }],
        tables: vec![TableDecl {
            name: ObjectName::new("audit"),
            key: vec![FieldName::new("k")],
            fields: vec![f("k", ScalarType::Text), f("entry", ScalarType::Text)],
            expiry: None,
            key_assignment: KeyAssignment::Caller,
        }],
        reads: vec![],
    }
}

fn space(n: usize) -> SpaceKey {
    SpaceKey::new("bench", format!("s{n:05}"))
}

static REQ: AtomicU64 = AtomicU64::new(0);

fn header(sp: &SpaceKey, level: Option<DurabilityLevel>) -> WriteHeader {
    let mut h = WriteHeader::new(
        sp.clone(),
        format!("r{}", REQ.fetch_add(1, Ordering::Relaxed)),
    );
    h.min_durability = level;
    h
}

fn create(dp: &LocalDataPlane, sp: &SpaceKey) {
    block_on(dp.apply_schema(ApplySchemaRequest {
        space: sp.clone(),
        schema: schema(),
        expected_version: None,
        min_durability: None,
    }))
    .expect("apply_schema");
}

/// Enqueues `n` items with bodies of `body_bytes`, 1,000 per request.
fn fill(dp: &LocalDataPlane, sp: &SpaceKey, n: usize, body_bytes: usize) -> Duration {
    let t = Instant::now();
    let pad = "x".repeat(body_bytes);
    let mut i = 0;
    while i < n {
        let m = (n - i).min(1000);
        let items = (i..i + m)
            .map(|j| {
                let mut it = NewItem::new(Some(&format!("r{j:08}")), PriorityValue::Int(j as i64));
                it.body = Some(Body::Json(serde_json::json!({ "head": pad })));
                it
            })
            .collect();
        let req = EnqueueRequest {
            header: header(sp, None),
            queue: ObjectName::new("recipients"),
            items,
            on_key_conflict: KeyConflict::Duplicate,
        };
        loop {
            match block_on(dp.enqueue(req.clone())) {
                Ok(_) => break,
                // Backpressure: shipping is behind.
                Err(DataPlaneError::RateLimited { retry_after_ms }) => {
                    std::thread::sleep(Duration::from_millis(retry_after_ms.unwrap_or(5)))
                }
                Err(e) => panic!("enqueue: {e:?}"),
            }
        }
        i += m;
    }
    t.elapsed()
}

struct Pass {
    items: usize,
    elapsed: Duration,
    claim_us: Vec<u64>,
}

/// One full pass, pipelined the way Snorri batches: a claimer thread
/// claims batches (at `claim_level`) while a transition thread commits the
/// previous ones, each as one `Tracked` group commit that finalizes the
/// batch and writes an audit row per item. At most two claimed batches
/// wait for their transition.
fn pass(
    dp: &LocalDataPlane,
    sp: &SpaceKey,
    batch: u32,
    claim_level: Option<DurabilityLevel>,
) -> Pass {
    let audit = "a".repeat(400);
    let t = Instant::now();
    let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<ClaimedItem>>(2);
    let (items, claim_us) = std::thread::scope(|scope| {
        let claimer = scope.spawn(move || {
            let mut claim_us = vec![];
            loop {
                let c0 = Instant::now();
                let r = loop {
                    match block_on(dp.claim(ClaimRequest::new(
                        header(sp, claim_level),
                        "recipients",
                        "w",
                        batch,
                        600_000,
                    ))) {
                        Ok(r) => break r,
                        Err(DataPlaneError::RateLimited { retry_after_ms }) => {
                            std::thread::sleep(Duration::from_millis(retry_after_ms.unwrap_or(5)))
                        }
                        Err(e) => panic!("claim: {e:?}"),
                    }
                };
                claim_us.push(c0.elapsed().as_micros() as u64);
                if r.items.is_empty() {
                    return claim_us;
                }
                tx.send(r.items).expect("transition thread");
            }
        });
        let mut items = 0;
        for claimed in rx {
            items += claimed.len();
            let fin: Vec<FinalizeEntry> = claimed
                .iter()
                .map(|it| {
                    FinalizeEntry::new(
                        LeaseTarget::Item(LeaseRef {
                            item_id: it.item_id,
                            lease_token: it.lease_token.clone().expect("item lease"),
                        }),
                        FinalizeOutcome::Complete,
                    )
                })
                .collect();
            let rows: Vec<BTreeMap<FieldName, Value>> = claimed
                .iter()
                .map(|it| {
                    [
                        (
                            FieldName::new("k"),
                            Value::Text(it.client_item_key.as_str().into()),
                        ),
                        (FieldName::new("entry"), Value::Text(audit.clone())),
                    ]
                    .into_iter()
                    .collect()
                })
                .collect();
            loop {
                let res = block_on(dp.commit(CommitRequest {
                    header: header(sp, None),
                    ops: vec![
                        WriteOp::Finalize {
                            queue: ObjectName::new("recipients"),
                            entries: fin.clone(),
                        },
                        WriteOp::PutRows {
                            table: ObjectName::new("audit"),
                            rows: rows.clone(),
                            on_conflict: RowConflict::Replace,
                        },
                    ],
                    params: Default::default(),
                    dry_run: false,
                }));
                match res {
                    Ok(_) => break,
                    Err(DataPlaneError::RateLimited { retry_after_ms }) => {
                        std::thread::sleep(Duration::from_millis(retry_after_ms.unwrap_or(5)))
                    }
                    Err(e) => panic!("transition: {e:?}"),
                }
            }
        }
        (items, claimer.join().expect("claimer"))
    });
    Pass {
        items,
        elapsed: t.elapsed(),
        claim_us,
    }
}

fn pct(v: &mut [u64], p: f64) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    v[((v.len() - 1) as f64 * p).round() as usize]
}

fn engine(dir: PathBuf, ship: Option<Shipping>) -> LocalDataPlane {
    let mut cfg = Config::new(dir, Backend::TursoMvcc);
    cfg.limits.max_writer_scan_rows = u64::MAX / 2;
    cfg.shipping = ship;
    LocalDataPlane::open(cfg, Arc::new(WallClock)).expect("open")
}

fn shipping(store: Arc<Measured>, prefix: &str, epoch: u64, interval_ms: u64) -> Shipping {
    let mut s = Shipping::new(store, prefix, epoch);
    s.interval = Duration::from_millis(interval_ms);
    s.durable_wait = Duration::from_secs(60);
    if let Some(kb) = CHECKPOINT_KB.get() {
        s.checkpoint_bytes = kb << 10;
    }
    s
}

static CHECKPOINT_KB: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

// ------------------------------------------------------------ B5

fn b5(a: &Args) {
    let n: usize = a.get("items", 20_000);
    let batch: u32 = a.get("batch", 500);
    let root = a.dir();
    let store = base_store(a, &root);
    println!(
        "B5: items={n} batch={batch} store={}",
        if a.flags.contains_key("s3") {
            "s3"
        } else {
            "dir"
        }
    );
    println!(
        "arm,interval_ms,extra_ms,fill_s,pass_s,items_per_s,claim_p50_ms,claim_p99_ms,puts,put_mb"
    );
    let run = |label: &str,
               interval: u64,
               extra: u64,
               level: Option<DurabilityLevel>,
               ship: bool|
     -> f64 {
        let m = measured(&store, extra);
        let prefix = format!("b5-{}-{label}-{interval}-{extra}", std::process::id());
        let dir = root.join(&prefix);
        let dp = engine(
            dir.clone(),
            ship.then(|| shipping(m.clone(), &prefix, 1, interval)),
        );
        let sp = space(0);
        create(&dp, &sp);
        let fill_t = fill(&dp, &sp, n, 400);
        let mut p = pass(&dp, &sp, batch, level);
        let rate = p.items as f64 / p.elapsed.as_secs_f64();
        let (p50, p99) = (pct(&mut p.claim_us, 0.5), pct(&mut p.claim_us, 0.99));
        print!(
            "{label},{interval},{extra},{:.2},{:.2},{rate:.0}",
            fill_t.as_secs_f64(),
            p.elapsed.as_secs_f64()
        );
        println!(
            ",{:.1},{:.1},{},{:.1}",
            p50 as f64 / 1000.0,
            p99 as f64 / 1000.0,
            m.puts.load(Ordering::Relaxed),
            m.put_bytes.load(Ordering::Relaxed) as f64 / 1e6
        );
        drop(dp);
        let _ = std::fs::remove_dir_all(&dir);
        rate
    };
    let local = run("local-tracked", 0, 0, None, false);
    println!("# local-tracked (no shipping) = {local:.0} items/s");
    for interval in a.list("intervals", &[10, 50, 100]) {
        for extra in a.list("extra", &[0, 10, 40]) {
            let tracked = run("ship-tracked", interval, extra, None, true);
            let durable = run(
                "durable-claims",
                interval,
                extra,
                Some(DurabilityLevel::Durable),
                true,
            );
            println!(
                "# interval={interval} extra={extra}: durable-claims/ship-tracked = {:.0}% (target >= 80%)",
                100.0 * durable / tracked
            );
        }
    }
    let _ = std::fs::remove_dir_all(&root);
}

// ------------------------------------------------------------ B6

fn proc_status(field: &str) -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(field))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        })
        .unwrap_or(0)
}

fn open_fds() -> u64 {
    std::fs::read_dir("/proc/self/fd")
        .map(|d| d.count() as u64)
        .unwrap_or(0)
}

fn b6(a: &Args) {
    let spaces: usize = a.get("spaces", 1024);
    let active_pct: usize = a.get("active-pct", 5);
    let seconds: u64 = a.get("seconds", 10);
    let interval: u64 = a.get("interval", 100);
    let root = a.dir();
    let store = base_store(a, &root);
    let m = measured(&store, a.get("extra", 0));
    let prefix = format!("b6-{}", std::process::id());
    let dp = Arc::new(engine(
        root.join("engine"),
        Some(shipping(m.clone(), &prefix, 1, interval)),
    ));

    // Idle cost: open every space with a little state, then measure.
    let (rss0, fd0, th0) = (proc_status("VmRSS:"), open_fds(), proc_status("Threads:"));
    let t = Instant::now();
    for s in 0..spaces {
        let sp = space(s);
        create(&dp, &sp);
        fill(&dp, &sp, 20, 400);
    }
    for s in 0..spaces {
        dp.shipper(&space(s))
            .expect("shipper")
            .flush()
            .expect("flush");
    }
    let open_t = t.elapsed();
    let (rss1, fd1, th1) = (proc_status("VmRSS:"), open_fds(), proc_status("Threads:"));
    let r0 = m.requests();
    std::thread::sleep(Duration::from_secs(seconds.min(5)));
    let idle_reqs = m.requests() - r0;
    println!("B6: spaces={spaces} active={active_pct}% interval={interval}ms");
    println!("open+fill all spaces: {:.1} s", open_t.as_secs_f64());
    println!(
        "per idle space: rss={:.2} MB (target <= 4), fds={:.2} (target <= 3), threads={:.3} (target 0), engine threads total={}",
        (rss1.saturating_sub(rss0)) as f64 / 1024.0 / spaces as f64,
        (fd1.saturating_sub(fd0)) as f64 / spaces as f64,
        (th1.saturating_sub(th0)) as f64 / spaces as f64,
        th1.saturating_sub(th0),
    );
    println!(
        "idle S3 requests over {}s: {idle_reqs} (target 0)",
        seconds.min(5)
    );

    // Active: `active_pct` of spaces take small Tracked commits for `seconds`.
    let active = (spaces * active_pct / 100).max(1);
    let (p0, c0) = (m.puts.load(Ordering::Relaxed), REQ.load(Ordering::Relaxed));
    let stop = Instant::now() + Duration::from_secs(seconds);
    let workers: Vec<_> = (0..active.min(8))
        .map(|w| {
            let dp = dp.clone();
            std::thread::spawn(move || {
                let mut k = 0usize;
                while Instant::now() < stop {
                    let s = (w + k * 8) % active;
                    k += 1;
                    let sp = space(s);
                    let it = NewItem::new(Some(&format!("live{w}-{k}")), PriorityValue::Int(0));
                    let _ = block_on(dp.enqueue(EnqueueRequest {
                        header: header(&sp, None),
                        queue: ObjectName::new("recipients"),
                        items: vec![it],
                        on_key_conflict: KeyConflict::Duplicate,
                    }));
                }
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
    let puts = m.puts.load(Ordering::Relaxed) - p0;
    let commits = REQ.load(Ordering::Relaxed) - c0;
    println!(
        "per active space: commits(fsyncs)/s={:.1}, PUTs/s={:.1} ({active} active spaces, {} PUTs/s total)",
        commits as f64 / seconds as f64 / active as f64,
        puts as f64 / seconds as f64 / active as f64,
        puts / seconds
    );
    drop(dp);

    // Takeover: a space of a given size, closed cleanly, opened at epoch 2
    // on a fresh directory (restore from the log).
    for mb in a.list("takeover-mb", &[10, 100]) {
        let tm = measured(&store, a.get("extra", 0));
        let tprefix = format!("b6t-{}-{mb}", std::process::id());
        let sp = space(99_999);
        {
            let mut s = shipping(tm.clone(), &tprefix, 1, interval);
            s.checkpoint_bytes = 16 << 20;
            let old = engine(root.join(format!("take-old-{mb}")), Some(s));
            create(&old, &sp);
            let n = (mb as usize) << 10; // ~1 KB per item
            fill(&old, &sp, n, 900);
            old.close().expect("close");
        }
        // "62656e6368" is the tenant "bench" in hex.
        let sdir = root
            .join(format!("take-old-{mb}"))
            .join("62656e6368")
            .join(sp.space_id.as_str());
        let size = |f: &str| {
            std::fs::metadata(sdir.join(f))
                .map(|m| m.len())
                .unwrap_or(0)
        };
        let db = size("space.db") + size("space.db-log");
        let (g0, l0) = (
            tm.gets.load(Ordering::Relaxed),
            tm.lists.load(Ordering::Relaxed),
        );
        let new = engine(
            root.join(format!("take-new-{mb}")),
            Some(shipping(tm.clone(), &tprefix, 2, interval)),
        );
        let t = Instant::now();
        assert!(new.acquire(&sp).expect("acquire"));
        let took = t.elapsed();
        println!(
            "takeover {mb} MB of items (database + log {:.1} MB): {:.2} s (target <= 5 s for 100 MB), {} GETs, {} LISTs",
            db as f64 / 1e6,
            took.as_secs_f64(),
            tm.gets.load(Ordering::Relaxed) - g0,
            tm.lists.load(Ordering::Relaxed) - l0,
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

fn main() {
    let a = Args::parse();
    if let Some(kb) = a.flags.get("checkpoint-kb").and_then(|v| v.parse().ok()) {
        let _ = CHECKPOINT_KB.set(kb);
    }
    match a.cmd.as_str() {
        "b5" => b5(&a),
        "b6" => b6(&a),
        other => {
            eprintln!("unknown gate {other}; use b5 or b6");
            std::process::exit(2)
        }
    }
}
