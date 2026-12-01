//! Local-engine checks the shared suite can't express: a second engine on a
//! held space, `durable` restore across checkpoints, takeover and the epoch
//! fence, a `durable` wait that runs out, and backpressure. The log store
//! is a local directory standing in for S3.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use fireweed_dsl::{Durability, Error, Program, Response, Schema, from_yaml};
use fireweed_dsl_local::ship::{DirLogStore, LogStore, Shipping};
use fireweed_dsl_local::{
    Backend, Config, Local, Session, SpaceKey, is_busy, is_rate_limited, is_superseded,
};
use serde_json::json;

const T0: &str = "2030-01-01T00:00:00Z";

fn scratch(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-dsl-local-engine-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn key() -> SpaceKey {
    SpaceKey::new("t", "s")
}

fn engine(dir: &PathBuf, ship: Option<Shipping>) -> Session {
    let mut cfg = Config::new(dir, Backend::TursoMvcc);
    cfg.shipping = ship;
    let mut s = Local::open(cfg).unwrap().session();
    s.set_now(Some(T0)).unwrap();
    s
}

/// The engine behind a session, for its controls.
fn local(dir: &PathBuf, ship: Option<Shipping>) -> (Local, Session) {
    let mut cfg = Config::new(dir, Backend::TursoMvcc);
    cfg.shipping = ship;
    let l = Local::open(cfg).unwrap();
    let mut s = l.session();
    s.set_now(Some(T0)).unwrap();
    (l, s)
}

fn shipping(store: &Arc<dyn LogStore>, epoch: u64) -> Shipping {
    let mut s = Shipping::new(store.clone(), "fleet", epoch);
    s.interval = Duration::from_millis(2);
    s.durable_wait = Duration::from_secs(5);
    s
}

fn create(s: &Session) {
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();
    s.apply_schema("t", "s", &schema, None).unwrap();
}

fn enqueue(
    s: &Session,
    id: &str,
    keys: impl IntoIterator<Item = String>,
    level: Option<Durability>,
) -> Result<Response, Error> {
    let rows: Vec<_> = keys
        .into_iter()
        .enumerate()
        .map(|(i, k)| json!({"key": k, "priority": i, "body": {"pad": "x".repeat(200)}}))
        .collect();
    let mut p: Program = serde_json::from_value(json!({
        "request_id": id,
        "issued_at": T0,
        "statements": [{"insert": {"into": "work", "rows": rows}}],
    }))
    .unwrap();
    p.durability = level;
    s.execute("t", "s", &p)
}

/// Every claimable item's key, by claiming them all.
fn drain_keys(s: &Session, tag: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    for n in 0.. {
        let p: Program = serde_json::from_value(json!({
            "request_id": format!("{tag}-{n}"),
            "issued_at": T0,
            "statements": [{"claim": {"from": "work", "limit": 1000, "lease": "60s", "worker": "w"}}],
        }))
        .unwrap();
        let r = s.execute("t", "s", &p).unwrap();
        let items = r.results[0].as_array().unwrap().clone();
        if items.is_empty() {
            break;
        }
        keys.extend(items.iter().map(|i| i["key"].as_str().unwrap().to_owned()));
    }
    keys
}

fn keys(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:05}")).collect()
}

/// A second engine opening a held space is refused; once the holder is
/// gone, it opens.
#[test]
fn second_engine_is_refused_while_the_space_is_held() {
    let dir = scratch("busy");
    let (a, sa) = local(&dir, None);
    create(&sa);
    enqueue(&sa, "e1", keys("a", 3), None).unwrap();
    let b = engine(&dir, None);
    let e = enqueue(&b, "e2", keys("b", 1), None).unwrap_err();
    assert!(is_busy(&e), "{e}");
    a.crash();
    drop((a, sa));
    assert_eq!(drain_keys(&b, "d").len(), 3);
}

/// Tracked commits survive a reopen of the engine's own storage, on both
/// backends.
#[test]
fn tracked_survives_reopen() {
    for backend in [Backend::TursoMvcc, Backend::Sqlite] {
        let dir = scratch("reopen");
        {
            let mut cfg = Config::new(&dir, backend);
            cfg.shipping = None;
            let mut s = Local::open(cfg).unwrap().session();
            s.set_now(Some(T0)).unwrap();
            create(&s);
            let r = enqueue(&s, "e1", keys("k", 50), None).unwrap();
            assert_eq!(r.durability, Durability::Tracked);
            // Without shipping, `durable` reaches `tracked`.
            let r = enqueue(&s, "e2", keys("j", 1), Some(Durability::Durable)).unwrap();
            assert_eq!(r.durability, Durability::Tracked);
        }
        let mut s = Local::open(Config::new(&dir, backend)).unwrap().session();
        s.set_now(Some(T0)).unwrap();
        assert_eq!(drain_keys(&s, "d").len(), 51, "{backend:?}");
    }
}

/// `durable` commits survive loss of the local storage. The new owner
/// restores from the log across several checkpoints and bases.
#[test]
fn durable_survives_loss_of_local_storage() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let mut expect = BTreeSet::new();
    {
        let mut s = shipping(&store, 1);
        s.checkpoint_bytes = 64 << 10;
        let a = engine(&scratch("a"), Some(s));
        create(&a);
        for b in 0..40 {
            let ks = keys(&format!("b{b:02}-"), 50);
            let level = (b % 4 == 3).then_some(Durability::Durable);
            let r = enqueue(&a, &format!("e{b}"), ks.clone(), level).unwrap();
            if level.is_some() {
                assert_eq!(r.durability, Durability::Durable);
            }
            expect.extend(ks);
        }
        // The last commit was durable, so (prefix property) every commit is
        // stored. The machine is now lost: its directory is never reused.
    }
    let b = engine(&scratch("b"), Some(shipping(&store, 2)));
    let got = drain_keys(&b, "d");
    assert_eq!(got, expect);
    // The restored engine checkpoints and ships page deltas against the
    // image it restored; a later owner restores through them.
    {
        let mut s = shipping(&store, 3);
        s.checkpoint_bytes = 64 << 10;
        drop(b);
        let b = engine(&scratch("b2"), Some(s.clone()));
        let mut more = BTreeSet::new();
        for n in 0..20 {
            let ks = keys(&format!("m{n:02}-"), 50);
            enqueue(&b, &format!("m{n}"), ks.clone(), None).unwrap();
            more.extend(ks);
        }
        enqueue(&b, "last", keys("z", 1), Some(Durability::Durable)).unwrap();
        more.insert("z00000".into());
        s.epoch = 4;
        let d = engine(&scratch("d"), Some(s));
        // Everything drained at epoch 2 stays leased; the new items are
        // pending.
        assert_eq!(drain_keys(&d, "x"), more);
    }
    // Byte 4 of a log object is its kind: 2 a full base, 3 a page delta.
    let kinds: Vec<u8> = store
        .list("fleet/74/73/log/")
        .unwrap()
        .iter()
        .map(|k| store.get(k).unwrap().unwrap()[4])
        .collect();
    let (bases, deltas) = (
        kinds.iter().filter(|k| **k == 2).count(),
        kinds.iter().filter(|k| **k == 3).count(),
    );
    assert!(deltas > bases, "bases {bases}, deltas {deltas}");
}

/// A clean handover (close, then open at the next epoch elsewhere) keeps
/// every commit, including tracked ones.
#[test]
fn clean_handover_keeps_tracked_commits() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    {
        let (a, s) = local(&scratch("a"), Some(shipping(&store, 1)));
        create(&s);
        enqueue(&s, "e1", keys("k", 30), None).unwrap();
        // A claim charges an attempt; the charge moves with the log.
        let p: Program = from_yaml(&format!(
            "request_id: c1\nissued_at: \"{T0}\"\nstatements:\n  - claim: {{from: work, limit: 10, lease: 60s, worker: w}}\n"
        ))
        .unwrap();
        let r = s.execute("t", "s", &p).unwrap();
        assert_eq!(r.results[0].as_array().unwrap().len(), 10);
        a.close().unwrap();
    }
    let mut b = engine(&scratch("b"), Some(shipping(&store, 2)));
    // 20 pending; the 10 leased are not claimable until their lease ends.
    assert_eq!(drain_keys(&b, "d").len(), 20);
    b.set_now(Some("2030-01-01T00:01:01Z")).unwrap();
    // Then all 30 leases (10 from `a`, 20 from `b`) have ended.
    assert_eq!(drain_keys(&b, "e").len(), 30);
}

/// After a higher epoch takes over, the old engine's next upload fails, and
/// its requests, including one waiting for `durable`, fail as superseded.
/// The new owner has every durable commit.
#[test]
fn higher_epoch_fences_the_old_writer() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let (a, sa) = local(&scratch("a"), Some(shipping(&store, 1)));
    create(&sa);
    enqueue(&sa, "e1", keys("d", 10), Some(Durability::Durable)).unwrap();
    // The control plane moves the space while `a` still runs.
    let b = engine(&scratch("b"), Some(shipping(&store, 2)));
    enqueue(&b, "e2", keys("n", 5), None).unwrap();
    // The old writer's next durable commit cannot ship.
    let e = enqueue(&sa, "e3", keys("x", 5), Some(Durability::Durable)).unwrap_err();
    assert!(
        is_superseded(&e) && e.is_superseded() && !e.is_retryable(),
        "{e}"
    );
    assert!(a.is_fenced(&key()));
    let e = enqueue(&sa, "e4", keys("y", 1), None).unwrap_err();
    assert!(
        is_superseded(&e) && e.is_superseded() && !e.is_retryable(),
        "{e}"
    );
    // Reads are refused too.
    let p: Program = from_yaml(
        "statements:\n  - select: {from: work, where: {eq: [key, d00000]}, fields: [id], limit: 1}\n",
    )
    .unwrap();
    let e = sa.execute("t", "s", &p).unwrap_err();
    assert!(
        is_superseded(&e) && e.is_superseded() && !e.is_retryable(),
        "{e}"
    );
    let got = drain_keys(&b, "d");
    assert_eq!(got.len(), 15, "{got:?}");
    assert!(!got.iter().any(|k| k.starts_with('x')));
}

/// An engine opened at an epoch below the log's newest is refused.
#[test]
fn lower_epoch_open_is_superseded() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let (b, sb) = local(&scratch("b"), Some(shipping(&store, 5)));
    create(&sb);
    b.close().unwrap();
    let a = engine(&scratch("a"), Some(shipping(&store, 4)));
    let e = enqueue(&a, "e1", keys("k", 1), None).unwrap_err();
    assert!(
        is_superseded(&e) && e.is_superseded() && !e.is_retryable(),
        "{e}"
    );
}

/// A store that can be paused, to hold shipping back.
struct Gate {
    inner: DirLogStore,
    hold: AtomicBool,
}

impl LogStore for Gate {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        if self.hold.load(Ordering::SeqCst) {
            return Err("held".into());
        }
        self.inner.put_if_absent(key, body)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.get(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.inner.list(prefix)
    }
}

/// While shipping is held, a `durable` request commits and reports
/// `tracked`, the level it reached; tracked requests go on until the
/// unshipped bytes pass the limit, then writes are refused as rate limited.
/// When shipping resumes, everything ships, and a replay of the request
/// reports `durable`.
#[test]
fn held_shipping_reports_tracked_then_backpressure() {
    let gate = Arc::new(Gate {
        inner: DirLogStore::new(scratch("store")),
        hold: AtomicBool::new(false),
    });
    let store: Arc<dyn LogStore> = gate.clone();
    let mut s = shipping(&store, 1);
    s.durable_wait = Duration::from_millis(100);
    s.max_unshipped_bytes = 200 << 10;
    let (a, sa) = local(&scratch("a"), Some(s));
    create(&sa);
    gate.hold.store(true, Ordering::SeqCst);
    let r = enqueue(&sa, "e1", keys("p", 5), Some(Durability::Durable)).unwrap();
    assert_eq!(r.durability, Durability::Tracked);
    let mut refused = None;
    for n in 0..200 {
        if let Err(e) = enqueue(&sa, &format!("t{n}"), keys(&format!("t{n}-"), 20), None) {
            refused = Some(e);
            break;
        }
    }
    assert!(
        refused
            .as_ref()
            .is_some_and(|e| is_rate_limited(e) && e.is_retryable()),
        "{refused:?}"
    );
    gate.hold.store(false, Ordering::SeqCst);
    let sh = a.shipper(&key()).unwrap();
    sh.flush().unwrap();
    let (captured, shipped) = sh.watermarks();
    assert_eq!(captured, shipped);
    let r = enqueue(&sa, "e1", keys("p", 5), Some(Durability::Durable)).unwrap();
    assert!(r.replayed);
    assert_eq!(r.durability, Durability::Durable);
}
