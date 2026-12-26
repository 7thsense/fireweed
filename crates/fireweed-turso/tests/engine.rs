use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fireweed_dsl::{Durability, Error, Program, Response, Schema, from_yaml};
use fireweed_turso::ship::{DirLogStore, LogStore, Ownership, Shipping};
use fireweed_turso::{Config, Session, SpaceKey, TursoExecutor};
use serde_json::json;

#[cfg(feature = "telemetry")]
#[path = "support/telemetry.rs"]
mod telemetry;
#[cfg(feature = "telemetry")]
use telemetry::{Entries, Entry, Value};

const T0: &str = "2030-01-01T00:00:00Z";

#[cfg(feature = "telemetry")]
fn record() -> Option<Entries> {
    const CHILD: &str = "FIREWEED_TURSO_TELEMETRY_TEST";
    let thread = std::thread::current();
    let test = thread.name().expect("named test thread");
    if std::env::var(CHILD).as_deref() == Ok(test) {
        let events = Entries::default();
        tracing::subscriber::set_global_default(events.subscriber(|| true)).unwrap();
        Some(events)
    } else {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, test)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        None
    }
}

#[cfg(feature = "telemetry")]
fn wait_for_events(events: &Entries, ready: impl Fn(&[Entry]) -> bool) -> Vec<Entry> {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut seen = Vec::new();
    loop {
        seen.extend(events.take());
        if ready(&seen) {
            return seen;
        }
        assert!(std::time::Instant::now() < deadline, "{seen:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[cfg(feature = "telemetry")]
fn is_stored_zero(event: &Entry) -> bool {
    event.name == "shipping_backlog"
        && event.fields["change"] == Value::Str("stored".into())
        && event.fields["unshipped_bytes"] == Value::U64(0)
}

fn scratch(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-turso-engine-{tag}-{}-{}",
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
    let mut cfg = Config::new(dir);
    cfg.shipping = ship;
    let mut s = TursoExecutor::open(cfg).unwrap().session();
    s.set_now(Some(T0)).unwrap();
    s
}

fn local(dir: &PathBuf, ship: Option<Shipping>) -> (TursoExecutor, Session) {
    let mut cfg = Config::new(dir);
    cfg.shipping = ship;
    let l = TursoExecutor::open(cfg).unwrap();
    let mut s = l.session();
    s.set_now(Some(T0)).unwrap();
    (l, s)
}

fn shipping(store: &Arc<dyn LogStore>, epoch: u64) -> Shipping {
    let mut s = Shipping::new(store.clone(), "fleet", Ownership::All(epoch));
    s.interval = Duration::from_millis(2);
    s.durable_wait = Duration::from_secs(5);
    s
}

fn create(s: &Session) {
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();
    s.blocking_apply_schema("t", "s", &schema, None).unwrap();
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
    s.blocking_execute("t", "s", &p)
}

fn drain_keys(s: &Session, tag: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    for n in 0.. {
        let p: Program = serde_json::from_value(json!({
            "request_id": format!("{tag}-{n}"),
            "issued_at": T0,
            "statements": [{"claim": {"from": "work", "limit": 1000, "lease": "60s", "worker": "w"}}],
        }))
        .unwrap();
        let mut result = s.blocking_execute("t", "s", &p);
        for _ in 0..4 {
            if !matches!(result, Err(Error::Unavailable(_))) {
                break;
            }
            result = s.blocking_execute("t", "s", &p);
        }
        let r = result.unwrap();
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

#[test]
fn second_engine_is_refused_while_the_space_is_held() {
    let dir = scratch("busy");
    let (a, sa) = local(&dir, None);
    create(&sa);
    enqueue(&sa, "e1", keys("a", 3), None).unwrap();
    let b = engine(&dir, None);
    let e = enqueue(&b, "e2", keys("b", 1), None).unwrap_err();
    assert!(e == Error::NotOwner && !e.is_retryable(), "{e}");
    a.crash();
    drop((a, sa));
    assert_eq!(drain_keys(&b, "d").len(), 3);
}

#[test]
fn tracked_survives_reopen() {
    let dir = scratch("reopen");
    {
        let s = engine(&dir, None);
        create(&s);
        let r = enqueue(&s, "e1", keys("k", 50), Some(Durability::Tracked)).unwrap();
        assert_eq!(r.durability, Some(Durability::Tracked));
        let r = enqueue(&s, "e2", keys("j", 1), None).unwrap();
        assert_eq!(r.durability, Some(Durability::Tracked));
    }
    let s = engine(&dir, None);
    assert_eq!(drain_keys(&s, "d").len(), 51);
}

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
            let level = if b % 4 == 3 {
                Durability::Durable
            } else {
                Durability::Tracked
            };
            let r = enqueue(&a, &format!("e{b}"), ks.clone(), Some(level)).unwrap();
            assert_eq!(r.durability, Some(level));
            expect.extend(ks);
        }
    }
    let b = engine(&scratch("b"), Some(shipping(&store, 2)));
    let got = drain_keys(&b, "d");
    assert_eq!(got, expect);
    {
        let mut s = shipping(&store, 3);
        s.checkpoint_bytes = 64 << 10;
        drop(b);
        let b = engine(&scratch("b2"), Some(s.clone()));
        let mut more = BTreeSet::new();
        for n in 0..20 {
            let ks = keys(&format!("m{n:02}-"), 50);
            enqueue(&b, &format!("m{n}"), ks.clone(), Some(Durability::Tracked)).unwrap();
            more.extend(ks);
        }
        enqueue(&b, "last", keys("z", 1), Some(Durability::Durable)).unwrap();
        more.insert("z00000".into());
        s.ownership = Ownership::All(4);
        let d = engine(&scratch("d"), Some(s));
        assert_eq!(drain_keys(&d, "x"), more);
    }
    let kinds: Vec<u8> = store
        .list("fleet/74/73/log/")
        .unwrap()
        .iter()
        .map(|k| store.get(k).unwrap().unwrap()[4])
        .collect();
    let (bases, deltas) = (
        kinds.iter().filter(|k| matches!(**k, 2 | 4)).count(),
        kinds.iter().filter(|k| matches!(**k, 3 | 5)).count(),
    );
    assert!(deltas > bases, "bases {bases}, deltas {deltas}");
}

#[test]
fn interrupted_restore_is_redone() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let mut expect = BTreeSet::new();
    {
        let a = engine(&scratch("a"), Some(shipping(&store, 1)));
        create(&a);
        for n in 0..5 {
            let ks = keys(&format!("k{n:02}-"), 50);
            enqueue(&a, &format!("e{n}"), ks.clone(), Some(Durability::Durable)).unwrap();
            expect.extend(ks);
        }
    }
    let dir = scratch("b");
    let p: Program = from_yaml(
        "request_id: r0\nissued_at: \"2030-01-01T00:00:00Z\"\nstatements:\n  - select: {from: work, where: {eq: [key, k00-00000]}, fields: [id], limit: 1}\n",
    )
    .unwrap();
    {
        let (_keep, s) = local(&dir, Some(shipping(&store, 2)));
        s.blocking_execute("t", "s", &p).unwrap();
    }
    std::fs::remove_file(dir.join("74/73/space.db-log")).unwrap();
    std::fs::write(dir.join("74/73/space.db.restoring"), b"").unwrap();
    let _ = std::fs::remove_file(dir.join("74/73/space.db-wal"));
    let _ = std::fs::remove_file(dir.join("74/73/space.db-shm"));
    std::fs::create_dir(dir.join("74/73/space.db-wal")).unwrap();
    {
        let (_keep, s) = local(&dir, Some(shipping(&store, 2)));
        assert!(s.blocking_execute("t", "s", &p).is_err());
    }
    std::fs::remove_dir(dir.join("74/73/space.db-wal")).unwrap();
    std::fs::write(dir.join("74/73/space.db"), b"stale".repeat(1024)).unwrap();
    let (_keep, s) = local(&dir, Some(shipping(&store, 2)));
    assert_eq!(drain_keys(&s, "d"), expect);
}

#[test]
fn clean_handover_keeps_tracked_commits() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    {
        let (a, s) = local(&scratch("a"), Some(shipping(&store, 1)));
        create(&s);
        enqueue(&s, "e1", keys("k", 30), Some(Durability::Tracked)).unwrap();
        let p: Program = from_yaml(&format!(
            "request_id: c1\nissued_at: \"{T0}\"\nstatements:\n  - claim: {{from: work, limit: 10, lease: 60s, worker: w}}\n"
        ))
        .unwrap();
        let r = s.blocking_execute("t", "s", &p).unwrap();
        assert_eq!(r.results[0].as_array().unwrap().len(), 10);
        a.close().unwrap();
    }
    let mut b = engine(&scratch("b"), Some(shipping(&store, 2)));
    assert_eq!(drain_keys(&b, "d").len(), 20);
    b.set_now(Some("2030-01-01T00:01:01Z")).unwrap();
    assert_eq!(drain_keys(&b, "e").len(), 30);
}

#[test]
fn higher_epoch_fences_the_old_writer() {
    #[cfg(feature = "telemetry")]
    let Some(events) = record() else {
        return;
    };
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let (a, sa) = local(&scratch("a"), Some(shipping(&store, 1)));
    create(&sa);
    enqueue(&sa, "e1", keys("d", 10), Some(Durability::Durable)).unwrap();
    let b = engine(&scratch("b"), Some(shipping(&store, 2)));
    enqueue(&b, "e2", keys("n", 5), None).unwrap();
    let e = enqueue(&sa, "e3", keys("x", 5), Some(Durability::Durable)).unwrap_err();
    assert!(e == Error::NotOwner && !e.is_retryable(), "{e}");
    assert!(a.is_fenced(&key()));
    let e = enqueue(&sa, "e4", keys("y", 1), None).unwrap_err();
    assert!(e == Error::NotOwner && !e.is_retryable(), "{e}");
    let p: Program = from_yaml(
        "statements:\n  - select: {from: work, where: {eq: [key, d00000]}, fields: [id], limit: 1}\n",
    )
    .unwrap();
    let e = sa.blocking_execute("t", "s", &p).unwrap_err();
    assert!(e == Error::NotOwner && !e.is_retryable(), "{e}");
    #[cfg(feature = "telemetry")]
    {
        let stale = engine(&scratch("stale"), Some(shipping(&store, 1)));
        assert_eq!(
            stale.blocking_execute("t", "s", &p).unwrap_err(),
            Error::NotOwner
        );
        assert_eq!(
            stale.blocking_execute_batch("t", "s", &[p]).unwrap_err(),
            Error::NotOwner
        );
        let events = wait_for_events(&events, |seen| {
            seen.iter().any(|event| event.name == "ownership_fenced")
        });
        let fences: Vec<_> = events
            .iter()
            .filter(|event| event.name == "ownership_fenced")
            .collect();
        assert_eq!(fences.len(), 1, "{events:?}");
        assert_eq!(fences[0].fields["reason"], Value::Str("newer_owner".into()));
        assert_eq!(
            events
                .iter()
                .filter(|event| event.name == "execute_finished"
                    && event.fields["outcome"] == Value::Str("not_owner".into()))
                .count(),
            4
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event.name == "execute_batch_finished"
                    && event.fields["outcome"] == Value::Str("not_owner".into())
                    && event.fields["program_count"] == Value::U64(1)
                    && event.fields["item_errors"] == Value::U64(0))
                .count(),
            1
        );
    }
    let got = drain_keys(&b, "d");
    assert_eq!(got.len(), 15, "{got:?}");
    assert!(!got.iter().any(|k| k.starts_with('x')));
}

fn granted(store: &Arc<dyn LogStore>) -> Shipping {
    let mut s = shipping(store, 0);
    s.ownership = Ownership::Granted;
    s
}

fn create_space(s: &Session, space: &str) {
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();
    s.blocking_apply_schema("t", space, &schema, None).unwrap();
}

fn insert(s: &Session, space: &str, id: &str, n: usize) -> Result<Response, Error> {
    let rows: Vec<_> = (0..n)
        .map(|i| json!({"key": format!("{id}-{i}")}))
        .collect();
    let p: Program = serde_json::from_value(json!({
        "request_id": id,
        "issued_at": T0,
        "durability": "tracked",
        "statements": [{"insert": {"into": "work", "rows": rows}}],
    }))
    .unwrap();
    s.blocking_execute("t", space, &p)
}

#[test]
fn ungranted_request_is_refused_and_takes_nothing_over() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let (a, sa) = local(&scratch("a"), Some(granted(&store)));
    let schema: Schema = from_yaml("version: 1\nqueues:\n  work: {}\n").unwrap();
    let e = sa
        .blocking_apply_schema("t", "s", &schema, None)
        .unwrap_err();
    assert!(e == Error::NotOwner && e.is_busy(), "{e}");
    assert!(!a.acquire(&key(), 1).unwrap());
    create(&sa);
    enqueue(&sa, "e1", keys("a", 3), Some(Durability::Durable)).unwrap();

    let (b, sb) = local(&scratch("b"), Some(granted(&store)));
    let e = enqueue(&sb, "e2", keys("b", 1), None).unwrap_err();
    assert!(e == Error::NotOwner && e.is_busy(), "{e}");
    assert_eq!(
        sb.blocking_get_schema("t", "s").unwrap_err(),
        Error::NotOwner
    );
    assert!(b.open_spaces().is_empty());

    assert!(!a.is_fenced(&key()));
    let r = enqueue(&sa, "e3", keys("c", 2), Some(Durability::Durable)).unwrap();
    assert_eq!(r.durability, Some(Durability::Durable));
    assert_eq!(drain_keys(&sa, "d").len(), 5);
}

#[test]
fn release_closes_one_space_and_hands_it_over() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let (a, sa) = local(&scratch("a"), Some(granted(&store)));
    let other = SpaceKey::new("t", "s2");
    a.acquire(&key(), 1).unwrap();
    a.acquire(&other, 1).unwrap();
    create(&sa);
    create_space(&sa, "s2");
    insert(&sa, "s", "k", 20).unwrap();
    insert(&sa, "s2", "j", 5).unwrap();

    a.release(&key()).unwrap();
    assert_eq!(a.open_spaces(), vec![other.clone()]);
    let e = insert(&sa, "s", "late", 1).unwrap_err();
    assert!(e == Error::NotOwner && e.is_busy(), "{e}");
    insert(&sa, "s2", "more", 1).unwrap();

    let (b, sb) = local(&scratch("b"), Some(granted(&store)));
    assert!(b.acquire(&key(), 2).unwrap());
    assert_eq!(drain_keys(&sb, "d").len(), 20);
    insert(&sb, "s", "from-b", 2).unwrap();
    b.release(&key()).unwrap();
    assert!(a.acquire(&key(), 3).unwrap());
    let mut sa = sa;
    sa.set_now(Some("2030-01-01T00:01:01Z")).unwrap();
    assert_eq!(drain_keys(&sa, "e").len(), 22);
}

#[test]
fn lower_epoch_open_is_superseded() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let (b, sb) = local(&scratch("b"), Some(shipping(&store, 5)));
    create(&sb);
    b.close().unwrap();
    let a = engine(&scratch("a"), Some(shipping(&store, 4)));
    let e = enqueue(&a, "e1", keys("k", 1), None).unwrap_err();
    assert!(e == Error::NotOwner && !e.is_retryable(), "{e}");
}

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

#[test]
fn held_shipping_reports_tracked_then_backpressure() {
    #[cfg(feature = "telemetry")]
    let Some(events) = record() else {
        return;
    };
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
    #[cfg(feature = "telemetry")]
    {
        a.shipper(&key()).unwrap().flush().unwrap();
        wait_for_events(&events, |seen| seen.iter().any(is_stored_zero));
    }
    gate.hold.store(true, Ordering::SeqCst);
    let r = enqueue(&sa, "e1", keys("p", 5), Some(Durability::Durable)).unwrap();
    assert_eq!(r.durability, Some(Durability::Tracked));
    let mut refused = None;
    for n in 0..200 {
        let ks = keys(&format!("t{n}-"), 20);
        if let Err(e) = enqueue(&sa, &format!("t{n}"), ks, Some(Durability::Tracked)) {
            refused = Some(e);
            break;
        }
    }
    assert!(
        refused
            .as_ref()
            .is_some_and(|e| matches!(e, Error::RetryLater { .. }) && e.is_retryable()),
        "{refused:?}"
    );
    #[cfg(feature = "telemetry")]
    {
        let mut last = 0;
        for event in events
            .take()
            .iter()
            .filter(|event| event.name == "shipping_backlog")
        {
            assert_eq!(event.fields["change"], Value::Str("captured".into()));
            assert_eq!(event.fields["max_unshipped_bytes"], Value::U64(200 << 10));
            let Value::U64(bytes) = event.fields["unshipped_bytes"] else {
                unreachable!()
            };
            assert!(bytes > last, "{event:?}");
            last = bytes;
        }
        assert!(last > 200 << 10);
    }
    gate.hold.store(false, Ordering::SeqCst);
    let sh = a.shipper(&key()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sh.flush().is_err() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let (captured, shipped) = sh.watermarks();
    assert_eq!(captured, shipped);
    #[cfg(feature = "telemetry")]
    {
        let samples = wait_for_events(&events, |seen| seen.iter().any(is_stored_zero));
        let bytes: Vec<_> = samples
            .iter()
            .filter(|event| event.name == "shipping_backlog")
            .map(|event| {
                assert_eq!(event.fields["change"], Value::Str("stored".into()));
                let Value::U64(bytes) = event.fields["unshipped_bytes"] else {
                    unreachable!()
                };
                bytes
            })
            .collect();
        assert!(
            bytes.windows(2).all(|pair| pair[0] > pair[1]),
            "{samples:?}"
        );
    }
    let r = enqueue(&sa, "e1", keys("p", 5), Some(Durability::Durable)).unwrap();
    assert!(r.replayed);
    assert_eq!(r.durability, Some(Durability::Durable));
    #[cfg(feature = "telemetry")]
    assert!(
        events
            .take()
            .iter()
            .all(|event| event.name != "shipping_backlog")
    );
}

struct Slow {
    inner: DirLogStore,
    delay: Vec<(String, Duration)>,
    hold_log: AtomicBool,
}

impl Slow {
    fn new(root: PathBuf, delay: Vec<(String, Duration)>) -> Arc<Self> {
        Arc::new(Self {
            inner: DirLogStore::new(root),
            delay,
            hold_log: AtomicBool::new(false),
        })
    }
    fn gate(&self, key: &str) -> Result<(), String> {
        if self.hold_log.load(Ordering::SeqCst) && key.contains("/log/") {
            return Err("held".into());
        }
        for (pat, d) in &self.delay {
            if key.contains(pat.as_str()) {
                std::thread::sleep(*d);
            }
        }
        Ok(())
    }
}

impl LogStore for Slow {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        self.gate(key)?;
        self.inner.put_if_absent(key, body)
    }
    fn put_if_absent_body(
        &self,
        key: &str,
        body: &fireweed_turso::ship::Body,
    ) -> Result<bool, String> {
        self.gate(key)?;
        self.inner.put_if_absent_body(key, body)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.get(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.inner.list(prefix)
    }
}

#[test]
fn slow_store_across_checkpoints_restores() {
    let slow = Slow::new(
        scratch("store"),
        vec![
            ("/log/".into(), Duration::from_millis(15)),
            ("/img/".into(), Duration::from_millis(40)),
        ],
    );
    let store: Arc<dyn LogStore> = slow.clone();
    let mut expect = BTreeSet::new();
    {
        let mut s = shipping(&store, 1);
        s.checkpoint_bytes = 32 << 10;
        let a = engine(&scratch("a"), Some(s));
        create(&a);
        for b in 0..60 {
            let ks = keys(&format!("b{b:02}-"), 40);
            enqueue(&a, &format!("e{b}"), ks.clone(), Some(Durability::Tracked)).unwrap();
            expect.extend(ks);
        }
        let ks = keys("last-", 3);
        let r = enqueue(&a, "last", ks.clone(), Some(Durability::Durable)).unwrap();
        assert_eq!(r.durability, Some(Durability::Durable));
        expect.extend(ks);
    }
    let kinds: Vec<u8> = store
        .list("fleet/74/73/log/")
        .unwrap()
        .iter()
        .map(|k| store.get(k).unwrap().unwrap()[4])
        .collect();
    assert!(
        kinds.iter().filter(|k| matches!(**k, 4 | 5)).count() >= 2,
        "{kinds:?}"
    );
    assert!(!store.list("fleet/74/73/img/").unwrap().is_empty());
    let b = engine(&scratch("b"), Some(shipping(&store, 2)));
    assert_eq!(drain_keys(&b, "d"), expect);
}

#[test]
fn crash_between_image_and_its_reference_loses_nothing_acknowledged() {
    let slow = Slow::new(scratch("store"), vec![]);
    let store: Arc<dyn LogStore> = slow.clone();
    let mut expect = BTreeSet::new();
    let mut s = shipping(&store, 1);
    s.checkpoint_bytes = 32 << 10;
    let (a, sa) = local(&scratch("a"), Some(s));
    create(&sa);
    for b in 0..6 {
        let ks = keys(&format!("a{b}-"), 40);
        enqueue(&sa, &format!("a{b}"), ks.clone(), Some(Durability::Tracked)).unwrap();
        expect.extend(ks);
    }
    let ks = keys("ack-", 2);
    enqueue(&sa, "ack", ks.clone(), Some(Durability::Durable)).unwrap();
    expect.extend(ks);
    slow.hold_log.store(true, Ordering::SeqCst);
    let images = |n: usize| store.list("fleet/74/73/img/").unwrap().len() >= n;
    let before = store.list("fleet/74/73/img/").unwrap().len();
    for b in 0..40 {
        let ks = keys(&format!("u{b:02}-"), 40);
        let _ = enqueue(&sa, &format!("u{b}"), ks, Some(Durability::Tracked));
        if images(before + 1) {
            break;
        }
    }
    let t = std::time::Instant::now();
    while !images(before + 1) && t.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        images(before + 1),
        "no image was stored while the log was held"
    );
    a.crash();
    slow.hold_log.store(false, Ordering::SeqCst);
    let b = engine(&scratch("b"), Some(shipping(&store, 2)));
    let got = drain_keys(&b, "d");
    assert!(
        expect.is_subset(&got),
        "missing {:?}",
        expect.difference(&got).collect::<Vec<_>>()
    );
}

#[test]
fn a_slow_space_does_not_delay_another() {
    let slow = Slow::new(
        scratch("store"),
        vec![("736c6f77".into(), Duration::from_millis(600))],
    );
    let store: Arc<dyn LogStore> = slow.clone();
    let mut sh = shipping(&store, 1);
    sh.durable_wait = Duration::from_secs(10);
    let (_a, sa) = local(&scratch("a"), Some(sh));
    create(&sa);
    create_space(&sa, "slow");
    let durable = |space: &str, id: &str| {
        let p: Program = serde_json::from_value(json!({
            "request_id": id,
            "issued_at": T0,
            "durability": "durable",
            "statements": [{"insert": {"into": "work", "rows": [{"key": id}]}}],
        }))
        .unwrap();
        sa.blocking_execute("t", space, &p).unwrap()
    };
    std::thread::scope(|sc| {
        let h = sc.spawn(|| durable("slow", "x"));
        std::thread::sleep(Duration::from_millis(100));
        let t = std::time::Instant::now();
        let r = durable("s", "y");
        assert_eq!(r.durability, Some(Durability::Durable));
        assert!(
            t.elapsed() < Duration::from_millis(400),
            "{:?}",
            t.elapsed()
        );
        assert_eq!(h.join().unwrap().durability, Some(Durability::Durable));
    });
}

#[test]
fn inserts_run_a_constant_number_of_statements() {
    use fireweed_turso::ScanProbe;
    let probe = Arc::new(ScanProbe::default());
    let dir = scratch("inserts");
    let mut cfg = Config::new(&dir);
    cfg.probe = Some(probe.clone());
    let mut s = TursoExecutor::open(cfg).unwrap().session();
    s.set_now(Some(T0)).unwrap();
    let schema: Schema = from_yaml(
        r#"
version: 1
request_retention: 10m
queues:
  work:
    max_attempts: 2
    fields:
      n: {type: int}
      f: {type: float}
      note: {type: text}
      tags: {type: text_set, index: true}
tables:
  slots:
    key: [a, b]
    fields:
      a: {type: text}
      b: {type: int}
      v: {type: float}
  log:
    sequenced: true
    fields:
      event: {type: text}
      n: {type: int}
"#,
    )
    .unwrap();
    s.blocking_apply_schema("t", "s", &schema, None).unwrap();
    let run = |id: &str, stmts: serde_json::Value| -> Response {
        let p: Program = serde_json::from_value(json!({
            "request_id": id, "issued_at": T0, "statements": stmts,
        }))
        .unwrap();
        s.blocking_execute("t", "s", &p).unwrap()
    };
    let fill = |tag: &str, n: usize| -> (u64, Response) {
        let before = probe.statements();
        let r = run(
            tag,
            json!([
                {"insert": {"into": "work", "rows": (0..n).map(|i| json!({
                    "key": format!("{tag}-{i}"), "priority": i, "n": i,
                    "f": i as f64 + 0.5, "note": format!("say \"hi\" {i} 'x' \\ é"),
                    "tags": ["a", "b"], "body": {"i": i},
                })).collect::<Vec<_>>()}},
                {"insert": {"into": "slots", "rows": (0..n).map(|i| json!({
                    "a": format!("{tag}-{i}"), "b": i, "v": 1.5,
                })).collect::<Vec<_>>()}},
                {"insert": {"into": "log", "rows": (0..n).map(|i| json!({
                    "event": format!("e{i}"), "n": i,
                })).collect::<Vec<_>>()}},
            ]),
        );
        (probe.statements() - before, r)
    };
    fill("w", 1);
    let (small, _) = fill("s", 3);
    let (big, r) = fill("b", 300);
    assert_eq!(small, big, "statements grow with the rows");
    assert_eq!(probe.scans(), 0, "a key lookup scanned a table");
    let ids: Vec<i64> = r.results[2]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, (5..305).collect::<Vec<_>>());
    let r = run(
        "again",
        json!([{"insert": {"into": "work", "rows": [
            {"key": "b-1"}, {"key": "fresh"}, {"key": "b-2"}], "on_conflict": "skip"}}]),
    );
    let st: Vec<&str> = r.results[0]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["status"].as_str().unwrap())
        .collect();
    assert_eq!(st, ["exists", "inserted", "exists"]);
    let big_int = 9_007_199_254_740_993_i64;
    run(
        "edge",
        json!([{"insert": {"into": "work", "rows": [{"key": "edge",
            "n": big_int, "f": 0.1, "note": "123", "tags": []}]}}]),
    );
    let r = run(
        "read",
        json!([{"select": {"from": "work", "where": {"eq": ["key", "edge"]},
            "fields": ["n", "f", "note"], "limit": 1}}]),
    );
    let row = &r.results[0][0];
    assert_eq!(row["n"], big_int);
    assert_eq!(row["f"], 0.1);
    assert_eq!(row["note"], "123");
    let r = run(
        "read2",
        json!([{"select": {"from": "work", "where": {"eq": ["key", "b-7"]},
            "fields": ["note", "n", "f"], "limit": 1}}]),
    );
    let row = &r.results[0][0];
    assert_eq!(row["note"], "say \"hi\" 7 'x' \\ é");
    assert_eq!(row["n"], 7);
    assert_eq!(row["f"], 7.5);
}

#[test]
fn wide_inserts_split_across_statements() {
    let dir = scratch("wide");
    let s = engine(&dir, None);
    let fields: String = (0..40)
        .map(|i| format!("      c{i}: {{type: int}}\n"))
        .collect();
    let schema: Schema = from_yaml(&format!(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work:\n    max_attempts: 2\n    fields:\n{fields}"
    ))
    .unwrap();
    s.blocking_apply_schema("t", "s", &schema, None).unwrap();
    let rows: Vec<_> = (0..1000)
        .map(|i| {
            let mut r = json!({"key": format!("w{i}")});
            for c in 0..40 {
                r[format!("c{c}")] = json!(i * 100 + c);
            }
            r
        })
        .collect();
    let p: Program = serde_json::from_value(json!({
        "request_id": "wide", "issued_at": T0,
        "statements": [
            {"insert": {"into": "work", "rows": rows}},
            {"select": {"from": "work", "where": {"eq": ["key", "w999"]}, "fields": ["c0", "c39"], "limit": 1}},
        ],
    }))
    .unwrap();
    let r = s.blocking_execute("t", "s", &p).unwrap();
    assert_eq!(r.results[0].as_array().unwrap().len(), 1000);
    assert_eq!(r.results[1][0], json!({"c0": 99900, "c39": 99939}));
}

const WAIT: Duration = Duration::from_secs(2);

fn drain(sh: &Arc<fireweed_turso::ship::SpaceShipper>) {
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while sh.flush().is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "the shipper did not store its commits"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn read_only_durability_and_stale_batch_with_shipping() {
    let gate = Arc::new(Gate {
        inner: DirLogStore::new(scratch("store")),
        hold: AtomicBool::new(false),
    });
    let store: Arc<dyn LogStore> = gate.clone();
    let mut s = shipping(&store, 1);
    s.durable_wait = WAIT;
    let (a, sa) = local(&scratch("a"), Some(s));
    create(&sa);
    drain(&a.shipper(&key()).unwrap());
    let ins = enqueue(&sa, "i1", keys("k", 2), Some(Durability::Durable)).unwrap();
    assert!(ins.committed_at_least(Durability::Durable));

    gate.hold.store(true, Ordering::SeqCst);
    let cl_prog: Program = serde_json::from_value(json!({
        "durability": "tracked",
        "statements": [{"claim": {"from": "work", "limit": 2, "lease": "60s", "worker": "w1"}}]
    }))
    .unwrap();
    let cl = sa.blocking_execute("t", "s", &cl_prog).unwrap();
    assert_eq!(cl.durability, Some(Durability::Tracked));
    let id0 = cl.results[0][0]["id"].as_i64().unwrap();
    let tok0 = cl.results[0][0]["token"].as_str().unwrap().to_owned();
    let id1 = cl.results[0][1]["id"].as_i64().unwrap();

    let read_fast: Program = serde_json::from_value(json!({
        "statements": [{"select": {"from": "work", "where": {"in": ["id", [id0, id1]]}, "fields": ["id", "state"], "limit": 5}}]
    }))
    .unwrap();
    let t = std::time::Instant::now();
    let rf = sa.blocking_execute("t", "s", &read_fast).unwrap();
    assert!(
        t.elapsed() < WAIT,
        "a read with no durability asked waited {:?}",
        t.elapsed()
    );
    assert_eq!(rf.durability, None);
    assert!(!rf.committed_at_least(Durability::FireAndForget));
    assert_eq!(rf.results[0].as_array().unwrap().len(), 2);

    let read_dur: Program = serde_json::from_value(json!({
        "durability": "durable",
        "statements": [{"select": {"from": "work", "where": {"in": ["id", [id0, id1]]}, "fields": ["id", "state"], "limit": 5}}]
    }))
    .unwrap();
    let rd = sa.blocking_execute("t", "s", &read_dur).unwrap();
    assert_eq!(rd.durability, Some(Durability::Tracked));
    assert!(!rd.committed_at_least(Durability::Durable));

    gate.hold.store(false, Ordering::SeqCst);
    drain(&a.shipper(&key()).unwrap());
    let rd2 = sa.blocking_execute("t", "s", &read_dur).unwrap();
    assert_eq!(rd2.durability, Some(Durability::Durable));
    assert!(rd2.committed_at_least(Durability::Durable));

    let batch_prog: Program = serde_json::from_value(json!({
        "request_id": "rn-mix",
        "issued_at": T0,
        "durability": "durable",
        "statements": [{
            "renew": {
                "queue": "work",
                "items": [
                    {"id": id0, "token": tok0},
                    {"id": id1, "token": "wrong-token"}
                ],
                "lease": "120s",
                "require_all": false
            }
        }]
    }))
    .unwrap();
    let br = sa.blocking_execute("t", "s", &batch_prog).unwrap();
    assert!(br.committed_at_least(Durability::Durable));
    let fireweed_dsl::StatementResult::LeaseItems(res) =
        br.statement_result(&batch_prog, 0).unwrap()
    else {
        panic!("expected LeaseItems");
    };
    assert_eq!(res[0].status, fireweed_dsl::LeaseStatus::Applied);
    assert_eq!(res[1].status, fireweed_dsl::LeaseStatus::Stale);
}

struct Retrying {
    armed: AtomicBool,
    inner: DirLogStore,
    attempts: std::sync::atomic::AtomicUsize,
    fail_until: usize,
    release_first: AtomicBool,
}

impl LogStore for Retrying {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        if !self.armed.load(Ordering::SeqCst) {
            return self.inner.put_if_absent(key, body);
        }
        let n = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if n == 1 {
            while !self.release_first.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        if n <= self.fail_until {
            return Err("failing".into());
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

#[test]
fn a_durable_waiter_arriving_during_failing_puts_is_served_by_a_retry() {
    let store = Arc::new(Retrying {
        armed: AtomicBool::new(false),
        inner: DirLogStore::new(scratch("store")),
        attempts: std::sync::atomic::AtomicUsize::new(0),
        fail_until: 3,
        release_first: AtomicBool::new(false),
    });
    let dynstore: Arc<dyn LogStore> = store.clone();
    let (a, sa) = local(&scratch("a"), Some(shipping(&dynstore, 1)));
    create(&sa);
    a.shipper(&key()).unwrap().flush().unwrap();
    store.armed.store(true, Ordering::SeqCst);
    enqueue(&sa, "t0", keys("w", 1), Some(Durability::Tracked)).unwrap();
    let wait_for = |what: &str, ok: &dyn Fn() -> bool| {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !ok() {
            assert!(std::time::Instant::now() < deadline, "timed out: {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    wait_for("the first put is in the store", &|| {
        store.attempts.load(Ordering::SeqCst) >= 1
    });
    let sh = a.shipper(&key()).unwrap();
    assert!(sh.retry_pauses().is_empty(), "no put has failed yet");
    let r = std::thread::scope(|sc| {
        let w = sc.spawn(|| enqueue(&sa, "d1", keys("d", 1), Some(Durability::Durable)));
        wait_for("the durable waiter is registered", &|| sh.waiters() == 1);
        assert_eq!(store.attempts.load(Ordering::SeqCst), 1);
        store.release_first.store(true, Ordering::SeqCst);
        w.join().unwrap()
    })
    .unwrap();
    assert_eq!(r.durability, Some(Durability::Durable));
    assert!(
        store.attempts.load(Ordering::SeqCst) > 3,
        "the waiter was answered without a retry landing"
    );
    assert_eq!(
        sh.retry_pauses(),
        vec![Duration::from_millis(10); store.fail_until]
    );
    let (captured, shipped) = sh.watermarks();
    assert!(shipped >= captured, "{shipped} < {captured}");
}

#[test]
fn replay_recheck_and_fenced_after_commit() {
    let store_dir = scratch("store");
    let gate = Arc::new(Gate {
        inner: DirLogStore::new(store_dir.clone()),
        hold: AtomicBool::new(false),
    });
    let store: Arc<dyn LogStore> = gate.clone();
    let mut s = shipping(&store, 1);
    s.durable_wait = Duration::from_millis(200);
    let (a, sa) = local(&scratch("a"), Some(s));
    create(&sa);

    gate.hold.store(true, Ordering::SeqCst);
    let r1 = enqueue(&sa, "e1", keys("k", 2), Some(Durability::Durable)).unwrap();
    assert_eq!(r1.durability, Some(Durability::Tracked));
    assert!(!r1.committed_at_least(Durability::Durable));

    gate.hold.store(false, Ordering::SeqCst);
    let sh = a.shipper(&key()).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sh.flush().is_err() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let r_replay = enqueue(&sa, "e1", keys("k", 2), Some(Durability::Durable)).unwrap();
    assert!(r_replay.replayed);
    assert!(r_replay.committed_at_least(Durability::Durable));

    gate.hold.store(true, Ordering::SeqCst);
    let _ = enqueue(&sa, "e2", keys("m", 1), Some(Durability::Tracked)).unwrap();
    let direct: Arc<dyn LogStore> = Arc::new(DirLogStore::new(store_dir));
    let (_b, sb) = local(&scratch("b"), Some(shipping(&direct, 2)));
    assert!(sb.blocking_get_schema("t", "s").unwrap().is_some());
    gate.hold.store(false, Ordering::SeqCst);
    let err = enqueue(&sa, "e3", keys("z", 1), Some(Durability::Durable)).unwrap_err();
    assert_eq!(err, Error::NotOwner);

    let b_e1 = enqueue(&sb, "e1", keys("k", 2), Some(Durability::Durable)).unwrap();
    assert!(b_e1.replayed);
    assert!(b_e1.committed_at_least(Durability::Durable));
    let b_e3 = enqueue(&sb, "e3", keys("z", 1), Some(Durability::Durable)).unwrap();
    assert!(!b_e3.replayed);
    assert!(b_e3.committed_at_least(Durability::Durable));
}

#[test]
fn durable_request_wakes_uploader_before_ship_interval() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let mut s = shipping(&store, 1);
    s.interval = Duration::from_secs(5);
    s.durable_wait = Duration::from_secs(2);
    let (_a, sa) = local(&scratch("a"), Some(s));
    create(&sa);
    enqueue(&sa, "t0", keys("w", 1), Some(Durability::Tracked)).unwrap();
    let t0 = std::time::Instant::now();
    let r = enqueue(&sa, "d1", keys("d", 1), Some(Durability::Durable)).unwrap();
    let elapsed = t0.elapsed();
    assert_eq!(r.durability, Some(Durability::Durable));
    assert!(
        elapsed < Duration::from_secs(1),
        "durable commit waited {elapsed:?} instead of waking uploader early"
    );
}

#[test]
fn passive_and_truncate_checkpoints_restore_cleanly() {
    #[cfg(feature = "telemetry")]
    let Some(events) = record() else {
        return;
    };
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let mut s = shipping(&store, 1);
    s.checkpoint_bytes = 5 << 20;
    let (a, sa) = local(&scratch("a"), Some(s));
    create(&sa);
    #[cfg(feature = "telemetry")]
    {
        let startup = events.take();
        let checkpoints: Vec<_> = startup
            .iter()
            .filter(|event| event.name == "checkpoint_finished")
            .collect();
        assert_eq!(checkpoints.len(), 1, "{startup:?}");
        assert_eq!(checkpoints[0].fields["mode"], Value::Str("truncate".into()));
        assert_eq!(checkpoints[0].fields["ok"], Value::Bool(true));
    }
    let mut expected = BTreeSet::new();
    let pad = "p".repeat(1024);
    for b in 0..10 {
        let rows: Vec<_> = (0..500)
            .map(|i| {
                let k = format!("b{b:02}-{i:04}");
                expected.insert(k.clone());
                json!({"key": k, "priority": i, "body": {"pad": pad}})
            })
            .collect();
        let p: Program = serde_json::from_value(json!({
            "request_id": format!("batch-{b}"),
            "issued_at": T0,
            "durability": "tracked",
            "statements": [{"insert": {"into": "work", "rows": rows}}],
        }))
        .unwrap();
        sa.blocking_execute("t", "s", &p).unwrap();
    }
    #[cfg(feature = "telemetry")]
    {
        let checkpoint = |event: &Entry, mode: &str| {
            event.name == "checkpoint_finished" && event.fields["mode"] == Value::Str(mode.into())
        };
        let mut checkpoints = wait_for_events(&events, |seen| {
            seen.iter().any(|e| checkpoint(e, "passive"))
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        for n in 0.. {
            if checkpoints.iter().any(|e| checkpoint(e, "truncate")) {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{checkpoints:?}");
            let key = format!("after-passive-{n}");
            enqueue(&sa, &key, [key.clone()], Some(Durability::Tracked)).unwrap();
            expected.insert(key);
            std::thread::sleep(Duration::from_millis(10));
            checkpoints.extend(events.take());
        }
        assert!(
            checkpoints
                .iter()
                .filter(|event| event.name == "checkpoint_finished")
                .all(|event| event.fields["ok"] == Value::Bool(true)),
            "{checkpoints:?}"
        );
    }
    a.close().unwrap();

    let (_b, sb) = local(&scratch("b"), Some(shipping(&store, 2)));
    assert_eq!(drain_keys(&sb, "after-passive-truncate"), expected);
}

#[cfg(feature = "telemetry")]
#[test]
fn runtime_events_cover_blocking_async_and_sweep_without_user_values() {
    use fireweed_dsl::{Executor, Status, Swept, check};

    let Some(events) = record() else {
        return;
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    let tenant = "private-tenant";
    let space = "private-space";
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  private_object: {max_attempts: unlimited}\n",
    )
    .unwrap();
    let program = |id, statement: serde_json::Value| {
        serde_json::from_value::<Program>(json!({
            "request_id": id, "issued_at": T0, "statements": [statement],
        }))
        .unwrap()
    };
    let insert = |id| {
        program(
            id,
            json!({"insert": {"into": "private_object", "on_conflict": "reject",
                          "rows": [{"key": "private-key", "body": {"data": "private-payload"}}]}}),
        )
    };
    let claim = program(
        "private-claim",
        json!({"claim": {"from": "private_object", "limit": 1, "lease": "60s", "worker": "private-worker"}}),
    );

    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("telemetry-store")));
    for ship in [None, Some(shipping(&store, 1))] {
        let (engine, mut session) = local(&scratch("telemetry"), ship);
        session
            .blocking_apply_schema(tenant, space, &schema, None)
            .unwrap();

        let committed = session
            .blocking_execute(tenant, space, &insert("private-insert"))
            .unwrap();
        assert_eq!(committed.status, Status::Committed);
        rt.block_on(async {
            let rejected = session
                .execute(tenant, space, &insert("private-reject"))
                .await
                .unwrap();
            assert_eq!(rejected.status, Status::Rejected);
            assert!(matches!(
                session.execute(tenant, space, &insert("")).await,
                Err(Error::Invalid(_))
            ));
            let batch = session
                .execute_batch(
                    tenant,
                    space,
                    &[claim.clone(), insert("private-batch"), insert("")],
                )
                .await
                .unwrap();
            assert_eq!(batch[0].as_ref().unwrap().status, Status::Committed);
            assert_eq!(batch[1].as_ref().unwrap().status, Status::Rejected);
            assert!(matches!(batch[2], Err(Error::Invalid(_))));
        });
        assert!(matches!(
            session.blocking_execute_batch(
                tenant,
                space,
                &vec![claim.clone(); check::MAX_BATCH + 1]
            ),
            Err(Error::Invalid(_))
        ));

        session.set_now(Some("2030-01-01T00:11:00Z")).unwrap();
        let swept = rt.block_on(session.sweep(tenant, space, 100)).unwrap();
        assert_eq!(swept.expired_leases, 1);
        assert!(swept.deleted > 0);
        let empty = session.blocking_sweep(tenant, space, 100).unwrap();
        assert_eq!(empty, Swept::default());
        assert_eq!(
            session.blocking_sweep(tenant, "missing", 100),
            Err(Error::SpaceNotFound)
        );
        engine.close().unwrap();

        let events = events.take();
        let rendered = format!("{events:?}");
        for private in [
            tenant,
            space,
            "private_object",
            "private-key",
            "private-payload",
            "private-insert",
            "private-worker",
        ] {
            assert!(!rendered.contains(private), "{rendered}");
        }
        let executions: Vec<_> = events
            .iter()
            .filter(|e| e.name == "execute_finished")
            .collect();
        assert_eq!(executions.len(), 3, "{events:?}");
        for (event, outcome) in executions.iter().zip(["committed", "rejected", "error"]) {
            assert_eq!(event.fields["outcome"], Value::Str(outcome.into()));
        }

        let batches: Vec<_> = events
            .iter()
            .filter(|e| e.name == "execute_batch_finished")
            .collect();
        assert_eq!(batches.len(), 2, "{events:?}");
        for (event, (outcome, programs, errors)) in batches
            .iter()
            .zip([("ok", 3, 1), ("error", (check::MAX_BATCH + 1) as u64, 0)])
        {
            assert_eq!(event.fields["outcome"], Value::Str(outcome.into()));
            assert_eq!(event.fields["program_count"], Value::U64(programs));
            assert_eq!(event.fields["item_errors"], Value::U64(errors));
        }

        let sweeps: Vec<_> = events
            .iter()
            .filter(|e| e.name == "sweep_finished")
            .collect();
        assert_eq!(sweeps.len(), 2, "{events:?}");
        for (event, expected) in sweeps.iter().zip([swept, empty]) {
            assert_eq!(
                event.fields["expired_leases"],
                Value::U64(expected.expired_leases)
            );
            assert_eq!(event.fields["deleted"], Value::U64(expected.deleted));
        }
    }
}

#[test]
fn batch_fsync_covers_fire_and_forget_write_with_durable_read() {
    let s = engine(&scratch("batch-fsync"), None);
    create(&s);

    let write_prog = |id: &str, key: &str, durability: &str| -> Program {
        serde_json::from_value(json!({
            "request_id": id,
            "issued_at": T0,
            "durability": durability,
            "statements": [{"insert": {"into": "work", "rows": [{"key": key}]}}],
        }))
        .unwrap()
    };
    let read_prog = |key: &str, durability: Option<&str>| -> Program {
        let mut v = json!({
            "statements": [{"select": {"from": "work", "where": {"eq": ["key", key]}, "fields": ["key"], "limit": 5}}]
        });
        if let Some(d) = durability {
            v["durability"] = json!(d);
        }
        serde_json::from_value(v).unwrap()
    };

    let solo = s
        .blocking_execute(
            "t",
            "s",
            &write_prog("faf-solo", "k-solo", "fire_and_forget"),
        )
        .unwrap();
    assert_eq!(solo.durability, Some(Durability::FireAndForget));
    assert_eq!(s.last_sync("t", "s").unwrap(), Some(false));

    let out = s
        .blocking_execute_batch(
            "t",
            "s",
            &[
                write_prog("faf-mix", "k-mix", "fire_and_forget"),
                read_prog("k-mix", Some("durable")),
            ],
        )
        .unwrap();
    assert_eq!(
        out[0].as_ref().unwrap().durability,
        Some(Durability::FireAndForget)
    );
    let r1 = out[1].as_ref().unwrap();
    assert_eq!(r1.durability, Some(Durability::Tracked));
    assert_eq!(r1.results[0].as_array().unwrap().len(), 1);
    assert_eq!(s.last_sync("t", "s").unwrap(), Some(true));

    let out = s
        .blocking_execute_batch(
            "t",
            "s",
            &[
                write_prog("faf-plain", "k-plain", "fire_and_forget"),
                read_prog("k-plain", None),
            ],
        )
        .unwrap();
    assert_eq!(
        out[0].as_ref().unwrap().durability,
        Some(Durability::FireAndForget)
    );
    assert_eq!(out[1].as_ref().unwrap().durability, None);
    assert_eq!(s.last_sync("t", "s").unwrap(), Some(false));

    let out = s
        .blocking_execute_batch(
            "t",
            "s",
            &[
                write_prog("faf-tracked", "k-faf-tr", "fire_and_forget"),
                write_prog("tr-mix", "k-tr", "tracked"),
            ],
        )
        .unwrap();
    assert_eq!(
        out[0].as_ref().unwrap().durability,
        Some(Durability::FireAndForget)
    );
    assert_eq!(
        out[1].as_ref().unwrap().durability,
        Some(Durability::Tracked)
    );
    assert_eq!(s.last_sync("t", "s").unwrap(), Some(true));

    let out = s
        .blocking_execute_batch("t", "s", &[read_prog("k-mix", Some("durable"))])
        .unwrap();
    assert_eq!(
        out[0].as_ref().unwrap().durability,
        Some(Durability::Tracked)
    );
    assert_eq!(s.last_sync("t", "s").unwrap(), Some(false));
}

#[test]
fn batch_waits_at_most_once_for_durable_programs() {
    let gate = Arc::new(Gate {
        inner: DirLogStore::new(scratch("batch-wait-store")),
        hold: AtomicBool::new(false),
    });
    let store: Arc<dyn LogStore> = gate.clone();
    let mut s = shipping(&store, 1);
    s.durable_wait = WAIT;
    let (a, sa) = local(&scratch("batch-wait"), Some(s));
    create(&sa);
    drain(&a.shipper(&key()).unwrap());

    let write_prog = |id: &str, key: &str, durability: &str| -> Program {
        serde_json::from_value(json!({
            "request_id": id,
            "issued_at": T0,
            "durability": durability,
            "statements": [{"insert": {"into": "work", "rows": [{"key": key}]}}],
        }))
        .unwrap()
    };
    let read_prog = |key: &str, durability: Option<&str>| -> Program {
        let mut v = json!({
            "statements": [{"select": {"from": "work", "where": {"eq": ["key", key]}, "fields": ["key"], "limit": 5}}]
        });
        if let Some(d) = durability {
            v["durability"] = json!(d);
        }
        serde_json::from_value(v).unwrap()
    };

    gate.hold.store(true, Ordering::SeqCst);
    let batch = vec![
        write_prog("dw-0", "dw-0", "durable"),
        write_prog("dw-1", "dw-1", "durable"),
        write_prog("dw-2", "dw-2", "durable"),
        read_prog("dw-0", Some("durable")),
        read_prog("dw-1", Some("durable")),
        read_prog("dw-2", Some("durable")),
        write_prog("tw-0", "tw-0", "tracked"),
        write_prog("fw-0", "fw-0", "fire_and_forget"),
        read_prog("dw-0", None),
    ];
    let t0 = std::time::Instant::now();
    let out = sa.blocking_execute_batch("t", "s", &batch).unwrap();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < 2 * WAIT,
        "batch waited {elapsed:?} instead of waiting at most once"
    );
    for (i, item) in out.iter().enumerate().take(6) {
        assert_eq!(
            item.as_ref().unwrap().durability,
            Some(Durability::Tracked),
            "item {i}"
        );
    }
    assert_eq!(
        out[6].as_ref().unwrap().durability,
        Some(Durability::Tracked)
    );
    assert_eq!(
        out[7].as_ref().unwrap().durability,
        Some(Durability::FireAndForget)
    );
    assert_eq!(out[8].as_ref().unwrap().durability, None);
    assert_eq!(sa.last_sync("t", "s").unwrap(), Some(true));

    let t0 = std::time::Instant::now();
    let out = sa
        .blocking_execute_batch(
            "t",
            "s",
            &[
                write_prog("", "bad", "durable"),
                write_prog("tw-1", "tw-1", "tracked"),
            ],
        )
        .unwrap();
    let elapsed = t0.elapsed();
    assert!(matches!(out[0], Err(Error::Invalid(_))));
    assert_eq!(
        out[1].as_ref().unwrap().durability,
        Some(Durability::Tracked)
    );
    assert!(
        elapsed < WAIT,
        "batch waited {elapsed:?} with no succeeding durable program"
    );

    gate.hold.store(false, Ordering::SeqCst);
    drain(&a.shipper(&key()).unwrap());
    let out = sa
        .blocking_execute_batch(
            "t",
            "s",
            &[
                write_prog("fw-1", "fw-1", "fire_and_forget"),
                read_prog("fw-1", Some("durable")),
                write_prog("dw-3", "dw-3", "durable"),
            ],
        )
        .unwrap();
    assert_eq!(
        out[0].as_ref().unwrap().durability,
        Some(Durability::FireAndForget)
    );
    assert_eq!(
        out[1].as_ref().unwrap().durability,
        Some(Durability::Durable)
    );
    assert_eq!(
        out[2].as_ref().unwrap().durability,
        Some(Durability::Durable)
    );
    assert_eq!(sa.last_sync("t", "s").unwrap(), Some(true));
}

#[test]
fn empty_ids_are_refused_by_every_entry_point() {
    let dir = scratch("empty-ids");
    let (l, s) = local(&dir, None);
    let read: Program = from_yaml(
        "statements:\n  - select: {from: work, where: {eq: [key, k]}, fields: [id], limit: 1}\n",
    )
    .unwrap();
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();

    for (tenant, space) in [("", "acme"), ("acme", ""), ("", "")] {
        assert!(
            matches!(
                s.blocking_execute(tenant, space, &read),
                Err(Error::Invalid(_))
            ),
            "execute {tenant:?}/{space:?}"
        );
        assert!(matches!(
            s.blocking_get_schema(tenant, space),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            s.blocking_apply_schema(tenant, space, &schema, None),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            s.blocking_execute_batch(tenant, space, std::slice::from_ref(&read)),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            s.blocking_sweep(tenant, space, 1),
            Err(Error::Invalid(_))
        ));
    }
    assert!(l.open_spaces().is_empty(), "{:?}", l.open_spaces());

    create(&s);
    assert_eq!(l.open_spaces(), vec![SpaceKey::new("t", "s")]);
}

#[test]
fn acquire_and_release_refuse_empty_ids() {
    let dir = scratch("acquire-release-empty");
    let (l, _s) = local(&dir, None);
    for (tenant, space) in [("", "acme"), ("acme", ""), ("", "")] {
        let key = SpaceKey::new(tenant, space);
        assert!(
            matches!(l.acquire(&key, 1), Err(Error::Invalid(_))),
            "acquire {tenant:?}/{space:?}"
        );
        assert!(
            matches!(l.release(&key), Err(Error::Invalid(_))),
            "release {tenant:?}/{space:?}"
        );
    }
    assert!(l.open_spaces().is_empty(), "{:?}", l.open_spaces());
}

#[test]
fn spaces_are_listed_after_the_engine_is_closed_and_opened_again() {
    let dir = scratch("list-spaces");
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();
    let made = [
        ("acme corp", "east"),
        ("acme corp", "a/b"),
        ("acme corp", "größe"),
        ("beta", "east"),
    ];
    {
        let engine = TursoExecutor::open(Config::new(&dir)).unwrap();
        assert!(engine.session().blocking_list_spaces().unwrap().is_empty());
        let s = engine.session();
        for (t, sp) in made {
            s.blocking_apply_schema(t, sp, &schema, None).unwrap();
        }
        assert!(
            s.blocking_apply_schema("acme corp", "refused", &schema, Some(1))
                .is_err()
        );
        engine.close().unwrap();
    }
    let engine = TursoExecutor::open(Config::new(&dir)).unwrap();
    let mut want: Vec<(String, String)> = made
        .iter()
        .map(|(t, s)| (t.to_string(), s.to_string()))
        .collect();
    want.sort();
    for _ in 0..2 {
        let got: Vec<(String, String)> = engine
            .session()
            .blocking_list_spaces()
            .unwrap()
            .into_iter()
            .map(|a| (a.tenant, a.space))
            .collect();
        assert_eq!(got, want);
    }
    assert!(
        engine
            .session()
            .blocking_get_schema("beta", "east")
            .unwrap()
            .is_some()
    );
}

#[test]
fn reversed_claim_filter_claims_the_same_items_as_fast() {
    const ITEMS: usize = 20_000;
    const CAMPAIGNS: usize = 1000;
    const ROUNDS: usize = 5;
    let dir = scratch("reversed-claim");
    let mut s = TursoExecutor::open(Config::new(&dir)).unwrap().session();
    s.set_now(Some(T0)).unwrap();
    let schema: Schema = from_yaml(
        r#"
version: 1
request_retention: 10m
queues:
  work:
    max_attempts: unlimited
    fields:
      campaign: {type: text, index: true}
"#,
    )
    .unwrap();
    s.blocking_apply_schema("t", "s", &schema, None).unwrap();
    for start in (0..ITEMS).step_by(1000) {
        let rows: Vec<_> = (start..start + 1000)
            .map(|i| {
                json!({"key": format!("w{i:05}"),
                       "campaign": format!("c{}", i % CAMPAIGNS)})
            })
            .collect();
        let p: Program = serde_json::from_value(json!({
            "request_id": format!("fill-{start}"), "issued_at": T0,
            "statements": [{"insert": {"into": "work", "rows": rows}}],
        }))
        .unwrap();
        s.blocking_execute("t", "s", &p).unwrap();
    }
    let claim = |campaign: usize, filter: serde_json::Value| -> Duration {
        let p: Program = serde_json::from_value(json!({
            "request_id": format!("claim-{campaign}"), "issued_at": T0,
            "statements": [{"claim": {"from": "work", "where": filter,
                                      "limit": 100, "lease": "60s", "worker": "w"}}],
        }))
        .unwrap();
        let t = std::time::Instant::now();
        let r = s.blocking_execute("t", "s", &p).unwrap();
        let took = t.elapsed();
        let keys: Vec<String> = r.results[0]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["key"].as_str().unwrap().to_owned())
            .collect();
        let want: Vec<String> = (campaign..ITEMS)
            .step_by(CAMPAIGNS)
            .map(|i| format!("w{i:05}"))
            .collect();
        assert_eq!(keys, want, "the claim returns its campaign's items");
        took
    };
    let (mut normal, mut reversed) = (Duration::MAX, Duration::MAX);
    for round in 0..ROUNDS {
        let (a, b) = (2 * round, 2 * round + 1);
        normal = normal.min(claim(a, json!({"eq": ["campaign", format!("c{a}")]})));
        reversed = reversed.min(claim(
            b,
            json!({"eq": [{"value": format!("c{b}")}, {"field": "campaign"}]}),
        ));
    }
    assert!(
        reversed < normal * 3,
        "best claim took {reversed:?} with the operands reversed, {normal:?} in the normal order"
    );
}

fn listed(s: &Session) -> Result<Vec<String>, Error> {
    Ok(s.blocking_list_spaces()?
        .into_iter()
        .map(|a| a.space)
        .collect())
}

#[test]
fn listing_spaces_refuses_no_call_that_runs_at_the_same_time() {
    let dir = scratch("list-concurrent");
    let want: Vec<String> = (0..40).map(|i| format!("s{i:02}")).collect();
    {
        let (l, s) = local(&dir, None);
        for sp in &want {
            create_space(&s, sp);
        }
        l.close().unwrap();
    }
    let (_l, s) = local(&dir, None);
    std::thread::scope(|t| {
        for _ in 0..2 {
            t.spawn(|| {
                for _ in 0..3 {
                    assert_eq!(listed(&s), Ok(want.clone()));
                }
            });
        }
        t.spawn(|| {
            for round in 0..3 {
                for sp in &want {
                    let r = insert(&s, sp, &format!("w{round}"), 1);
                    assert!(r.is_ok(), "{sp}: {r:?}");
                }
            }
        });
    });
}

#[test]
fn listing_spaces_takes_none_over_and_names_one_that_moved_away() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let dir = scratch("a");
    let (a, sa) = local(&dir, Some(shipping(&store, 1)));
    for sp in ["moved", "stays"] {
        create_space(&sa, sp);
        insert(&sa, sp, "a1", 3).unwrap();
        a.shipper(&SpaceKey::new("t", sp)).unwrap().flush().unwrap();
    }
    let (b, sb) = local(&scratch("b"), Some(shipping(&store, 2)));
    insert(&sb, "moved", "b1", 2).unwrap();
    assert_eq!(insert(&sa, "moved", "a2", 1).err(), None);
    let moved = SpaceKey::new("t", "moved");
    let _ = a.shipper(&moved).unwrap().flush();
    assert!(a.is_fenced(&moved));
    let all = || Ok(vec!["moved".to_string(), "stays".to_string()]);
    assert_eq!(listed(&sa), all());
    let _ = a.close();

    let (_c, sc) = local(&dir, Some(shipping(&store, 3)));
    assert_eq!(listed(&sc), all());
    insert(&sb, "moved", "b2", 2).unwrap();
    b.shipper(&moved).unwrap().flush().unwrap();
    assert!(
        !b.is_fenced(&moved),
        "the list took the space from its owner"
    );
}

#[test]
fn listing_spaces_leaves_out_a_failed_creation_that_another_engine_holds() {
    let dir = scratch("list-failed-elsewhere");
    let (_a, sa) = local(&dir, None);
    create_space(&sa, "made");
    let schema: Schema = from_yaml("version: 1\nqueues:\n  work: {max_attempts: 1}\n").unwrap();
    let refused = sa.blocking_apply_schema("t", "later", &schema, Some(1));
    assert!(refused.is_err());

    let (_b, sb) = local(&dir, None);
    assert_eq!(listed(&sb), Ok(vec!["made".to_string()]));
    sa.blocking_apply_schema("t", "later", &schema, None)
        .unwrap();
    assert_eq!(
        listed(&sb),
        Ok(vec!["later".to_string(), "made".to_string()])
    );
    insert(&sa, "made", "a1", 1).unwrap();
}

#[cfg(unix)]
#[test]
fn listing_spaces_fails_rather_than_leave_out_an_unreadable_directory() {
    use std::os::unix::fs::PermissionsExt;
    let dir = scratch("list-unreadable");
    let (l, s) = local(&dir, None);
    create_space(&s, "hidden");
    l.close().unwrap();
    let tenant = std::fs::read_dir(&dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let space = std::fs::read_dir(&tenant)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let (_l, s) = local(&dir, None);
    for closed in [&tenant, &space] {
        let allow =
            |mode| std::fs::set_permissions(closed, std::fs::Permissions::from_mode(mode)).unwrap();
        allow(0o000);
        let as_root = std::fs::read_dir(closed).is_ok();
        let r = listed(&s);
        allow(0o755);
        if !as_root {
            assert!(matches!(r, Err(Error::Unavailable(_))), "{r:?}");
        }
        assert_eq!(listed(&s), Ok(vec!["hidden".to_string()]));
    }
}

fn space_dir(dir: &std::path::Path, sp: &str) -> PathBuf {
    let hex: String = sp.bytes().map(|b| format!("{b:02x}")).collect();
    dir.join("74").join(hex)
}

fn as_an_older_build_leaves_it(dir: &std::path::Path, sp: &str) {
    std::fs::write(space_dir(dir, sp).join("space.lock"), b"").unwrap();
}

fn refuse_creation(s: &Session, sp: &str) {
    let schema: Schema = from_yaml("version: 1\nqueues:\n  work: {max_attempts: 1}\n").unwrap();
    assert!(matches!(
        s.blocking_apply_schema("t", sp, &schema, Some(1)),
        Err(Error::SchemaConflict { current: None })
    ));
}

#[test]
fn listing_spaces_of_an_older_build_leaves_their_files_as_they_are() {
    let dir = scratch("list-older");
    let (l, s) = local(&dir, None);
    create_space(&s, "closed");
    insert(&s, "closed", "a1", 3).unwrap();
    create_space(&s, "crashed");
    insert(&s, "crashed", "a1", 3).unwrap();
    refuse_creation(&s, "refused");
    l.release(&SpaceKey::new("t", "closed")).unwrap();
    l.crash();
    for sp in ["closed", "crashed", "refused"] {
        as_an_older_build_leaves_it(&dir, sp);
    }
    std::fs::create_dir_all(space_dir(&dir, "empty")).unwrap();
    std::fs::write(space_dir(&dir, "empty").join("space.db"), b"").unwrap();
    let files = || {
        let mut all = std::collections::BTreeMap::new();
        for sp in ["closed", "crashed", "refused", "empty"] {
            for f in std::fs::read_dir(space_dir(&dir, sp)).unwrap() {
                let path = f.unwrap().path();
                if !path.ends_with("space.lock") {
                    all.insert(path.clone(), std::fs::read(path).unwrap());
                }
            }
        }
        all
    };
    let before = files();
    let (_l, s) = local(&dir, None);
    for _ in 0..2 {
        assert_eq!(
            listed(&s),
            Ok(vec!["closed".to_string(), "crashed".to_string()])
        );
    }
    assert!(files() == before, "the list changed a file of a space");
    for sp in ["closed", "crashed"] {
        insert(&s, sp, "b1", 1).unwrap();
    }
}

#[test]
fn listing_an_unmarked_space_does_not_take_it_from_a_reader() {
    let dir = scratch("list-unmarked");
    {
        let (l, s) = local(&dir, None);
        create_space(&s, "made");
        l.close().unwrap();
    }
    as_an_older_build_leaves_it(&dir, "made");
    let (_reader_engine, reader) = local(&dir, None);
    let (_lister_engine, lister) = local(&dir, None);
    let db = space_dir(&dir, "made").join("space.db");
    for _ in 0..40 {
        as_an_older_build_leaves_it(&dir, "made");
        std::thread::scope(|t| {
            let listed = t.spawn(|| lister.blocking_list_spaces());
            let schema = t.spawn(|| reader.blocking_get_schema("t", "made"));
            let schema = schema.join().unwrap();
            match &schema {
                Err(Error::NotOwner) => panic!("the list took the space: {schema:?}"),
                Err(e) => panic!("the reader failed: {e}"),
                Ok(None) => panic!("the reader did not see the space"),
                Ok(Some(_)) => {}
            }
            match listed.join().unwrap() {
                Ok(names) => {
                    assert!(
                        names.iter().any(|a| a.space == "made"),
                        "the list left the space out: {names:?}"
                    );
                }
                Err(Error::Unavailable(msg)) => {
                    assert!(
                        msg.contains(&db.display().to_string()),
                        "an unreadable space names its database: {msg}"
                    );
                }
                Err(e) => panic!("{e:?}"),
            }
        });
    }
}

#[test]
fn listing_spaces_fails_when_an_interrupted_restore_hides_whether_there_is_one() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    {
        let (a, sa) = local(&scratch("a"), Some(shipping(&store, 1)));
        create_space(&sa, "made");
        refuse_creation(&sa, "refused");
        a.close().unwrap();
    }
    for (sp, want) in [("made", vec!["made".to_string()]), ("refused", vec![])] {
        for database_is_gone in [false, true] {
            let dir = scratch("b");
            let open = || local(&dir, Some(shipping(&store, 2)));
            {
                let (b, sb) = open();
                sb.blocking_get_schema("t", sp).unwrap();
                b.close().unwrap();
            }
            as_an_older_build_leaves_it(&dir, sp);
            let space = space_dir(&dir, sp);
            std::fs::write(space.join("space.db.restoring"), b"").unwrap();
            if database_is_gone {
                std::fs::remove_file(space.join("space.db")).unwrap();
            }
            let (_b, sb) = open();
            let r = listed(&sb);
            assert!(matches!(r, Err(Error::Unavailable(_))), "{sp}: {r:?}");
            assert_eq!(
                sb.blocking_get_schema("t", sp).unwrap().is_some(),
                sp == "made"
            );
            assert_eq!(listed(&sb), Ok(want.clone()), "{sp}");
        }
    }
}

#[test]
fn listing_spaces_names_a_shipped_space_once_it_has_been_opened_here() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    {
        let (a, sa) = local(&scratch("origin"), Some(shipping(&store, 1)));
        create_space(&sa, "remote");
        insert(&sa, "remote", "seed", 3).unwrap();
        a.shipper(&SpaceKey::new("t", "remote"))
            .unwrap()
            .flush()
            .unwrap();
        a.close().unwrap();
    }
    let (_b, sb) = local(&scratch("here"), Some(shipping(&store, 2)));
    assert_eq!(listed(&sb), Ok(vec![]));
    assert!(sb.blocking_get_schema("t", "remote").unwrap().is_some());
    assert_eq!(listed(&sb), Ok(vec!["remote".to_string()]));
}

#[test]
fn listing_spaces_does_not_wait_or_skip_a_space_while_it_is_restored() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    {
        let (a, sa) = local(&scratch("origin"), Some(shipping(&store, 1)));
        create_space(&sa, "restored");
        for n in 0..20 {
            let rows: Vec<_> = (0..80)
                .map(|i| json!({"key": format!("k{n}-{i}"), "body": {"pad": "x".repeat(500)}}))
                .collect();
            let p: Program = serde_json::from_value(json!({
                "request_id": format!("fill-{n}"),
                "issued_at": T0,
                "durability": "tracked",
                "statements": [{"insert": {"into": "work", "rows": rows}}],
            }))
            .unwrap();
            sa.blocking_execute("t", "restored", &p).unwrap();
        }
        a.shipper(&SpaceKey::new("t", "restored"))
            .unwrap()
            .flush()
            .unwrap();
        a.close().unwrap();
    }
    let here = scratch("here");
    let ship = shipping(&store, 2);
    let (_b, sb) = local(&here, Some(ship.clone()));
    let (_c, sc) = local(&here, Some(ship));
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            let mut saw = false;
            loop {
                let started = Instant::now();
                let r = listed(&sc);
                let took = started.elapsed();
                assert!(
                    took < Duration::from_millis(300),
                    "the list waited {took:?}"
                );
                match r {
                    Ok(names) if names.is_empty() => {
                        assert!(!saw, "a later list left the space out");
                    }
                    Ok(names) => {
                        assert_eq!(names, vec!["restored".to_string()]);
                        saw = true;
                    }
                    Err(Error::Unavailable(_)) => saw = true,
                    Err(e) => panic!("{e:?}"),
                }
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
            }
        });
        assert!(sb.blocking_get_schema("t", "restored").unwrap().is_some());
        stop.store(true, Ordering::Release);
        handle.join().unwrap();
    });
    assert_eq!(listed(&sc), Ok(vec!["restored".to_string()]));
}
