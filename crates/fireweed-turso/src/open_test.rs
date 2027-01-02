use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::time::Duration;

use fireweed_dsl::{Durability, Error, Program, Schema, from_yaml};
use serde_json::json;

use crate::ship::{
    Body, DirLogStore, LogStore, OpenFault, Ownership, Shipping, inject_open_fault,
    set_before_record_lock, set_before_set_aside_lock, set_record_attempt_done_hook,
    set_record_write_hook,
};
use crate::sql::Fault;
use crate::{
    Config, SpaceKey, TursoExecutor, lock, set_after_open_hook, set_after_prefetch_hook,
    set_before_flush_hook, set_before_space_publish_hook, set_before_takeover_hook,
    set_fail_mark_for,
};

const T0: &str = "2030-01-01T00:00:00Z";
const KEY: (&str, &str) = ("t", "s");

struct Scratch(PathBuf);
impl Scratch {
    fn new(tag: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let base = Path::new("/dev/shm");
        let root = if base.is_dir() {
            base.to_path_buf()
        } else {
            std::env::temp_dir()
        };
        let d = root.join(format!(
            "fw-open-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        Self(d)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Default, Clone, Debug)]
struct Counts {
    lists: u64,
    gets: u64,
    puts: u64,
    get_bytes: u64,
    put_bytes: u64,
    img_gets: u64,
    img_puts: u64,
}

type Hook = Arc<dyn Fn(&str) -> Option<Result<bool, String>> + Send + Sync>;
type GetHook = Arc<dyn Fn(&str) + Send + Sync>;

struct TestStore {
    inner: DirLogStore,
    counts: Mutex<Counts>,
    hold: AtomicBool,
    put_hook: Mutex<Option<Hook>>,
    get_hook: Mutex<Option<GetHook>>,
}
impl TestStore {
    fn new(root: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            inner: DirLogStore::new(root),
            counts: Mutex::default(),
            hold: AtomicBool::new(false),
            put_hook: Mutex::default(),
            get_hook: Mutex::default(),
        })
    }
    fn reset(&self) {
        *self.counts.lock().unwrap() = Counts::default();
    }
    fn take(&self) -> Counts {
        std::mem::take(&mut *self.counts.lock().unwrap())
    }
}
impl LogStore for TestStore {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        let hook = self.put_hook.lock().unwrap().clone();
        if let Some(res) = hook.and_then(|h| h(key)) {
            return res;
        }
        if self.hold.load(Ordering::SeqCst) {
            return Err("held".into());
        }
        let mut c = self.counts.lock().unwrap();
        c.puts += 1;
        c.put_bytes += body.len() as u64;
        c.img_puts += u64::from(key.contains("/img/"));
        drop(c);
        self.inner.put_if_absent(key, body)
    }
    fn put_if_absent_body(&self, key: &str, body: &Body) -> Result<bool, String> {
        self.put_if_absent(key, &body.to_vec().map_err(|e| e.to_string())?)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let hook = self.get_hook.lock().unwrap().clone();
        if let Some(h) = hook {
            h(key);
        }
        let out = self.inner.get(key)?;
        let mut c = self.counts.lock().unwrap();
        c.gets += 1;
        c.get_bytes += out.as_ref().map_or(0, |b| b.len() as u64);
        c.img_gets += u64::from(key.contains("/img/"));
        Ok(out)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.counts.lock().unwrap().lists += 1;
        self.inner.list(prefix)
    }
}

fn schema() -> Schema {
    from_yaml("version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n")
        .unwrap()
}

fn prog(id: &str, dur: &str) -> Program {
    serde_json::from_value(json!({
        "request_id": id, "issued_at": T0, "durability": dur,
        "statements": [{"insert": {"into": "work", "rows": [{"key": id}]}}],
    }))
    .unwrap()
}

fn eng(dir: &Path, store: Arc<dyn LogStore>, prefix: &str) -> TursoExecutor {
    let mut sh = Shipping::new(store, prefix, Ownership::Granted);
    sh.interval = Duration::from_millis(2);
    sh.durable_wait = Duration::from_secs(5);
    let mut cfg = Config::new(dir);
    cfg.shipping = Some(sh);
    TursoExecutor::open(cfg).unwrap()
}

fn eng_all(dir: &Path, store: Arc<dyn LogStore>, epoch: u64) -> TursoExecutor {
    let mut sh = Shipping::new(store, "fleet", Ownership::All(epoch));
    sh.interval = Duration::from_millis(2);
    sh.durable_wait = Duration::from_secs(5);
    let mut cfg = Config::new(dir);
    cfg.shipping = Some(sh);
    TursoExecutor::open(cfg).unwrap()
}

fn exec(e: &TursoExecutor, id: &str, dur: &str, create: bool) -> bool {
    let mut s = e.session();
    s.set_now(Some(T0)).unwrap();
    if create {
        s.blocking_apply_schema(KEY.0, KEY.1, &schema(), None)
            .unwrap();
    }
    let r = s.blocking_execute(KEY.0, KEY.1, &prog(id, dur)).unwrap();
    if e.shared.cfg.shipping.is_some() && dur == "durable" && !r.replayed {
        assert_eq!(r.durability, Some(Durability::Durable));
    }
    r.replayed
}

fn aside_roots(host: &Path) -> Vec<PathBuf> {
    let Ok(rd) = std::fs::read_dir(host.join("set-aside")) else {
        return vec![];
    };
    let mut out: Vec<_> = rd
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    out.sort();
    out
}

fn assert_aside(host: &Path, want: &[(&str, &str)]) {
    let roots = aside_roots(host);
    assert!(roots.iter().any(|p| {
        let e = TursoExecutor::open(Config::new(p)).unwrap();
        let ok = want.iter().all(|(id, d)| exec(&e, id, d, false));
        e.close().unwrap();
        ok
    }));
}

fn has_row(e: &TursoExecutor, id: &str) -> bool {
    let mut s = e.session();
    s.set_now(Some(T0)).unwrap();
    let p: Program = serde_json::from_value(json!({
        "statements": [{"select": {"from": "work", "where": {"eq": ["key", id]}, "fields": ["key"], "limit": 5}}]
    }))
    .unwrap();
    let r = s.blocking_execute(KEY.0, KEY.1, &p).unwrap();
    r.results[0].as_array().is_some_and(|rows| !rows.is_empty())
}

fn check_host(
    e: &TursoExecutor,
    k: &SpaceKey,
    epoch: u64,
    want: &[(&str, &str)],
    absent: &[(&str, &str)],
) {
    assert!(e.acquire(k, epoch).unwrap());
    for (id, d) in want {
        assert!(exec(e, id, d, false), "missing {id}");
        assert!(has_row(e, id), "missing row {id}");
    }
    for (id, _) in absent {
        assert!(!has_row(e, id), "unexpected stale row {id}");
    }
}

struct HookGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl HookGuard {
    fn lock() -> Self {
        static M: Mutex<()> = Mutex::new(());
        Self {
            _lock: M.lock().unwrap_or_else(|p| p.into_inner()),
        }
    }
}

impl Drop for HookGuard {
    fn drop(&mut self) {
        set_before_set_aside_lock(None);
        set_before_record_lock(None);
        set_record_attempt_done_hook(None);
        set_record_write_hook(None);
        set_after_prefetch_hook(None);
        set_before_space_publish_hook(None);
        set_before_takeover_hook(None);
        set_before_flush_hook(None);
        set_after_open_hook(None);
        set_fail_mark_for(None);
        inject_open_fault(None);
    }
}

fn read_record_epoch(dir: &Path) -> u64 {
    let text = std::fs::read_to_string(dir.join("space.record")).unwrap();
    let parts: Vec<_> = text.split_ascii_whitespace().collect();
    assert_eq!(parts[0], "FWLR1");
    parts[2].parse().unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Local {
    None,
    NeverStored,
    Stale,
    SameHostTail,
}
#[derive(Clone, Copy, Debug)]
enum Stop {
    None,
    FailTakeover,
    ReleaseDuringOpen,
    Fault(OpenFault),
}

#[test]
fn two_host_takeover_set_aside_and_restore_table() {
    let k = SpaceKey::new(KEY.0, KEY.1);
    for local in [
        Local::None,
        Local::NeverStored,
        Local::Stale,
        Local::SameHostTail,
    ] {
        for epoch in [2, 3] {
            for stop in [
                Stop::None,
                Stop::FailTakeover,
                Stop::ReleaseDuringOpen,
                Stop::Fault(OpenFault::AfterStage),
                Stop::Fault(OpenFault::SetAsideFail),
                Stop::Fault(OpenFault::AfterSetAside),
                Stop::Fault(OpenFault::AfterTakeoverBeforePublish),
            ] {
                let root = Scratch::new("tbl");
                let store = TestStore::new(root.0.join("store"));
                let (h1d, h2d, h3d) = (root.0.join("h1"), root.0.join("h2"), root.0.join("h3"));
                let (mut local_only, mut stored) = (vec![], vec![]);
                if local == Local::NeverStored {
                    let e = TursoExecutor::open(Config::new(&h1d)).unwrap();
                    exec(&e, "own", "tracked", true);
                    e.close().unwrap();
                    local_only.push(("own", "tracked"));
                }
                if matches!(local, Local::Stale | Local::SameHostTail) {
                    let h1 = eng(&h1d, store.clone(), "fleet");
                    assert!(!h1.acquire(&k, 2).unwrap());
                    exec(&h1, "d1", "durable", true);
                    stored.push(("d1", "durable"));
                    store.hold.store(true, Ordering::SeqCst);
                    exec(&h1, "tail", "tracked", false);
                    h1.crash();
                    store.hold.store(false, Ordering::SeqCst);
                    local_only.push(("tail", "tracked"));
                }
                let other = local != Local::SameHostTail;
                if other {
                    let h2 = eng(&h2d, store.clone(), "fleet");
                    assert_eq!(h2.acquire(&k, 2).unwrap(), !stored.is_empty());
                    exec(&h2, "d2", "durable", stored.is_empty());
                    stored.push(("d2", "durable"));
                    h2.release(&k).unwrap();
                }
                let keep =
                    !other && !matches!(stop, Stop::Fault(OpenFault::AfterTakeoverBeforePublish));
                if keep {
                    stored.extend(local_only.iter().copied());
                }
                let h1 = eng(&h1d, store.clone(), "fleet");
                let before = store.inner.list("fleet/74/73/log/").unwrap();
                match stop {
                    Stop::None => {}
                    Stop::FailTakeover => {
                        let fired = Arc::new(AtomicBool::new(false));
                        let f = fired.clone();
                        *store.put_hook.lock().unwrap() = Some(Arc::new(move |key| {
                            (key.contains("/log/") && !f.swap(true, Ordering::SeqCst))
                                .then(|| Err("fail".into()))
                        }));
                        assert!(matches!(h1.acquire(&k, epoch), Err(Error::Unavailable(_))));
                        *store.put_hook.lock().unwrap() = None;
                    }
                    Stop::ReleaseDuringOpen => {
                        let (in_tx, in_rx) = mpsc::channel();
                        let (go_tx, go_rx) = (
                            Mutex::new(mpsc::channel()),
                            Arc::new(AtomicBool::new(false)),
                        );
                        let (tx, rx) = go_tx.into_inner().unwrap();
                        let rx = Mutex::new(rx);
                        *store.get_hook.lock().unwrap() = Some(Arc::new(move |_| {
                            if !go_rx.swap(true, Ordering::SeqCst) {
                                in_tx.send(()).unwrap();
                                rx.lock().unwrap().recv().unwrap();
                            }
                        }));
                        let res = std::thread::scope(|sc| {
                            let h = sc.spawn(|| h1.acquire(&k, epoch));
                            in_rx.recv().unwrap();
                            h1.release(&k).unwrap();
                            tx.send(()).unwrap();
                            h.join().unwrap()
                        });
                        *store.get_hook.lock().unwrap() = None;
                        assert_eq!(res, Err(Error::NotOwner));
                    }
                    Stop::Fault(f) => {
                        if f == OpenFault::SetAsideFail && (!other || local == Local::None) {
                            continue;
                        }
                        inject_open_fault(Some(f));
                        let res = h1.acquire(&k, epoch);
                        inject_open_fault(None);
                        if other || !matches!(f, OpenFault::AfterStage | OpenFault::AfterSetAside) {
                            assert!(matches!(res, Err(Error::Unavailable(_))));
                        } else {
                            assert!(res.is_ok());
                        }
                        if f == OpenFault::SetAsideFail {
                            assert_eq!(store.inner.list("fleet/74/73/log/").unwrap(), before);
                            assert!(aside_roots(&h1d).is_empty());
                        }
                    }
                }
                let absent: &[(&str, &str)] = if keep { &[] } else { &local_only };
                check_host(&h1, &k, epoch, &stored, absent);
                h1.release(&k).unwrap();
                let h3 = eng(&h3d, store.clone(), "fleet");
                check_host(&h3, &k, epoch + 1, &stored, absent);
                h3.release(&k).unwrap();
                if !keep && !local_only.is_empty() {
                    assert_aside(&h1d, &local_only);
                } else {
                    assert!(aside_roots(&h1d).is_empty());
                }
            }
        }
    }
    let root = Scratch::new("extra");
    let (sa, sb) = (
        TestStore::new(root.0.join("sa")),
        TestStore::new(root.0.join("sb")),
    );
    let (h1d, h2d) = (root.0.join("h1"), root.0.join("h2"));
    let h2 = eng(&h2d, sa.clone(), "fleet");
    assert!(!h2.acquire(&k, 1).unwrap());
    exec(&h2, "stored", "durable", true);
    h2.release(&k).unwrap();
    for id in ["first", "second"] {
        let e = TursoExecutor::open(Config::new(&h1d)).unwrap();
        exec(&e, id, "tracked", true);
        e.close().unwrap();
        let h1 = eng(&h1d, sa.clone(), "fleet");
        check_host(&h1, &k, 1, &[("stored", "durable")], &[(id, "tracked")]);
        h1.release(&k).unwrap();
        let _ = std::fs::remove_dir_all(h1d.join("74").join("73"));
    }
    assert_eq!(aside_roots(&h1d).len(), 2);
    let h1 = eng(&h1d, sa, "fleet");
    check_host(&h1, &k, 1, &[("stored", "durable")], &[]);
    h1.release(&k).unwrap();
    let other_prefix = eng(&h1d, sb, "other");
    assert!(!other_prefix.acquire(&k, 1).unwrap());
    assert_aside(&h1d, &[("stored", "durable")]);
}

#[test]
fn concurrent_open_two_hosts_one_wins_one_refused() {
    let k = SpaceKey::new(KEY.0, KEY.1);
    for (existing, e1, e2) in [(true, 2, 2), (false, 2, 2), (true, 2, 3)] {
        let root = Scratch::new("race");
        let store = TestStore::new(root.0.join("store"));
        if existing {
            let s = eng(&root.0.join("seed"), store.clone(), "fleet");
            assert!(!s.acquire(&k, 1).unwrap());
            exec(&s, "base", "durable", true);
            s.release(&k).unwrap();
        }
        let (bar, seen) = (Arc::new(Barrier::new(2)), Arc::new(AtomicU64::new(0)));
        *store.put_hook.lock().unwrap() = Some(Arc::new(move |key| {
            if key.contains("/log/") && seen.fetch_add(1, Ordering::SeqCst) < 2 {
                bar.wait();
            }
            None
        }));
        let (h1, h2) = (
            eng(&root.0.join("h1"), store.clone(), "fleet"),
            eng(&root.0.join("h2"), store.clone(), "fleet"),
        );
        let run = |e: &TursoExecutor, ep: u64, id: &str| {
            e.acquire(&k, ep).and_then(|_| {
                let mut s = e.session();
                s.set_now(Some(T0)).unwrap();
                if !existing {
                    s.blocking_apply_schema(KEY.0, KEY.1, &schema(), None)?;
                }
                s.blocking_execute(KEY.0, KEY.1, &prog(id, "durable"))
                    .map(drop)
            })
        };
        let (r1, r2) = std::thread::scope(|sc| {
            let a = sc.spawn(|| run(&h1, e1, "w1"));
            let b = sc.spawn(|| run(&h2, e2, "w2"));
            (a.join().unwrap(), b.join().unwrap())
        });
        *store.put_hook.lock().unwrap() = None;
        let (winner, loser) = match (&r1, &r2) {
            (Ok(()), Err(e)) => ("w1", e),
            (Err(e), Ok(())) => ("w2", e),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(*loser, Error::NotOwner);
        let _ = h1.release(&k);
        let _ = h2.release(&k);
        let h3 = eng(&root.0.join("h3"), store, "fleet");
        let want = if existing {
            vec![("base", "durable"), (winner, "durable")]
        } else {
            vec![(winner, "durable")]
        };
        check_host(&h3, &k, e1.max(e2) + 1, &want, &[]);
        h3.release(&k).unwrap();
    }
}

#[test]
fn reopen_after_connection_error_uses_single_open_path() {
    let root = Scratch::new("reopen");
    let store = TestStore::new(root.0.join("store"));
    let k = SpaceKey::new(KEY.0, KEY.1);
    let h1 = eng(&root.0.join("h1"), store.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "before", "durable", true);
    let h = crate::lock(&h1.shared.spaces).get(&k).unwrap().clone();
    crate::lock(&h).close_db();
    exec(&h1, "after", "durable", false);
    h1.release(&k).unwrap();
    let h3 = eng(&root.0.join("h3"), store, "fleet");
    check_host(
        &h3,
        &k,
        2,
        &[("before", "durable"), ("after", "durable")],
        &[],
    );
    h3.release(&k).unwrap();
}

#[test]
fn open_cost_matches_main() {
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("cost");
    let store = TestStore::new(root.0.join("store"));
    let h1 = eng(&root.0.join("h1"), store.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "i1", "durable", true);
    h1.release(&k).unwrap();
    store.reset();
    assert!(h1.acquire(&k, 1).unwrap());
    let warm = store.take();
    h1.shipper(&k).unwrap().flush().unwrap();
    let warm_f = store.take();
    h1.release(&k).unwrap();
    eprintln!("COST warm={warm:?} flush={warm_f:?}");
    assert_eq!((warm.lists, warm.img_gets, warm.put_bytes), (1, 0, 29));
    let root2 = Scratch::new("cold");
    let s2 = TestStore::new(root2.0.join("store"));
    let seed = eng(&root2.0.join("seed"), s2.clone(), "fleet");
    assert!(!seed.acquire(&k, 1).unwrap());
    exec(&seed, "i1", "durable", true);
    seed.release(&k).unwrap();
    for (name, ep, want_gets) in [("cold_same", 1, 4), ("cold_high", 2, 5)] {
        s2.reset();
        let h = eng(&root2.0.join(name), s2.clone(), "fleet");
        assert!(h.acquire(&k, ep).unwrap());
        let acq = s2.take();
        h.shipper(&k).unwrap().flush().unwrap();
        let fl = s2.take();
        h.release(&k).unwrap();
        eprintln!("COST {name}={acq:?} flush={fl:?}");
        assert_eq!(
            (acq.lists, acq.gets, acq.puts, acq.put_bytes, fl.puts),
            (1, want_gets, 1, 29, 0)
        );
    }
}

#[cfg(feature = "telemetry")]
#[test]
fn set_aside_telemetry_warning() {
    use crate::telemetry_test::{Entries, Value};
    let root = Scratch::new("tel");
    let store = TestStore::new(root.0.join("store"));
    let k = SpaceKey::new(KEY.0, KEY.1);
    let h1d = root.0.join("h1");
    let local = TursoExecutor::open(Config::new(&h1d)).unwrap();
    exec(&local, "own", "tracked", true);
    local.close().unwrap();
    let h2 = eng(&root.0.join("h2"), store.clone(), "fleet");
    assert!(!h2.acquire(&k, 1).unwrap());
    exec(&h2, "stored", "durable", true);
    h2.release(&k).unwrap();
    let events = Entries::default();
    let _sub = tracing::subscriber::set_default(events.subscriber(|| true));
    let h1 = eng(&h1d, store, "fleet");
    check_host(&h1, &k, 1, &[("stored", "durable")], &[("own", "tracked")]);
    let warn = events
        .take()
        .into_iter()
        .find(|e| e.name == "space_set_aside")
        .unwrap();
    let Value::Str(path) = &warn.fields["path"] else {
        panic!("expected path");
    };
    let aside = TursoExecutor::open(Config::new(path)).unwrap();
    assert!(exec(&aside, "own", "tracked", false));
    aside.close().unwrap();
}

#[test]
fn post_rename_set_aside_sync_failure_preserves_files() {
    let _hooks = HookGuard::lock();
    let root = Scratch::new("sync-fail");
    let store = TestStore::new(root.0.join("store"));
    let k = SpaceKey::new(KEY.0, KEY.1);
    let (h1d, h2d, h3d) = (root.0.join("h1"), root.0.join("h2"), root.0.join("h3"));
    let local = TursoExecutor::open(Config::new(&h1d)).unwrap();
    exec(&local, "local-only", "tracked", true);
    local.close().unwrap();
    let h2 = eng(&h2d, store.clone(), "fleet");
    assert!(!h2.acquire(&k, 1).unwrap());
    exec(&h2, "stored", "durable", true);
    h2.release(&k).unwrap();
    let h1 = eng(&h1d, store.clone(), "fleet");
    inject_open_fault(Some(OpenFault::SetAsideSyncFail));
    let err = h1.acquire(&k, 2).unwrap_err();
    inject_open_fault(None);
    let msg = err.to_string();
    assert!(matches!(err, Error::Unavailable(_)), "got {err:?}");
    let roots = aside_roots(&h1d);
    assert_eq!(roots.len(), 1);
    assert!(
        msg.contains(&roots[0].display().to_string()),
        "error {msg:?} missing aside path {}",
        roots[0].display()
    );
    assert_aside(&h1d, &[("local-only", "tracked")]);
    check_host(
        &h1,
        &k,
        2,
        &[("stored", "durable")],
        &[("local-only", "tracked")],
    );
    h1.release(&k).unwrap();
    let h3 = eng(&h3d, store, "fleet");
    check_host(
        &h3,
        &k,
        3,
        &[("stored", "durable")],
        &[("local-only", "tracked")],
    );
    h3.release(&k).unwrap();
    assert_aside(&h1d, &[("local-only", "tracked")]);
}

#[test]
fn partial_local_loss_with_matching_record_restores_from_store() {
    let k = SpaceKey::new(KEY.0, KEY.1);
    for missing in ["space.db", "space.db-log"] {
        let root = Scratch::new("partial-loss");
        let store = TestStore::new(root.0.join("store"));
        let (h1d, h3d) = (root.0.join("h1"), root.0.join("h3"));
        let h1 = eng(&h1d, store.clone(), "fleet");
        assert!(!h1.acquire(&k, 1).unwrap());
        exec(&h1, "d1", "durable", true);
        exec(&h1, "d2", "durable", false);
        h1.release(&k).unwrap();
        let space_dir = h1d.join("74").join("73");
        assert!(space_dir.join("space.record").exists());
        assert!(
            space_dir.join(missing).exists(),
            "expected {missing} to exist"
        );
        std::fs::remove_file(space_dir.join(missing)).unwrap();
        let h1 = eng(&h1d, store.clone(), "fleet");
        check_host(&h1, &k, 1, &[("d1", "durable"), ("d2", "durable")], &[]);
        h1.release(&k).unwrap();
        let h3 = eng(&h3d, store, "fleet");
        check_host(&h3, &k, 2, &[("d1", "durable"), ("d2", "durable")], &[]);
        h3.release(&k).unwrap();
        assert_eq!(aside_roots(&h1d).len(), 1);
    }
}

#[test]
fn crash_after_truncate_before_reference_retains_local_commits() {
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("truncate-crash");
    let store = TestStore::new(root.0.join("store"));
    let h1d = root.0.join("h1");
    let h1 = eng(&h1d, store.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "seed", "durable", true);
    store.hold.store(true, Ordering::SeqCst);
    exec(&h1, "tail", "tracked", false);
    let sp = crate::lock(&h1.shared.spaces).get(&k).unwrap().clone();
    let sh = crate::lock(&sp)
        .shipper
        .clone()
        .expect("the shipper is open");
    crate::shipped_truncate_checkpoint(
        || sh.before_checkpoint(),
        || crate::lock(&sp).db().checkpoint(),
        || sh.after_checkpoint(),
    )
    .unwrap();
    h1.crash();
    store.hold.store(false, Ordering::SeqCst);
    let h1b = eng(&h1d, store.clone(), "fleet");
    check_host(
        &h1b,
        &k,
        1,
        &[("seed", "durable"), ("tail", "tracked")],
        &[],
    );
    h1b.release(&k).unwrap();
    assert!(aside_roots(&h1d).is_empty());
}

#[test]
fn grant_race_during_publish_set_aside_and_reopen() {
    let _hooks = HookGuard::lock();
    let k = SpaceKey::new(KEY.0, KEY.1);

    let root = Scratch::new("grant-publish");
    let store = TestStore::new(root.0.join("store"));
    let h1d = root.0.join("h1");
    let seed = eng(&root.0.join("seed"), store.clone(), "fleet");
    assert!(!seed.acquire(&k, 1).unwrap());
    exec(&seed, "d1", "durable", true);
    seed.release(&k).unwrap();
    let h1 = eng(&h1d, store.clone(), "fleet");
    let target = h1d.join("74").join("73");
    let (in_tx, in_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Arc::new(Mutex::new(go_rx));
    let fired = Arc::new(AtomicBool::new(false));
    set_before_space_publish_hook(Some(Arc::new(move |dir| {
        if dir == target && !fired.swap(true, Ordering::SeqCst) {
            in_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
    })));
    let res = std::thread::scope(|sc| {
        let th = sc.spawn(|| h1.acquire(&k, 2));
        in_rx.recv().unwrap();
        h1.release(&k).unwrap();
        go_tx.send(()).unwrap();
        th.join().unwrap()
    });
    set_before_space_publish_hook(None);
    assert_eq!(res, Err(Error::NotOwner));
    assert!(h1.open_spaces().is_empty());
    let h1b = eng(&h1d, store.clone(), "fleet");
    check_host(&h1b, &k, 3, &[("d1", "durable")], &[]);
    h1b.release(&k).unwrap();

    let root = Scratch::new("grant-aside");
    let store = TestStore::new(root.0.join("store"));
    let h1d = root.0.join("h1");
    let local = TursoExecutor::open(Config::new(&h1d)).unwrap();
    exec(&local, "local-row", "tracked", true);
    local.close().unwrap();
    let h2 = eng(&root.0.join("h2"), store.clone(), "fleet");
    assert!(!h2.acquire(&k, 1).unwrap());
    exec(&h2, "d1", "durable", true);
    h2.release(&k).unwrap();
    let h1 = eng(&h1d, store.clone(), "fleet");
    let target = h1d.join("74").join("73");
    let (in_tx, in_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Arc::new(Mutex::new(go_rx));
    let fired = Arc::new(AtomicBool::new(false));
    set_before_set_aside_lock(Some(Arc::new(move |dir| {
        if dir == target && !fired.swap(true, Ordering::SeqCst) {
            in_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
    })));
    let res = std::thread::scope(|sc| {
        let th = sc.spawn(|| h1.acquire(&k, 2));
        in_rx.recv().unwrap();
        h1.release(&k).unwrap();
        go_tx.send(()).unwrap();
        th.join().unwrap()
    });
    set_before_set_aside_lock(None);
    assert_eq!(res, Err(Error::NotOwner));
    assert!(aside_roots(&h1d).is_empty());
    let local = TursoExecutor::open(Config::new(&h1d)).unwrap();
    assert!(exec(&local, "local-row", "tracked", false));
    local.close().unwrap();

    let root = Scratch::new("grant-reopen");
    let store = TestStore::new(root.0.join("store"));
    let h1 = eng(&root.0.join("h1"), store.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "d1", "durable", true);
    let sp = crate::lock(&h1.shared.spaces).get(&k).unwrap().clone();
    crate::lock(&sp).close_db();
    let (in_tx, in_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Arc::new(Mutex::new(go_rx));
    let fired = Arc::new(AtomicBool::new(false));
    *store.get_hook.lock().unwrap() = Some(Arc::new(move |_| {
        if !fired.swap(true, Ordering::SeqCst) {
            in_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
    }));
    let res = std::thread::scope(|sc| {
        let th = sc.spawn(|| {
            let mut s = h1.session();
            s.set_now(Some(T0)).unwrap();
            s.blocking_execute(KEY.0, KEY.1, &prog("d2", "durable"))
        });
        in_rx.recv().unwrap();
        let rel = sc.spawn(|| h1.release(&k));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !h1.open_spaces().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "release did not revoke space grant"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        go_tx.send(()).unwrap();
        let out = th.join().unwrap();
        rel.join().unwrap().unwrap();
        out
    });
    *store.get_hook.lock().unwrap() = None;
    assert_eq!(res, Err(Error::NotOwner));
}

#[test]
fn prefetch_revalidated_when_local_files_appear_before_lock() {
    let _hooks = HookGuard::lock();
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("prefetch");
    let store = TestStore::new(root.0.join("store"));
    let seed = eng(&root.0.join("seed"), store.clone(), "fleet");
    assert!(!seed.acquire(&k, 1).unwrap());
    exec(&seed, "d1", "durable", true);
    seed.release(&k).unwrap();
    let shared_dir = root.0.join("shared");
    let e1 = eng(&shared_dir, store.clone(), "fleet");
    let e2 = eng(&shared_dir, store.clone(), "fleet");
    let target = shared_dir.join("74").join("73");
    let (in_tx, in_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Arc::new(Mutex::new(go_rx));
    let fired = Arc::new(AtomicBool::new(false));
    set_after_prefetch_hook(Some(Arc::new(move |dir| {
        if dir == target && !fired.swap(true, Ordering::SeqCst) {
            in_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
    })));
    let res = std::thread::scope(|sc| {
        let th = sc.spawn(|| e1.acquire(&k, 2));
        in_rx.recv().unwrap();
        assert!(e2.acquire(&k, 1).unwrap());
        exec(&e2, "d2", "durable", false);
        e2.release(&k).unwrap();
        go_tx.send(()).unwrap();
        th.join().unwrap()
    });
    set_after_prefetch_hook(None);
    assert_eq!(res, Ok(true));
    assert!(aside_roots(&shared_dir).is_empty());
    check_host(&e1, &k, 2, &[("d1", "durable"), ("d2", "durable")], &[]);
    e1.release(&k).unwrap();
}

#[test]
fn ready_retains_shipper_on_flush_failure() {
    let _hooks = HookGuard::lock();
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("ready-fence");
    let store = TestStore::new(root.0.join("store"));
    let h1 = eng(&root.0.join("h1"), store.clone(), "fleet");
    let h2 = eng(&root.0.join("h2"), store.clone(), "fleet");
    let (hit_tx, hit_rx) = mpsc::channel::<()>();
    let (tok_tx, tok_rx) = mpsc::channel::<()>();
    let tok_rx = Arc::new(Mutex::new(tok_rx));
    let armed = Arc::new(AtomicBool::new(false));
    let bypass = Arc::new(AtomicBool::new(false));
    let announced = Arc::new(AtomicBool::new(false));
    let armed_c = armed.clone();
    let bypass_c = bypass.clone();
    let announced_c = announced.clone();
    let tok_rx_c = tok_rx.clone();
    *store.put_hook.lock().unwrap() = Some(Arc::new(move |key: &str| {
        if key.starts_with("fleet/74/73/log/")
            && armed_c.load(Ordering::SeqCst)
            && !bypass_c.load(Ordering::SeqCst)
        {
            if !announced_c.swap(true, Ordering::SeqCst) {
                hit_tx.send(()).unwrap();
            }
            let landed = tok_rx_c
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30));
            assert!(
                landed.is_ok(),
                "the held put must stay gated until the epoch-2 takeover lands"
            );
            return None;
        }
        None
    }));
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "d1", "durable", true);
    armed.store(true, Ordering::SeqCst);
    store.hold.store(true, Ordering::SeqCst);
    exec(&h1, "t1", "tracked", false);
    hit_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the held shipper never attempted its put");
    let sp = crate::lock(&h1.shared.spaces).get(&k).unwrap().clone();
    crate::lock(&sp).close_db();
    let shipper_before = crate::lock(&sp).shipper.clone();
    assert!(shipper_before.is_some());

    let (flush_tx, flush_rx) = mpsc::channel::<()>();
    let flush_tx = Arc::new(Mutex::new(Some(flush_tx)));
    let flush_tx_c = flush_tx.clone();
    let target = shipper_before.clone();
    set_before_flush_hook(Some(Arc::new(
        move |sh: &Arc<crate::ship::SpaceShipper>| {
            if !target.as_ref().is_some_and(|t| Arc::ptr_eq(sh, t)) {
                return;
            }
            if let Some(tx) = flush_tx_c.lock().unwrap().take() {
                let _ = tx.send(());
            }
        },
    )));
    let h1_thread = h1.clone();
    let late = std::thread::spawn(move || {
        let mut s = h1_thread.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_execute(KEY.0, KEY.1, &prog("late1", "durable"))
    });
    flush_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the reopen never reached the flush");

    bypass.store(true, Ordering::SeqCst);
    store.hold.store(false, Ordering::SeqCst);
    assert!(h2.acquire(&k, 2).unwrap());
    bypass.store(false, Ordering::SeqCst);
    tok_tx.send(()).unwrap();

    assert_eq!(late.join().unwrap(), Err(Error::NotOwner));
    assert!(h1.is_fenced(&k));
    let shipper_after = crate::lock(&sp).shipper.clone();
    assert!(
        Arc::ptr_eq(
            shipper_before.as_ref().unwrap(),
            shipper_after.as_ref().unwrap()
        ),
        "a failed flush must retain the shipper"
    );

    *store.put_hook.lock().unwrap() = None;
    armed.store(false, Ordering::SeqCst);

    exec(&h2, "d2", "durable", false);
    let logs_before = store.inner.list("fleet/74/73/log/").unwrap();
    let mut s = h1.session();
    s.set_now(Some(T0)).unwrap();
    assert_eq!(
        s.blocking_execute(KEY.0, KEY.1, &prog("late2", "durable")),
        Err(Error::NotOwner)
    );
    assert_eq!(store.inner.list("fleet/74/73/log/").unwrap(), logs_before);
    h2.release(&k).unwrap();
    let _ = h1.release(&k);
}

#[test]
fn retiring_uploader_record_race_and_record_write_failure() {
    let _hooks = HookGuard::lock();
    let k = SpaceKey::new(KEY.0, KEY.1);

    let root = Scratch::new("rec-block-rel");
    let store = TestStore::new(root.0.join("store"));
    let h1d = root.0.join("h1");
    let h1 = eng(&h1d, store.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "seed", "durable", true);
    let target = h1d.join("74").join("73");
    let (in_tx, in_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Arc::new(Mutex::new(go_rx));
    let fired = Arc::new(AtomicBool::new(false));
    set_record_write_hook(Some(Arc::new(move |dir| {
        if dir == target && !fired.swap(true, Ordering::SeqCst) {
            in_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
        Ok(())
    })));
    exec(&h1, "w1", "tracked", false);
    in_rx.recv().unwrap();
    let (rel_tx, rel_rx) = mpsc::channel();
    std::thread::scope(|sc| {
        let rel = sc.spawn(|| {
            let r = h1.release(&k);
            rel_tx.send(()).unwrap();
            r
        });
        assert!(rel_rx.recv_timeout(Duration::from_millis(50)).is_err());
        go_tx.send(()).unwrap();
        rel.join().unwrap().unwrap();
    });
    set_record_write_hook(None);
    check_host(&h1, &k, 1, &[("seed", "durable"), ("w1", "tracked")], &[]);
    assert!(aside_roots(&h1d).is_empty());
    h1.release(&k).unwrap();

    let root = Scratch::new("rec-retire");
    let store = TestStore::new(root.0.join("store"));
    let h1d = root.0.join("h1");
    let h1 = eng(&h1d, store.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "seed", "durable", true);
    let target = h1d.join("74").join("73");
    let retire_target = target.clone();
    let (in_tx, in_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Arc::new(Mutex::new(go_rx));
    let fired = Arc::new(AtomicBool::new(false));
    set_before_record_lock(Some(Arc::new(move |dir| {
        if dir == target && !fired.swap(true, Ordering::SeqCst) {
            in_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
    })));
    exec(&h1, "w1", "tracked", false);
    in_rx.recv().unwrap();
    h1.crash();
    let h2 = eng(&h1d, store.clone(), "fleet");
    assert!(h2.acquire(&k, 2).unwrap());
    let ep_before = read_record_epoch(&h1d.join("74").join("73"));
    assert_eq!(ep_before, 2);
    let (done_tx, done_rx) = mpsc::channel::<()>();
    set_record_attempt_done_hook(Some(Arc::new(move |dir: &Path, epoch: u64| {
        if dir == retire_target && epoch == 1 {
            let _ = done_tx.send(());
        }
    })));
    go_tx.send(()).unwrap();
    done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("retiring writer's record attempt");
    set_before_record_lock(None);
    set_record_attempt_done_hook(None);
    assert_eq!(read_record_epoch(&h1d.join("74").join("73")), 2);
    h2.release(&k).unwrap();
    let h2b = eng(&h1d, store.clone(), "fleet");
    check_host(&h2b, &k, 2, &[("seed", "durable"), ("w1", "tracked")], &[]);
    assert!(aside_roots(&h1d).is_empty());
    h2b.release(&k).unwrap();

    let root = Scratch::new("rec-fail");
    let store = TestStore::new(root.0.join("store"));
    let h1d = root.0.join("h1");
    let h1 = eng(&h1d, store.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "seed", "durable", true);
    let sh = h1.shipper(&k).unwrap();
    let seq_before = sh.next_seq();
    let shipped_before = sh.watermarks().1;
    let fail = Arc::new(AtomicBool::new(true));
    let fail_c = fail.clone();
    let target = h1d.join("74").join("73");
    set_record_write_hook(Some(Arc::new(move |dir| {
        if dir == target && fail_c.load(Ordering::SeqCst) {
            return Err(crate::err::DataPlaneError::Unavailable(
                "injected record write failure".into(),
            ));
        }
        Ok(())
    })));
    exec(&h1, "c1", "tracked", false);
    exec(&h1, "c2", "tracked", false);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while sh.last_error().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "expected record write error"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sh.next_seq(), seq_before);
    assert_eq!(sh.watermarks().1, shipped_before);
    fail.store(false, Ordering::SeqCst);
    sh.flush().unwrap();
    assert!(sh.last_error().is_none());
    assert!(sh.next_seq() > seq_before);
    assert!(sh.watermarks().1 > shipped_before);
    set_record_write_hook(None);
    h1.release(&k).unwrap();
    let h1b = eng(&h1d, store, "fleet");
    check_host(
        &h1b,
        &k,
        1,
        &[("seed", "durable"), ("c1", "tracked"), ("c2", "tracked")],
        &[],
    );
    assert!(aside_roots(&h1d).is_empty());
    h1b.release(&k).unwrap();
}

#[test]
fn reopen_after_takeover_only_remote_uploads_a_base() {
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("takeover-only");
    let backing = root.0.join("store");
    let gated = TestStore::new(backing.clone());
    let h1d = root.0.join("h1");
    let h1 = eng(&h1d, gated.clone(), "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    let puts = Arc::new(AtomicU64::new(0));
    let puts_c = puts.clone();
    *gated.put_hook.lock().unwrap() = Some(Arc::new(move |_| {
        if puts_c.fetch_add(1, Ordering::SeqCst) == 0 {
            None
        } else {
            Some(Err("held".into()))
        }
    }));
    let mut s = h1.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_apply_schema(KEY.0, KEY.1, &schema(), None)
        .unwrap();
    let sp = crate::lock(&h1.shared.spaces).get(&k).unwrap().clone();
    let sh = crate::lock(&sp)
        .shipper
        .clone()
        .expect("the shipper is open");
    crate::shipped_truncate_checkpoint(
        || sh.before_checkpoint(),
        || crate::lock(&sp).db().checkpoint(),
        || sh.after_checkpoint(),
    )
    .unwrap();
    h1.crash();
    let keys = gated.inner.list("fleet/74/73/log/").unwrap();
    assert_eq!(keys.len(), 1, "{keys:?}");
    let first = std::fs::read(backing.join(&keys[0])).unwrap();
    assert_eq!(&first[..4], b"FWL1");
    assert_eq!(first[4], 0, "expected a takeover object");

    let reopened = TestStore::new(backing.clone());
    let h1b = eng(&h1d, reopened.clone(), "fleet");
    assert!(h1b.acquire(&k, 1).unwrap());
    h1b.shipper(&k).unwrap().flush().unwrap();
    let keys = reopened.inner.list("fleet/74/73/log/").unwrap();
    let bases = keys
        .iter()
        .filter(|key| {
            let b = std::fs::read(backing.join(key)).unwrap();
            matches!(b[4], 2 | 4)
        })
        .count();
    assert_eq!(bases, 1, "expected exactly one base object in {keys:?}");
    assert!(!exec(&h1b, "after", "durable", false));
    let h3 = eng(&root.0.join("h3"), reopened, "fleet");
    check_host(&h3, &k, 2, &[("after", "durable")], &[]);
    h3.release(&k).unwrap();
    assert!(aside_roots(&h1d).is_empty());
}
#[test]
fn restore_sets_aside_untracked_residue_instead_of_wedging() {
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("residue");
    let store = TestStore::new(root.0.join("store"));
    let (h2d, h1d) = (root.0.join("h2"), root.0.join("h1"));
    let h2 = eng(&h2d, store.clone(), "fleet");
    assert!(!h2.acquire(&k, 1).unwrap());
    exec(&h2, "d1", "durable", true);
    h2.release(&k).unwrap();
    let space_dir = h1d.join("74").join("73");
    std::fs::create_dir_all(&space_dir).unwrap();
    std::fs::write(space_dir.join("space.lock"), b"legacy").unwrap();
    let h1 = eng(&h1d, store.clone(), "fleet");
    let before = store.inner.list("fleet/74/73/log/").unwrap();
    assert!(h1.acquire(&k, 2).unwrap());
    let after = store.inner.list("fleet/74/73/log/").unwrap();
    assert_eq!(
        after.len(),
        before.len() + 1,
        "one takeover per open, no wedge"
    );
    check_host(&h1, &k, 2, &[("d1", "durable")], &[]);
    let roots = aside_roots(&h1d);
    assert_eq!(roots.len(), 1);
    assert!(roots[0].join("74").join("73").join("space.lock").is_file());
    h1.release(&k).unwrap();
    let h3 = eng(&root.0.join("h3"), store, "fleet");
    check_host(&h3, &k, 3, &[("d1", "durable")], &[]);
    h3.release(&k).unwrap();
}

#[test]
fn grant_lost_between_set_aside_and_takeover_refuses_not_owner() {
    let _hooks = HookGuard::lock();
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("grant-window");
    let store = TestStore::new(root.0.join("store"));
    let h1d = root.0.join("h1");
    let local = TursoExecutor::open(Config::new(&h1d)).unwrap();
    exec(&local, "local-row", "tracked", true);
    local.close().unwrap();
    let h2 = eng(&root.0.join("h2"), store.clone(), "fleet");
    assert!(!h2.acquire(&k, 1).unwrap());
    exec(&h2, "d1", "durable", true);
    h2.release(&k).unwrap();
    let logs_before = store.inner.list("fleet/74/73/log/").unwrap();
    let h1 = eng(&h1d, store.clone(), "fleet");
    let target = h1d.join("74").join("73");
    let (in_tx, in_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Arc::new(Mutex::new(go_rx));
    let fired = Arc::new(AtomicBool::new(false));
    set_before_takeover_hook(Some(Arc::new(move |dir| {
        if dir == target && !fired.swap(true, Ordering::SeqCst) {
            in_tx.send(()).unwrap();
            go_rx.lock().unwrap().recv().unwrap();
        }
    })));
    let res = std::thread::scope(|sc| {
        let th = sc.spawn(|| h1.acquire(&k, 2));
        in_rx.recv().unwrap();
        h1.release(&k).unwrap();
        go_tx.send(()).unwrap();
        th.join().unwrap()
    });
    set_before_takeover_hook(None);
    assert_eq!(res.unwrap_err(), Error::NotOwner);
    let roots = aside_roots(&h1d);
    assert_eq!(roots.len(), 1);
    assert_eq!(
        store.inner.list("fleet/74/73/log/").unwrap(),
        logs_before,
        "a lost grant must not append a takeover object"
    );
    assert_aside(&h1d, &[("local-row", "tracked")]);
    let h1b = eng(&h1d, store, "fleet");
    check_host(&h1b, &k, 3, &[("d1", "durable")], &[]);
    h1b.release(&k).unwrap();
}

#[test]
fn close_is_terminal_and_later_requests_fail() {
    let root = Scratch::new("close-terminal");
    let store = TestStore::new(root.0.join("store"));
    let k = SpaceKey::new(KEY.0, KEY.1);
    let h1 = eng(&root.0.join("h1"), store, "fleet");
    assert!(!h1.acquire(&k, 1).unwrap());
    exec(&h1, "d1", "durable", true);
    h1.close().unwrap();
    let err = h1.acquire(&k, 1).unwrap_err();
    assert!(matches!(err, Error::Unavailable(_)), "got {err:?}");
    assert!(err.to_string().contains("abandoned"), "got {err}");
}

fn seed_host_then_empty_store(tag: &str) -> (Scratch, Arc<TestStore>, PathBuf) {
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new(tag);
    let backing = root.0.join("store");
    let store = TestStore::new(backing.clone());
    let host = root.0.join("h1");
    let h1 = eng_all(&host, store.clone(), 1);
    exec(&h1, "m1", "durable", true);
    h1.release(&k).unwrap();
    h1.close().unwrap();
    std::fs::remove_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&backing).unwrap();
    (root, store, host)
}

fn space_dir(host: &Path) -> PathBuf {
    host.join(crate::ship::hex(KEY.0))
        .join(crate::ship::hex(KEY.1))
}

fn log_prefix() -> String {
    format!(
        "fleet/{}/{}/log/",
        crate::ship::hex(KEY.0),
        crate::ship::hex(KEY.1)
    )
}

#[test]
fn empty_store_takeover_marks_the_replaced_directory() {
    let (_root, store, host) = seed_host_then_empty_store("empty-store-mark");
    let h2 = eng_all(&host, store, 1);
    exec(&h2, "m2", "durable", true);
    assert_eq!(
        std::fs::read(space_dir(&host).join("space.lock")).unwrap(),
        b"space"
    );
    assert_eq!(
        aside_roots(&host).len(),
        1,
        "the marked old directory was set aside"
    );
    let listed = h2.session().blocking_list_spaces().unwrap();
    assert!(
        listed.iter().any(|a| a.tenant == KEY.0 && a.space == KEY.1),
        "{listed:?}"
    );
    h2.close().unwrap();
}

#[test]
fn mark_write_failure_after_takeover_abandons_the_shipper() {
    let _hooks = HookGuard::lock();
    let (_root, store, host) = seed_host_then_empty_store("mark-failure");
    let target = space_dir(&host);
    let seen: Arc<Mutex<Option<Arc<crate::ship::SpaceShipper>>>> = Arc::new(Mutex::new(None));
    let capture: crate::OpenHook = {
        let seen = Arc::clone(&seen);
        let target = target.clone();
        Arc::new(
            move |dir: &Path, sh: Option<&Arc<crate::ship::SpaceShipper>>| {
                if dir == target.as_path() {
                    *seen.lock().unwrap() = sh.cloned();
                }
            },
        )
    };
    set_after_open_hook(Some(capture));
    set_fail_mark_for(Some(target));
    let h2 = eng_all(&host, store, 1);
    let mut s = h2.session();
    s.set_now(Some(T0)).unwrap();
    let err = s
        .blocking_apply_schema(KEY.0, KEY.1, &schema(), None)
        .unwrap_err();
    set_after_open_hook(None);
    set_fail_mark_for(None);
    assert!(matches!(err, Error::Unavailable(_)), "got {err:?}");
    assert!(
        err.to_string()
            .contains("injected space-mark write failure"),
        "got {err}"
    );
    let shipper = seen.lock().unwrap().clone();
    assert!(
        shipper.expect("the open reached the hook").is_abandoned(),
        "a failed mark write abandons the shipper"
    );
    exec(&h2, "m2", "durable", true);
    assert_eq!(
        std::fs::read(space_dir(&host).join("space.lock")).unwrap(),
        b"space"
    );
    h2.close().unwrap();
}

#[test]
fn retry_after_set_aside_marks_the_fresh_directory() {
    let _hooks = HookGuard::lock();
    let (_root, store, host) = seed_host_then_empty_store("retry-mark");
    let prefix = log_prefix();
    let decoy_key = format!("{prefix}{:020}", 0u64);
    let target = space_dir(&host);
    let store_for_hook = store.clone();
    let fired = Arc::new(AtomicBool::new(false));
    set_before_takeover_hook(Some(Arc::new(move |dir: &Path| {
        if dir == target.as_path() && !fired.swap(true, Ordering::SeqCst) {
            store_for_hook
                .inner
                .put_if_absent(&decoy_key, &crate::ship::synthetic_takeover(1))
                .unwrap();
        }
    })));
    let h2 = eng_all(&host, store.clone(), 2);
    exec(&h2, "m2", "durable", true);
    set_before_takeover_hook(None);
    let logs = store.inner.list(&prefix).unwrap();
    assert!(
        logs.contains(&format!("{prefix}{:020}", 0u64)),
        "the decoy held seq 0: {logs:?}"
    );
    assert!(
        logs.contains(&format!("{prefix}{:020}", 1u64)),
        "the retried takeover won seq 1: {logs:?}"
    );
    assert_eq!(read_record_epoch(&space_dir(&host)), 2);
    assert_eq!(
        std::fs::read(space_dir(&host).join("space.lock")).unwrap(),
        b"space"
    );
    let listed = h2.session().blocking_list_spaces().unwrap();
    assert!(
        listed.iter().any(|a| a.tenant == KEY.0 && a.space == KEY.1),
        "{listed:?}"
    );
    h2.close().unwrap();
}

#[test]
fn failed_reopen_does_not_retain_the_stale_space_mark() {
    let _hooks = HookGuard::lock();
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("reopen-mark");
    let backing = root.0.join("store");
    let store = TestStore::new(backing.clone());
    let host = root.0.join("h1");
    let h1 = eng_all(&host, store.clone(), 2);
    exec(&h1, "m1", "durable", true);
    {
        let s = h1.session();
        let h = s.space(&k, false).unwrap().unwrap();
        lock(&h).db().fault = Some(Fault::PanicBeforeCommit);
    }
    let panicked = catch_unwind(AssertUnwindSafe(|| exec(&h1, "boom", "durable", false)));
    assert!(panicked.is_err());
    assert!(
        h1.open_spaces().contains(&k),
        "the panic keeps the cached space"
    );
    std::fs::remove_dir_all(&backing).unwrap();
    std::fs::create_dir_all(&backing).unwrap();
    let planted = Arc::new(AtomicU64::new(0));
    let target = space_dir(&host);
    let store_for_hook = store.clone();
    set_before_takeover_hook(Some(Arc::new(move |dir: &Path| {
        if dir != target.as_path() {
            return;
        }
        let seq = planted.fetch_add(1, Ordering::SeqCst);
        let key = format!("{}/{seq:020}", log_prefix());
        store_for_hook
            .inner
            .put_if_absent(&key, &crate::ship::synthetic_takeover(1))
            .unwrap();
    })));
    let mut s = h1.session();
    s.set_now(Some(T0)).unwrap();
    let err = s
        .blocking_execute(KEY.0, KEY.1, &prog("after", "durable"))
        .unwrap_err();
    set_before_takeover_hook(None);
    assert!(matches!(err, Error::NotOwner), "got {err:?}");
    assert!(
        h1.open_spaces().contains(&k),
        "the failed reopen keeps the cached space"
    );
    assert!(
        !space_dir(&host).exists(),
        "the set-aside move took the old directory away"
    );
    exec(&h1, "after2", "durable", true);
    assert_eq!(
        std::fs::read(space_dir(&host).join("space.lock")).unwrap(),
        b"space"
    );
    let listed = h1.session().blocking_list_spaces().unwrap();
    assert!(
        listed.iter().any(|a| a.tenant == KEY.0 && a.space == KEY.1),
        "{listed:?}"
    );
    h1.close().unwrap();
}

#[test]
fn mark_read_failure_after_open_abandons_the_shipper() {
    let _hooks = HookGuard::lock();
    let (_root, store, host) = seed_host_then_empty_store("mark-read-failure");
    let target = space_dir(&host);
    let seen: Arc<Mutex<Option<Arc<crate::ship::SpaceShipper>>>> = Arc::new(Mutex::new(None));
    let fired = Arc::new(AtomicBool::new(false));
    let hook: crate::OpenHook = {
        let seen = Arc::clone(&seen);
        let target = target.clone();
        let fired = Arc::clone(&fired);
        Arc::new(
            move |dir: &Path, sh: Option<&Arc<crate::ship::SpaceShipper>>| {
                if dir != target.as_path() || fired.swap(true, Ordering::SeqCst) {
                    return;
                }
                *seen.lock().unwrap() = sh.cloned();
                let mark = dir.join("space.lock");
                let _ = std::fs::remove_file(&mark);
                std::fs::create_dir(&mark).unwrap();
            },
        )
    };
    set_after_open_hook(Some(hook));
    let h2 = eng_all(&host, store, 1);
    let mut s = h2.session();
    s.set_now(Some(T0)).unwrap();
    let err = s
        .blocking_apply_schema(KEY.0, KEY.1, &schema(), None)
        .unwrap_err();
    set_after_open_hook(None);
    assert!(matches!(err, Error::Unavailable(_)), "got {err:?}");
    assert!(err.to_string().contains("Is a directory"), "got {err}");
    let shipper = seen.lock().unwrap().clone();
    assert!(
        shipper.expect("the open reached the hook").is_abandoned(),
        "a failed mark read abandons the shipper"
    );
    std::fs::remove_dir(target.join("space.lock")).unwrap();
    exec(&h2, "m2", "durable", true);
    assert_eq!(std::fs::read(target.join("space.lock")).unwrap(), b"space");
    h2.close().unwrap();
}

#[test]
fn keep_reopen_preserves_a_valid_mark() {
    let _hooks = HookGuard::lock();
    let k = SpaceKey::new(KEY.0, KEY.1);
    let root = Scratch::new("keep-mark");
    let backing = root.0.join("store");
    let store = TestStore::new(backing.clone());
    let host = root.0.join("h1");
    let h1 = eng_all(&host, store.clone(), 1);
    exec(&h1, "m1", "durable", true);
    let target = space_dir(&host);
    assert_eq!(std::fs::read(target.join("space.lock")).unwrap(), b"space");
    {
        let s = h1.session();
        let h = s.space(&k, false).unwrap().unwrap();
        lock(&h).db().fault = Some(Fault::PanicBeforeCommit);
    }
    let panicked = catch_unwind(AssertUnwindSafe(|| exec(&h1, "boom", "durable", false)));
    assert!(panicked.is_err());
    set_fail_mark_for(Some(target.clone()));
    let mut s = h1.session();
    s.set_now(Some(T0)).unwrap();
    let r = s.blocking_execute(KEY.0, KEY.1, &prog("after", "durable"));
    set_fail_mark_for(None);
    assert!(r.is_ok(), "the reopen serves despite the poisoned rewrite");
    assert_eq!(
        std::fs::read(target.join("space.lock")).unwrap(),
        b"space",
        "a valid mark survives the reopen unwritten"
    );
    let listed = h1.session().blocking_list_spaces().unwrap();
    assert!(
        listed.iter().any(|a| a.tenant == KEY.0 && a.space == KEY.1),
        "{listed:?}"
    );
    h1.close().unwrap();
}
