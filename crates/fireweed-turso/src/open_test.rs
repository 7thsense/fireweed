use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::time::Duration;

use fireweed_dsl::{Durability, Error, Program, Schema, from_yaml};
use serde_json::json;

use crate::ship::{Body, DirLogStore, LogStore, OpenFault, Ownership, Shipping, inject_open_fault};
use crate::{Config, SpaceKey, TursoExecutor};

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

fn check_host(e: &TursoExecutor, k: &SpaceKey, epoch: u64, want: &[(&str, &str)]) {
    assert!(e.acquire(k, epoch).unwrap());
    for (id, d) in want {
        assert!(exec(e, id, d, false), "missing {id}");
    }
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
                check_host(&h1, &k, epoch, &stored);
                h1.release(&k).unwrap();
                let h3 = eng(&h3d, store.clone(), "fleet");
                check_host(&h3, &k, epoch + 1, &stored);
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
        check_host(&h1, &k, 1, &[("stored", "durable")]);
        h1.release(&k).unwrap();
        let _ = std::fs::remove_dir_all(h1d.join("74").join("73"));
    }
    assert_eq!(aside_roots(&h1d).len(), 2);
    let h1 = eng(&h1d, sa, "fleet");
    check_host(&h1, &k, 1, &[("stored", "durable")]);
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
        check_host(&h3, &k, e1.max(e2) + 1, &want);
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
    check_host(&h3, &k, 2, &[("before", "durable"), ("after", "durable")]);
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
    check_host(&h1, &k, 1, &[("stored", "durable")]);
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
