use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use fireweed_dsl::{Error, Program, Schema, from_yaml};
use serde_json::json;

use crate::ship::{DirLogStore, LogStore, Ownership, Shipping};
use crate::{Config, SpaceKey, TursoExecutor};

const T0: &str = "2030-01-01T00:00:00Z";
const WAIT: Duration = Duration::from_secs(30);

fn scratch(name: &str) -> std::path::PathBuf {
    let dir =
        std::env::temp_dir().join(format!("fireweed-turso-open-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn schema() -> Schema {
    from_yaml("version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n")
        .unwrap()
}

fn claim_prog(id: &str) -> Program {
    serde_json::from_value(json!({
        "request_id": id, "issued_at": T0,
        "statements": [{"claim": {"from": "work", "limit": 1, "lease": "60s", "worker": "w"}}],
    }))
    .unwrap()
}

fn recv<T>(rx: &mpsc::Receiver<T>) -> T {
    recv_for(rx, WAIT)
}

fn recv_for<T>(rx: &mpsc::Receiver<T>, wait: Duration) -> T {
    rx.recv_timeout(wait)
        .unwrap_or_else(|e| panic!("test deadlocked or ran too long: {e}"))
}

fn spawn_result<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> (std::thread::JoinHandle<()>, mpsc::Receiver<T>) {
    let (tx, rx) = mpsc::channel::<T>();
    let h = std::thread::spawn(move || {
        tx.send(work()).unwrap();
    });
    (h, rx)
}

struct HoldingOpen {
    hook: Arc<dyn Fn() + Send + Sync>,
    inside: mpsc::Receiver<()>,
    go: Arc<Mutex<mpsc::Sender<()>>>,
}

fn holding_open() -> HoldingOpen {
    let (inside_tx, inside_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let inside = Arc::new(Mutex::new(inside_tx));
    let go = Arc::new(Mutex::new(go_rx));
    let hook = Arc::new(move || {
        inside.lock().unwrap().send(()).unwrap();
        go.lock()
            .unwrap()
            .recv_timeout(WAIT)
            .expect("test did not release the held open");
    });
    HoldingOpen {
        hook,
        inside: inside_rx,
        go: Arc::new(Mutex::new(go_tx)),
    }
}

#[test]
fn a_slow_open_does_not_delay_another_space() {
    let dir = scratch("no-delay");
    let eng = TursoExecutor::open(Config::new(&dir)).unwrap();
    let a = SpaceKey::new("t", "a");
    let b = SpaceKey::new("t", "b");
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_apply_schema("t", "b", &schema(), None).unwrap();
    s.blocking_apply_schema("t", "a", &schema(), None).unwrap();
    eng.release(&a).unwrap();
    assert_eq!(eng.open_spaces(), vec![b]);

    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), held.hook);

    let opened = Arc::new(AtomicBool::new(false));
    let flag = opened.clone();
    let eng2 = eng.clone();
    let a2 = a.clone();
    let (opener, opener_rx) = spawn_result(move || {
        let r = eng2.acquire(&a2, 1);
        flag.store(true, Ordering::SeqCst);
        r.is_ok()
    });
    recv(&held.inside);

    let eng3 = eng.clone();
    let (request, request_rx) = spawn_result(move || {
        let mut s = eng3.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_execute("t", "b", &claim_prog("c1"))
    });
    let r = recv(&request_rx);
    request.join().unwrap();
    assert!(r.is_ok(), "the request on space B failed: {r:?}");
    assert!(
        !opened.load(Ordering::SeqCst),
        "space A's open finished before the request on B"
    );
    held.go.lock().unwrap().send(()).unwrap();
    assert!(recv(&opener_rx));
    opener.join().unwrap();
    assert!(opened.load(Ordering::SeqCst));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_release_during_the_open_leaves_the_space_unpublished() {
    let db_dir = scratch("revoke-db");
    let store_dir = scratch("revoke-store");
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(&store_dir));
    let mut sh = Shipping::new(store, "revoke", Ownership::Granted);
    sh.interval = Duration::from_millis(2);
    let mut cfg = Config::new(&db_dir);
    cfg.shipping = Some(sh);
    let eng = TursoExecutor::open(cfg).unwrap();
    let a = SpaceKey::new("t", "a");
    assert!(!eng.acquire(&a, 1).unwrap());
    assert!(eng.open_spaces().is_empty());

    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), held.hook);

    let result = {
        let eng2 = eng.clone();
        let (opener, opener_rx) = spawn_result(move || {
            let mut s = eng2.session();
            s.set_now(Some(T0)).unwrap();
            s.blocking_apply_schema("t", "a", &schema(), None)
        });
        recv(&held.inside);
        let eng3 = eng.clone();
        let a3 = a.clone();
        let (release, release_rx) = spawn_result(move || eng3.release(&a3));
        let released = recv_for(&release_rx, Duration::from_secs(5));
        release.join().unwrap();
        released.unwrap();
        held.go.lock().unwrap().send(()).unwrap();
        let r = recv(&opener_rx);
        opener.join().unwrap();
        r
    };
    assert!(
        matches!(result, Err(Error::NotOwner)),
        "the revoked open should fail with NotOwner, got {result:?}"
    );
    assert!(
        eng.open_spaces().is_empty(),
        "the revoked space was published anyway"
    );
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    let r = s.blocking_execute("t", "a", &claim_prog("c2"));
    assert!(matches!(r, Err(Error::NotOwner)), "got {r:?}");
    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

struct ImageGate {
    inner: DirLogStore,
    gate: Arc<(Mutex<bool>, Condvar)>,
}

impl ImageGate {
    fn new(root: &std::path::Path) -> Self {
        Self {
            inner: DirLogStore::new(root),
            gate: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    fn wait(&self) -> Result<(), String> {
        let (m, cv) = &*self.gate;
        let mut open = m.lock().unwrap_or_else(|p| p.into_inner());
        let deadline = Instant::now() + WAIT;
        while !*open {
            let now = Instant::now();
            if now >= deadline {
                return Err("test image upload gate timed out".into());
            }
            open = cv
                .wait_timeout(open, deadline - now)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
        Ok(())
    }
}

impl LogStore for ImageGate {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        if key.contains("/img/") {
            self.wait()?;
        }
        self.inner.put_if_absent(key, body)
    }

    fn put_if_absent_body(&self, key: &str, body: &crate::ship::Body) -> Result<bool, String> {
        if key.contains("/img/") {
            self.wait()?;
        }
        self.inner.put_if_absent_body(key, body)
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.get(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.inner.list(prefix)
    }
}

struct ReleaseImageGate(Arc<(Mutex<bool>, Condvar)>);

impl Drop for ReleaseImageGate {
    fn drop(&mut self) {
        let (m, cv) = &*self.0;
        *m.lock().unwrap_or_else(|p| p.into_inner()) = true;
        cv.notify_all();
    }
}

fn log_prefix(prefix: &str, key: &SpaceKey) -> String {
    format!(
        "{}/{}/{}/log/",
        prefix,
        crate::ship::hex(&key.tenant),
        crate::ship::hex(&key.space)
    )
}

#[test]
fn a_stale_open_leaves_no_takeover_or_base_for_the_next_owner() {
    let db_dir = scratch("stale-db");
    let store_dir = scratch("stale-store");
    let new_dir = scratch("stale-new");
    let gate = Arc::new(ImageGate::new(&store_dir));
    let _release_gate = ReleaseImageGate(gate.gate.clone());
    let store: Arc<dyn LogStore> = gate.clone();
    let mut sh = Shipping::new(store, "stale", Ownership::Granted);
    sh.interval = Duration::from_millis(2);
    let mut cfg = Config::new(&db_dir);
    cfg.shipping = Some(sh);
    let eng = TursoExecutor::open(cfg).unwrap();
    let a = SpaceKey::new("t", "a");
    assert!(!eng.acquire(&a, 1).unwrap());

    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), held.hook);

    let eng2 = eng.clone();
    let (opener, opener_rx) = spawn_result(move || {
        let mut s = eng2.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&held.inside);
    let eng3 = eng.clone();
    let a3 = a.clone();
    let (release, release_rx) = spawn_result(move || eng3.release(&a3));
    let released = recv_for(&release_rx, Duration::from_secs(5));
    release.join().unwrap();
    released.unwrap();
    held.go.lock().unwrap().send(()).unwrap();
    let r = recv(&opener_rx);
    opener.join().unwrap();
    assert!(
        matches!(r, Err(Error::NotOwner)),
        "the revoked open should fail with NotOwner, got {r:?}"
    );
    let prefix = log_prefix("stale", &a);
    assert!(
        gate.inner.list(&prefix).unwrap().is_empty(),
        "the stale open left log objects behind: {:?}",
        gate.inner.list(&prefix).unwrap()
    );

    let mut sh2 = Shipping::new(gate.clone(), "stale", Ownership::Granted);
    sh2.interval = Duration::from_millis(2);
    let mut cfg2 = Config::new(&new_dir);
    cfg2.shipping = Some(sh2);
    let next = TursoExecutor::open(cfg2).unwrap();
    let r2 = next.acquire(&a, 2);
    assert!(
        r2.is_ok(),
        "the next owner could not open after the stale release: {r2:?}"
    );
    assert!(!r2.unwrap(), "the space should not exist yet");
    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
    let _ = std::fs::remove_dir_all(&new_dir);
}

#[test]
fn a_failed_open_keeps_the_open_guard_for_another_opener() {
    let db_dir = scratch("guard-db");
    let store_dir = scratch("guard-store");
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(&store_dir));
    let mut sh = Shipping::new(store, "guard", Ownership::All(1));
    sh.interval = Duration::from_millis(2);
    let mut cfg = Config::new(&db_dir);
    cfg.shipping = Some(sh);
    let eng = TursoExecutor::open(cfg).unwrap();
    let a = SpaceKey::new("t", "a");

    let (a_in_tx, a_in_rx) = mpsc::channel::<()>();
    let (a_go_tx, a_go_rx) = mpsc::channel::<()>();
    let (b_in_tx, b_in_rx) = mpsc::channel::<()>();
    let (b_go_tx, b_go_rx) = mpsc::channel::<()>();
    let a_in_tx = Arc::new(Mutex::new(a_in_tx));
    let b_in_tx = Arc::new(Mutex::new(b_in_tx));
    let a_go_rx = Arc::new(Mutex::new(a_go_rx));
    let b_go_rx = Arc::new(Mutex::new(b_go_rx));
    let open_calls = Arc::new(AtomicUsize::new(0));
    let open_hook = Arc::new(move || match open_calls.fetch_add(1, Ordering::SeqCst) {
        0 => {
            a_in_tx.lock().unwrap().send(()).unwrap();
            a_go_rx
                .lock()
                .unwrap()
                .recv_timeout(WAIT)
                .expect("test did not release the first opener");
        }
        1 => {
            b_in_tx.lock().unwrap().send(()).unwrap();
            b_go_rx
                .lock()
                .unwrap()
                .recv_timeout(WAIT)
                .expect("test did not release the retrying opener");
        }
        _ => {}
    });
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), open_hook);

    let (b_guard_tx, b_guard_rx) = mpsc::channel::<()>();
    let b_guard_tx = Arc::new(Mutex::new(b_guard_tx));
    let guard_calls = Arc::new(AtomicUsize::new(0));
    let guard_hook = Arc::new(move || {
        if guard_calls.fetch_add(1, Ordering::SeqCst) == 1 {
            b_guard_tx.lock().unwrap().send(()).unwrap();
        }
    });
    eng.shared
        .guard_hook
        .lock()
        .unwrap()
        .insert(a.clone(), guard_hook);

    let eng_a = eng.clone();
    let (a_thread, a_rx) = spawn_result(move || {
        let mut s = eng_a.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&a_in_rx);
    let eng_rel = eng.clone();
    let a_rel = a.clone();
    let (rel, rel_rx) = spawn_result(move || eng_rel.release(&a_rel));
    let released = recv_for(&rel_rx, Duration::from_secs(5));
    rel.join().unwrap();
    released.unwrap();

    let eng_b = eng.clone();
    let (b_thread, b_rx) = spawn_result(move || {
        let mut s = eng_b.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None)
    });
    recv_for(&b_guard_rx, Duration::from_secs(5));
    a_go_tx.send(()).unwrap();
    let ra = recv(&a_rx);
    a_thread.join().unwrap();
    assert!(
        matches!(ra, Err(Error::NotOwner)),
        "the revoked open should fail with NotOwner, got {ra:?}"
    );
    recv(&b_in_rx);

    let eng_c = eng.clone();
    let (c_thread, c_rx) = spawn_result(move || {
        let mut s = eng_c.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None)
    });
    match c_rx.recv_timeout(Duration::from_millis(500)) {
        Ok(r) => panic!("third opener did not wait on the shared guard: {r:?}"),
        Err(mpsc::RecvTimeoutError::Timeout) => {}
        Err(mpsc::RecvTimeoutError::Disconnected) => panic!("third opener vanished"),
    }
    b_go_tx.send(()).unwrap();
    let rb = recv(&b_rx);
    b_thread.join().unwrap();
    assert!(rb.is_ok(), "the retrying opener failed: {rb:?}");
    let rc = recv(&c_rx);
    c_thread.join().unwrap();
    assert!(rc.is_ok(), "the third opener failed: {rc:?}");
    assert_eq!(eng.open_spaces(), vec![a]);
    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn a_newer_epoch_invalidates_an_in_flight_open() {
    let db_dir = scratch("epoch-db");
    let store_dir = scratch("epoch-store");
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(&store_dir));
    let mut sh = Shipping::new(store, "epoch", Ownership::Granted);
    sh.interval = Duration::from_millis(2);
    let mut cfg = Config::new(&db_dir);
    cfg.shipping = Some(sh);
    let eng = TursoExecutor::open(cfg).unwrap();
    let a = SpaceKey::new("t", "a");
    assert!(!eng.acquire(&a, 1).unwrap());

    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), held.hook);
    let eng_a = eng.clone();
    let (a_thread, a_rx) = spawn_result(move || {
        let mut s = eng_a.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&held.inside);

    let (guard_tx, guard_rx) = mpsc::channel::<()>();
    let guard_tx = Arc::new(Mutex::new(guard_tx));
    let guard_hook = Arc::new(move || {
        guard_tx.lock().unwrap().send(()).unwrap();
    });
    eng.shared
        .guard_hook
        .lock()
        .unwrap()
        .insert(a.clone(), guard_hook);

    let eng_acq = eng.clone();
    let a_acq = a.clone();
    let (acq, acq_rx) = spawn_result(move || eng_acq.acquire(&a_acq, 2));
    recv_for(&guard_rx, Duration::from_secs(5));
    held.go.lock().unwrap().send(()).unwrap();

    let ra = recv(&a_rx);
    a_thread.join().unwrap();
    assert!(
        matches!(ra, Err(Error::NotOwner)),
        "the epoch-1 open should fail after acquire(2), got {ra:?}"
    );
    let acquired = recv(&acq_rx);
    acq.join().unwrap();
    assert!(
        !acquired.unwrap(),
        "acquire(2) returned a cached epoch-1 space"
    );
    assert!(eng.open_spaces().is_empty());
    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

#[test]
fn crash_invalidates_an_in_flight_open_and_releases_the_file_lock() {
    let dir = scratch("crash-open");
    let eng = TursoExecutor::open(Config::new(&dir)).unwrap();
    let a = SpaceKey::new("t", "a");
    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), held.hook);

    let eng_open = eng.clone();
    let (opener, opener_rx) = spawn_result(move || {
        let mut s = eng_open.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&held.inside);
    let eng_crash = eng.clone();
    let (crasher, crash_rx) = spawn_result(move || eng_crash.crash());
    assert_shutdown_waits(&eng, &crash_rx);
    held.go.lock().unwrap().send(()).unwrap();
    recv(&crash_rx);
    crasher.join().unwrap();
    let r = recv(&opener_rx);
    opener.join().unwrap();
    assert!(
        matches!(r, Err(Error::Unavailable(_))),
        "the abandoned open should fail with Unavailable, got {r:?}"
    );
    assert!(eng.open_spaces().is_empty());

    let replacement = TursoExecutor::open(Config::new(&dir)).unwrap();
    let mut s = replacement.session();
    s.set_now(Some(T0)).unwrap();
    let applied = s.blocking_apply_schema("t", "a", &schema(), None);
    assert!(
        applied.is_ok(),
        "replacement executor could not open the directory: {applied:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn assert_shutdown_waits<T>(eng: &TursoExecutor, done: &mpsc::Receiver<T>) {
    let deadline = Instant::now() + WAIT;
    while !eng.shared.stopped.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "shutdown did not stop admission");
        std::thread::yield_now();
    }
    assert!(
        matches!(
            done.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "shutdown returned while the opener still held the file lock"
    );
}

#[test]
fn close_waits_for_an_open_and_refuses_further_opens() {
    let dir = scratch("close-open");
    let eng = TursoExecutor::open(Config::new(&dir)).unwrap();
    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(SpaceKey::new("t", "a"), held.hook);
    let opening = eng.clone();
    let (opener, opened) = spawn_result(move || {
        opening
            .session()
            .blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&held.inside);
    let closing = eng.clone();
    let (closer, closed) = spawn_result(move || closing.close());
    assert_shutdown_waits(&eng, &closed);
    held.go.lock().unwrap().send(()).unwrap();
    recv(&closed).unwrap();
    closer.join().unwrap();
    assert!(matches!(recv(&opened), Err(Error::Unavailable(_))));
    opener.join().unwrap();
    assert!(eng.open_spaces().is_empty());
    assert!(matches!(
        eng.session()
            .blocking_apply_schema("t", "b", &schema(), None),
        Err(Error::Unavailable(_))
    ));
    let _ = std::fs::remove_dir_all(dir);
}

fn shipping_engine(dir: &std::path::Path, store: Arc<DirLogStore>) -> TursoExecutor {
    let mut cfg = Config::new(dir);
    let mut shipping = Shipping::new(store, "handoff", Ownership::Granted);
    shipping.interval = Duration::from_millis(2);
    cfg.shipping = Some(shipping);
    TursoExecutor::open(cfg).unwrap()
}

#[test]
fn acquire_does_not_wait_on_a_published_space_at_the_same_epoch() {
    let dir = scratch("acquire-published");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let eng = shipping_engine(&dir.join("db"), store);
    let key = SpaceKey::new("t", "a");
    assert!(!eng.acquire(&key, 1).unwrap());
    eng.session()
        .blocking_apply_schema("t", "a", &schema(), None)
        .unwrap();
    let space = crate::lock(&eng.shared.spaces).get(&key).unwrap().clone();
    let busy = crate::lock(&space);

    let acquiring = eng.clone();
    let (acquire, acquired) = spawn_result(move || acquiring.acquire(&key, 1));
    assert!(recv_for(&acquired, Duration::from_secs(5)).unwrap());
    acquire.join().unwrap();
    drop(busy);
    eng.close().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn takeover_fences_the_old_writer_before_database_initialization() {
    let dir = scratch("fence");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let old = shipping_engine(&dir.join("old"), store.clone());
    assert!(!old.acquire(&key, 1).unwrap());
    let mut writer = old.session();
    writer.set_now(Some(T0)).unwrap();
    writer
        .blocking_apply_schema("t", "a", &schema(), None)
        .unwrap();
    old.shipper(&key).unwrap().flush().unwrap();

    let next = shipping_engine(&dir.join("next"), store.clone());
    let prepared = holding_open();
    next.shared
        .prepared_hook
        .lock()
        .unwrap()
        .insert(key.clone(), prepared.hook);
    let fenced = holding_open();
    next.shared
        .fenced_hook
        .lock()
        .unwrap()
        .insert(key.clone(), fenced.hook);
    let acquiring = next.clone();
    let acquiring_key = key.clone();
    let (opener, opened) = spawn_result(move || acquiring.acquire(&acquiring_key, 2));

    recv(&prepared.inside);
    next.shared.prepared_hook.lock().unwrap().remove(&key);
    let (writer_thread, wrote) = spawn_result(move || {
        let outcome = writer.blocking_execute("t", "a", &claim_prog("before-fence"));
        (outcome, writer)
    });
    let (before, writer) = recv(&wrote);
    writer_thread.join().unwrap();
    before.unwrap();
    old.shipper(&key).unwrap().flush().unwrap();
    prepared.go.lock().unwrap().send(()).unwrap();

    recv(&fenced.inside);
    let (writer_thread, wrote) =
        spawn_result(move || writer.blocking_execute("t", "a", &claim_prog("after-fence")));
    assert!(matches!(recv(&wrote), Err(Error::NotOwner)));
    writer_thread.join().unwrap();
    assert!(old.is_fenced(&key));
    fenced.go.lock().unwrap().send(()).unwrap();
    assert!(recv(&opened).unwrap());
    opener.join().unwrap();
    let mut reader = next.session();
    reader.set_now(Some(T0)).unwrap();
    assert!(
        reader
            .blocking_execute("t", "a", &claim_prog("before-fence"))
            .unwrap()
            .replayed
    );
    next.release(&key).unwrap();
    let remote = shipping_engine(&dir.join("remote"), store);
    assert!(remote.acquire(&key, 3).unwrap());
    let mut reader = remote.session();
    reader.set_now(Some(T0)).unwrap();
    assert!(
        reader
            .blocking_execute("t", "a", &claim_prog("before-fence"))
            .unwrap()
            .replayed
    );
    remote.release(&key).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn release_after_restore_prevents_takeover() {
    let dir = scratch("release-prepared");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let old = shipping_engine(&dir.join("old"), store.clone());
    assert!(!old.acquire(&key, 1).unwrap());
    old.session()
        .blocking_apply_schema("t", "a", &schema(), None)
        .unwrap();
    old.release(&key).unwrap();
    let prefix = log_prefix("handoff", &key);
    let before = store.list(&prefix).unwrap();

    let next = shipping_engine(&dir.join("next"), store.clone());
    let held = holding_open();
    next.shared
        .prepared_hook
        .lock()
        .unwrap()
        .insert(key.clone(), held.hook);
    let acquiring = next.clone();
    let acquiring_key = key.clone();
    let (opener, opened) = spawn_result(move || acquiring.acquire(&acquiring_key, 2));
    recv(&held.inside);
    let releasing = next.clone();
    let release_key = key.clone();
    let (releaser, released) = spawn_result(move || releasing.release(&release_key));
    recv(&released).unwrap();
    releaser.join().unwrap();
    held.go.lock().unwrap().send(()).unwrap();
    assert!(matches!(recv(&opened), Err(Error::NotOwner)));
    opener.join().unwrap();
    assert_eq!(store.list(&prefix).unwrap(), before);
    assert!(next.open_spaces().is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn release_before_the_first_base_leaves_an_empty_log() {
    let dir = scratch("release-before-base");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let eng = shipping_engine(&dir.join("first"), store.clone());
    assert!(!eng.acquire(&key, 1).unwrap());

    let held = holding_open();
    eng.shared
        .fenced_hook
        .lock()
        .unwrap()
        .insert(key.clone(), held.hook);
    let opening = eng.clone();
    let (opener, opened) = spawn_result(move || {
        opening
            .session()
            .blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&held.inside);
    let releasing = eng.clone();
    let release_key = key.clone();
    let (releaser, released) = spawn_result(move || releasing.release(&release_key));
    recv(&released).unwrap();
    releaser.join().unwrap();
    held.go.lock().unwrap().send(()).unwrap();
    assert!(matches!(recv(&opened), Err(Error::NotOwner)));
    opener.join().unwrap();
    assert!(eng.open_spaces().is_empty());
    assert!(store.list(&log_prefix("handoff", &key)).unwrap().is_empty());
    let remote = shipping_engine(&dir.join("remote"), store);
    assert!(!remote.acquire(&key, 2).unwrap());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_lower_epoch_cannot_create_a_space_a_higher_epoch_is_creating() {
    let dir = scratch("first-open-race");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let create = |eng: &TursoExecutor| {
        let eng = eng.clone();
        spawn_result(move || {
            eng.session()
                .blocking_apply_schema("t", "a", &schema(), None)
        })
    };
    let low = shipping_engine(&dir.join("low"), store.clone());
    assert!(!low.acquire(&key, 1).unwrap());
    let low_held = holding_open();
    low.shared
        .prepared_hook
        .lock()
        .unwrap()
        .insert(key.clone(), low_held.hook);
    let (low_thread, low_created) = create(&low);
    recv(&low_held.inside);

    let high = shipping_engine(&dir.join("high"), store.clone());
    assert!(!high.acquire(&key, 2).unwrap());
    let high_held = holding_open();
    high.shared
        .fenced_hook
        .lock()
        .unwrap()
        .insert(key.clone(), high_held.hook);
    let (high_thread, high_created) = create(&high);
    recv(&high_held.inside);

    low_held.go.lock().unwrap().send(()).unwrap();
    let r = recv(&low_created);
    low_thread.join().unwrap();
    assert!(matches!(r, Err(Error::NotOwner)), "got {r:?}");

    high_held.go.lock().unwrap().send(()).unwrap();
    recv(&high_created).unwrap();
    high_thread.join().unwrap();
    let mut s = high.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_execute("t", "a", &claim_prog("c1")).unwrap();
    high.shipper(&key).unwrap().flush().unwrap();
    assert!(!high.is_fenced(&key));
    high.release(&key).unwrap();
    assert_restores(&dir, store, &key, 3, "c1");
    let _ = std::fs::remove_dir_all(dir);
}

fn assert_restores(
    dir: &std::path::Path,
    store: Arc<DirLogStore>,
    key: &SpaceKey,
    epoch: u64,
    request: &str,
) {
    let remote = shipping_engine(&dir.join("restored"), store);
    assert!(remote.acquire(key, epoch).unwrap());
    let mut s = remote.session();
    s.set_now(Some(T0)).unwrap();
    let r = s
        .blocking_execute(&key.tenant, &key.space, &claim_prog(request))
        .unwrap();
    assert!(r.replayed, "the work of {request} was lost");
    remote.release(key).unwrap();
}

#[test]
fn local_work_survives_a_first_shipping_open_that_stopped() {
    let dir = scratch("first-ship-stopped");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let local = TursoExecutor::open(Config::new(dir.join("db"))).unwrap();
    let mut s = local.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_apply_schema("t", "a", &schema(), None).unwrap();
    s.blocking_execute("t", "a", &claim_prog("c1")).unwrap();
    local.close().unwrap();

    let eng = shipping_engine(&dir.join("db"), store.clone());
    let held = holding_open();
    eng.shared
        .fenced_hook
        .lock()
        .unwrap()
        .insert(key.clone(), held.hook);
    let acquiring = eng.clone();
    let acquiring_key = key.clone();
    let (opener, opened) = spawn_result(move || acquiring.acquire(&acquiring_key, 1));
    recv(&held.inside);
    eng.release(&key).unwrap();
    held.go.lock().unwrap().send(()).unwrap();
    assert!(matches!(recv(&opened), Err(Error::NotOwner)));
    opener.join().unwrap();

    eng.shared.fenced_hook.lock().unwrap().remove(&key);
    assert!(eng.acquire(&key, 2).unwrap());
    eng.release(&key).unwrap();
    assert_restores(&dir, store, &key, 3, "c1");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_space_opens_after_an_opener_panicked() {
    let dir = scratch("panic-open");
    let eng = TursoExecutor::open(Config::new(&dir)).unwrap();
    let key = SpaceKey::new("t", "a");
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(key.clone(), Arc::new(|| panic!("open hook")));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        eng.session()
            .blocking_apply_schema("t", "a", &schema(), None)
    }));
    assert!(panicked.is_err());
    eng.shared.open_hook.lock().unwrap().remove(&key);
    eng.session()
        .blocking_apply_schema("t", "a", &schema(), None)
        .unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_slow_open_does_not_delay_a_cold_open_of_another_space() {
    let dir = scratch("cold-delay");
    let eng = TursoExecutor::open(Config::new(&dir)).unwrap();
    let a = SpaceKey::new("t", "a");
    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), held.hook);

    let opened = Arc::new(AtomicBool::new(false));
    let flag = opened.clone();
    let eng_a = eng.clone();
    let (opener, opener_rx) = spawn_result(move || {
        let mut s = eng_a.session();
        s.set_now(Some(T0)).unwrap();
        let r = s.blocking_apply_schema("t", "a", &schema(), None);
        flag.store(true, Ordering::SeqCst);
        r.is_ok()
    });
    recv(&held.inside);

    let eng_b = eng.clone();
    let (request, request_rx) = spawn_result(move || {
        let mut s = eng_b.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "b", &schema(), None)
    });
    let r = recv(&request_rx);
    request.join().unwrap();
    assert!(r.is_ok(), "the cold open of space B failed: {r:?}");
    assert!(
        !opened.load(Ordering::SeqCst),
        "space A's open finished before the cold open of B"
    );
    held.go.lock().unwrap().send(()).unwrap();
    assert!(recv(&opener_rx));
    opener.join().unwrap();
    assert!(opened.load(Ordering::SeqCst));
    let _ = std::fs::remove_dir_all(&dir);
}

fn shipped_space(
    dir: &std::path::Path,
    store: &Arc<DirLogStore>,
    key: &SpaceKey,
    damage: bool,
) -> TursoExecutor {
    let old = shipping_engine(&dir.join("old"), store.clone());
    assert!(!old.acquire(key, 1).unwrap());
    let mut s = old.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_apply_schema(&key.tenant, &key.space, &schema(), None)
        .unwrap();
    if damage {
        let space = crate::lock(&old.shared.spaces).get(key).unwrap().clone();
        crate::lock(&space)
            .db()
            .batch("DROP TABLE fw_queue_state")
            .unwrap();
        old.shipper(key).unwrap().after_commit().unwrap();
    }
    old.release(key).unwrap();
    old
}

fn uploaded_bytes(store: &DirLogStore, key: &SpaceKey) -> usize {
    let log = log_prefix("handoff", key);
    let images = log.replace("/log/", "/img/");
    [log, images]
        .iter()
        .flat_map(|prefix| store.list(prefix).unwrap())
        .map(|k| store.get(&k).unwrap().unwrap().len())
        .sum()
}

#[test]
fn reopening_an_unchanged_space_does_not_upload_it_again() {
    let key = SpaceKey::new("t", "a");
    let dir = scratch("reopen-cost");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let _old = shipped_space(&dir, &store, &key, false);
    let before = uploaded_bytes(&store, &key);
    let next = shipping_engine(&dir.join("next"), store.clone());
    assert!(next.acquire(&key, 1).unwrap());
    next.release(&key).unwrap();
    let uploaded = uploaded_bytes(&store, &key) - before;
    assert!(
        uploaded < before / 10,
        "reopening uploaded {uploaded} bytes for a space that took {before}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_reopened_space_restores_on_another_host() {
    let key = SpaceKey::new("t", "a");
    for (name, damage, reopen_in, epoch) in [
        ("restore-same-epoch", false, "next", 1),
        ("restore-repaired", true, "next", 1),
        ("restore-takeover", false, "next", 2),
        ("restore-same-host", false, "old", 1),
    ] {
        let dir = scratch(name);
        let store = Arc::new(DirLogStore::new(dir.join("store")));
        let _old = shipped_space(&dir, &store, &key, damage);
        let again = shipping_engine(&dir.join(reopen_in), store.clone());
        assert!(again.acquire(&key, epoch).unwrap(), "{name}");
        let mut s = again.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_execute("t", "a", &claim_prog("c1")).unwrap();
        again.release(&key).unwrap();

        let remote = shipping_engine(&dir.join("remote"), store);
        assert!(remote.acquire(&key, epoch + 1).unwrap(), "{name}");
        let mut s = remote.session();
        s.set_now(Some(T0)).unwrap();
        let r = s.blocking_execute("t", "a", &claim_prog("c1")).unwrap();
        assert!(r.replayed, "{name}: the claim was lost");
        remote.release(&key).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn a_space_is_refused_before_it_is_granted_and_after_it_is_released() {
    let dir = scratch("grant-refusal");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let eng = shipping_engine(&dir.join("db"), store);
    let key = SpaceKey::new("t", "a");
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    for _ in 0..2 {
        let r = s.blocking_execute("t", "a", &claim_prog("c"));
        assert!(matches!(r, Err(Error::NotOwner)), "got {r:?}");
    }
    assert!(!eng.acquire(&key, 1).unwrap());
    s.blocking_apply_schema("t", "a", &schema(), None).unwrap();
    s.blocking_execute("t", "a", &claim_prog("c")).unwrap();
    eng.release(&key).unwrap();
    let r = s.blocking_execute("t", "a", &claim_prog("c"));
    assert!(matches!(r, Err(Error::NotOwner)), "got {r:?}");
    assert!(eng.acquire(&key, 2).unwrap());
    let r = s.blocking_execute("t", "a", &claim_prog("c")).unwrap();
    assert!(r.replayed);
    let _ = std::fs::remove_dir_all(dir);
}
