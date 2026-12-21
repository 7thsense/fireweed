//! Opening a space runs outside the engine-wide lock: a slow open of one
//! space does not delay requests on another already-open space, and a
//! release that runs during an open wins over the opener. The opens are held
//! mid-flight by a test-only hook (`Shared::open_hook`), never by sleeps.
//! Every wait here is bounded, so a regression fails the test instead of
//! hanging it.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use fireweed_dsl::{Error, Program, Schema, from_yaml};
use serde_json::json;

use crate::ship::{DirLogStore, LogStore, Ownership, Shipping};
use crate::{Config, SpaceKey, TursoExecutor};

const T0: &str = "2030-01-01T00:00:00Z";
/// Every channel wait in these tests gives up after this, so a deadlock
/// fails the test rather than hanging the suite.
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

/// Waits on a channel end, failing the test rather than hanging on a
/// deadlock.
fn recv<T>(rx: &mpsc::Receiver<T>) -> T {
    recv_for(rx, WAIT)
}

fn recv_for<T>(rx: &mpsc::Receiver<T>, wait: Duration) -> T {
    rx.recv_timeout(wait)
        .unwrap_or_else(|e| panic!("test deadlocked or ran too long: {e}"))
}

/// Sends `work`'s result back over a channel so the test can wait for it
/// with a bound instead of joining forever.
fn spawn_result<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> (std::thread::JoinHandle<()>, mpsc::Receiver<T>) {
    let (tx, rx) = mpsc::channel::<T>();
    let h = std::thread::spawn(move || {
        tx.send(work()).unwrap();
    });
    (h, rx)
}

/// A hook that tells the test it has started running inside an open, then
/// blocks there until the test lets it go. Each channel end sits behind its
/// own mutex so the closure is `Send + Sync`. The test waits on `inside`
/// and signals through `go`.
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

/// (a) A slow open of space A does not delay a request on open space B.
#[test]
fn a_slow_open_does_not_delay_another_space() {
    let dir = scratch("no-delay");
    let eng = TursoExecutor::open(Config::new(&dir)).unwrap();
    let a = SpaceKey::new("t", "a");
    let b = SpaceKey::new("t", "b");
    // Both spaces exist; A was released, so its next open goes through the
    // hook, while B stays open and served.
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
    // The opener has reached the hook and cannot finish until signalled.
    recv(&held.inside);

    // A request on B must be served while A's open is provably unfinished.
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
    opener.join().unwrap();
    assert!(recv(&opener_rx));
    assert!(opened.load(Ordering::SeqCst));
    let _ = std::fs::remove_dir_all(&dir);
}

/// (b) A release of A during its open leaves A unpublished.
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
    // The grant exists; the space does not, so the next open is this
    // engine's first look at it and goes through the hook.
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
        // The opener is inside the open and cannot proceed until signalled,
        // so the release below runs strictly during it -- and must not wait.
        // Spawn it with a bounded wait: on the old engine-wide lock a release
        // waits for the held open and must fail this test instead of hanging.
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
    // Later requests still refuse it: the grant is gone.
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    let r = s.blocking_execute("t", "a", &claim_prog("c2"));
    assert!(matches!(r, Err(Error::NotOwner)), "got {r:?}");
    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// A log store that holds image uploads until released, so an old stale
/// opener's base cannot race the assertion that only its takeover remains.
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

/// A release during a new space's open leaves nothing in the log: no
/// takeover record and no base queued, so the next owner on another host
/// is not left with a takeover-only log that cannot be restored.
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

    // A new owner on another host sees an empty log: the space does not
    // exist yet, rather than failing to restore a takeover with no base.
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

/// A failed opener must not remove the open guard while another opener
/// shares or waits on it: a third caller must wait for that retry and use
/// its result, not get a fresh guard and fail with SpaceBusy on the file lock.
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

    // B takes its guard reference before A finishes failing, so A's cleanup
    // must leave the guard in the map for B and any later waiter C.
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
    // Release invalidates A's open. Ownership::All lets a later caller open
    // the space again, which is B's retry.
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

    // B now holds the file lock while paused. C must share B's guard and
    // wait; with a removed guard it would get a fresh one and report busy.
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

/// A newer epoch replaces the grant and invalidates an open that started at
/// epoch 1: the old opener stands down and acquire(2) does not return the
/// cached epoch-1 space.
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

    let eng_a = eng.clone();
    let (a_thread, a_rx) = spawn_result(move || {
        let mut s = eng_a.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&held.inside);

    let eng_acq = eng.clone();
    let a_acq = a.clone();
    let (acq, acq_rx) = spawn_result(move || eng_acq.acquire(&a_acq, 2));
    // acquire(2) has replaced the grant and is waiting on the open guard.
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
    assert_eq!(
        acquired.unwrap(),
        false,
        "acquire(2) returned a cached epoch-1 space"
    );
    assert!(eng.open_spaces().is_empty());
    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// A crash invalidates an in-flight open: it does not publish after crash
/// returns and releases its file lock so a replacement executor can open
/// the same directory.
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
    recv_for(&crash_rx, Duration::from_secs(5));
    crasher.join().unwrap();
    held.go.lock().unwrap().send(()).unwrap();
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

/// A held open of one space must not block a cold open of another space
/// (the test hook itself must not hold the global hook table while waiting).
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
    opener.join().unwrap();
    assert!(recv(&opener_rx));
    assert!(opened.load(Ordering::SeqCst));
    let _ = std::fs::remove_dir_all(&dir);
}
