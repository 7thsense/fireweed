//! Opening a space runs outside the engine-wide lock: a slow open of one
//! space does not delay requests on another already-open space, and a
//! release that runs during an open wins over the opener. The opens are held
//! mid-flight by a test-only hook (`Shared::open_hook`), never by sleeps.
//! Every wait here is bounded, so a regression fails the test instead of
//! hanging it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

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
    rx.recv_timeout(WAIT)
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
        go.lock().unwrap().recv().unwrap();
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
        recv(&held.inside);
        eng.release(&a).unwrap();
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
