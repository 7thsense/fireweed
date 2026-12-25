use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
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

fn log_prefix(prefix: &str, key: &SpaceKey) -> String {
    format!(
        "{}/{}/{}/log/",
        prefix,
        crate::ship::hex(&key.tenant),
        crate::ship::hex(&key.space)
    )
}

fn assert_owner_keeps_writing(eng: &TursoExecutor, key: &SpaceKey, request: &str) {
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_execute(&key.tenant, &key.space, &claim_prog(request))
        .unwrap();
    eng.shipper(key).unwrap().flush().unwrap();
    assert!(!eng.is_fenced(key));
}

#[test]
fn a_stale_open_does_not_disturb_the_owner_that_created_the_space() {
    let dir = scratch("stale");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let a = SpaceKey::new("t", "a");
    let eng = shipping_engine(&dir.join("stale"), store.clone());
    assert!(!eng.acquire(&a, 1).unwrap());

    let held = holding_open();
    eng.shared
        .open_hook
        .lock()
        .unwrap()
        .insert(a.clone(), held.hook);
    let opening = eng.clone();
    let (opener, opened) = spawn_result(move || {
        opening
            .session()
            .blocking_apply_schema("t", "a", &schema(), None)
    });
    recv(&held.inside);
    eng.release(&a).unwrap();

    let next = shipping_engine(&dir.join("next"), store.clone());
    assert!(!next.acquire(&a, 1).unwrap());
    next.session()
        .blocking_apply_schema("t", "a", &schema(), None)
        .unwrap();
    assert_owner_keeps_writing(&next, &a, "c1");

    held.go.lock().unwrap().send(()).unwrap();
    let r = recv(&opened);
    opener.join().unwrap();
    assert!(matches!(r, Err(Error::NotOwner)), "got {r:?}");
    assert_owner_keeps_writing(&next, &a, "c2");
    next.release(&a).unwrap();
    assert_restores(&dir, store, &a, 2, "c2");
    let _ = std::fs::remove_dir_all(dir);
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
fn work_stored_while_another_host_opens_the_space_survives() {
    for (name, stop_first_open) in [("race-retry", false), ("race-reopen", true)] {
        let dir = scratch(name);
        let store = Arc::new(DirLogStore::new(dir.join("store")));
        let key = SpaceKey::new("t", "a");
        let old = shipping_engine(&dir.join("old"), store.clone());
        assert!(!old.acquire(&key, 1).unwrap());
        old.session()
            .blocking_apply_schema("t", "a", &schema(), None)
            .unwrap();
        assert_owner_keeps_writing(&old, &key, "before");

        let next = shipping_engine(&dir.join("next"), store.clone());
        let held = holding_open();
        next.shared
            .prepared_hook
            .lock()
            .unwrap()
            .insert(key.clone(), held.hook);
        let acquiring = next.clone();
        let acquiring_key = key.clone();
        let (opener, opened) = spawn_result(move || acquiring.acquire(&acquiring_key, 1));
        recv(&held.inside);
        next.shared.prepared_hook.lock().unwrap().remove(&key);
        if stop_first_open {
            next.release(&key).unwrap();
        }
        assert_owner_keeps_writing(&old, &key, "during");
        held.go.lock().unwrap().send(()).unwrap();
        let first = recv(&opened);
        opener.join().unwrap();
        if stop_first_open {
            assert!(matches!(first, Err(Error::NotOwner)), "{name}: {first:?}");
            assert!(next.acquire(&key, 1).unwrap(), "{name}");
        } else {
            assert!(first.unwrap(), "{name}");
        }

        let mut s = next.session();
        s.set_now(Some(T0)).unwrap();
        for request in ["before", "during"] {
            let r = s.blocking_execute("t", "a", &claim_prog(request)).unwrap();
            assert!(r.replayed, "{name}: the work of {request} was lost");
        }
        next.release(&key).unwrap();
        assert_restores(&dir, store, &key, 2, "during");
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn a_host_with_its_own_database_keeps_the_work_of_the_host_that_created_the_space() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Case {
        Retry,
        Reopen,
        CreatorHasTakenOver,
        CreatorHasStoredBase,
    }
    for case in [
        Case::Retry,
        Case::Reopen,
        Case::CreatorHasTakenOver,
        Case::CreatorHasStoredBase,
    ] {
        let dir = scratch(&format!("create-race-{case:?}"));
        let store = Arc::new(DirLogStore::new(dir.join("store")));
        let key = SpaceKey::new("t", "a");
        let local = TursoExecutor::open(Config::new(dir.join("next"))).unwrap();
        local
            .session()
            .blocking_apply_schema("t", "a", &schema(), None)
            .unwrap();
        local.close().unwrap();

        let creator = shipping_engine(&dir.join("creator"), store.clone());
        assert!(!creator.acquire(&key, 1).unwrap());
        let creating = holding_open();
        creator
            .shared
            .fenced_hook
            .lock()
            .unwrap()
            .insert(key.clone(), creating.hook);
        let create = || {
            let creator = creator.clone();
            let created = spawn_result(move || {
                creator
                    .session()
                    .blocking_apply_schema("t", "a", &schema(), None)
            });
            recv(&creating.inside);
            created
        };
        let mut created =
            matches!(case, Case::CreatorHasTakenOver | Case::CreatorHasStoredBase).then(create);
        if case == Case::CreatorHasStoredBase {
            creating.go.lock().unwrap().send(()).unwrap();
            let (creating_thread, created) = created.take().unwrap();
            recv(&created).unwrap();
            creating_thread.join().unwrap();
            assert_owner_keeps_writing(&creator, &key, "first");
        }

        let next = shipping_engine(&dir.join("next"), store.clone());
        let held = holding_open();
        next.shared
            .prepared_hook
            .lock()
            .unwrap()
            .insert(key.clone(), held.hook);
        let acquiring = next.clone();
        let acquiring_key = key.clone();
        let (opener, opened) = spawn_result(move || acquiring.acquire(&acquiring_key, 1));
        recv(&held.inside);
        next.shared.prepared_hook.lock().unwrap().remove(&key);
        if case == Case::Reopen {
            next.release(&key).unwrap();
        }
        if case != Case::CreatorHasStoredBase {
            let (creating_thread, created) = created.take().unwrap_or_else(create);
            creating.go.lock().unwrap().send(()).unwrap();
            recv(&created).unwrap();
            creating_thread.join().unwrap();
        }
        assert_owner_keeps_writing(&creator, &key, "during");
        held.go.lock().unwrap().send(()).unwrap();
        let first = recv(&opened);
        opener.join().unwrap();
        if case == Case::Reopen {
            assert!(matches!(first, Err(Error::NotOwner)), "{first:?}");
            assert!(next.acquire(&key, 1).unwrap());
        } else {
            assert!(first.unwrap(), "{case:?}");
        }

        let mut s = next.session();
        s.set_now(Some(T0)).unwrap();
        let r = s.blocking_execute("t", "a", &claim_prog("during")).unwrap();
        assert!(r.replayed, "{case:?}: the creator's work was lost");
        next.release(&key).unwrap();
        assert_restores(&dir, store, &key, 2, "during");
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum LocalFiles {
    None,
    NeverShipped,
    ClaimedAtThisEpoch,
    ClaimedAtAnOlderEpoch,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum OtherHost {
    Absent,
    HasTakenOver,
    HasStoredBase,
    HasStoredWork,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Lands {
    BeforePreparation,
    BeforeReservation,
    BeforePublication,
    AfterPublication,
}

fn open_or_create(eng: &TursoExecutor, key: &SpaceKey, epoch: u64) -> Result<(), Error> {
    if !eng.acquire(key, epoch)? {
        eng.session()
            .blocking_apply_schema(&key.tenant, &key.space, &schema(), None)?;
    }
    Ok(())
}

fn acknowledged(eng: &TursoExecutor, key: &SpaceKey, epoch: u64, request: &str) {
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    let mut last = None;
    for _ in 0..5 {
        let r = open_or_create(eng, key, epoch).and_then(|()| {
            s.blocking_execute(&key.tenant, &key.space, &claim_prog(request))
                .map(drop)
        });
        match r {
            Ok(()) => return,
            Err(e) => last = Some(e),
        }
        let _ = eng.release(key);
    }
    panic!("{request} was never acknowledged: {last:?}");
}

type Hook = Arc<dyn Fn() + Send + Sync>;
type Opener = (
    std::thread::JoinHandle<()>,
    mpsc::Receiver<Result<(), Error>>,
);

fn held_opener(
    hooks: &Mutex<std::collections::HashMap<SpaceKey, Hook>>,
    eng: &TursoExecutor,
    key: &SpaceKey,
    epoch: u64,
) -> (Opener, HoldingOpen) {
    let mut held = holding_open();
    let hook = std::mem::replace(&mut held.hook, Arc::new(|| {}));
    hooks.lock().unwrap().insert(key.clone(), hook);
    let (opening, opening_key) = (eng.clone(), key.clone());
    let opener = spawn_result(move || open_or_create(&opening, &opening_key, epoch));
    recv(&held.inside);
    hooks.lock().unwrap().remove(key);
    (opener, held)
}

fn finish_opener((thread, opened): Opener, held: &HoldingOpen) -> Result<(), Error> {
    held.go.lock().unwrap().send(()).unwrap();
    let r = recv(&opened);
    thread.join().unwrap();
    r
}

fn space_dir(host: &std::path::Path) -> std::path::PathBuf {
    host.join(crate::ship::hex("t")).join(crate::ship::hex("a"))
}

fn takeover_keeps_stored_work(
    local: LocalFiles,
    other_host: OtherHost,
    lands: Lands,
    interrupted: bool,
    marker: bool,
) {
    const EPOCH: u64 = 2;
    let dir = scratch(&format!(
        "table-{local:?}-{other_host:?}-{lands:?}-{interrupted}-{marker}"
    ));
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let mut stored = vec![];

    if local == LocalFiles::NeverShipped {
        let own = TursoExecutor::open(Config::new(dir.join("next"))).unwrap();
        let mut s = own.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "a", &schema(), None).unwrap();
        s.blocking_execute("t", "a", &claim_prog("own")).unwrap();
        own.close().unwrap();
    }
    let next = shipping_engine(&dir.join("next"), store.clone());
    if let Some(epoch) = match local {
        LocalFiles::ClaimedAtThisEpoch => Some(EPOCH),
        LocalFiles::ClaimedAtAnOlderEpoch => Some(EPOCH - 1),
        LocalFiles::None | LocalFiles::NeverShipped => None,
    } {
        acknowledged(&next, &key, epoch, "own");
        next.release(&key).unwrap();
        stored.push("own");
    }

    let other = shipping_engine(&dir.join("other"), store.clone());
    let mut other_opening = None;
    match other_host {
        OtherHost::Absent => {}
        OtherHost::HasTakenOver => {
            other_opening = Some(held_opener(&other.shared.fenced_hook, &other, &key, EPOCH));
        }
        OtherHost::HasStoredBase => {
            open_or_create(&other, &key, EPOCH).unwrap();
            other.shipper(&key).unwrap().flush().unwrap();
        }
        OtherHost::HasStoredWork => {
            acknowledged(&other, &key, EPOCH, "before");
            stored.push("before");
        }
    }
    if interrupted {
        let (opener, held) = held_opener(&next.shared.prepared_hook, &next, &key, EPOCH);
        next.release(&key).unwrap();
        let r = finish_opener(opener, &held);
        assert!(matches!(r, Err(Error::NotOwner)), "{r:?}");
    }
    let marker_path = space_dir(&dir.join("next")).join("space.db.restoring");
    if marker {
        std::fs::create_dir_all(marker_path.parent().unwrap()).unwrap();
        std::fs::write(&marker_path, b"").unwrap();
        assert!(marker_path.exists());
    } else if marker_path.parent().is_some_and(|p| p.exists()) {
        assert!(!marker_path.exists());
    }

    let mut other_commits = || {
        if let Some((opener, held)) = other_opening.take() {
            let _ = finish_opener(opener, &held);
        }
        acknowledged(&other, &key, EPOCH, "during");
    };
    match lands {
        Lands::BeforePreparation => other_commits(),
        Lands::BeforeReservation | Lands::BeforePublication => {
            let hooks = if lands == Lands::BeforeReservation {
                &next.shared.prepared_hook
            } else {
                &next.shared.fenced_hook
            };
            let (opener, held) = held_opener(hooks, &next, &key, EPOCH);
            other_commits();
            let _ = finish_opener(opener, &held);
        }
        Lands::AfterPublication => {
            acknowledged(&next, &key, EPOCH, "after");
            if !marker
                && local == LocalFiles::NeverShipped
                && other_host != OtherHost::HasStoredWork
            {
                stored.push("own");
            }
            stored.push("after");
            other_commits();
        }
    }
    stored.push("during");
    acknowledged(&next, &key, EPOCH, "last");
    stored.push("last");
    next.release(&key).unwrap();

    for (host, epoch) in [("next", EPOCH), ("restored", EPOCH + 1)] {
        let eng = if host == "next" {
            next.clone()
        } else {
            shipping_engine(&dir.join(host), store.clone())
        };
        assert!(eng.acquire(&key, epoch).unwrap(), "{host}");
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        for request in &stored {
            let r = s.blocking_execute("t", "a", &claim_prog(request)).unwrap();
            assert!(r.replayed, "{host}: the work of {request} was lost");
        }
        eng.release(&key).unwrap();
    }
    let _ = std::fs::remove_dir_all(dir);
}

fn takeovers_keep_stored_work(local: LocalFiles) {
    let mut lost = vec![];
    for other_host in [
        OtherHost::Absent,
        OtherHost::HasTakenOver,
        OtherHost::HasStoredBase,
        OtherHost::HasStoredWork,
    ] {
        for lands in [
            Lands::BeforePreparation,
            Lands::BeforeReservation,
            Lands::BeforePublication,
            Lands::AfterPublication,
        ] {
            for interrupted in [false, true] {
                for marker in [false, true] {
                    let r = std::panic::catch_unwind(|| {
                        takeover_keeps_stored_work(local, other_host, lands, interrupted, marker)
                    });
                    if r.is_err() {
                        lost.push(format!(
                            "{other_host:?}, {lands:?}, interrupted before: {interrupted}, marker: {marker}"
                        ));
                    }
                }
            }
        }
    }
    assert!(lost.is_empty(), "{local:?} failed:\n{}", lost.join("\n"));
}

#[test]
fn a_host_without_local_files_keeps_stored_work() {
    takeovers_keep_stored_work(LocalFiles::None);
}

#[test]
fn a_host_with_a_database_it_never_shipped_keeps_stored_work() {
    takeovers_keep_stored_work(LocalFiles::NeverShipped);
}

#[test]
fn a_host_that_held_the_space_at_this_epoch_keeps_stored_work() {
    takeovers_keep_stored_work(LocalFiles::ClaimedAtThisEpoch);
}

#[test]
fn a_host_that_held_the_space_at_an_older_epoch_keeps_stored_work() {
    takeovers_keep_stored_work(LocalFiles::ClaimedAtAnOlderEpoch);
}

fn insert_prog(id: &str) -> Program {
    serde_json::from_value(json!({
        "request_id": id, "issued_at": T0,
        "statements": [{"insert": {"into": "work", "rows": [{"key": id}]}}],
    }))
    .unwrap()
}

fn pause_prog(id: &str) -> Program {
    serde_json::from_value(json!({
        "request_id": id, "issued_at": T0,
        "statements": [{"pause": {"queue": "work"}}],
    }))
    .unwrap()
}

fn claim_count(eng: &TursoExecutor, request: &str, now: &str) -> usize {
    let mut s = eng.session();
    s.set_now(Some(now)).unwrap();
    let program = serde_json::from_value(json!({
        "request_id": request, "issued_at": now,
        "statements": [{"claim": {"from": "work", "limit": 1, "lease": "60s", "worker": "w"}}],
    }))
    .unwrap();
    let r = s.blocking_execute("t", "a", &program).unwrap();
    r.results[0].as_array().map(|a| a.len()).unwrap_or(0)
}

#[test]
fn a_stored_pause_survives_when_the_other_host_holds_an_earlier_copy() {
    let dir = scratch("pause-horizon");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let stale = shipping_engine(&dir.join("stale"), store.clone());
    open_or_create(&stale, &key, 2).unwrap();
    let mut s = stale.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_execute("t", "a", &insert_prog("item")).unwrap();
    stale.shipper(&key).unwrap().flush().unwrap();
    stale.release(&key).unwrap();

    let owner = shipping_engine(&dir.join("owner"), store.clone());
    assert!(owner.acquire(&key, 2).unwrap());
    let mut s = owner.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_execute("t", "a", &pause_prog("pause")).unwrap();
    owner.shipper(&key).unwrap().flush().unwrap();
    s.set_now(Some("2030-01-01T00:11:00Z")).unwrap();
    s.blocking_sweep("t", "a", 100).unwrap();
    owner.shipper(&key).unwrap().flush().unwrap();
    owner.release(&key).unwrap();

    assert!(stale.acquire(&key, 2).unwrap());
    assert_eq!(
        claim_count(&stale, "after-stale", "2030-01-01T00:11:00Z"),
        0,
        "the stored pause was lost on the host that held the earlier copy"
    );
    stale.release(&key).unwrap();

    let third = shipping_engine(&dir.join("third"), store);
    assert!(third.acquire(&key, 3).unwrap());
    assert_eq!(
        claim_count(&third, "after-third", "2030-01-01T00:11:00Z"),
        0,
        "the stored pause was lost on a third host"
    );
    third.release(&key).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_never_shipped_database_is_set_aside_and_stored_work_wins() {
    let dir = scratch("set-aside");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let local = TursoExecutor::open(Config::new(dir.join("next"))).unwrap();
    let mut s = local.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_apply_schema("t", "a", &schema(), None).unwrap();
    s.blocking_execute("t", "a", &insert_prog("own")).unwrap();
    local.close().unwrap();

    let other = shipping_engine(&dir.join("other"), store.clone());
    open_or_create(&other, &key, 2).unwrap();
    let mut s = other.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_execute("t", "a", &insert_prog("stored"))
        .unwrap();
    other.shipper(&key).unwrap().flush().unwrap();
    other.release(&key).unwrap();

    let next = shipping_engine(&dir.join("next"), store.clone());
    assert!(next.acquire(&key, 2).unwrap());
    let mut s = next.session();
    s.set_now(Some(T0)).unwrap();
    let stored = s
        .blocking_execute("t", "a", &insert_prog("stored"))
        .unwrap();
    assert!(
        stored.replayed,
        "the stored work of the other host was lost"
    );
    next.release(&key).unwrap();

    let third = shipping_engine(&dir.join("third"), store);
    assert!(third.acquire(&key, 3).unwrap());
    let mut s = third.session();
    s.set_now(Some(T0)).unwrap();
    let stored = s
        .blocking_execute("t", "a", &insert_prog("stored"))
        .unwrap();
    assert!(
        stored.replayed,
        "the stored work of the other host was lost on a third host"
    );
    third.release(&key).unwrap();

    let aside = space_dir(&dir.join("next")).join("space.db.set-aside");
    assert!(
        aside.join("space.db").exists(),
        "the never-shipped database was not set aside"
    );
    let recover = scratch("set-aside-recover");
    let dest = space_dir(&recover);
    std::fs::create_dir_all(&dest).unwrap();
    for name in ["space.db", "space.db-log", "space.db-wal", "space.db-shm"] {
        let from = aside.join(name);
        if from.exists() {
            std::fs::copy(&from, dest.join(name)).unwrap();
        }
    }
    let recovered = TursoExecutor::open(Config::new(&recover)).unwrap();
    let mut s = recovered.session();
    s.set_now(Some(T0)).unwrap();
    let own = s.blocking_execute("t", "a", &insert_prog("own")).unwrap();
    assert!(
        own.replayed,
        "the work the never-shipped database held could not be read from the file that was set aside"
    );
    recovered.close().unwrap();
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(recover);
}

struct FailingUploads {
    inner: DirLogStore,
    failing: AtomicBool,
}

impl LogStore for FailingUploads {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        if self.failing.load(Ordering::SeqCst) {
            return Err("the store is unreachable".into());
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

#[derive(Clone, Copy)]
enum Checkpoint {
    Partial,
    Full,
}

fn files_from_an_older_version(host: &std::path::Path) {
    let space = host.join(crate::ship::hex("t")).join(crate::ship::hex("a"));
    std::fs::remove_file(space.join("space.db.owner")).unwrap();
}

#[test]
fn an_upgraded_host_does_not_lease_an_item_another_host_leased() {
    let dir = scratch("upgraded-lease");
    let key = SpaceKey::new("t", "a");
    let run = |eng: &TursoExecutor, statement: serde_json::Value| {
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        let mut program = json!({"durability": "tracked", "statements": [statement]});
        if let Some(item) = statement["insert"]["rows"][0]["key"].as_str() {
            program["request_id"] = json!(item);
            program["issued_at"] = json!(T0);
        }
        s.blocking_execute("t", "a", &serde_json::from_value(program).unwrap())
            .unwrap()
            .results[0]
            .clone()
    };
    let insert = |item: &str| json!({"insert": {"into": "work", "rows": [{"key": item}]}});
    let claim = json!({"claim": {"from": "work", "limit": 1, "lease": "60s", "worker": "w"}});

    let store = Arc::new(FailingUploads {
        inner: DirLogStore::new(dir.join("store")),
        failing: AtomicBool::new(false),
    });
    let mut shipping = Shipping::new(store.clone(), "handoff", Ownership::Granted);
    shipping.interval = Duration::from_millis(2);
    let mut cfg = Config::new(dir.join("old"));
    cfg.shipping = Some(shipping);
    let old = TursoExecutor::open(cfg).unwrap();
    open_or_create(&old, &key, 1).unwrap();
    run(&old, insert("x"));
    old.shipper(&key).unwrap().flush().unwrap();
    store.failing.store(true, Ordering::SeqCst);
    for item in ["y", "z"] {
        run(&old, insert(item));
    }
    old.crash();
    files_from_an_older_version(&dir.join("old"));

    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let other = shipping_engine(&dir.join("other"), store.clone());
    assert!(other.acquire(&key, 2).unwrap());
    let leased = run(&other, claim.clone());
    assert_eq!(leased.as_array().unwrap().len(), 1, "{leased}");
    other.release(&key).unwrap();

    let old = shipping_engine(&dir.join("old"), store);
    assert!(old.acquire(&key, 2).unwrap());
    let again = run(&old, claim);
    assert_eq!(again.as_array().unwrap().len(), 0, "leased twice: {again}");
    old.release(&key).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn work_not_yet_stored_survives_a_restart_at_the_same_epoch() {
    for (name, from_an_older_version, stored_work, checkpoint) in [
        ("restart", false, true, None),
        ("restart-upgraded", true, true, None),
        ("restart-upgraded-base-only", true, false, None),
        ("upgraded-partial", true, true, Some(Checkpoint::Partial)),
        (
            "upgraded-partial-base-only",
            true,
            false,
            Some(Checkpoint::Partial),
        ),
        ("upgraded-full", true, true, Some(Checkpoint::Full)),
        (
            "upgraded-full-base-only",
            true,
            false,
            Some(Checkpoint::Full),
        ),
    ] {
        let dir = scratch(name);
        let key = SpaceKey::new("t", "a");
        let store = Arc::new(FailingUploads {
            inner: DirLogStore::new(dir.join("store")),
            failing: AtomicBool::new(false),
        });
        let engine = || {
            let mut shipping = Shipping::new(store.clone(), "handoff", Ownership::Granted);
            shipping.interval = Duration::from_millis(2);
            shipping.durable_wait = Duration::from_millis(50);
            let mut cfg = Config::new(dir.join("db"));
            cfg.shipping = Some(shipping);
            TursoExecutor::open(cfg).unwrap()
        };
        let flush = |eng: &TursoExecutor| {
            let deadline = Instant::now() + WAIT;
            while let Err(e) = eng.shipper(&key).unwrap().flush() {
                assert!(Instant::now() < deadline, "{name}: not stored: {e:?}");
            }
        };
        let eng = engine();
        open_or_create(&eng, &key, 1).unwrap();
        flush(&eng);
        let _ = eng.release(&key);
        assert!(eng.acquire(&key, 1).unwrap());
        flush(&eng);
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        if stored_work {
            s.blocking_execute("t", "a", &claim_prog("stored")).unwrap();
            flush(&eng);
        }
        store.failing.store(true, Ordering::SeqCst);
        s.blocking_execute("t", "a", &claim_prog("local")).unwrap();
        if let Some(checkpoint) = checkpoint {
            let space = crate::lock(&eng.shared.spaces).get(&key).unwrap().clone();
            let mut space = crate::lock(&space);
            match checkpoint {
                Checkpoint::Partial => space.db().try_start_passive_checkpoint().unwrap().run(),
                Checkpoint::Full => crate::Session::run_truncate_checkpoint(&mut space),
            }
            drop(space);
            s.blocking_execute("t", "a", &claim_prog("later")).unwrap();
        }
        eng.crash();
        store.failing.store(false, Ordering::SeqCst);
        if from_an_older_version {
            files_from_an_older_version(&dir.join("db"));
        }

        let eng = engine();
        assert!(eng.acquire(&key, 1).unwrap());
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        for request in checkpoint.map_or(vec!["local"], |_| vec!["local", "later"]) {
            let r = s.blocking_execute("t", "a", &claim_prog(request)).unwrap();
            assert!(r.replayed, "{name}: the work of {request} was lost");
        }
        flush(&eng);
        eng.release(&key).unwrap();
        assert_restores(
            &dir,
            Arc::new(DirLogStore::new(dir.join("store"))),
            &key,
            2,
            "local",
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}

struct HeldUploads {
    inner: DirLogStore,
    first: Mutex<Option<HoldingOpen>>,
    stored: Mutex<mpsc::Sender<()>>,
}

impl LogStore for HeldUploads {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        self.inner.put_if_absent(key, body)
    }

    fn put_if_absent_body(&self, key: &str, body: &crate::ship::Body) -> Result<bool, String> {
        let held = if key.contains("/log/") {
            self.first.lock().unwrap().take()
        } else {
            None
        };
        if let Some(held) = &held {
            (held.hook)();
        }
        let r = self.inner.put_if_absent_body(key, body);
        if held.is_some() {
            let _ = self.stored.lock().unwrap().send(());
        }
        r
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.get(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.inner.list(prefix)
    }
}

#[test]
fn local_work_survives_a_late_upload_of_its_own_host() {
    let dir = scratch("late-upload");
    let key = SpaceKey::new("t", "a");
    let mut upload = holding_open();
    let uploading = std::mem::replace(&mut upload.inside, mpsc::channel().1);
    let upload_go = upload.go.clone();
    let (stored_tx, stored) = mpsc::channel();
    let store = Arc::new(HeldUploads {
        inner: DirLogStore::new(dir.join("store")),
        first: Mutex::new(Some(upload)),
        stored: Mutex::new(stored_tx),
    });
    let mut shipping = Shipping::new(store, "handoff", Ownership::Granted);
    shipping.interval = Duration::from_millis(2);
    shipping.durable_wait = Duration::from_millis(50);
    let mut cfg = Config::new(dir.join("db"));
    cfg.shipping = Some(shipping);
    let eng = TursoExecutor::open(cfg).unwrap();
    assert!(!eng.acquire(&key, 1).unwrap());
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    s.blocking_apply_schema("t", "a", &schema(), None).unwrap();
    recv(&uploading);
    s.blocking_execute("t", "a", &claim_prog("c1")).unwrap();
    assert!(eng.release(&key).is_err());

    let held = holding_open();
    eng.shared
        .prepared_hook
        .lock()
        .unwrap()
        .insert(key.clone(), held.hook);
    let acquiring = eng.clone();
    let acquiring_key = key.clone();
    let (opener, opened) = spawn_result(move || acquiring.acquire(&acquiring_key, 1));
    recv(&held.inside);
    eng.shared.prepared_hook.lock().unwrap().remove(&key);
    upload_go.lock().unwrap().send(()).unwrap();
    recv(&stored);
    held.go.lock().unwrap().send(()).unwrap();
    assert!(recv(&opened).unwrap());
    opener.join().unwrap();
    let r = s.blocking_execute("t", "a", &claim_prog("c1")).unwrap();
    assert!(r.replayed, "the local work was lost");
    let deadline = Instant::now() + WAIT;
    while let Err(e) = eng.shipper(&key).unwrap().flush() {
        assert!(
            Instant::now() < deadline,
            "the local work was not stored: {e:?}"
        );
    }
    eng.release(&key).unwrap();
    assert_restores(
        &dir,
        Arc::new(DirLogStore::new(dir.join("store"))),
        &key,
        2,
        "c1",
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn an_open_released_after_its_restore_does_not_disturb_the_next_owner() {
    let dir = scratch("release-prepared");
    let store = Arc::new(DirLogStore::new(dir.join("store")));
    let key = SpaceKey::new("t", "a");
    let old = shipping_engine(&dir.join("old"), store.clone());
    assert!(!old.acquire(&key, 1).unwrap());
    old.session()
        .blocking_apply_schema("t", "a", &schema(), None)
        .unwrap();
    old.release(&key).unwrap();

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

    let other = shipping_engine(&dir.join("other"), store.clone());
    assert!(other.acquire(&key, 2).unwrap());
    assert_owner_keeps_writing(&other, &key, "c1");
    held.go.lock().unwrap().send(()).unwrap();
    assert!(matches!(recv(&opened), Err(Error::NotOwner)));
    opener.join().unwrap();
    assert!(next.open_spaces().is_empty());
    assert_owner_keeps_writing(&other, &key, "c2");
    other.release(&key).unwrap();
    assert_restores(&dir, store, &key, 3, "c2");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_first_open_that_stopped_lets_the_next_owner_create_the_space() {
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
    let remote = shipping_engine(&dir.join("remote"), store.clone());
    assert!(!remote.acquire(&key, 2).unwrap());
    remote
        .session()
        .blocking_apply_schema("t", "a", &schema(), None)
        .unwrap();
    assert_owner_keeps_writing(&remote, &key, "c1");
    remote.release(&key).unwrap();
    assert_restores(&dir, store, &key, 3, "c1");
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
    assert_owner_keeps_writing(&high, &key, "c1");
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
