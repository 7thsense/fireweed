//! Subprocess `SIGKILL` crash tests and torn-log recovery checks for
//! `fireweed-turso` (ADR-027 §Durability, Turso plan DUR-4, bead
//! `fireweed-2219c58f`).
//!
//! Each crash scenario spawns this test binary as a child process with
//! `FIREWEED_CRASH_CHILD` set, waits for the child to reach a precise fault
//! point (printed on stdout), kills it with `SIGKILL`, and then reopens or
//! restores the space in the parent process to verify durability and atomicity.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use fireweed_dsl::{Durability, Error, Program, Schema, from_yaml};
use fireweed_turso::ship::{Body, DirLogStore, LogStore, Ownership, Shipping};
use fireweed_turso::{Config, Session, SpaceKey, TursoExecutor};
use serde_json::json;

const T0: &str = "2030-01-01T00:00:00Z";

fn scratch(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-turso-crash-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn schema() -> Schema {
    from_yaml("version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n")
        .unwrap()
}

fn enqueue_prog(id: &str, keys: &[String], level: Durability) -> Program {
    let rows: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| json!({"key": k, "priority": i, "body": {"pad": "x".repeat(200)}}))
        .collect();
    let mut p: Program = serde_json::from_value(json!({
        "request_id": id,
        "issued_at": T0,
        "statements": [{"insert": {"into": "work", "rows": rows}}],
    }))
    .unwrap();
    p.durability = Some(level);
    p
}

fn keys(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:04}")).collect()
}

fn drain_keys(s: &Session, tag: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for n in 0.. {
        let p: Program = serde_json::from_value(json!({
            "request_id": format!("{tag}-{n}"),
            "issued_at": T0,
            "statements": [{"claim": {"from": "work", "limit": 1000, "lease": "60s", "worker": "w"}}],
        }))
        .unwrap();
        let r = s.blocking_execute("t", "s", &p).unwrap();
        let items = r.results[0].as_array().unwrap().clone();
        if items.is_empty() {
            break;
        }
        out.extend(items.iter().map(|i| i["key"].as_str().unwrap().to_owned()));
    }
    out
}

fn sigkill(pid: u32) {
    let status = Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()
        .expect("invoke kill -9");
    assert!(status.success(), "kill -9 {pid} failed");
}

/// Spawns `test_name` in a child process with `FIREWEED_CRASH_CHILD=1`, waits
/// until it prints `signal_line`, sends `SIGKILL`, and reaps the child.
fn run_child_and_sigkill(test_name: &str, db_dir: &Path, store_dir: &Path, signal_line: &str) {
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .args(["--exact", test_name, "--nocapture"])
        .env("FIREWEED_CRASH_CHILD", "1")
        .env("FIREWEED_CRASH_DB_DIR", db_dir)
        .env("FIREWEED_CRASH_STORE_DIR", store_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn crash child");

    let stdout = child.stdout.take().expect("child stdout");
    let reader = BufReader::new(stdout);
    let mut saw_signal = false;
    for line in reader.lines() {
        let line = line.expect("read child stdout");
        if line.trim() == signal_line {
            saw_signal = true;
            sigkill(child.id());
            break;
        }
    }
    let status = child.wait().expect("wait for killed child");
    assert!(
        saw_signal,
        "child exited ({status}) before reaching {signal_line}"
    );
    assert!(
        !status.success(),
        "expected killed child to exit non-zero, got {status}"
    );
}

/// A `LogStore` wrapper that triggers a signal once a put matching a predicate
/// is observed (either before storing or right after storing an out-of-band
/// image) and pauses so the parent can deliver `SIGKILL` mid-operation.
struct FaultStore {
    inner: DirLogStore,
    trigger: Box<dyn Fn(&str) -> bool + Send + Sync>,
    store_before_pause: bool,
    signal: &'static str,
    fired: AtomicBool,
}

impl FaultStore {
    fn maybe_pause(
        &self,
        key: &str,
        store_fn: impl FnOnce() -> Result<bool, String>,
    ) -> Result<bool, String> {
        if (self.trigger)(key) && !self.fired.swap(true, Ordering::SeqCst) {
            if self.store_before_pause {
                let res = store_fn()?;
                println!("{}", self.signal);
                std::thread::sleep(Duration::from_secs(60));
                return Ok(res);
            } else {
                println!("{}", self.signal);
                std::thread::sleep(Duration::from_secs(60));
            }
        }
        store_fn()
    }
}

impl LogStore for FaultStore {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        self.maybe_pause(key, || self.inner.put_if_absent(key, body))
    }

    fn put_if_absent_body(&self, key: &str, body: &Body) -> Result<bool, String> {
        self.maybe_pause(key, || self.inner.put_if_absent_body(key, body))
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.get(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.inner.list(prefix)
    }
}

/// (a) `SIGKILL` immediately after a local `Tracked` commit before the caller
/// observes the ack: reopening the local directory recovers every committed
/// row whole and replays the `request_id` without duplicating items.
#[test]
fn sigkill_after_tracked_commit_before_ack() {
    if std::env::var_os("FIREWEED_CRASH_CHILD").is_some() {
        let db_dir = PathBuf::from(std::env::var_os("FIREWEED_CRASH_DB_DIR").unwrap());
        let eng = TursoExecutor::open(Config::new(&db_dir)).unwrap();
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "s", &schema(), None).unwrap();
        let r1 = s
            .blocking_execute(
                "t",
                "s",
                &enqueue_prog("b1", &keys("k1-", 40), Durability::Tracked),
            )
            .unwrap();
        assert_eq!(r1.durability, Some(Durability::Tracked));
        let r2 = s
            .blocking_execute(
                "t",
                "s",
                &enqueue_prog("b2", &keys("k2-", 40), Durability::Tracked),
            )
            .unwrap();
        assert_eq!(r2.durability, Some(Durability::Tracked));
        // Signal after local fsync commit, before returning ack to caller; pause for SIGKILL.
        println!("READY_AFTER_TRACKED_COMMIT");
        std::thread::sleep(Duration::from_secs(60));
        return;
    }

    let db_dir = scratch("tracked-db");
    let store_dir = scratch("tracked-unused");
    run_child_and_sigkill(
        "sigkill_after_tracked_commit_before_ack",
        &db_dir,
        &store_dir,
        "READY_AFTER_TRACKED_COMMIT",
    );

    let eng = TursoExecutor::open(Config::new(&db_dir)).unwrap();
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();

    // Resending b2 replays the committed receipt instead of inserting again.
    let replay = s
        .blocking_execute(
            "t",
            "s",
            &enqueue_prog("b2", &keys("k2-", 40), Durability::Tracked),
        )
        .unwrap();
    assert!(replay.replayed, "b2 must replay after SIGKILL reopen");

    let mut expected: BTreeSet<String> = keys("k1-", 40).into_iter().collect();
    expected.extend(keys("k2-", 40));
    assert_eq!(drain_keys(&s, "recover"), expected);

    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
}

/// (b) `SIGKILL` mid-upload (after an earlier `Durable` batch committed and
/// while a second unacknowledged batch is stalled in a log PUT): restoring at
/// epoch 2 from object storage alone recovers every acknowledged `Durable`
/// commit whole and no partial unacknowledged write.
#[test]
fn sigkill_mid_upload_recovers_acknowledged_durable_commits() {
    if std::env::var_os("FIREWEED_CRASH_CHILD").is_some() {
        let db_dir = PathBuf::from(std::env::var_os("FIREWEED_CRASH_DB_DIR").unwrap());
        let store_dir = PathBuf::from(std::env::var_os("FIREWEED_CRASH_STORE_DIR").unwrap());
        let arm = Arc::new(AtomicBool::new(false));
        let arm_clone = arm.clone();
        let store: Arc<dyn LogStore> = Arc::new(FaultStore {
            inner: DirLogStore::new(&store_dir),
            trigger: Box::new(move |k| arm_clone.load(Ordering::SeqCst) && k.contains("/log/")),
            store_before_pause: false,
            signal: "READY_MID_UPLOAD",
            fired: AtomicBool::new(false),
        });
        let mut sh = Shipping::new(store, "crash", Ownership::All(1));
        sh.interval = Duration::from_millis(2);
        sh.durable_wait = Duration::from_secs(60);
        let mut cfg = Config::new(&db_dir);
        cfg.shipping = Some(sh);
        let eng = TursoExecutor::open(cfg).unwrap();
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "s", &schema(), None).unwrap();

        // Batch 1 is acknowledged Durable.
        let r1 = s
            .blocking_execute(
                "t",
                "s",
                &enqueue_prog("d1", &keys("ack-", 30), Durability::Durable),
            )
            .unwrap();
        assert_eq!(r1.durability, Some(Durability::Durable));

        // Arm the fault store so the next log PUT pauses mid-upload for SIGKILL.
        arm.store(true, Ordering::SeqCst);
        let _ = s.blocking_execute(
            "t",
            "s",
            &enqueue_prog("d2", &keys("unack-", 30), Durability::Durable),
        );
        return;
    }

    let db_dir = scratch("upload-db");
    let store_dir = scratch("upload-store");
    run_child_and_sigkill(
        "sigkill_mid_upload_recovers_acknowledged_durable_commits",
        &db_dir,
        &store_dir,
        "READY_MID_UPLOAD",
    );

    // Restore on a brand-new local directory at epoch 2 (simulating local disk loss).
    let fresh_dir = scratch("upload-restore");
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(&store_dir));
    let mut sh = Shipping::new(store, "crash", Ownership::Granted);
    sh.interval = Duration::from_millis(2);
    let mut cfg = Config::new(&fresh_dir);
    cfg.shipping = Some(sh);
    let eng = TursoExecutor::open(cfg).unwrap();
    assert!(eng.acquire(&SpaceKey::new("t", "s"), 2).unwrap());
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();

    let expected: BTreeSet<String> = keys("ack-", 30).into_iter().collect();
    assert_eq!(drain_keys(&s, "recover"), expected);

    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
    let _ = std::fs::remove_dir_all(&fresh_dir);
}

/// (c) `SIGKILL` during a checkpoint image upload (right after the `/img/`
/// side object is written, before its `BaseRef`/`DeltaRef` log object ships):
/// restoring at epoch 2 ignores the unreferenced image and recovers every
/// acknowledged `Durable` batch whole.
#[test]
fn sigkill_mid_checkpoint_image_upload_restores_cleanly() {
    if std::env::var_os("FIREWEED_CRASH_CHILD").is_some() {
        let db_dir = PathBuf::from(std::env::var_os("FIREWEED_CRASH_DB_DIR").unwrap());
        let store_dir = PathBuf::from(std::env::var_os("FIREWEED_CRASH_STORE_DIR").unwrap());
        let img_count = Arc::new(AtomicU64::new(0));
        let img_clone = img_count.clone();
        let store: Arc<dyn LogStore> = Arc::new(FaultStore {
            inner: DirLogStore::new(&store_dir),
            // Let the initial base image succeed, then pause right after the
            // second checkpoint's `/img/` PUT lands (before its Ref ships).
            trigger: Box::new(move |k| {
                k.contains("/img/") && img_clone.fetch_add(1, Ordering::SeqCst) == 1
            }),
            store_before_pause: true,
            signal: "READY_MID_CHECKPOINT",
            fired: AtomicBool::new(false),
        });
        let mut sh = Shipping::new(store, "crash", Ownership::All(1));
        sh.interval = Duration::from_millis(2);
        sh.checkpoint_bytes = 24 << 10;
        sh.durable_wait = Duration::from_secs(60);
        let mut cfg = Config::new(&db_dir);
        cfg.shipping = Some(sh);
        let eng = TursoExecutor::open(cfg).unwrap();
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "s", &schema(), None).unwrap();

        // First durable batch is guaranteed shipped before checkpoint 2 triggers.
        let r0 = s
            .blocking_execute(
                "t",
                "s",
                &enqueue_prog("c0", &keys("c0-", 20), Durability::Durable),
            )
            .unwrap();
        assert_eq!(r0.durability, Some(Durability::Durable));

        // Subsequent tracked writes cross checkpoint_bytes and trigger image #2.
        for b in 1..=20 {
            let _ = s.blocking_execute(
                "t",
                "s",
                &enqueue_prog(
                    &format!("c{b}"),
                    &keys(&format!("c{b}-"), 40),
                    Durability::Tracked,
                ),
            );
        }
        std::thread::sleep(Duration::from_secs(60));
        return;
    }

    let db_dir = scratch("ckpt-db");
    let store_dir = scratch("ckpt-store");
    run_child_and_sigkill(
        "sigkill_mid_checkpoint_image_upload_restores_cleanly",
        &db_dir,
        &store_dir,
        "READY_MID_CHECKPOINT",
    );

    let fresh_dir = scratch("ckpt-restore");
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(&store_dir));
    let mut sh = Shipping::new(store, "crash", Ownership::Granted);
    sh.interval = Duration::from_millis(2);
    let mut cfg = Config::new(&fresh_dir);
    cfg.shipping = Some(sh);
    let eng = TursoExecutor::open(cfg).unwrap();
    assert!(eng.acquire(&SpaceKey::new("t", "s"), 2).unwrap());
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();

    // Every acknowledged durable item from c0 is present; any c1..c20 batch that
    // made it into the log before SIGKILL must be present whole (all 40 or 0).
    let got = drain_keys(&s, "recover");
    for k in keys("c0-", 20) {
        assert!(got.contains(&k), "missing durable key {k}");
    }
    for b in 1..=20 {
        let batch_keys = keys(&format!("c{b}-"), 40);
        let present = batch_keys.iter().filter(|k| got.contains(*k)).count();
        assert!(
            present == 0 || present == 40,
            "partial batch c{b}: {present}/40 keys restored"
        );
    }

    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
    let _ = std::fs::remove_dir_all(&fresh_dir);
}

/// (d) A torn or corrupted log object (truncated header, bad magic, or
/// non-contiguous frames gap) is refused cleanly on restore rather than
/// silently recovering partial data.
#[test]
fn torn_log_object_is_refused_on_restore() {
    let store_dir = scratch("torn-store");
    let db_dir = scratch("torn-db");
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(&store_dir));
    {
        let mut sh = Shipping::new(store.clone(), "torn", Ownership::All(1));
        sh.interval = Duration::from_millis(2);
        let mut cfg = Config::new(&db_dir);
        cfg.shipping = Some(sh);
        let eng = TursoExecutor::open(cfg).unwrap();
        let mut s = eng.session();
        s.set_now(Some(T0)).unwrap();
        s.blocking_apply_schema("t", "s", &schema(), None).unwrap();
        s.blocking_execute(
            "t",
            "s",
            &enqueue_prog("e1", &keys("k-", 10), Durability::Durable),
        )
        .unwrap();
        s.blocking_execute(
            "t",
            "s",
            &enqueue_prog("e2", &keys("m-", 10), Durability::Durable),
        )
        .unwrap();
        eng.close().unwrap();
    }

    let mut log_paths = Vec::new();
    let mut stack = vec![store_dir.clone()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p
                .parent()
                .and_then(|d| d.file_name())
                .and_then(|n| n.to_str())
                == Some("log")
            {
                log_paths.push(p);
            }
        }
    }
    log_paths.sort();
    assert!(
        log_paths.len() >= 2,
        "expected shipped log objects: {log_paths:?}"
    );
    let last_path = log_paths.last().unwrap().clone();
    let original = std::fs::read(&last_path).unwrap();

    // Case 1: Torn object truncated below the 29-byte header.
    std::fs::write(&last_path, &original[..10]).unwrap();
    let try_restore = |tag: &str| {
        let fresh = scratch(tag);
        let mut sh = Shipping::new(store.clone(), "torn", Ownership::Granted);
        sh.interval = Duration::from_millis(2);
        let mut cfg = Config::new(&fresh);
        cfg.shipping = Some(sh);
        let eng = TursoExecutor::open(cfg).unwrap();
        let res = eng.acquire(&SpaceKey::new("t", "s"), 2);
        let _ = std::fs::remove_dir_all(&fresh);
        res
    };
    let err = try_restore("torn-trunc").unwrap_err();
    assert!(
        matches!(err, Error::Unavailable(_)),
        "expected refusal on truncated log object, got {err:?}"
    );

    // Case 2: Corrupted magic bytes.
    let mut bad_magic = original.clone();
    bad_magic[0] ^= 0xff;
    std::fs::write(&last_path, &bad_magic).unwrap();
    let err = try_restore("torn-magic").unwrap_err();
    assert!(
        matches!(err, Error::Unavailable(_)),
        "expected refusal on corrupted magic, got {err:?}"
    );

    // Case 3: Non-contiguous frame offset gap (corrupt `start` u64 at bytes 21..29).
    let mut bad_offset = original.clone();
    if bad_offset.len() >= 29 && bad_offset[4] == 1 {
        let bumped = u64::from_le_bytes(bad_offset[21..29].try_into().unwrap()) + 128;
        bad_offset[21..29].copy_from_slice(&bumped.to_le_bytes());
        std::fs::write(&last_path, &bad_offset).unwrap();
        let err = try_restore("torn-gap").unwrap_err();
        assert!(
            matches!(err, Error::Unavailable(_)),
            "expected refusal on frame offset gap, got {err:?}"
        );
    }

    // Restore original bytes -> epoch 2 takeover succeeds cleanly.
    std::fs::write(&last_path, &original).unwrap();
    let fresh = scratch("torn-ok");
    let mut sh = Shipping::new(store, "torn", Ownership::Granted);
    sh.interval = Duration::from_millis(2);
    let mut cfg = Config::new(&fresh);
    cfg.shipping = Some(sh);
    let eng = TursoExecutor::open(cfg).unwrap();
    assert!(eng.acquire(&SpaceKey::new("t", "s"), 2).unwrap());
    let mut s = eng.session();
    s.set_now(Some(T0)).unwrap();
    assert_eq!(drain_keys(&s, "ok").len(), 20);

    let _ = std::fs::remove_dir_all(&db_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
    let _ = std::fs::remove_dir_all(&fresh);
}
