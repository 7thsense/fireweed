//! Runs the rule-pinning conformance tests and DSL scenarios against the
//! local engine, on both storage arms, with small limits so the scan and
//! size tests run.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fireweed_interface::{DataPlane, ImplementationLimits, ManualClock};
use fireweed_interface_conformance::{Instance, Status, run};
use std::time::Duration;

use fireweed_local::ship::{DirLogStore, Shipping};
use fireweed_local::{Backend, Config, LocalDataPlane, default_limits};

fn test_limits() -> ImplementationLimits {
    let mut l = default_limits();
    l.max_writer_scan_rows = 50;
    l.max_read_scan_rows = 500;
    l.max_entries_per_commit = 1000;
    l.max_body_bytes = 4096;
    l.max_request_bytes = 1 << 20;
    l
}

fn scratch(tag: &str) -> std::path::PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-local-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn run_arm(backend: Backend, tag: &str, shipping: bool) {
    let factory = |clock: Arc<ManualClock>| -> Instance {
        let mut cfg = Config::new(scratch(tag), backend);
        cfg.limits = test_limits();
        if shipping {
            let store = Arc::new(DirLogStore::new(scratch(&format!("{tag}-store"))));
            let mut s = Shipping::new(store, "fleet", 1);
            s.interval = Duration::from_millis(1);
            s.checkpoint_bytes = 256 << 10;
            cfg.shipping = Some(s);
        }
        let plane = Arc::new(LocalDataPlane::open(cfg, clock).expect("open"));
        let primary = plane.clone();
        Instance::new(plane).with_peer(Arc::new(move |clock: Arc<ManualClock>| {
            Arc::new(primary.peer(clock)) as Arc<dyn DataPlane>
        }))
    };
    let report = run(&factory);
    println!("{tag}: {}", report.summary());
    let failures = report.failures();
    assert!(
        failures.is_empty(),
        "{tag}: {} rule-pinning tests failed:\n{}",
        failures.len(),
        report.summary()
    );
    assert!(
        report.count(|s| *s == Status::Pass) >= 60,
        "too few tests passed"
    );
}

#[test]
fn conformance_turso_mvcc() {
    run_arm(Backend::TursoMvcc, "turso", false);
}

#[test]
fn conformance_turso_mvcc_shipping() {
    run_arm(Backend::TursoMvcc, "turso-ship", true);
}

#[test]
fn conformance_sqlite() {
    run_arm(Backend::Sqlite, "sqlite", false);
}
