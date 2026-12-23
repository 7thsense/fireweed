//! Scratch 1M-row acceptance for `page` on Turso. See
//! `fireweed_conformance::accept`. Run: `FIREWEED_ACCEPT=a1 cargo test
//! --release -p fireweed-turso --test accept -- --ignored --exact accept
//! --nocapture`. Always pass `--exact accept` (or `--exact
//! page_cost_is_independent_of_depth_at_one_million_rows`): each test uses its
//! own subdirectory of `FIREWEED_ACCEPT_DIR`. The walk alone in its own
//! process, measured on the prebuilt binary, is described there.

use std::sync::Arc;

use fireweed_conformance::{Conn, Harness, runtime};
use fireweed_turso::{Config, ScanProbe, Session, TursoExecutor};

struct Exec {
    engine: TursoExecutor,
    probe: Arc<ScanProbe>,
}

struct TConn {
    rt: tokio::runtime::Runtime,
    s: Session,
    probe: Arc<ScanProbe>,
}

impl Harness for Exec {
    type Conn = TConn;
    fn connect(&self) -> TConn {
        TConn {
            rt: runtime(),
            s: self.engine.session(),
            probe: self.probe.clone(),
        }
    }
    fn expected_durable(&self) -> fireweed_dsl::Durability {
        fireweed_dsl::Durability::Tracked
    }
}

impl Conn for TConn {
    type Executor = Session;
    fn executor(&self) -> (&tokio::runtime::Runtime, &Session) {
        (&self.rt, &self.s)
    }
    fn now(&mut self) -> String {
        self.s.now_text()
    }
    fn set_now(&mut self, at: Option<&str>) {
        self.s.set_now(at).expect("a timestamp");
    }
    fn stored_response(&mut self, t: &str, sp: &str, rid: &str) -> Option<String> {
        self.s.stored_response(t, sp, rid).expect("read the record")
    }
    fn table_scans(&mut self, _t: &str, _sp: &str) -> i64 {
        self.probe.scans() as i64
    }
    fn index_reads(&mut self, _t: &str, _sp: &str) -> Option<i64> {
        Some(self.probe.index_reads() as i64)
    }
}

/// Each test owns `<FIREWEED_ACCEPT_DIR or /var/tmp/fw-accept-turso>/<name>`,
/// so no test seeds or deletes another's data.
fn test_dir(name: &str) -> String {
    let base =
        std::env::var("FIREWEED_ACCEPT_DIR").unwrap_or_else(|_| "/var/tmp/fw-accept-turso".into());
    let d = format!("{base}/{name}");
    std::fs::create_dir_all(&d).expect("create the test directory");
    d
}

#[test]
#[ignore = "scratch acceptance: set FIREWEED_ACCEPT"]
fn accept() {
    let dir = test_dir("accept");
    if !fireweed_conformance::accept::walk_only() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    let probe = Arc::new(ScanProbe::default());
    let mut cfg = Config::new(dir);
    cfg.probe = Some(probe.clone());
    let e = Exec {
        engine: TursoExecutor::open(cfg).expect("open"),
        probe,
    };
    fireweed_conformance::accept::run(&e);
}

/// Depth independence at 1,000,000 rows, ascending and descending, in every
/// order and under a leading equality: `FIREWEED_ACCEPT_ROWS` sets another
/// size. Slow, so it is ignored by default.
#[test]
#[ignore = "1,000,000 rows: run with --ignored --release"]
fn page_cost_is_independent_of_depth_at_one_million_rows() {
    let dir = test_dir("depth");
    let _ = std::fs::remove_dir_all(&dir);
    let probe = Arc::new(ScanProbe::default());
    let mut cfg = Config::new(dir);
    cfg.probe = Some(probe.clone());
    let e = Exec {
        engine: TursoExecutor::open(cfg).expect("open"),
        probe,
    };
    fireweed_conformance::accept::depth_independence(&e);
}
