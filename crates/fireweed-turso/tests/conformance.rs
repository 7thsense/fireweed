//! Runs the shared DSL conformance suite (API-008 §Conformance) against the
//! local executor, on two arms: Turso MVCC, and Turso MVCC with its log
//! shipped to a directory standing in for object storage. Every
//! statement's plan is checked: a statement that reads a whole object table
//! counts as a table scan.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fireweed_conformance::{Conn, Harness, runtime, suite};
use fireweed_turso::ship::{DirLogStore, Ownership, Shipping};
use fireweed_turso::{Config, ScanProbe, Session, TursoExecutor};

pub fn scratch(tag: &str) -> std::path::PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-turso-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

pub struct LocalExec {
    engine: TursoExecutor,
    probe: Arc<ScanProbe>,
    shipping: bool,
}

pub struct LocalConn {
    rt: tokio::runtime::Runtime,
    s: Session,
    probe: Arc<ScanProbe>,
}

pub fn make(shipping: bool) -> Option<LocalExec> {
    let tag = if shipping { "turso-ship" } else { "turso" };
    let probe = Arc::new(ScanProbe::default());
    let mut cfg = Config::new(scratch(tag));
    cfg.probe = Some(probe.clone());
    if shipping {
        let store = Arc::new(DirLogStore::new(scratch(&format!("{tag}-store"))));
        let mut s = Shipping::new(store, "fleet", Ownership::All(1));
        s.interval = Duration::from_millis(1);
        s.durable_wait = Duration::from_secs(5);
        s.checkpoint_bytes = 256 << 10;
        cfg.shipping = Some(s);
    }
    Some(LocalExec {
        engine: TursoExecutor::open(cfg).expect("open"),
        probe,
        shipping,
    })
}

impl Harness for LocalExec {
    type Conn = LocalConn;
    fn connect(&self) -> LocalConn {
        LocalConn {
            rt: runtime(),
            s: self.engine.session(),
            probe: self.probe.clone(),
        }
    }
    fn expected_durable(&self) -> fireweed_dsl::Durability {
        if self.shipping {
            fireweed_dsl::Durability::Durable
        } else {
            fireweed_dsl::Durability::Tracked
        }
    }
}

impl Conn for LocalConn {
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

mod turso {
    use super::*;
    suite!(make(false));

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn through_the_executor_trait() {
        let e = make(false).unwrap();
        fireweed_conformance::interface::through_executor(Arc::new(e.engine)).await;
    }
}

mod turso_ship {
    use super::*;
    suite!(make(true));

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn through_the_executor_trait() {
        let e = make(true).unwrap();
        fireweed_conformance::interface::through_executor(Arc::new(e.engine)).await;
    }
}
