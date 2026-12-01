//! Runs the shared DSL conformance suite (API-008 §Conformance) against the
//! local executor, on three arms: SQLite, Turso MVCC, and Turso MVCC with
//! its log shipped to a directory standing in for object storage. Every
//! statement's plan is checked: a statement that reads a whole object table
//! counts as a table scan.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fireweed_dsl::{Applied, Program, Response, Result, Schema};
use fireweed_dsl_conformance::{Conn, Executor, Swept, suite};
use fireweed_dsl_local::ship::{DirLogStore, Shipping};
use fireweed_dsl_local::{Backend, Config, Local, ScanProbe, Session};

pub fn scratch(tag: &str) -> std::path::PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-dsl-local-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

pub struct LocalExec {
    engine: Local,
    probe: Arc<ScanProbe>,
}

pub struct LocalConn {
    s: Session,
    probe: Arc<ScanProbe>,
}

pub fn make(backend: Backend, shipping: bool) -> Option<LocalExec> {
    let tag = match (backend, shipping) {
        (Backend::Sqlite, _) => "sqlite",
        (_, false) => "turso",
        (_, true) => "turso-ship",
    };
    let probe = Arc::new(ScanProbe::default());
    let mut cfg = Config::new(scratch(tag), backend);
    cfg.probe = Some(probe.clone());
    if shipping {
        let store = Arc::new(DirLogStore::new(scratch(&format!("{tag}-store"))));
        let mut s = Shipping::new(store, "fleet", 1);
        s.interval = Duration::from_millis(1);
        s.durable_wait = Duration::from_secs(5);
        s.checkpoint_bytes = 256 << 10;
        cfg.shipping = Some(s);
    }
    Some(LocalExec {
        engine: Local::open(cfg).expect("open"),
        probe,
    })
}

impl Executor for LocalExec {
    type Conn = LocalConn;
    fn connect(&self) -> LocalConn {
        LocalConn {
            s: self.engine.session(),
            probe: self.probe.clone(),
        }
    }
}

impl Conn for LocalConn {
    fn apply_schema(
        &mut self,
        t: &str,
        sp: &str,
        s: &Schema,
        expected: Option<i64>,
    ) -> Result<Applied> {
        self.s.apply_schema(t, sp, s, expected)
    }
    fn get_schema(&mut self, t: &str, sp: &str) -> Result<Option<Schema>> {
        self.s.get_schema(t, sp)
    }
    fn execute(&mut self, t: &str, sp: &str, p: &Program) -> Result<Response> {
        self.s.execute(t, sp, p)
    }
    fn execute_batch(
        &mut self,
        t: &str,
        sp: &str,
        ps: &[Program],
    ) -> Result<Vec<Result<Response>>> {
        self.s.execute_batch(t, sp, ps)
    }
    fn sweep(&mut self, t: &str, sp: &str, batch: u32) -> Result<Swept> {
        let s = self.s.sweep(t, sp, batch)?;
        Ok(Swept {
            expired_leases: s.expired_leases,
            deleted: s.deleted,
        })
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
}

mod sqlite {
    use super::*;
    suite!(make(Backend::Sqlite, false));

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn through_the_executor_trait() {
        let e = make(Backend::Sqlite, false).unwrap();
        fireweed_dsl_conformance::interface::through_executor(Arc::new(e.engine)).await;
    }
}

mod turso {
    use super::*;
    suite!(make(Backend::TursoMvcc, false));

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn through_the_executor_trait() {
        let e = make(Backend::TursoMvcc, false).unwrap();
        fireweed_dsl_conformance::interface::through_executor(Arc::new(e.engine)).await;
    }
}

mod turso_ship {
    use super::*;
    suite!(make(Backend::TursoMvcc, true));

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn through_the_executor_trait() {
        let e = make(Backend::TursoMvcc, true).unwrap();
        fireweed_dsl_conformance::interface::through_executor(Arc::new(e.engine)).await;
    }
}
