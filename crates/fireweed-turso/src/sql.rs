use std::collections::HashMap;
use std::num::NonZero;
use std::path::Path;
#[cfg(feature = "probe")]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::err::{DataPlaneError, DpResult};

pub const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Null,
    I(i64),
    F(f64),
    T(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum V {
    Null,
    I(i64),
    F(f64),
    T(String),
}

impl V {
    pub fn int(&self) -> DpResult<i64> {
        match self {
            V::I(i) => Ok(*i),
            other => Err(corrupt(format!("expected an integer, got {other:?}"))),
        }
    }
    pub fn opt_int(&self) -> DpResult<Option<i64>> {
        match self {
            V::Null => Ok(None),
            other => other.int().map(Some),
        }
    }
    pub fn text(&self) -> DpResult<&str> {
        match self {
            V::T(s) => Ok(s),
            other => Err(corrupt(format!("expected text, got {other:?}"))),
        }
    }
    pub fn opt_text(&self) -> DpResult<Option<&str>> {
        match self {
            V::Null => Ok(None),
            other => other.text().map(Some),
        }
    }
}

pub fn corrupt(e: impl std::fmt::Display) -> DataPlaneError {
    DataPlaneError::Internal(format!("stored record does not decode: {e}"))
}

fn unavailable(e: impl std::fmt::Display) -> DataPlaneError {
    DataPlaneError::Unavailable(e.to_string())
}

#[cfg(feature = "probe")]
#[derive(Debug, Default)]
pub struct ScanProbe {
    scans: AtomicU64,
    statements: AtomicU64,
    index_reads: AtomicU64,
}

#[cfg(feature = "probe")]
impl ScanProbe {
    pub fn scans(&self) -> u64 {
        self.scans.load(Ordering::SeqCst)
    }

    pub fn statements(&self) -> u64 {
        self.statements.load(Ordering::SeqCst)
    }

    pub fn index_reads(&self) -> u64 {
        self.index_reads.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "probe")]
pub fn is_table_scan(detail: &str) -> bool {
    let Some(rest) = detail.trim().strip_prefix("SCAN ") else {
        return false;
    };
    if rest.contains(" USING COVERING INDEX ") {
        return false;
    }
    let target = rest.split_whitespace().next().unwrap_or("");
    let target = target.trim_matches('"');
    let named = ["q_", "t_", "x_"].iter().any(|p| target.starts_with(p));
    named || target == "o" || target.starts_with("o_")
}

#[cfg(feature = "probe")]
fn plan_matters(sql: &str) -> bool {
    let head = sql.trim_start().get(..6).unwrap_or("").to_ascii_uppercase();
    matches!(
        head.as_str(),
        "SELECT" | "UPDATE" | "DELETE" | "INSERT" | "WITH  " | "WITH\n"
    ) || head.starts_with("WITH")
}

#[cfg(feature = "probe")]
struct Plans {
    probe: Arc<ScanProbe>,
    scans: HashMap<String, u64>,
}

#[cfg(feature = "probe")]
impl Plans {
    fn note(
        &mut self,
        sql: &str,
        p: &[Val],
        explain: impl FnOnce(&str, &[Val]) -> DpResult<Vec<String>>,
    ) -> DpResult<()> {
        if !plan_matters(sql) {
            return Ok(());
        }
        let n = match self.scans.get(sql) {
            Some(n) => *n,
            None => {
                let lines = explain(&format!("EXPLAIN QUERY PLAN {sql}"), p)?;
                let n = lines.iter().filter(|l| is_table_scan(l)).count() as u64;
                if n > 0 && std::env::var_os("FIREWEED_SHOW_SCANS").is_some() {
                    eprintln!("table scan: {sql}\n  plan: {lines:?}");
                }
                self.scans.insert(sql.to_owned(), n);
                n
            }
        };
        self.probe.scans.fetch_add(n, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Debug)]
struct FireweedStorage {
    inner: turso_core::mvcc::persistent_storage::Storage,
    allow_truncate: AtomicBool,
    did_truncate: AtomicBool,
}

impl FireweedStorage {
    fn new(inner: turso_core::mvcc::persistent_storage::Storage) -> Self {
        Self {
            inner,
            allow_truncate: AtomicBool::new(true),
            did_truncate: AtomicBool::new(false),
        }
    }

    fn set_allow_truncate(&self, allow: bool) {
        self.allow_truncate.store(allow, Ordering::Release);
    }
}

impl turso_core::mvcc::persistent_storage::DurableStorage for FireweedStorage {
    fn serialize_row_version(
        &self,
        log_record: &mut turso_core::mvcc::database::LogRecord,
        row_id: &turso_core::mvcc::database::RowID,
        row_version: &turso_core::mvcc::database::RowVersion,
        portable_extension: Option<&[u8]>,
    ) -> turso_core::Result<()> {
        self.inner
            .serialize_row_version(log_record, row_id, row_version, portable_extension)
    }

    fn serialize_database_header(
        &self,
        log_record: &mut turso_core::mvcc::database::LogRecord,
        header: &turso_core::storage::sqlite3_ondisk::DatabaseHeader,
    ) -> turso_core::Result<()> {
        self.inner.serialize_database_header(log_record, header)
    }

    fn log_tx(
        &self,
        m: turso_core::mvcc::database::LogRecord,
        on_serialization_complete: turso_core::mvcc::persistent_storage::logical_log::OnSerializationComplete<'_>,
    ) -> turso_core::Result<(turso_core::Completion, u64)> {
        self.inner.log_tx(m, on_serialization_complete)
    }

    fn upgrade_header_for_log_tx(
        &self,
        m: &turso_core::mvcc::database::LogRecord,
    ) -> turso_core::Result<Option<turso_core::Completion>> {
        self.inner.upgrade_header_for_log_tx(m)
    }

    fn sync(
        &self,
        sync_type: turso_core::io::FileSyncType,
    ) -> turso_core::Result<turso_core::Completion> {
        self.inner.sync(sync_type)
    }

    fn on_log_write_complete(&self) -> turso_core::Result<turso_core::Completion> {
        self.inner.on_log_write_complete()
    }

    fn update_header(&self) -> turso_core::Result<turso_core::Completion> {
        self.inner.update_header()
    }

    fn truncate(
        &self,
        checkpointed_through_ts: u64,
    ) -> turso_core::Result<(
        turso_core::Completion,
        turso_core::mvcc::persistent_storage::LogicalLogTruncateOutcome,
    )> {
        if !self.allow_truncate.load(Ordering::Acquire) {
            self.did_truncate.store(false, Ordering::Release);
            let c = turso_core::Completion::new_trunc(|_| {});
            c.complete(0);
            return Ok((
                c,
                turso_core::mvcc::persistent_storage::LogicalLogTruncateOutcome::Retained,
            ));
        }
        self.did_truncate.store(true, Ordering::Release);
        self.inner.truncate(checkpointed_through_ts)
    }

    fn finish_truncate(&self) {
        if self.did_truncate.swap(false, Ordering::AcqRel) {
            self.inner.finish_truncate();
        }
    }

    fn reset_to_fresh_header(&self) -> turso_core::Result<turso_core::Completion> {
        self.inner.reset_to_fresh_header()
    }

    fn get_logical_log_file(&self) -> Arc<dyn turso_core::File> {
        self.inner.get_logical_log_file()
    }

    fn logical_log_offset(&self) -> u64 {
        self.inner.logical_log_offset()
    }

    fn should_checkpoint(&self) -> bool {
        self.inner.should_checkpoint()
    }

    fn set_checkpoint_threshold(&self, threshold: i64) {
        self.inner.set_checkpoint_threshold(threshold)
    }

    fn checkpoint_threshold(&self) -> i64 {
        self.inner.checkpoint_threshold()
    }

    fn advance_logical_log_offset_after_success(&self, bytes: u64) -> turso_core::Result<()> {
        self.inner.advance_logical_log_offset_after_success(bytes)
    }

    fn discard_pending_log_write(&self) -> turso_core::Result<()> {
        self.inner.discard_pending_log_write()
    }

    fn restore_logical_log_state_after_recovery(&self, offset: u64, running_crc: u32) {
        self.inner
            .restore_logical_log_state_after_recovery(offset, running_crc)
    }

    fn set_header(&self, header: turso_core::mvcc::persistent_storage::logical_log::LogHeader) {
        self.inner.set_header(header)
    }

    fn on_checkpoint_start(&self) -> turso_core::Result<()> {
        self.inner.on_checkpoint_start()
    }

    fn on_checkpoint_end(
        &self,
        result: turso_core::Result<&turso_core::CheckpointResult>,
    ) -> turso_core::Result<()> {
        self.inner.on_checkpoint_end(result)
    }
}

struct CheckpointGate {
    busy: Mutex<bool>,
    cv: Condvar,
}

impl CheckpointGate {
    fn new() -> Self {
        Self {
            busy: Mutex::new(false),
            cv: Condvar::new(),
        }
    }

    fn is_busy(&self) -> bool {
        *self.busy.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn wait_idle(&self) {
        let mut g = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        while *g {
            g = self.cv.wait(g).unwrap_or_else(|p| p.into_inner());
        }
    }

    fn finish(&self) {
        let mut g = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        *g = false;
        self.cv.notify_all();
    }
}

pub struct PassiveCheckpoint {
    conn: Arc<turso_core::Connection>,
    gate: Arc<CheckpointGate>,
}

impl PassiveCheckpoint {
    pub fn run(self) {
        #[cfg(feature = "telemetry")]
        let start = crate::telemetry::start_checkpoint();
        let result = self.conn.checkpoint(turso_core::CheckpointMode::Passive {
            upper_bound_inclusive: None,
        });
        #[cfg(feature = "telemetry")]
        crate::telemetry::checkpoint(start, "passive", &result);
        #[cfg(not(feature = "telemetry"))]
        let _ = result;
    }
}

impl Drop for PassiveCheckpoint {
    fn drop(&mut self) {
        self.gate.finish();
    }
}

pub struct Db {
    cache: HashMap<String, turso_core::Statement>,
    conn: Arc<turso_core::Connection>,
    ckpt_conn: Arc<turso_core::Connection>,
    storage: Arc<FireweedStorage>,
    ckpt_gate: Arc<CheckpointGate>,
    _db: Arc<turso_core::Database>,
    sync: Option<bool>,
    timeout: Duration,
    in_call: bool,
    #[cfg(test)]
    pub fault: Option<Fault>,
    #[cfg(feature = "probe")]
    plans: Option<Plans>,
}

impl Drop for Db {
    fn drop(&mut self) {
        self.ckpt_gate.wait_idle();
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fault {
    RollbackFails,
    PanicBeforeCommit,
    PanicAfterCommit,
    FailRequestRecord,
}

/// Whether each of `queries` returns a row, asked in order until one does not, on a
/// connection that changes no file.
pub fn read_only<const N: usize>(path: &Path, queries: [&str; N]) -> Result<bool, String> {
    use turso_core::{
        ConnectOpts, Database, DatabaseOpts, IO, OpenFlags, OpenOptions, SessionRole,
    };
    let text = |e: turso_core::LimboError| e.to_string();
    let p = path.to_str().ok_or("non-UTF-8 path")?;
    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().map_err(text)?);
    let opts = OpenOptions::new(Arc::new(turso_sqlite::SqliteDialect))
        .flags(OpenFlags::ReadOnly)
        .db_opts(DatabaseOpts::new().with_mvcc(true));
    let db = Database::open(io, p, opts).map_err(text)?;
    let conn = db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .map_err(text)?;
    conn.set_query_timeout(STATEMENT_TIMEOUT);
    for sql in queries {
        let mut st = conn.prepare(sql).map_err(text)?;
        if st.run_collect_rows().map_err(text)?.is_empty() {
            return Ok(false);
        }
    }
    Ok(true)
}

const CACHE: usize = 512;

impl Db {
    pub fn open(
        path: &Path,
        #[cfg(feature = "probe")] probe: Option<Arc<ScanProbe>>,
    ) -> DpResult<Self> {
        use turso_core::{
            ConnectOpts, Database, DatabaseOpts, IO, OpenFlags, OpenOptions, SessionRole,
        };
        use turso_sqlite::SqliteDialect;
        let p = path.to_str().ok_or_else(|| unavailable("non-UTF-8 path"))?;
        let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().map_err(unavailable)?);
        {
            let db = Database::open(io.clone(), p, OpenOptions::new(Arc::new(SqliteDialect)))
                .map_err(unavailable)?;
            let c = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .map_err(unavailable)?;
            c.execute("PRAGMA journal_mode = 'mvcc'")
                .map_err(unavailable)?;
            c.close().map_err(unavailable)?;
        }
        let log_path = path.with_extension("db-log");
        let log_str = log_path
            .to_str()
            .ok_or_else(|| unavailable("non-UTF-8 log path"))?;
        let log_file = io
            .open_file(log_str, OpenFlags::default(), false)
            .map_err(unavailable)?;
        let storage = Arc::new(FireweedStorage::new(
            turso_core::mvcc::persistent_storage::Storage::new(log_file, io.clone(), None),
        ));
        let durable: Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage> =
            storage.clone();
        let opts = OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(
                DatabaseOpts::new()
                    .with_mvcc(true)
                    .with_experimental_mvcc_passive_checkpoint(true),
            )
            .durable_storage(durable);
        let db = Database::open(io, p, opts).map_err(unavailable)?;
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .map_err(unavailable)?;
        conn.set_query_timeout(STATEMENT_TIMEOUT);
        let ckpt_conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .map_err(unavailable)?;
        ckpt_conn.set_query_timeout(Duration::ZERO);
        let mut s = Self {
            cache: HashMap::new(),
            conn,
            ckpt_conn,
            storage,
            ckpt_gate: Arc::new(CheckpointGate::new()),
            _db: db,
            sync: None,
            timeout: STATEMENT_TIMEOUT,
            in_call: false,
            #[cfg(test)]
            fault: None,
            #[cfg(feature = "probe")]
            plans: probe.map(|probe| Plans {
                probe,
                scans: HashMap::new(),
            }),
        };
        s.batch("PRAGMA mvcc_checkpoint_threshold = -1")?;
        s.set_sync(true)?;
        Ok(s)
    }

    fn run(
        cache: &mut HashMap<String, turso_core::Statement>,
        conn: &Arc<turso_core::Connection>,
        sql: &str,
        p: &[Val],
        #[cfg(feature = "probe")] probe: Option<&ScanProbe>,
    ) -> DpResult<Vec<Vec<V>>> {
        if !cache.contains_key(sql) {
            if cache.len() >= CACHE {
                cache.clear();
            }
            let st = conn
                .prepare(sql)
                .map_err(|e| unavailable(format!("prepare: {e}: {sql}")))?;
            cache.insert(sql.to_owned(), st);
        }
        let st = cache.get_mut(sql).expect("cached");
        st.reset().map_err(unavailable)?;
        #[cfg(feature = "probe")]
        if probe.is_some() {
            st.reset_metrics();
        }
        for (i, v) in p.iter().enumerate() {
            let val = match v {
                Val::Null => turso_core::Value::Null,
                Val::I(x) => turso_core::Value::from_i64(*x),
                Val::F(x) => turso_core::Value::from_f64(*x),
                Val::T(x) => turso_core::Value::build_text(x.clone()),
            };
            st.bind_at(NonZero::new(i + 1).expect("1-based"), val)
                .map_err(unavailable)?;
        }
        let rows = st
            .run_collect_rows()
            .map_err(|e| unavailable(format!("{e}: {sql}")));
        #[cfg(feature = "probe")]
        if let Some(probe) = probe {
            let m = st.metrics();
            let steps = m
                .index_steps
                .saturating_add(m.btree_index_seeks)
                .saturating_add(m.fullscan_steps);
            probe.index_reads.fetch_add(steps, Ordering::SeqCst);
        }
        let _ = st.reset();
        let rows = rows?;
        rows.into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|v| match v {
                        turso_core::Value::Null => Ok(V::Null),
                        turso_core::Value::Text(t) => Ok(V::T(t.as_str().to_owned())),
                        turso_core::Value::Numeric(turso_core::Numeric::Integer(i)) => Ok(V::I(i)),
                        v @ turso_core::Value::Numeric(_) => Ok(V::F(v.as_float())),
                        other => Err(corrupt(format!("unexpected column {other:?}"))),
                    })
                    .collect()
            })
            .collect()
    }
}

impl Db {
    fn call<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        self.in_call = true;
        let r = f(self);
        self.in_call = false;
        r
    }

    pub fn interrupted(&self) -> bool {
        self.in_call
    }

    pub fn query(&mut self, sql: &str, p: &[Val]) -> DpResult<Vec<Vec<V>>> {
        self.call(|db| {
            #[cfg(test)]
            if db.fault == Some(Fault::FailRequestRecord)
                && sql.starts_with("INSERT INTO fw_requests")
                && matches!(p.first(), Some(Val::T(id)) if id == "boom")
            {
                return Err(unavailable("injected: the request record"));
            }
            #[cfg(feature = "probe")]
            if let Some(plans) = &mut db.plans {
                plans.probe.statements.fetch_add(1, Ordering::SeqCst);
                Self::note(plans, &db.conn, sql, p)?;
            }
            Self::run(
                &mut db.cache,
                &db.conn,
                sql,
                p,
                #[cfg(feature = "probe")]
                db.plans.as_ref().map(|pl| pl.probe.as_ref()),
            )
        })
    }

    pub fn exec(&mut self, sql: &str, p: &[Val]) -> DpResult<()> {
        self.query(sql, p).map(|_| ())
    }

    pub fn query_opt(&mut self, sql: &str, p: &[Val]) -> DpResult<Option<Vec<V>>> {
        Ok(self.query(sql, p)?.into_iter().next())
    }

    #[cfg(feature = "probe")]
    fn note(
        plans: &mut Plans,
        conn: &Arc<turso_core::Connection>,
        sql: &str,
        p: &[Val],
    ) -> DpResult<()> {
        plans.note(sql, p, |e, p| {
            let mut st = conn
                .prepare(e)
                .map_err(|x| unavailable(format!("prepare: {x}: {e}")))?;
            for (i, v) in p.iter().enumerate() {
                let val = match v {
                    Val::Null => turso_core::Value::Null,
                    Val::I(x) => turso_core::Value::from_i64(*x),
                    Val::F(x) => turso_core::Value::from_f64(*x),
                    Val::T(x) => turso_core::Value::build_text(x.clone()),
                };
                st.bind_at(NonZero::new(i + 1).expect("1-based"), val)
                    .map_err(unavailable)?;
            }
            let rows = st.run_collect_rows().map_err(unavailable)?;
            Ok(rows
                .into_iter()
                .filter_map(|r| r.into_iter().nth(3))
                .map(|v| v.to_string())
                .collect())
        })
    }

    pub fn batch(&mut self, sql: &str) -> DpResult<()> {
        self.call(|db| {
            #[cfg(test)]
            match (db.fault, sql) {
                (Some(Fault::RollbackFails), "ROLLBACK") => {
                    return Err(unavailable("injected: ROLLBACK"));
                }
                (Some(Fault::PanicBeforeCommit), "COMMIT") => panic!("injected: before COMMIT"),
                (Some(Fault::PanicAfterCommit), "COMMIT") => {
                    db.conn.execute(sql).unwrap();
                    panic!("injected: after COMMIT");
                }
                _ => {}
            }
            db.conn
                .execute(sql)
                .map_err(|e| unavailable(format!("{e}: {sql}")))?;
            Ok(())
        })
    }

    pub fn rollback(&mut self) -> DpResult<()> {
        if self.conn.get_auto_commit() {
            return Ok(());
        }
        self.batch("ROLLBACK")
    }

    pub fn log_offset(&self) -> u64 {
        use turso_core::mvcc::persistent_storage::DurableStorage;
        self.storage.logical_log_offset()
    }

    pub fn set_allow_truncate(&self, allow: bool) {
        self.storage.set_allow_truncate(allow);
    }

    pub fn is_checkpoint_running(&self) -> bool {
        self.ckpt_gate.is_busy()
    }

    pub fn wait_checkpoint_idle(&self) {
        self.ckpt_gate.wait_idle();
    }

    pub fn try_start_passive_checkpoint(&self) -> Option<PassiveCheckpoint> {
        let mut g = self
            .ckpt_gate
            .busy
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if *g {
            return None;
        }
        *g = true;
        Some(PassiveCheckpoint {
            conn: self.ckpt_conn.clone(),
            gate: self.ckpt_gate.clone(),
        })
    }

    pub fn checkpoint(&mut self) -> DpResult<()> {
        struct Restore(Arc<FireweedStorage>, bool);
        impl Drop for Restore {
            fn drop(&mut self) {
                self.0.set_allow_truncate(self.1);
            }
        }
        self.wait_checkpoint_idle();
        let prev = self.storage.allow_truncate.swap(true, Ordering::AcqRel);
        let _restore = Restore(self.storage.clone(), prev);
        self.call(|db| {
            db.conn.set_query_timeout(Duration::ZERO);
            let res = db
                .conn
                .checkpoint(turso_core::CheckpointMode::Truncate {
                    upper_bound_inclusive: None,
                })
                .map_err(unavailable);
            db.conn.set_query_timeout(db.timeout);
            res?;
            Ok(())
        })
    }

    #[cfg(test)]
    pub fn set_query_timeout(&mut self, d: Duration) {
        self.timeout = d;
        self.conn.set_query_timeout(d);
    }

    /// Limits the statements of one transaction; [`Db::reset_statement_limit`] ends it.
    pub fn limit_statements(&self, d: Duration) {
        self.conn.set_query_timeout(d);
    }

    pub fn reset_statement_limit(&self) {
        self.conn.set_query_timeout(self.timeout);
    }

    pub fn begin(&mut self) -> DpResult<()> {
        self.batch("BEGIN CONCURRENT")
    }

    pub fn begin_ddl(&mut self) -> DpResult<()> {
        self.batch("BEGIN")
    }

    pub fn set_sync(&mut self, fsync: bool) -> DpResult<()> {
        if self.sync != Some(fsync) {
            let v = if fsync { "FULL" } else { "OFF" };
            self.batch(&format!("PRAGMA synchronous = {v}"))?;
            self.sync = Some(fsync);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_timeout_defaults_to_5s_and_cancels_slow_queries() {
        #[cfg(feature = "telemetry")]
        let events = crate::telemetry_test::Entries::default();
        #[cfg(feature = "telemetry")]
        let _subscriber = tracing::subscriber::set_default(events.subscriber(|| true));
        let dir = std::env::temp_dir().join(format!("fw-sql-timeout-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut db = Db::open(
            &dir.join("space.db"),
            #[cfg(feature = "probe")]
            None,
        )
        .unwrap();
        assert_eq!(db.conn.get_query_timeout_ms(), 5_000);

        db.set_query_timeout(Duration::from_millis(10));
        let err = db
            .query(
                "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt) SELECT sum(x) FROM cnt",
                &[],
            )
            .unwrap_err();
        assert!(matches!(err, DataPlaneError::Unavailable(_)), "{err:?}");
        let dsl_err: fireweed_dsl::Error = err.into();
        assert!(dsl_err.is_retryable(), "{dsl_err:?}");

        db.set_query_timeout(STATEMENT_TIMEOUT);
        let rows = db.query("SELECT 42", &[]).unwrap();
        assert_eq!(rows[0][0].int().unwrap(), 42);
        #[cfg(feature = "telemetry")]
        assert!(events.take().is_empty());
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "telemetry")]
    #[test]
    fn passive_checkpoint_reports_success_and_failure_and_releases_gate() {
        use crate::telemetry_test::{Entries, Value};

        let events = Entries::default();
        let _subscriber = tracing::subscriber::set_default(events.subscriber(|| true));
        let dir =
            std::env::temp_dir().join(format!("fw-passive-checkpoint-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut db = Db::open(
            &dir.join("space.db"),
            #[cfg(feature = "probe")]
            None,
        )
        .unwrap();
        db.batch("CREATE TABLE items (id INTEGER PRIMARY KEY)")
            .unwrap();
        db.try_start_passive_checkpoint().unwrap().run();
        db.ckpt_conn.close().unwrap();
        db.try_start_passive_checkpoint().unwrap().run();
        assert!(!db.ckpt_gate.is_busy());

        let events = events.take();
        assert_eq!(events.len(), 2, "{events:?}");
        for (event, ok) in events.iter().zip([true, false]) {
            assert_eq!(event.name, "checkpoint_finished");
            assert_eq!(event.fields["mode"], Value::Str("passive".into()));
            assert_eq!(event.fields["ok"], Value::Bool(ok));
        }
        drop(db);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "probe")]
    #[test]
    fn is_table_scan_catches_table_and_non_covering_index_walks() {
        assert!(is_table_scan("SCAN q_work"));
        assert!(is_table_scan("SCAN q_work AS o"));
        assert!(is_table_scan("SCAN t_slots AS o"));
        assert!(is_table_scan("SCAN q_work AS o USING INDEX q_work_claim"));
        assert!(!is_table_scan(
            "SCAN q_work AS o USING COVERING INDEX q_work_state"
        ));
        assert!(!is_table_scan(
            "SEARCH q_work AS o USING INDEX q_work_claim (due_at<?)"
        ));
        assert!(!is_table_scan(
            "SEARCH q_work AS o USING INTEGER PRIMARY KEY (rowid=?)"
        ));
        assert!(!is_table_scan("SCAN fw_requests"));
    }
}
