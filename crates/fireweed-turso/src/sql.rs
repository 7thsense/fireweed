//! A space's Turso MVCC database. Statements are prepared once per
//! connection and cached.
//!
//! With the `probe` feature and a [`ScanProbe`], each statement's plan is
//! read once (`EXPLAIN QUERY PLAN`) and every run of a statement whose plan
//! reads a space object's table without an index is counted. The crate's
//! tests use it to check that statements go through indexes (API-008
//! §Index rule).

use std::collections::HashMap;
use std::num::NonZero;
use std::path::Path;
#[cfg(feature = "probe")]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::err::{DataPlaneError, DpResult};

/// Per-statement execution timeout (API-008 §Limits).
pub const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

// Test-only injection of a shorter initial per-statement timeout, so tests
// can reproduce statement-cutoff defects without building huge tables.
// Thread-local: tests running in parallel never see each other's injection.
// See [`set_injected_statement_timeout`].
#[cfg(test)]
thread_local! {
    static INJECTED_STATEMENT_TIMEOUT: std::cell::Cell<Option<Duration>> =
        const { std::cell::Cell::new(None) };
}

/// Test-only: sets the per-statement timeout a newly opened space starts
/// with (`None` clears the injection). Clear it again afterwards, even if a
/// test panics.
#[cfg(test)]
pub fn set_injected_statement_timeout(d: Option<Duration>) {
    INJECTED_STATEMENT_TIMEOUT.with(|c| c.set(d));
}

#[cfg(test)]
fn injected_statement_timeout() -> Option<Duration> {
    INJECTED_STATEMENT_TIMEOUT.with(|c| c.get())
}

/// A bound parameter.
#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Null,
    I(i64),
    F(f64),
    T(String),
}

/// A result column.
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

/// Counts runs of statements whose plan scans a space object's table or walks
/// a non-covering index whole, plus statement and index-entry read counts.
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

    /// SQL statements run so far (cache hits included).
    pub fn statements(&self) -> u64 {
        self.statements.load(Ordering::SeqCst)
    }

    /// Index entries / cursor steps read so far across all statements.
    pub fn index_reads(&self) -> u64 {
        self.index_reads.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "probe")]
/// True if an `EXPLAIN QUERY PLAN` detail line reads a queue, table or set
/// index table (aliased `o…`, or named `q_…`, `t_…`, `x_…`) without a
/// seekable index (a plain `SCAN` or a non-covering whole-index walk
/// `SCAN ... USING INDEX`). Covering index scans (`USING COVERING INDEX`)
/// are allowed for index-only counts (ADR-027 D63).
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
    // With an alias: "SCAN t_slots AS o" (Turso) or "SCAN o" (SQLite).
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

/// Plans cached by statement text: how many table scans each run costs.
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

/// Wraps Turso's MVCC logical-log storage so Fireweed controls when a
/// checkpoint may truncate `space.db-log`:
/// - On non-shipping spaces, background `Passive` checkpoints may truncate.
/// - On shipping spaces, background `Passive` checkpoints flush MVCC memory to
///   the B-tree without truncating the logical log (preserving contiguous byte
///   ranges for `ship.rs`); only explicit `Truncate` checkpoints on the space
///   lane set `allow_truncate = true` while running.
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

/// A concurrent `Passive` MVCC checkpoint running off the space lane on a
/// dedicated connection to the same database.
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
        // `Drop` releases `gate` even if `checkpoint` returns an error or panics.
    }
}

impl Drop for PassiveCheckpoint {
    fn drop(&mut self) {
        self.gate.finish();
    }
}

/// A space's database connection.
pub struct Db {
    // Field order matters: statements drop before the connections, the
    // connections before the database.
    cache: HashMap<String, turso_core::Statement>,
    conn: Arc<turso_core::Connection>,
    ckpt_conn: Arc<turso_core::Connection>,
    storage: Arc<FireweedStorage>,
    ckpt_gate: Arc<CheckpointGate>,
    _db: Arc<turso_core::Database>,
    sync: Option<bool>,
    timeout: Duration,
    /// A call into Turso is running; still set after one that panicked.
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

/// What the next matching statement does, in tests.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fault {
    /// `ROLLBACK` fails and leaves the transaction open.
    RollbackFails,
    /// `COMMIT` panics before it runs.
    PanicBeforeCommit,
    /// `COMMIT` runs, then panics.
    PanicAfterCommit,
}

/// Prepared statements kept per connection; statement texts vary with the
/// program, so the cache is cleared when it grows past this.
const CACHE: usize = 512;

impl Db {
    /// Opens (creating if needed) a Turso database in MVCC mode with
    /// passive checkpointing enabled and automatic in-commit checkpoints off.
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
        // The journal mode is a persistent database property: set it once on
        // a plain open, then reopen with MVCC + custom DurableStorage in effect.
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
        // A test may inject a shorter budget to reproduce cutoff defects;
        // the standard budget otherwise applies (API-008 §Limits).
        #[cfg(test)]
        let conn_timeout = injected_statement_timeout().unwrap_or(STATEMENT_TIMEOUT);
        #[cfg(not(test))]
        let conn_timeout = STATEMENT_TIMEOUT;
        conn.set_query_timeout(conn_timeout);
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
        // Never run an automatic checkpoint inside COMMIT; Fireweed drives
        // concurrent Passive checkpoints off the commit path and explicit
        // Truncate checkpoints when cutting a new shipped generation.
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
        // Leave the statement idle so it holds no read snapshot.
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
    /// Runs a call into Turso, noting if it panics (see
    /// [`Db::interrupted`]).
    fn call<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        self.in_call = true;
        let r = f(self);
        self.in_call = false;
        r
    }

    /// Whether a call into Turso panicked: its state is unknown, so the
    /// database must be reopened.
    pub fn interrupted(&self) -> bool {
        self.in_call
    }

    pub fn query(&mut self, sql: &str, p: &[Val]) -> DpResult<Vec<Vec<V>>> {
        self.call(|db| {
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
            // Plans aren't cached: they are read once per statement text.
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

    /// Runs statements without parameters or results (DDL, transaction
    /// control), uncached.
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

    /// Rolls back the open transaction, if there is one: a statement that
    /// fails (`COMMIT` included) may already have ended it.
    pub fn rollback(&mut self) -> DpResult<()> {
        if self.conn.get_auto_commit() {
            return Ok(());
        }
        self.batch("ROLLBACK")
    }

    /// Lock-free logical log size in bytes.
    pub fn log_offset(&self) -> u64 {
        use turso_core::mvcc::persistent_storage::DurableStorage;
        self.storage.logical_log_offset()
    }

    /// Controls whether passive checkpoints may truncate the logical log.
    pub fn set_allow_truncate(&self, allow: bool) {
        self.storage.set_allow_truncate(allow);
    }

    /// Whether a background `Passive` checkpoint is currently running.
    pub fn is_checkpoint_running(&self) -> bool {
        self.ckpt_gate.is_busy()
    }

    /// Waits for any in-flight background `Passive` checkpoint to finish.
    pub fn wait_checkpoint_idle(&self) {
        self.ckpt_gate.wait_idle();
    }

    /// Claims the background checkpoint slot and returns a runnable handle,
    /// or `None` if a passive checkpoint is already in flight.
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

    /// Runs a `TRUNCATE` checkpoint, outside a transaction. Waits for any
    /// background passive checkpoint first and temporarily enables logical
    /// log truncation so both WAL and logical log are cleared.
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
            // Checkpoints are maintenance work, not a DSL statement.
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

    /// Starts a write transaction.
    pub fn begin(&mut self) -> DpResult<()> {
        // One writer per space (ADR-027 §4); the space mutex serializes
        // programs, so a plain MVCC transaction suffices.
        self.batch("BEGIN CONCURRENT")
    }

    /// Starts a transaction that may change the schema.
    pub fn begin_ddl(&mut self) -> DpResult<()> {
        // Turso runs DDL only in an exclusive transaction.
        self.batch("BEGIN")
    }

    /// Runs slow maintenance DDL outside the per-statement timeout: a layout
    /// upgrade builds indexes over tables that can hold millions of rows,
    /// and a cut-off `CREATE INDEX` fails every later operation on the space.
    /// The connection's normal budget is reinstated even when `f` fails; a
    /// panicked call leaves the database unusable anyway (see
    /// [`Db::interrupted`]).
    pub fn run_unbounded(&mut self, f: impl FnOnce(&mut Self) -> DpResult<()>) -> DpResult<()> {
        self.conn.set_query_timeout(Duration::ZERO);
        let res = f(self);
        self.conn.set_query_timeout(self.timeout);
        res
    }

    /// Sets whether commits fsync. Called outside a transaction.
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

        // Shrink timeout to 10 ms and run an unbounded recursive CTE: must fail
        // as Unavailable (retryable per API-008 §Errors) and keep db usable.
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

        // Restore timeout and verify the connection still serves normal queries.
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
