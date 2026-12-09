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
use std::sync::Arc;
#[cfg(feature = "probe")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::err::{DataPlaneError, DpResult};

/// Per-statement execution timeout (API-008 §Limits).
pub const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);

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

/// A space's database connection.
pub struct Db {
    // Field order matters: statements drop before the connection, the
    // connection before the database.
    cache: HashMap<String, turso_core::Statement>,
    conn: Arc<turso_core::Connection>,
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
    /// Opens (creating if needed) a Turso database in MVCC mode.
    pub fn open(
        path: &Path,
        #[cfg(feature = "probe")] probe: Option<Arc<ScanProbe>>,
    ) -> DpResult<Self> {
        use turso_core::{ConnectOpts, Database, IO, OpenOptions, SessionRole};
        use turso_sqlite::SqliteDialect;
        let p = path.to_str().ok_or_else(|| unavailable("non-UTF-8 path"))?;
        let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().map_err(unavailable)?);
        // The journal mode is a persistent database property: set it once on
        // a plain open, then reopen with MVCC in effect.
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
        let opts = OpenOptions::new(Arc::new(SqliteDialect));
        let db = Database::open(io, p, opts).map_err(unavailable)?;
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .map_err(unavailable)?;
        conn.set_query_timeout(STATEMENT_TIMEOUT);
        let mut s = Self {
            cache: HashMap::new(),
            conn,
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

    /// Runs a `TRUNCATE` checkpoint, outside a transaction.
    pub fn checkpoint(&mut self) -> DpResult<()> {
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
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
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
