//! The two storage arms behind one small SQL interface: Turso MVCC (the
//! engine) and SQLite in WAL mode (the comparison arm). Statements are
//! prepared once per connection and cached.
//!
//! With a [`ScanProbe`], each statement's plan is read once
//! (`EXPLAIN QUERY PLAN`) and every run of a statement whose plan reads a
//! space object's table without an index is counted. Tests use it to check
//! that statements go through indexes (API-008 §Index rule).

use std::collections::HashMap;
use std::num::NonZero;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::err::{DataPlaneError, DpResult};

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

/// Which storage arm a space uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    /// Turso with `journal_mode = mvcc` (the local engine).
    TursoMvcc,
    /// SQLite, WAL, `synchronous = FULL` (comparison arm).
    Sqlite,
}

/// Counts runs of statements whose plan scans a space object's table.
#[derive(Debug, Default)]
pub struct ScanProbe {
    scans: AtomicU64,
}

impl ScanProbe {
    pub fn scans(&self) -> u64 {
        self.scans.load(Ordering::SeqCst)
    }
}

/// True if an `EXPLAIN QUERY PLAN` detail line reads a queue, table or set
/// index table (aliased `o…`, or named `q_…`, `t_…`, `x_…`) without an index.
pub fn is_table_scan(detail: &str) -> bool {
    let Some(rest) = detail.trim().strip_prefix("SCAN ") else {
        return false;
    };
    if rest.contains(" USING ") {
        return false;
    }
    let target = rest.split_whitespace().next().unwrap_or("");
    let target = target.trim_matches('"');
    let named = ["q_", "t_", "x_"].iter().any(|p| target.starts_with(p));
    // With an alias: "SCAN t_slots AS o" (Turso) or "SCAN o" (SQLite).
    named || target == "o" || target.starts_with("o_")
}

pub trait Sql: Send {
    fn query(&mut self, sql: &str, p: &[Val]) -> DpResult<Vec<Vec<V>>>;
    fn exec(&mut self, sql: &str, p: &[Val]) -> DpResult<()> {
        self.query(sql, p).map(|_| ())
    }
    /// Runs statements without parameters or results (DDL, transaction
    /// control), uncached.
    fn batch(&mut self, sql: &str) -> DpResult<()>;
    /// Starts a write transaction.
    fn begin(&mut self) -> DpResult<()>;
    /// Starts a transaction that may change the schema.
    fn begin_ddl(&mut self) -> DpResult<()> {
        self.begin()
    }
    /// Sets whether commits fsync. Called outside a transaction.
    fn set_sync(&mut self, fsync: bool) -> DpResult<()>;
    /// Runs a `TRUNCATE` checkpoint (Turso MVCC only), outside a
    /// transaction.
    fn checkpoint(&mut self) -> DpResult<()> {
        Err(DataPlaneError::Internal(
            "checkpoint is a Turso MVCC operation".into(),
        ))
    }
    fn query_opt(&mut self, sql: &str, p: &[Val]) -> DpResult<Option<Vec<V>>> {
        Ok(self.query(sql, p)?.into_iter().next())
    }
}

pub fn open(
    backend: Backend,
    path: &Path,
    probe: Option<Arc<ScanProbe>>,
) -> DpResult<Box<dyn Sql>> {
    match backend {
        Backend::Sqlite => Ok(Box::new(SqliteSql::open(path, probe)?)),
        Backend::TursoMvcc => Ok(Box::new(TursoSql::open(path, None, probe)?)),
    }
}

fn plan_matters(sql: &str) -> bool {
    let head = sql.trim_start().get(..6).unwrap_or("").to_ascii_uppercase();
    matches!(
        head.as_str(),
        "SELECT" | "UPDATE" | "DELETE" | "INSERT" | "WITH  " | "WITH\n"
    ) || head.starts_with("WITH")
}

/// Plans cached by statement text: how many table scans each run costs.
#[derive(Default)]
struct Plans {
    probe: Option<Arc<ScanProbe>>,
    scans: HashMap<String, u64>,
}

impl Plans {
    fn note(
        &mut self,
        sql: &str,
        p: &[Val],
        explain: impl FnOnce(&str, &[Val]) -> DpResult<Vec<String>>,
    ) -> DpResult<()> {
        let Some(probe) = &self.probe else {
            return Ok(());
        };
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
        probe.scans.fetch_add(n, Ordering::SeqCst);
        Ok(())
    }
}

// ---------- SQLite ----------

pub struct SqliteSql {
    conn: rusqlite::Connection,
    sync: Option<bool>,
    plans: Plans,
}

impl SqliteSql {
    pub fn open(path: &Path, probe: Option<Arc<ScanProbe>>) -> DpResult<Self> {
        let conn = rusqlite::Connection::open(path).map_err(unavailable)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
            .map_err(unavailable)?;
        conn.set_prepared_statement_cache_capacity(256);
        Ok(Self {
            conn,
            sync: Some(true),
            plans: Plans {
                probe,
                ..Default::default()
            },
        })
    }

    fn bind(st: &mut rusqlite::CachedStatement<'_>, p: &[Val]) -> DpResult<()> {
        for (i, v) in p.iter().enumerate() {
            match v {
                Val::Null => st.raw_bind_parameter(i + 1, rusqlite::types::Null),
                Val::I(x) => st.raw_bind_parameter(i + 1, x),
                Val::F(x) => st.raw_bind_parameter(i + 1, x),
                Val::T(x) => st.raw_bind_parameter(i + 1, x),
            }
            .map_err(unavailable)?;
        }
        Ok(())
    }

    fn run(conn: &rusqlite::Connection, sql: &str, p: &[Val]) -> DpResult<Vec<Vec<V>>> {
        let mut st = conn
            .prepare_cached(sql)
            .map_err(|e| unavailable(format!("{e}: {sql}")))?;
        Self::bind(&mut st, p)?;
        let n = st.column_count();
        let mut rows = st.raw_query();
        let mut out = vec![];
        while let Some(r) = rows
            .next()
            .map_err(|e| unavailable(format!("{e}: {sql}")))?
        {
            let mut row = Vec::with_capacity(n);
            for i in 0..n {
                use rusqlite::types::ValueRef;
                row.push(match r.get_ref(i).map_err(unavailable)? {
                    ValueRef::Null => V::Null,
                    ValueRef::Integer(x) => V::I(x),
                    ValueRef::Real(x) => V::F(x),
                    ValueRef::Text(t) => V::T(String::from_utf8_lossy(t).into_owned()),
                    other => return Err(corrupt(format!("unexpected column {other:?}"))),
                });
            }
            out.push(row);
        }
        Ok(out)
    }
}

impl Sql for SqliteSql {
    fn query(&mut self, sql: &str, p: &[Val]) -> DpResult<Vec<Vec<V>>> {
        let conn = &self.conn;
        self.plans.note(sql, p, |e, p| {
            Ok(Self::run(conn, e, p)?
                .into_iter()
                .filter_map(|r| r.into_iter().nth(3))
                .filter_map(|v| match v {
                    V::T(s) => Some(s),
                    _ => None,
                })
                .collect())
        })?;
        Self::run(conn, sql, p)
    }

    fn batch(&mut self, sql: &str) -> DpResult<()> {
        self.conn
            .execute_batch(sql)
            .map_err(|e| unavailable(format!("{e}: {sql}")))
    }

    fn begin(&mut self) -> DpResult<()> {
        self.batch("BEGIN IMMEDIATE")
    }

    fn set_sync(&mut self, fsync: bool) -> DpResult<()> {
        if self.sync != Some(fsync) {
            let v = if fsync { "FULL" } else { "OFF" };
            self.batch(&format!("PRAGMA synchronous={v}"))?;
            self.sync = Some(fsync);
        }
        Ok(())
    }
}

// ---------- Turso ----------

pub struct TursoSql {
    // Field order matters: statements drop before the connection, the
    // connection before the database.
    cache: HashMap<String, turso_core::Statement>,
    conn: Arc<turso_core::Connection>,
    _db: Arc<turso_core::Database>,
    sync: Option<bool>,
    plans: Plans,
}

// SAFETY: a `TursoSql` is only used under its space's mutex, by one thread
// at a time, and never shares its connection or statements with another
// owner. turso_core's connection uses interior mutability without `Sync`
// bounds but has no thread affinity.
unsafe impl Send for TursoSql {}

/// Prepared statements kept per connection; statement texts vary with the
/// program, so the cache is cleared when it grows past this.
const CACHE: usize = 512;

impl TursoSql {
    /// Opens (creating if needed) a Turso database in MVCC mode, optionally
    /// with a custom `DurableStorage` for the logical log.
    pub fn open(
        path: &Path,
        durable: Option<Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>>,
        probe: Option<Arc<ScanProbe>>,
    ) -> DpResult<Self> {
        use turso_core::{Database, IO, OpenOptions, SqliteDialect};
        let p = path.to_str().ok_or_else(|| unavailable("non-UTF-8 path"))?;
        let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().map_err(unavailable)?);
        // The journal mode is a persistent database property: set it once on
        // a plain open, then reopen with MVCC in effect.
        {
            let db = Database::open(io.clone(), p, OpenOptions::new(Arc::new(SqliteDialect)))
                .map_err(unavailable)?;
            let c = db.connect().map_err(unavailable)?;
            c.execute("PRAGMA journal_mode = 'mvcc'")
                .map_err(unavailable)?;
            c.close().map_err(unavailable)?;
        }
        let mut opts = OpenOptions::new(Arc::new(SqliteDialect));
        if let Some(d) = durable {
            opts = opts.durable_storage(d);
        }
        let db = Database::open(io, p, opts).map_err(unavailable)?;
        let conn = db.connect().map_err(unavailable)?;
        let mut s = Self {
            cache: HashMap::new(),
            conn,
            _db: db,
            sync: None,
            plans: Plans {
                probe,
                ..Default::default()
            },
        };
        s.set_sync(true)?;
        Ok(s)
    }

    fn run(
        cache: &mut HashMap<String, turso_core::Statement>,
        conn: &Arc<turso_core::Connection>,
        sql: &str,
        p: &[Val],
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

impl Sql for TursoSql {
    fn query(&mut self, sql: &str, p: &[Val]) -> DpResult<Vec<Vec<V>>> {
        let (cache, conn) = (&mut self.cache, &self.conn);
        self.plans.note(sql, p, |e, p| {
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
        })?;
        Self::run(cache, conn, sql, p)
    }

    fn batch(&mut self, sql: &str) -> DpResult<()> {
        self.conn
            .execute(sql)
            .map_err(|e| unavailable(format!("{e}: {sql}")))?;
        Ok(())
    }

    fn checkpoint(&mut self) -> DpResult<()> {
        self.conn
            .checkpoint(turso_core::CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .map_err(unavailable)?;
        Ok(())
    }

    fn begin(&mut self) -> DpResult<()> {
        // One writer per space (ADR-027 §4); the space mutex serializes
        // programs, so a plain MVCC transaction suffices.
        self.batch("BEGIN CONCURRENT")
    }

    fn begin_ddl(&mut self) -> DpResult<()> {
        // Turso runs DDL only in an exclusive transaction.
        self.batch("BEGIN")
    }

    fn set_sync(&mut self, fsync: bool) -> DpResult<()> {
        if self.sync != Some(fsync) {
            let v = if fsync { "FULL" } else { "OFF" };
            self.batch(&format!("PRAGMA synchronous = {v}"))?;
            self.sync = Some(fsync);
        }
        Ok(())
    }
}
