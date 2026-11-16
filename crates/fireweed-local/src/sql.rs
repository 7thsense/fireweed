//! The two storage arms behind one small SQL interface: Turso MVCC (the
//! engine) and SQLite in WAL mode (the comparison arm, Turso-queue plan
//! §3.7). Statements are prepared once per connection and cached.

use std::collections::HashMap;
use std::num::NonZero;
use std::path::Path;
use std::sync::Arc;

use fireweed_interface::{DataPlaneError, DpResult};

/// A bound parameter.
#[derive(Clone, Debug)]
pub enum P<'a> {
    I(i64),
    T(&'a str),
}

/// A result column.
#[derive(Clone, Debug, PartialEq)]
pub enum V {
    Null,
    I(i64),
    T(String),
}

impl V {
    pub fn int(&self) -> DpResult<i64> {
        match self {
            V::I(i) => Ok(*i),
            other => Err(corrupt(format!("expected an integer, got {other:?}"))),
        }
    }
    pub fn text(&self) -> DpResult<&str> {
        match self {
            V::T(s) => Ok(s),
            other => Err(corrupt(format!("expected text, got {other:?}"))),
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

pub trait Sql: Send {
    fn exec(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<()>;
    fn query(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<Vec<Vec<V>>>;
    /// Starts a write transaction.
    fn begin(&mut self) -> DpResult<()>;
    /// Sets whether commits fsync (`Tracked`) or not (`FireAndForget`).
    /// Called outside a transaction.
    fn set_sync(&mut self, fsync: bool) -> DpResult<()>;

    /// Runs a `TRUNCATE` checkpoint (Turso MVCC only), outside a
    /// transaction.
    fn checkpoint(&mut self) -> DpResult<()> {
        Err(DataPlaneError::Internal(
            "checkpoint is a Turso MVCC operation".into(),
        ))
    }

    fn query_opt(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<Option<Vec<V>>> {
        Ok(self.query(sql, p)?.into_iter().next())
    }
}

pub fn open(backend: Backend, path: &Path) -> DpResult<Box<dyn Sql>> {
    match backend {
        Backend::Sqlite => Ok(Box::new(SqliteSql::open(path)?)),
        Backend::TursoMvcc => Ok(Box::new(TursoSql::open(path, None)?)),
    }
}

// ---------- SQLite ----------

pub struct SqliteSql {
    conn: rusqlite::Connection,
    sync: Option<bool>,
}

impl SqliteSql {
    pub fn open(path: &Path) -> DpResult<Self> {
        let conn = rusqlite::Connection::open(path).map_err(unavailable)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
            .map_err(unavailable)?;
        conn.set_prepared_statement_cache_capacity(64);
        Ok(Self {
            conn,
            sync: Some(true),
        })
    }

    fn bind(st: &mut rusqlite::CachedStatement<'_>, p: &[P<'_>]) -> DpResult<()> {
        for (i, v) in p.iter().enumerate() {
            match v {
                P::I(x) => st.raw_bind_parameter(i + 1, x),
                P::T(x) => st.raw_bind_parameter(i + 1, x),
            }
            .map_err(unavailable)?;
        }
        Ok(())
    }
}

impl Sql for SqliteSql {
    fn exec(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<()> {
        let mut st = self.conn.prepare_cached(sql).map_err(unavailable)?;
        Self::bind(&mut st, p)?;
        st.raw_execute().map_err(unavailable)?;
        Ok(())
    }

    fn query(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<Vec<Vec<V>>> {
        let mut st = self.conn.prepare_cached(sql).map_err(unavailable)?;
        Self::bind(&mut st, p)?;
        let n = st.column_count();
        let mut rows = st.raw_query();
        let mut out = vec![];
        while let Some(r) = rows.next().map_err(unavailable)? {
            let mut row = Vec::with_capacity(n);
            for i in 0..n {
                use rusqlite::types::ValueRef;
                row.push(match r.get_ref(i).map_err(unavailable)? {
                    ValueRef::Null => V::Null,
                    ValueRef::Integer(x) => V::I(x),
                    ValueRef::Text(t) => V::T(String::from_utf8_lossy(t).into_owned()),
                    other => return Err(corrupt(format!("unexpected column {other:?}"))),
                });
            }
            out.push(row);
        }
        Ok(out)
    }

    fn begin(&mut self) -> DpResult<()> {
        self.exec("BEGIN IMMEDIATE", &[])
    }

    fn set_sync(&mut self, fsync: bool) -> DpResult<()> {
        if self.sync != Some(fsync) {
            let v = if fsync { "FULL" } else { "OFF" };
            self.conn
                .execute_batch(&format!("PRAGMA synchronous={v}"))
                .map_err(unavailable)?;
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
}

// SAFETY: a `TursoSql` is only used under its space's mutex, by one thread
// at a time, and never shares its connection or statements with another
// owner. turso_core's connection uses interior mutability without `Sync`
// bounds but has no thread affinity.
unsafe impl Send for TursoSql {}

impl TursoSql {
    /// Opens (creating if needed) a Turso database in MVCC mode, optionally
    /// with a custom `DurableStorage` for the logical log.
    pub fn open(
        path: &Path,
        durable: Option<Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>>,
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
        };
        s.set_sync(true)?;
        Ok(s)
    }

    fn run(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<Vec<Vec<V>>> {
        if !self.cache.contains_key(sql) {
            let st = self
                .conn
                .prepare(sql)
                .map_err(|e| unavailable(format!("prepare {sql}: {e}")))?;
            self.cache.insert(sql.to_owned(), st);
        }
        let st = self.cache.get_mut(sql).expect("cached");
        st.reset().map_err(unavailable)?;
        for (i, v) in p.iter().enumerate() {
            let val = match v {
                P::I(x) => turso_core::Value::from_i64(*x),
                P::T(x) => turso_core::Value::build_text(x.to_string()),
            };
            st.bind_at(NonZero::new(i + 1).expect("1-based"), val)
                .map_err(unavailable)?;
        }
        let rows = st
            .run_collect_rows()
            .map_err(|e| unavailable(format!("{sql}: {e}")));
        // Leave the statement idle so it holds no read snapshot.
        let _ = st.reset();
        let rows = rows?;
        rows.into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|v| match v {
                        turso_core::Value::Null => Ok(V::Null),
                        turso_core::Value::Text(t) => Ok(V::T(t.as_str().to_owned())),
                        other => other
                            .as_int()
                            .map(V::I)
                            .ok_or_else(|| corrupt(format!("unexpected column {other:?}"))),
                    })
                    .collect()
            })
            .collect()
    }
}

impl Sql for TursoSql {
    fn exec(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<()> {
        self.run(sql, p).map(|_| ())
    }

    fn query(&mut self, sql: &str, p: &[P<'_>]) -> DpResult<Vec<Vec<V>>> {
        self.run(sql, p)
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
        // One writer per space (API-006 §Local engine rule 1); the space
        // mutex serializes writes, so a plain MVCC transaction suffices.
        self.exec("BEGIN CONCURRENT", &[])
    }

    fn set_sync(&mut self, fsync: bool) -> DpResult<()> {
        if self.sync != Some(fsync) {
            let v = if fsync { "FULL" } else { "OFF" };
            self.conn
                .execute(format!("PRAGMA synchronous = {v}"))
                .map_err(unavailable)?;
            self.sync = Some(fsync);
        }
        Ok(())
    }
}
