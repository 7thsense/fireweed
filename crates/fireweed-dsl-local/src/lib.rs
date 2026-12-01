//! The local executor for Fireweed's data-plane DSL (API-008): one Turso
//! MVCC database per space on local disk, with an optional log shipped to
//! object storage (ADR-027 §4, §Durability).
//!
//! A [`Session`] is an [`Engine`]: `apply_schema` creates a space's tables
//! and indexes from its schema, and `execute` runs a program as one
//! transaction of SQL statements over them, with the PostgreSQL executor's
//! results. The `Engine` methods run on tokio's blocking pool; the
//! same-named inherent methods block the calling thread.
//! [`Session::sweep`] writes back time-driven state and deletes what
//! retention has expired.
//!
//! **One writer per space.** An engine holds a space's files with a file
//! lock and runs its programs one at a time. It keeps open database handles
//! and, with shipping, each space's log state; it keeps no copies of rows,
//! no cached schemas and no loaded queues. Each call reads the space's
//! schema row, checks the program, and runs it.
//!
//! **Time.** The request time is the engine's clock, which never goes back
//! for a space while it is open. A [`Session`] can fix it, as PostgreSQL's
//! `fireweed.now` setting does in tests.
//!
//! **Durability** (ADR-027 §Durability): `fire_and_forget` commits without
//! an fsync; `tracked` after an fsync; `durable` (the default) once the
//! commit's log frames and every earlier one are in object storage. Without
//! [`ship::Shipping`] a `durable` program reaches `tracked`. The response
//! reports the level reached.

#![forbid(unsafe_code)]

mod ddl;
mod err;
mod lower;
mod run;
#[cfg(feature = "s3")]
pub mod s3;
pub mod ship;
mod sql;
mod time;

use std::collections::HashMap;
use std::fs::File;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use fireweed_dsl::check;
use fireweed_dsl::{Applied, Durability, Engine, Error, Program, Response, Result, Schema, Swept};

pub use err::SpaceKey;
#[cfg(feature = "probe")]
pub use sql::ScanProbe;

use err::DataPlaneError;
use run::{Counters, Run};
use sql::{Db, Val};

#[derive(Clone)]
pub struct Config {
    /// Where the spaces' databases go.
    pub dir: PathBuf,
    /// Ships each space's log to object storage, for `durable` commits.
    pub shipping: Option<ship::Shipping>,
    /// Counts statements that read a whole object table (the crate's tests).
    #[cfg(feature = "probe")]
    pub probe: Option<Arc<ScanProbe>>,
}

impl Config {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            shipping: None,
            #[cfg(feature = "probe")]
            probe: None,
        }
    }
}

struct OpenSpace {
    db: Db,
    /// The latest request time used, so the clock never goes back.
    floor: i64,
    shipper: Option<Arc<ship::SpaceShipper>>,
    _lock: File,
}

struct Shared {
    cfg: Config,
    spaces: Mutex<HashMap<SpaceKey, Arc<Mutex<OpenSpace>>>>,
    uploader: OnceLock<ship::Uploader>,
    abandoned: AtomicBool,
}

/// An engine over a directory of spaces.
#[derive(Clone)]
pub struct Local {
    shared: Arc<Shared>,
}

/// A handle on an engine with its own clock setting, like a database
/// session.
#[derive(Clone)]
pub struct Session {
    shared: Arc<Shared>,
    now: Option<i64>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn io(e: std::io::Error) -> Error {
    Error::Unavailable(e.to_string())
}

impl Local {
    pub fn open(cfg: Config) -> Result<Self> {
        std::fs::create_dir_all(&cfg.dir).map_err(io)?;
        Ok(Self {
            shared: Arc::new(Shared {
                cfg,
                spaces: Mutex::new(HashMap::new()),
                uploader: OnceLock::new(),
                abandoned: AtomicBool::new(false),
            }),
        })
    }

    pub fn session(&self) -> Session {
        Session {
            shared: self.shared.clone(),
            now: None,
        }
    }

    /// Abandons the engine in process, as a crash would: nothing more ships,
    /// queued log bytes are dropped, and the spaces' file locks are
    /// released.
    pub fn crash(&self) {
        self.shared.abandoned.store(true, Ordering::Release);
        let spaces: Vec<_> = lock(&self.shared.spaces).drain().map(|(_, v)| v).collect();
        for s in &spaces {
            if let Some(sh) = &lock(s).shipper {
                sh.abandon();
            }
        }
    }

    /// The spaces this engine holds open.
    pub fn open_spaces(&self) -> Vec<SpaceKey> {
        lock(&self.shared.spaces).keys().cloned().collect()
    }

    /// True once a later owner has taken the space over.
    pub fn is_fenced(&self, key: &SpaceKey) -> bool {
        lock(&self.shared.spaces)
            .get(key)
            .is_some_and(|s| lock(s).shipper.as_ref().is_some_and(|sh| sh.is_fenced()))
    }

    /// Opens a space now (restoring it from the log at this engine's epoch
    /// when shipping), rather than on its first request. False if it
    /// doesn't exist.
    pub fn acquire(&self, key: &SpaceKey) -> Result<bool> {
        Ok(self.session().space(key, false)?.is_some())
    }

    pub fn shipper(&self, key: &SpaceKey) -> Option<Arc<ship::SpaceShipper>> {
        lock(&self.shared.spaces)
            .get(key)
            .and_then(|s| lock(s).shipper.clone())
    }

    /// Waits until everything committed has shipped, and closes the spaces.
    pub fn close(&self) -> Result<()> {
        let spaces: Vec<_> = lock(&self.shared.spaces).drain().map(|(_, v)| v).collect();
        for s in spaces {
            if let Some(sh) = &lock(&s).shipper {
                sh.flush()?;
            }
        }
        Ok(())
    }
}

/// What a commit waits on for `durable`: the shipper and the commit index.
type Wait = Option<(Arc<ship::SpaceShipper>, u64)>;

impl Session {
    /// Fixes the request time (`None`: the engine's clock), as PostgreSQL's
    /// `SET fireweed.now` does.
    pub fn set_now(&mut self, at: Option<&str>) -> Result<()> {
        self.now = at.map(lower::timestamp).transpose()?;
        Ok(())
    }

    /// The request time now, as RFC 3339.
    pub fn now_text(&self) -> String {
        time::format(self.now.unwrap_or_else(time::system_now))
    }

    fn path(&self, key: &SpaceKey) -> PathBuf {
        self.shared
            .cfg
            .dir
            .join(ship::hex(&key.tenant))
            .join(ship::hex(&key.space))
    }

    fn now(&self, sp: &mut OpenSpace) -> i64 {
        match self.now {
            Some(t) => t,
            None => {
                let t = time::system_now().max(sp.floor);
                sp.floor = t;
                t
            }
        }
    }

    fn space(&self, key: &SpaceKey, create: bool) -> Result<Option<Arc<Mutex<OpenSpace>>>> {
        if self.shared.abandoned.load(Ordering::Acquire) {
            return Err(Error::Unavailable("the engine was abandoned".into()));
        }
        let mut m = lock(&self.shared.spaces);
        if let Some(s) = m.get(key) {
            return Ok(Some(s.clone()));
        }
        let dir = self.path(key);
        let db_path = dir.join("space.db");
        if !create && !db_path.exists() {
            let remote = match &self.shared.cfg.shipping {
                Some(cfg) => ship::log_exists(cfg, key)?,
                None => false,
            };
            if !remote {
                return Ok(None);
            }
        }
        let s = Arc::new(Mutex::new(self.open_space(key, &dir, &db_path)?));
        m.insert(key.clone(), s.clone());
        Ok(Some(s))
    }

    fn open_space(&self, key: &SpaceKey, dir: &Path, db_path: &Path) -> Result<OpenSpace> {
        std::fs::create_dir_all(dir).map_err(io)?;
        let lock_file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("space.lock"))
            .map_err(io)?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Err(DataPlaneError::SpaceBusy.into()),
            Err(std::fs::TryLockError::Error(e)) => return Err(io(e)),
        }
        let cfg = &self.shared.cfg;
        let open_db = || -> Result<Db> {
            let db = Db::open(
                db_path,
                #[cfg(feature = "probe")]
                cfg.probe.clone(),
            )?;
            Ok(db)
        };
        let Some(ship_cfg) = &cfg.shipping else {
            let mut db = open_db()?;
            for s in ddl::CATALOG {
                db.batch(&if_not_exists(s))?;
            }
            return Ok(OpenSpace {
                db,
                floor: i64::MIN,
                shipper: None,
                _lock: lock_file,
            });
        };
        let uploader = self
            .shared
            .uploader
            .get_or_init(|| ship::Uploader::start(ship_cfg.interval));
        let opened = ship::SpaceShipper::open(ship_cfg, key, db_path, uploader)?;
        let mut db = open_db()?;
        db.batch("PRAGMA mvcc_checkpoint_threshold = -1")?;
        for s in ddl::CATALOG {
            db.batch(&if_not_exists(s))?;
        }
        let mut sp = OpenSpace {
            db,
            floor: i64::MIN,
            shipper: Some(opened.shipper.clone()),
            _lock: lock_file,
        };
        if opened.needs_base || !opened.shipper.matches_local_log()? {
            sp.db.checkpoint()?;
            opened.shipper.after_checkpoint()?;
        } else {
            opened.shipper.after_commit()?;
        }
        Ok(sp)
    }

    /// Before a request: refuses it if the space is fenced, or, for a
    /// write, if shipping is behind.
    fn admit(sp: &OpenSpace, write: bool) -> Result<()> {
        match &sp.shipper {
            Some(sh) if write => Ok(sh.admit()?),
            Some(sh) if sh.is_fenced() => Err(DataPlaneError::InstanceSuperseded.into()),
            _ => Ok(()),
        }
    }

    /// Ships what a commit wrote; returns what `durable` waits on. A replay
    /// waits on the commits before it, which hold the effects it reports.
    fn settle(sp: &mut OpenSpace, replay: bool) -> Result<Wait> {
        let Some(sh) = sp.shipper.clone() else {
            return Ok(None);
        };
        let earlier = sh.watermarks().0;
        let mut n = sh.after_commit()?;
        if sh.checkpoint_due() {
            sp.db.checkpoint()?;
            n = sh.after_checkpoint()?;
        }
        Ok(Some((sh, if replay { earlier } else { n })))
    }

    /// Runs `f` in a transaction on the space, commits, and ships.
    fn transaction<T>(
        &self,
        key: &SpaceKey,
        create: bool,
        write: bool,
        fsync: bool,
        f: impl FnOnce(&mut Db, i64, &mut Counters) -> Result<(T, bool)>,
    ) -> Result<(T, Wait)> {
        let h = self.space(key, create)?.ok_or(Error::SpaceNotFound)?;
        let mut g = lock(&h);
        let sp = &mut *g;
        Self::admit(sp, write)?;
        let now = self.now(sp);
        sp.db.set_sync(fsync)?;
        if create {
            sp.db.begin_ddl()?;
        } else {
            sp.db.begin()?;
        }
        let mut counters = Counters::default();
        let out = f(&mut sp.db, now, &mut counters)
            .and_then(|out| counters.flush(&mut sp.db).map(|()| out))
            .and_then(|out| sp.db.batch("COMMIT").map(|()| out).map_err(Error::from));
        let (out, replay) = match out {
            Ok(x) => x,
            Err(e) => {
                let _ = sp.db.batch("ROLLBACK");
                return Err(e);
            }
        };
        let wait = Self::settle(sp, replay)?;
        Ok((out, wait))
    }

    /// The level a commit reached: waits for shipping when `durable` was
    /// asked for.
    fn reached(asked: Durability, wait: &Wait) -> Result<Durability> {
        match (asked, wait) {
            (Durability::Durable, Some((sh, n))) => match sh.await_durable(*n, Durability::Tracked)
            {
                Ok(()) => Ok(Durability::Durable),
                Err(DataPlaneError::DurabilityPending { reached }) => Ok(reached),
                Err(e) => Err(e.into()),
            },
            (Durability::Durable, None) => Ok(Durability::Tracked),
            (other, _) => Ok(other),
        }
    }

    /// [`Engine::apply_schema`], on the calling thread.
    pub fn blocking_apply_schema(
        &self,
        tenant: &str,
        space: &str,
        schema: &Schema,
        expected: Option<i64>,
    ) -> Result<Applied> {
        check::schema(schema)?;
        let key = SpaceKey::new(tenant, space);
        let doc = serde_json::to_string(schema).expect("schemas serialize");
        let (applied, _) = self.transaction(&key, true, true, true, |db, _, _| {
            let row = db.query_opt("SELECT version, schema_doc FROM fw_space", &[])?;
            let applied = match row {
                None => {
                    if expected.is_some() {
                        return Err(Error::SchemaConflict { current: None });
                    }
                    for s in ddl::create(schema) {
                        db.batch(&s)?;
                    }
                    db.exec(
                        "INSERT INTO fw_space (id, tenant, space, version, schema_doc, horizon) \
                         VALUES (1, ?1, ?2, ?3, ?4, NULL)",
                        &[
                            Val::T(tenant.into()),
                            Val::T(space.into()),
                            Val::I(schema.version),
                            Val::T(doc.clone()),
                        ],
                    )?;
                    Applied {
                        version: schema.version,
                        changed: true,
                    }
                }
                Some(r) => {
                    let old: Schema = serde_json::from_str(r[1].text()?)
                        .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
                    if &old == schema {
                        return Ok((
                            Applied {
                                version: old.version,
                                changed: false,
                            },
                            false,
                        ));
                    }
                    if expected != Some(old.version) {
                        return Err(Error::SchemaConflict {
                            current: Some(old.version),
                        });
                    }
                    check::change(&old, schema)?;
                    for s in ddl::change(&old, schema) {
                        db.batch(&s)?;
                    }
                    db.exec(
                        "UPDATE fw_space SET version = ?1, schema_doc = ?2",
                        &[Val::I(schema.version), Val::T(doc.clone())],
                    )?;
                    Applied {
                        version: schema.version,
                        changed: true,
                    }
                }
            };
            Ok((applied, false))
        })?;
        Ok(applied)
    }

    /// [`Engine::get_schema`], on the calling thread.
    pub fn blocking_get_schema(&self, tenant: &str, space: &str) -> Result<Option<Schema>> {
        let key = SpaceKey::new(tenant, space);
        let Some(h) = self.space(&key, false)? else {
            return Ok(None);
        };
        let mut g = lock(&h);
        Self::admit(&g, false)?;
        match g.db.query_opt("SELECT schema_doc FROM fw_space", &[])? {
            None => Ok(None),
            Some(r) => {
                Ok(Some(serde_json::from_str(r[0].text()?).map_err(|e| {
                    Error::Unavailable(format!("stored schema: {e}"))
                })?))
            }
        }
    }

    /// [`Engine::execute`], on the calling thread: runs a program as one
    /// transaction (API-008 §Transactions).
    pub fn blocking_execute(&self, tenant: &str, space: &str, p: &Program) -> Result<Response> {
        let fp = check::fingerprint(p)?;
        let asked = asked(p);
        let key = SpaceKey::new(tenant, space);
        let write = p.request_id.is_some() || p.statements.iter().any(|s| s.writes());
        let (mut resp, wait) = self.transaction(
            &key,
            false,
            write,
            asked != Durability::FireAndForget,
            |db, now, counters| program(db, now, p, &fp, asked, counters),
        )?;
        resp.durability = Self::reached(asked, &wait)?;
        Ok(resp)
    }

    /// [`Engine::execute_batch`], on the calling thread: runs independent
    /// programs in one space as one transaction with one commit (API-008
    /// §Batches). Each runs under its own savepoint, so one that fails or
    /// rejects leaves the others alone.
    pub fn blocking_execute_batch(
        &self,
        tenant: &str,
        space: &str,
        programs: &[Program],
    ) -> Result<Vec<Result<Response>>> {
        if programs.len() > check::MAX_BATCH {
            return Err(Error::Invalid(format!(
                "a batch has at most {} programs",
                check::MAX_BATCH
            )));
        }
        let key = SpaceKey::new(tenant, space);
        let fsync = programs
            .iter()
            .any(|p| asked(p) != Durability::FireAndForget);
        let (out, wait) = self.transaction(&key, false, true, fsync, |db, now, counters| {
            let mut out = vec![];
            let mut replays = true;
            for p in programs {
                let r = check::fingerprint(p).and_then(|fp| {
                    db.batch("SAVEPOINT open")?;
                    let r = program(db, now, p, &fp, asked(p), counters);
                    let undo = if r.is_ok() {
                        "RELEASE SAVEPOINT open"
                    } else {
                        "ROLLBACK TO SAVEPOINT open; RELEASE SAVEPOINT open"
                    };
                    for s in undo.split("; ") {
                        db.batch(s)?;
                    }
                    r
                });
                replays &= r.as_ref().is_ok_and(|(_, replay)| *replay);
                out.push(r.map(|(resp, _)| resp));
            }
            Ok((out, replays))
        })?;
        out.into_iter()
            .zip(programs)
            .map(|(r, p)| {
                Ok(match r {
                    Ok(mut resp) => Self::reached(asked(p), &wait).map(|d| {
                        resp.durability = d;
                        resp
                    }),
                    Err(e) => Err(e),
                })
            })
            .collect()
    }

    /// Writes back time-driven state and deletes what retention has
    /// expired, at most `batch` rows per object (API-008 §Time). Blocks the
    /// calling thread.
    pub fn sweep(&self, tenant: &str, space: &str, batch: u32) -> Result<Swept> {
        let key = SpaceKey::new(tenant, space);
        let (out, _) = self.transaction(&key, false, true, true, |db, now, counters| {
            let schema = load_schema(db)?.0;
            let mut run = Run {
                db,
                schema: &schema,
                now,
                counters,
            };
            Ok((run.sweep(batch as i64, schema.request_retention.0)?, false))
        })?;
        Ok(out)
    }

    /// A request's stored response record, as JSON text (the crate's tests).
    #[cfg(feature = "probe")]
    pub fn stored_response(
        &self,
        tenant: &str,
        space: &str,
        request_id: &str,
    ) -> Result<Option<String>> {
        let key = SpaceKey::new(tenant, space);
        let Some(h) = self.space(&key, false)? else {
            return Ok(None);
        };
        let mut g = lock(&h);
        let r = g.db.query_opt(
            "SELECT response FROM fw_requests WHERE request_id = ?1",
            &[Val::T(request_id.into())],
        )?;
        Ok(r.and_then(|r| r[0].opt_text().ok().flatten().map(str::to_owned)))
    }
}

/// Runs a session call on tokio's blocking pool.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Unavailable(format!("executor task: {e}")))?
}

/// Each call runs the blocking method of the same name on tokio's blocking
/// pool, so it needs a tokio runtime.
impl Engine for Session {
    fn apply_schema(
        &mut self,
        tenant: &str,
        space: &str,
        schema: &Schema,
        expected: Option<i64>,
    ) -> impl Future<Output = Result<Applied>> + Send {
        let (s, t, sp, schema) = (
            self.clone(),
            tenant.to_owned(),
            space.to_owned(),
            schema.clone(),
        );
        blocking(move || s.blocking_apply_schema(&t, &sp, &schema, expected))
    }

    fn get_schema(
        &mut self,
        tenant: &str,
        space: &str,
    ) -> impl Future<Output = Result<Option<Schema>>> + Send {
        let (s, t, sp) = (self.clone(), tenant.to_owned(), space.to_owned());
        blocking(move || s.blocking_get_schema(&t, &sp))
    }

    fn execute(
        &mut self,
        tenant: &str,
        space: &str,
        program: &Program,
    ) -> impl Future<Output = Result<Response>> + Send {
        let (s, t, sp, p) = (
            self.clone(),
            tenant.to_owned(),
            space.to_owned(),
            program.clone(),
        );
        blocking(move || s.blocking_execute(&t, &sp, &p))
    }

    fn execute_batch(
        &mut self,
        tenant: &str,
        space: &str,
        programs: &[Program],
    ) -> impl Future<Output = Result<Vec<Result<Response>>>> + Send {
        let (s, t, sp, ps) = (
            self.clone(),
            tenant.to_owned(),
            space.to_owned(),
            programs.to_vec(),
        );
        blocking(move || s.blocking_execute_batch(&t, &sp, &ps))
    }
}

/// `CREATE TABLE` / `CREATE INDEX` with `IF NOT EXISTS`, so opening a space
/// can create its catalog every time.
fn if_not_exists(s: &str) -> String {
    s.replacen("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1)
        .replacen("CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ", 1)
}

/// The level a program asks for; `durable` by default (API-008
/// §Durability).
fn asked(p: &Program) -> Durability {
    p.durability.unwrap_or(Durability::Durable)
}

/// The space's schema and request horizon.
fn load_schema(db: &mut Db) -> Result<(Schema, Option<i64>)> {
    let row = db
        .query_opt("SELECT schema_doc, horizon FROM fw_space", &[])?
        .ok_or(Error::SpaceNotFound)?;
    let schema = serde_json::from_str(row[0].text()?)
        .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
    Ok((schema, row[1].opt_int()?))
}

/// Runs one program inside the open transaction. Returns its response and
/// whether it was a replay. A rejection rolls back its statements but keeps
/// the request record (API-008 §Transactions).
fn program(
    db: &mut Db,
    now: i64,
    p: &Program,
    fp: &str,
    asked: Durability,
    counters: &mut Counters,
) -> Result<(Response, bool)> {
    let (schema, horizon) = load_schema(db)?;
    let mut recorded: Option<(String, Option<String>)> = None;
    if let (Some(rid), Some(issued)) = (&p.request_id, &p.issued_at) {
        let issued = lower::timestamp(issued)?;
        if issued > now + 300_000_000 {
            return Err(Error::Invalid(
                "issued_at is more than 5 minutes ahead of the clock".into(),
            ));
        }
        let retention = schema.request_retention.0.saturating_mul(1000);
        if issued < horizon.unwrap_or(i64::MIN).max(now - retention) {
            return Err(Error::RequestExpired);
        }
        let fresh = db.query(
            "INSERT INTO fw_requests (request_id, fingerprint, response, issued_at) \
             VALUES (?1, ?2, NULL, ?3) ON CONFLICT (request_id) DO NOTHING RETURNING 1",
            &[Val::T(rid.clone()), Val::T(fp.into()), Val::I(issued)],
        )?;
        if fresh.is_empty() {
            let r = db
                .query_opt(
                    "SELECT fingerprint, response FROM fw_requests WHERE request_id = ?1",
                    &[Val::T(rid.clone())],
                )?
                .ok_or_else(|| Error::Unavailable("request record vanished".into()))?;
            recorded = Some((r[0].text()?.to_owned(), r[1].opt_text()?.map(str::to_owned)));
        }
    }
    let r = check::resolve(&schema, p)?;
    if let Some((rfp, resp)) = recorded {
        if rfp != fp {
            return Err(Error::RequestIdConflict);
        }
        let mut resp: Response = serde_json::from_str(resp.as_deref().unwrap_or("null"))
            .map_err(|e| Error::Unavailable(format!("stored response: {e}")))?;
        Run {
            db,
            schema: &schema,
            now,
            counters,
        }
        .rehydrate_claims(&r, &mut resp)?;
        resp.replayed = true;
        return Ok((resp, true));
    }
    db.batch("SAVEPOINT program")?;
    let mut results = fireweed_dsl::exec::Results::default();
    {
        let mut run = Run {
            db: &mut *db,
            schema: &schema,
            now,
            counters: &mut *counters,
        };
        for st in &r.statements {
            if !results.push(run.statement(st)?) {
                break;
            }
        }
    }
    if results.is_rejected() {
        db.batch("ROLLBACK TO SAVEPOINT program")?;
    }
    db.batch("RELEASE SAVEPOINT program")?;
    let resp = results.response(p.request_id.clone(), asked);
    if let Some(rid) = &p.request_id {
        // Claims are recorded as ids and tokens; a replay re-reads the items.
        let rec = fireweed_dsl::exec::compact_claims(&r, &resp);
        db.exec(
            "UPDATE fw_requests SET response = ?1 WHERE request_id = ?2",
            &[
                Val::T(serde_json::to_string(&rec).expect("responses serialize")),
                Val::T(rid.clone()),
            ],
        )?;
    }
    Ok((resp, false))
}
