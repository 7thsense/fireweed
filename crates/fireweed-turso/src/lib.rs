#![forbid(unsafe_code)]

mod contain;
mod ddl;
mod err;
mod executor;
mod lane;
mod lower;
#[cfg(test)]
mod open_test;
#[cfg(test)]
mod panic_test;
mod record;
#[cfg(test)]
mod revision_test;
mod run;
#[cfg(feature = "s3")]
pub mod s3;
mod scope;
pub mod ship;
mod sql;
#[cfg(feature = "telemetry")]
mod telemetry;
#[cfg(all(test, feature = "telemetry"))]
#[path = "../tests/support/telemetry.rs"]
mod telemetry_test;
#[cfg(test)]
mod upgrade_test;

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use fireweed_dsl::exec::{TxPages, pending_revision, plan_pages};
use fireweed_dsl::time::Clock;
use fireweed_dsl::{
    Applied, Durability, Error, MaxAttempts, Program, QueueAddress, Response, Result, Retired,
    Schema, Swept,
};
use fireweed_dsl::{check, time};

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

const PASSIVE_CHECKPOINT_BYTES: u64 = 4 << 20;

const LOCAL_TRUNCATE_BYTES: u64 = 32 << 20;

const PREFLUSH_MIN_BYTES: u64 = 512 << 10;

struct CheckpointerQueue {
    jobs: VecDeque<sql::PassiveCheckpoint>,
    closed: bool,
}

struct Checkpointer {
    q: Arc<(Mutex<CheckpointerQueue>, Condvar)>,
}

impl Checkpointer {
    fn start() -> Self {
        let threads = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(2, 8));
        let q = Arc::new((
            Mutex::new(CheckpointerQueue {
                jobs: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        for i in 0..threads {
            let q = q.clone();
            std::thread::Builder::new()
                .name(format!("fireweed-turso-ckpt-{i}"))
                .spawn(move || {
                    loop {
                        let job = {
                            let (m, cv) = &*q;
                            let mut g = m.lock().unwrap_or_else(|p| p.into_inner());
                            loop {
                                if let Some(j) = g.jobs.pop_front() {
                                    break Some(j);
                                }
                                if g.closed {
                                    break None;
                                }
                                g = cv.wait(g).unwrap_or_else(|p| p.into_inner());
                            }
                        };
                        match job {
                            Some(j) => {
                                let _ = catch_unwind(AssertUnwindSafe(|| j.run()));
                            }
                            None => return,
                        }
                    }
                })
                .expect("spawn a checkpointer");
        }
        Self { q }
    }

    fn submit(&self, job: sql::PassiveCheckpoint) {
        let (m, cv) = &*self.q;
        let mut g = m.lock().unwrap_or_else(|p| p.into_inner());
        if !g.closed {
            g.jobs.push_back(job);
            cv.notify_one();
        }
    }
}

impl Drop for Checkpointer {
    fn drop(&mut self) {
        let (m, cv) = &*self.q;
        let mut g = m.lock().unwrap_or_else(|p| p.into_inner());
        g.closed = true;
        g.jobs.clear();
        cv.notify_all();
    }
}

struct OpenSpace {
    db: Option<Db>,
    floor: i64,
    shipper: Option<Arc<ship::SpaceShipper>>,
    released: bool,
    schema: Option<(i64, Arc<Schema>)>,
    last_passive_off: u64,
    passive_pre_flushed: bool,
    #[cfg(feature = "probe")]
    last_sync: Option<bool>,
    lock: Option<File>,
}

impl OpenSpace {
    fn db(&mut self) -> &mut Db {
        self.db.as_mut().expect("the space's database is open")
    }

    fn close_db(&mut self) {
        self.schema = None;
        let db = self.db.take();
        let _ = catch_unwind(AssertUnwindSafe(|| drop(db)));
    }

    fn roll_back(&mut self) {
        let r = catch_unwind(AssertUnwindSafe(|| self.db().rollback()));
        if !matches!(r, Ok(Ok(()))) {
            self.close_db();
        }
    }
}

#[derive(Default)]
struct GrantSlot {
    epoch: Option<u64>,
    generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GrantToken {
    epoch: Option<u64>,
    generation: u64,
}

struct GrantRef<'a> {
    shared: &'a Shared,
    key: &'a SpaceKey,
    slot: Option<Arc<Mutex<GrantSlot>>>,
}

impl GrantRef<'_> {
    fn lock(&self) -> std::sync::MutexGuard<'_, GrantSlot> {
        lock(self.slot.as_ref().expect("a grant until drop"))
    }
}

impl Drop for GrantRef<'_> {
    fn drop(&mut self) {
        let mut grants = lock(&self.shared.grants);
        self.slot = None;
        let idle = grants
            .get_mut(self.key)
            .and_then(Arc::get_mut)
            .is_some_and(|slot| {
                let slot = slot.get_mut().unwrap_or_else(|p| p.into_inner());
                slot.epoch.is_none()
            });
        if idle {
            grants.remove(self.key);
        }
    }
}

struct OpenGuard {
    lock: Mutex<()>,
    users: std::sync::atomic::AtomicUsize,
}

impl OpenGuard {
    fn new() -> Self {
        Self {
            lock: Mutex::new(()),
            users: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

struct Opening<'a> {
    shared: &'a Shared,
    key: &'a SpaceKey,
    guard: Arc<OpenGuard>,
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        let mut guards = lock(&self.shared.opening);
        if self.guard.users.fetch_sub(1, Ordering::Relaxed) == 1 {
            guards.remove(self.key);
        }
    }
}

struct Shared {
    cfg: Config,
    spaces: Mutex<HashMap<SpaceKey, Arc<Mutex<OpenSpace>>>>,
    grants: Mutex<HashMap<SpaceKey, Arc<Mutex<GrantSlot>>>>,
    lanes: Mutex<HashMap<SpaceKey, Arc<lane::Lane>>>,
    opening: Mutex<HashMap<SpaceKey, Arc<OpenGuard>>>,
    #[cfg(test)]
    open_hook: Mutex<HashMap<SpaceKey, Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    guard_hook: Mutex<HashMap<SpaceKey, Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    prepared_hook: Mutex<HashMap<SpaceKey, Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    fenced_hook: Mutex<HashMap<SpaceKey, Arc<dyn Fn() + Send + Sync>>>,
    uploader: OnceLock<ship::Uploader>,
    checkpointer: OnceLock<Checkpointer>,
    stopped: AtomicBool,
    shutdown: Mutex<()>,
}

/// An engine over a directory of spaces.
#[derive(Clone)]
pub struct TursoExecutor {
    shared: Arc<Shared>,
    clock: Option<Clock>,
}

/// A handle on an engine with its own clock setting, like a database
/// session.
#[derive(Clone)]
pub struct Session {
    shared: Arc<Shared>,
    now: Option<i64>,
    clock: Option<Clock>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn io(e: std::io::Error) -> Error {
    Error::Unavailable(e.to_string())
}

fn finish_release_space(h: Arc<Mutex<OpenSpace>>) -> Result<()> {
    let mut sp = lock(&h);
    sp.released = true;
    let shipped = if let Some(sh) = sp.shipper.clone() {
        let shipped = sh.flush();
        sh.release();
        shipped
    } else {
        Ok(())
    };
    sp.close_db();
    sp.lock = None;
    Ok(shipped?)
}

impl Shared {
    fn grant<'a>(&'a self, key: &'a SpaceKey) -> GrantRef<'a> {
        let slot = lock(&self.grants).entry(key.clone()).or_default().clone();
        GrantRef {
            shared: self,
            key,
            slot: Some(slot),
        }
    }

    fn effective_epoch(&self, slot: &GrantSlot) -> Result<Option<u64>> {
        match &self.cfg.shipping {
            None => Ok(None),
            Some(sh) => match slot.epoch {
                Some(e) => Ok(Some(e)),
                None => match sh.ownership {
                    ship::Ownership::All(e) => Ok(Some(e)),
                    ship::Ownership::Granted => Err(DataPlaneError::NotGranted.into()),
                },
            },
        }
    }

    fn capture_grant<'a>(&'a self, key: &'a SpaceKey) -> Result<(GrantRef<'a>, GrantToken)> {
        let grant = self.grant(key);
        let token = {
            let g = grant.lock();
            self.check_running()?;
            GrantToken {
                epoch: self.effective_epoch(&g)?,
                generation: g.generation,
            }
        };
        Ok((grant, token))
    }

    fn check_running(&self) -> Result<()> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(Error::Unavailable("the engine is shut down".into()));
        }
        Ok(())
    }

    fn check_grant(&self, slot: &GrantSlot, token: GrantToken) -> Result<()> {
        self.check_running()?;
        if slot.generation != token.generation
            || !self.effective_epoch(slot).is_ok_and(|e| e == token.epoch)
        {
            return Err(DataPlaneError::NotGranted.into());
        }
        Ok(())
    }

    fn stop_opening(&self) {
        let guards: Vec<_> = {
            let opening = lock(&self.opening);
            self.stopped.store(true, Ordering::Release);
            opening.values().cloned().collect()
        };
        for guard in guards {
            drop(lock(&guard.lock));
        }
    }
}

impl TursoExecutor {
    pub fn open(cfg: Config) -> Result<Self> {
        std::fs::create_dir_all(&cfg.dir).map_err(io)?;
        Ok(Self {
            shared: Arc::new(Shared {
                cfg,
                spaces: Mutex::new(HashMap::new()),
                grants: Mutex::new(HashMap::new()),
                lanes: Mutex::new(HashMap::new()),
                opening: Mutex::new(HashMap::new()),
                #[cfg(test)]
                open_hook: Mutex::new(HashMap::new()),
                #[cfg(test)]
                guard_hook: Mutex::new(HashMap::new()),
                #[cfg(test)]
                prepared_hook: Mutex::new(HashMap::new()),
                #[cfg(test)]
                fenced_hook: Mutex::new(HashMap::new()),
                uploader: OnceLock::new(),
                checkpointer: OnceLock::new(),
                stopped: AtomicBool::new(false),
                shutdown: Mutex::new(()),
            }),
            clock: None,
        })
    }

    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = Some(clock);
        self
    }

    pub fn session(&self) -> Session {
        Session {
            shared: self.shared.clone(),
            now: None,
            clock: self.clock.clone(),
        }
    }

    pub fn crash(&self) {
        let _shutdown = lock(&self.shared.shutdown);
        self.shared.stop_opening();
        let spaces: Vec<_> = lock(&self.shared.spaces).drain().map(|(_, v)| v).collect();
        for s in &spaces {
            let mut sp = lock(s);
            if let Some(sh) = &sp.shipper {
                sh.abandon();
            }
            sp.close_db();
            sp.lock = None;
        }
    }

    /// The spaces this engine holds open.
    pub fn open_spaces(&self) -> Vec<SpaceKey> {
        lock(&self.shared.spaces).keys().cloned().collect()
    }

    /// True once a later owner has taken the space over.
    pub fn is_fenced(&self, key: &SpaceKey) -> bool {
        self.shipper(key).is_some_and(|sh| sh.is_fenced())
    }

    pub fn acquire(&self, key: &SpaceKey, epoch: u64) -> Result<bool> {
        check::space_ids(&key.tenant, &key.space)?;
        if self.shared.cfg.shipping.is_some() {
            let grant = self.shared.grant(key);
            let to_release = {
                let mut g = grant.lock();
                self.shared.check_running()?;
                let old = self.shared.effective_epoch(&g).ok().flatten();
                g.epoch = Some(epoch);
                if old != Some(epoch) {
                    g.generation += 1;
                    lock(&self.shared.spaces).remove(key)
                } else {
                    None
                }
            };
            if let Some(h) = to_release {
                lock(&self.shared.lanes).remove(key);
                let _ = finish_release_space(h);
            }
        }
        Ok(self.session().space(key, false)?.is_some())
    }

    pub fn release(&self, key: &SpaceKey) -> Result<()> {
        check::space_ids(&key.tenant, &key.space)?;
        let grant = self.shared.grant(key);
        let h = {
            let mut g = grant.lock();
            g.generation += 1;
            g.epoch = None;
            lock(&self.shared.spaces).remove(key)
        };
        lock(&self.shared.lanes).remove(key);
        match h {
            Some(h) => finish_release_space(h),
            None => Ok(()),
        }
    }

    pub fn shipper(&self, key: &SpaceKey) -> Option<Arc<ship::SpaceShipper>> {
        let held = lock(&self.shared.spaces).get(key).cloned()?;
        lock(&held).shipper.clone()
    }

    /// Waits until everything committed has shipped, and closes the spaces.
    pub fn close(&self) -> Result<()> {
        let _shutdown = lock(&self.shared.shutdown);
        self.shared.stop_opening();
        let spaces: Vec<_> = lock(&self.shared.spaces).drain().map(|(_, v)| v).collect();
        let mut first_err = None;
        for s in spaces {
            let mut sp = lock(&s);
            sp.released = true;
            if let Some(sh) = sp.shipper.clone() {
                if let Err(e) = sh.flush()
                    && first_err.is_none()
                {
                    first_err = Some(e);
                }
                sh.release();
            }
            sp.close_db();
            sp.lock = None;
        }
        match first_err {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }
}

type Wait = Option<(Arc<ship::SpaceShipper>, u64)>;

macro_rules! with_completion {
    ($start:ident, $finish:ident $(, $field:expr)*; $body:block) => {{
        #[cfg(feature = "telemetry")]
        {
            let start = telemetry::$start();
            let run = || $body;
            let result = run();
            telemetry::$finish(start, $($field,)* &result);
            result
        }
        #[cfg(not(feature = "telemetry"))]
        $body
    }};
}

impl Session {
    /// Fixes the request time, as PostgreSQL's `SET fireweed.now` does.
    /// Pass `None` to return to the executor's clock.
    pub fn set_now(&mut self, at: Option<&str>) -> Result<()> {
        self.now = at.map(lower::timestamp).transpose()?;
        Ok(())
    }

    pub fn now_text(&self) -> String {
        match (&self.now, &self.clock) {
            (None, Some(clock)) => {
                let at = clock();
                lower::timestamp(&at).map(time::format).unwrap_or(at)
            }
            _ => time::format(self.now.unwrap_or_else(system_now)),
        }
    }

    fn path(&self, key: &SpaceKey) -> PathBuf {
        self.shared
            .cfg
            .dir
            .join(ship::hex(&key.tenant))
            .join(ship::hex(&key.space))
    }

    fn now(&self, sp: &mut OpenSpace) -> Result<i64> {
        let t = self.clock_at_least(sp.floor)?;
        if self.now.is_none() && self.clock.is_none() {
            sp.floor = t;
        }
        Ok(t)
    }

    fn clock_at_least(&self, floor: i64) -> Result<i64> {
        match (self.now, &self.clock) {
            (Some(t), _) => Ok(t),
            (None, Some(clock)) => lower::timestamp(&clock()),
            (None, None) => Ok(system_now().max(floor)),
        }
    }

    fn space(&self, key: &SpaceKey, create: bool) -> Result<Option<Arc<Mutex<OpenSpace>>>> {
        self.shared.check_running()?;
        if let Some(s) = lock(&self.shared.spaces).get(key) {
            return Ok(Some(s.clone()));
        }
        let opening = {
            let mut guards = lock(&self.shared.opening);
            self.shared.check_running()?;
            let guard = guards
                .entry(key.clone())
                .or_insert_with(|| Arc::new(OpenGuard::new()))
                .clone();
            guard.users.fetch_add(1, Ordering::Relaxed);
            Opening {
                shared: &self.shared,
                key,
                guard,
            }
        };
        #[cfg(test)]
        {
            let hook = lock(&self.shared.guard_hook).get(key).cloned();
            if let Some(hook) = hook {
                hook();
            }
        }
        self.open_under_guard(key, create, &opening.guard)
    }

    fn open_under_guard(
        &self,
        key: &SpaceKey,
        create: bool,
        guard: &Arc<OpenGuard>,
    ) -> Result<Option<Arc<Mutex<OpenSpace>>>> {
        let _guard = lock(&guard.lock);
        self.shared.check_running()?;
        if let Some(s) = lock(&self.shared.spaces).get(key) {
            return Ok(Some(s.clone()));
        }
        let (grant, token) = self.shared.capture_grant(key)?;
        self.open_granted(key, create, token, &grant)
    }

    fn open_granted(
        &self,
        key: &SpaceKey,
        create: bool,
        token: GrantToken,
        grant: &GrantRef<'_>,
    ) -> Result<Option<Arc<Mutex<OpenSpace>>>> {
        let dir = self.path(key);
        let db_path = dir.join("space.db");
        if !create && !db_path.exists() {
            let remote = match &self.shared.cfg.shipping {
                Some(cfg) => ship::has_remote_data(cfg, key)?,
                None => false,
            };
            if !remote {
                return Ok(None);
            }
        }
        let s = self.open_space(key, &dir, &db_path, token, grant)?;
        Ok(Some(s))
    }

    fn open_space(
        &self,
        key: &SpaceKey,
        dir: &Path,
        db_path: &Path,
        token: GrantToken,
        grant: &GrantRef<'_>,
    ) -> Result<Arc<Mutex<OpenSpace>>> {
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
        #[cfg(test)]
        {
            let hook = lock(&self.shared.open_hook).get(key).cloned();
            if let Some(hook) = hook {
                hook();
            }
        }
        self.shared.check_grant(&grant.lock(), token)?;
        let Some(ship_cfg) = self.shared.cfg.shipping.as_ref() else {
            let db = self.open_local_db(db_path, true)?;
            let g = grant.lock();
            self.shared.check_grant(&g, token)?;
            let s = Arc::new(Mutex::new(OpenSpace {
                db: Some(db),
                floor: i64::MIN,
                shipper: None,
                released: false,
                schema: None,
                last_passive_off: 0,
                passive_pre_flushed: false,
                #[cfg(feature = "probe")]
                last_sync: None,
                lock: Some(lock_file),
            }));
            lock(&self.shared.spaces).insert(key.clone(), s.clone());
            return Ok(s);
        };
        let uploader = self
            .shared
            .uploader
            .get_or_init(|| ship::Uploader::start(ship_cfg.upload_threads));
        let epoch = token.epoch.expect("an epoch whenever the engine ships");
        for _ in 0..16 {
            let prepared = ship::SpaceShipper::prepare(ship_cfg, epoch, key, db_path, uploader)?;
            #[cfg(test)]
            {
                let hook = lock(&self.shared.prepared_hook).get(key).cloned();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let opened = {
                let g = grant.lock();
                self.shared.check_grant(&g, token)?;
                prepared.take_over()?
            };
            let Some(opened) = opened else {
                continue;
            };
            #[cfg(test)]
            {
                let hook = lock(&self.shared.fenced_hook).get(key).cloned();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let mut db = self.open_local_db(db_path, false)?;
            let g = grant.lock();
            self.shared.check_grant(&g, token)?;
            if let Err(e) = Self::start_log(&opened, &mut db) {
                opened.shipper.abandon();
                return Err(e);
            }
            let s = Arc::new(Mutex::new(OpenSpace {
                db: Some(db),
                floor: i64::MIN,
                shipper: Some(opened.shipper),
                released: false,
                schema: None,
                last_passive_off: 0,
                passive_pre_flushed: false,
                #[cfg(feature = "probe")]
                last_sync: None,
                lock: Some(lock_file),
            }));
            lock(&self.shared.spaces).insert(key.clone(), s.clone());
            return Ok(s);
        }
        Err(DataPlaneError::SpaceBusy.into())
    }

    fn start_log(opened: &ship::Opened, db: &mut Db) -> Result<()> {
        if opened.needs_base || opened.took_over || !opened.shipper.matches_local_log()? {
            shipped_truncate_checkpoint(
                || opened.shipper.before_checkpoint(),
                || db.checkpoint(),
                || opened.shipper.after_base_checkpoint(),
            )?;
        } else {
            opened.shipper.after_commit()?;
        }
        Ok(())
    }

    fn open_local_db(&self, db_path: &Path, allow_truncate: bool) -> Result<Db> {
        let mut db = Db::open(
            db_path,
            #[cfg(feature = "probe")]
            self.shared.cfg.probe.clone(),
        )?;
        db.set_allow_truncate(allow_truncate);
        for s in ddl::CATALOG {
            db.batch(&ddl::if_not_exists(s))?;
        }
        upgrade_layout(&mut db)?;
        Ok(db)
    }

    fn open_db(
        &self,
        key: &SpaceKey,
        db_path: &Path,
        epoch: Option<u64>,
    ) -> Result<(Db, Option<Arc<ship::SpaceShipper>>)> {
        let Some(ship_cfg) = &self.shared.cfg.shipping else {
            let db = self.open_local_db(db_path, true)?;
            return Ok((db, None));
        };
        let uploader = self
            .shared
            .uploader
            .get_or_init(|| ship::Uploader::start(ship_cfg.upload_threads));
        let epoch = epoch.expect("an epoch whenever the engine ships");
        let opened = ship::SpaceShipper::open(ship_cfg, epoch, key, db_path, uploader)?;
        let mut db = self.open_local_db(db_path, false)?;
        if opened.needs_base || !opened.shipper.matches_local_log()? {
            shipped_truncate_checkpoint(
                || opened.shipper.before_checkpoint(),
                || db.checkpoint(),
                || opened.shipper.after_checkpoint(),
            )?;
        } else {
            opened.shipper.after_commit()?;
        }
        Ok((db, Some(opened.shipper)))
    }

    fn ready(&self, key: &SpaceKey, sp: &mut OpenSpace, write: bool) -> Result<()> {
        Self::admit(sp, write)?;
        if sp.db.as_ref().is_some_and(Db::interrupted) {
            sp.close_db();
        }
        if sp.db.is_some() {
            return Ok(());
        }
        self.shared.check_running()?;
        if let Some(sh) = &sp.shipper {
            sh.flush()?;
        }
        let epoch = sp.shipper.as_ref().map(|sh| sh.epoch());
        let (db, shipper) = self.open_db(key, &self.path(key).join("space.db"), epoch)?;
        sp.db = Some(db);
        sp.shipper = shipper;
        sp.last_passive_off = 0;
        sp.passive_pre_flushed = false;
        Ok(())
    }

    fn admit(sp: &OpenSpace, write: bool) -> Result<()> {
        if sp.released {
            return Err(DataPlaneError::NotGranted.into());
        }
        match &sp.shipper {
            Some(sh) if write => Ok(sh.admit()?),
            Some(sh) if sh.is_fenced() => Err(DataPlaneError::InstanceSuperseded.into()),
            _ => Ok(()),
        }
    }

    fn checkpointer(&self) -> &Checkpointer {
        self.shared.checkpointer.get_or_init(Checkpointer::start)
    }

    fn settle(sp: &mut OpenSpace, replay: bool) -> Result<Wait> {
        let Some(sh) = sp.shipper.clone() else {
            return Ok(None);
        };
        let earlier = sh.watermarks().0;
        let n = sh.after_commit()?;
        Ok(Some((sh, if replay { earlier } else { n })))
    }

    fn prepare_checkpoint(&self, sp: &mut OpenSpace) -> bool {
        if let Some(sh) = sp.shipper.clone() {
            let off = sp.db().log_offset();
            if sh.checkpoint_due() {
                if sp.db().is_checkpoint_running() {
                    return false;
                }
                if !sp.passive_pre_flushed
                    && off.saturating_sub(sp.last_passive_off) >= PREFLUSH_MIN_BYTES
                    && let Some(job) = sp.db().try_start_passive_checkpoint()
                {
                    sp.passive_pre_flushed = true;
                    sp.last_passive_off = off;
                    self.checkpointer().submit(job);
                    return false;
                }
                true
            } else {
                if !sh.is_imaging()
                    && off.saturating_sub(sp.last_passive_off) >= PASSIVE_CHECKPOINT_BYTES
                    && let Some(job) = sp.db().try_start_passive_checkpoint()
                {
                    sp.last_passive_off = off;
                    self.checkpointer().submit(job);
                }
                false
            }
        } else {
            let off = sp.db().log_offset();
            if off < sp.last_passive_off {
                sp.last_passive_off = 0;
                sp.passive_pre_flushed = false;
            }
            if off >= LOCAL_TRUNCATE_BYTES {
                if sp.db().is_checkpoint_running() {
                    return false;
                }
                if !sp.passive_pre_flushed
                    && off.saturating_sub(sp.last_passive_off) >= PREFLUSH_MIN_BYTES
                    && let Some(job) = sp.db().try_start_passive_checkpoint()
                {
                    sp.passive_pre_flushed = true;
                    sp.last_passive_off = off;
                    self.checkpointer().submit(job);
                    return false;
                }
                true
            } else {
                if off.saturating_sub(sp.last_passive_off) >= PASSIVE_CHECKPOINT_BYTES
                    && let Some(job) = sp.db().try_start_passive_checkpoint()
                {
                    sp.last_passive_off = off;
                    self.checkpointer().submit(job);
                }
                false
            }
        }
    }

    fn run_truncate_checkpoint(sp: &mut OpenSpace) {
        let result = if let Some(sh) = sp.shipper.clone() {
            shipped_truncate_checkpoint(
                || sh.before_checkpoint(),
                || sp.db().checkpoint(),
                || sh.after_checkpoint(),
            )
        } else {
            #[cfg(feature = "telemetry")]
            let start = telemetry::start_checkpoint();
            let result = sp.db().checkpoint();
            #[cfg(feature = "telemetry")]
            telemetry::checkpoint(start, "truncate", &result);
            result
        };
        match result {
            Ok(()) => {
                sp.last_passive_off = 0;
                sp.passive_pre_flushed = false;
            }
            Err(_) => sp.close_db(),
        }
    }

    fn transaction<T: Send + 'static>(
        &self,
        key: &SpaceKey,
        create: bool,
        write: bool,
        fsync: bool,
        need_wait: bool,
        f: impl FnOnce(&mut Db, i64, &mut Counters) -> Result<(T, bool)> + Send + 'static,
    ) -> Result<(T, Wait)> {
        self.start_transaction(key, create, write, fsync, need_wait, f)?
            .wait()
    }

    fn start_transaction<T: Send + 'static>(
        &self,
        key: &SpaceKey,
        create: bool,
        write: bool,
        fsync: bool,
        need_wait: bool,
        f: impl FnOnce(&mut Db, i64, &mut Counters) -> Result<(T, bool)> + Send + 'static,
    ) -> Result<lane::Pending<Result<(T, Wait)>>> {
        let h = self.space(key, create)?.ok_or(Error::SpaceNotFound)?;
        let lane = lock(&self.shared.lanes)
            .entry(key.clone())
            .or_default()
            .clone();
        let this = self.clone();
        let key = key.clone();
        Ok(lane.start(move |reply| {
            let mut g = lock(&h);
            let sp = &mut *g;
            let uncommitted = Cell::new(false);
            let r = catch_unwind(AssertUnwindSafe(|| {
                this.ready(&key, sp, write)?;
                let now = this.now(sp)?;
                sp.db().set_sync(fsync)?;
                sp.db().reset_statement_limit();
                #[cfg(feature = "probe")]
                {
                    sp.last_sync = Some(fsync);
                }
                if create {
                    sp.db().begin_ddl()?;
                } else {
                    sp.db().begin()?;
                }
                uncommitted.set(true);
                if create {
                    sp.schema = None;
                }
                let mut counters = Counters::default();
                counters.schema = sp.schema.take();
                let out = f(sp.db(), now, &mut counters)
                    .and_then(|out| counters.flush(sp.db()).map(|()| out));
                uncommitted.set(false);
                let out =
                    out.and_then(|out| sp.db().batch("COMMIT").map(|()| out).map_err(Error::from));
                sp.schema = counters.schema.take();
                let (out, replay) = match out {
                    Ok(x) => x,
                    Err(e) => {
                        sp.roll_back();
                        return Err(e);
                    }
                };
                let wait = if write {
                    Self::settle(sp, replay)?
                } else if need_wait {
                    sp.shipper.clone().map(|sh| {
                        let earlier = sh.watermarks().0;
                        (sh, earlier)
                    })
                } else {
                    None
                };
                Ok((out, wait, replay))
            }));
            match r {
                Ok(Ok((out, wait, replay))) => {
                    if write && !replay && this.prepare_checkpoint(sp) {
                        reply.send(Ok((out, wait)));
                        let _ =
                            catch_unwind(AssertUnwindSafe(|| Self::run_truncate_checkpoint(sp)));
                    } else {
                        drop(g);
                        drop(h);
                        drop(this);
                        reply.send(Ok((out, wait)));
                    }
                }
                Ok(Err(e)) => {
                    drop(g);
                    drop(h);
                    drop(this);
                    reply.send(Err(e));
                }
                Err(panic) => {
                    if uncommitted.get() && !sp.db().interrupted() {
                        sp.roll_back();
                    } else {
                        sp.close_db();
                    }
                    drop(g);
                    drop(h);
                    drop(this);
                    resume_unwind(panic);
                }
            }
        }))
    }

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

    pub fn blocking_apply_schema(
        &self,
        tenant: &str,
        space: &str,
        schema: &Schema,
        expected: Option<i64>,
    ) -> Result<Applied> {
        check::space_ids(tenant, space)?;
        check::schema(schema)?;
        let key = SpaceKey::new(tenant, space);
        let doc = serde_json::to_string(schema).expect("schemas serialize");
        let schema = schema.clone();
        let (tenant, space) = (tenant.to_owned(), space.to_owned());
        let (applied, _) = self.transaction(&key, true, true, true, false, move |db, _, _| {
            let schema = &schema;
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
                            Val::T(tenant.clone()),
                            Val::T(space.clone()),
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

    pub fn blocking_get_schema(&self, tenant: &str, space: &str) -> Result<Option<Schema>> {
        check::space_ids(tenant, space)?;
        let key = SpaceKey::new(tenant, space);
        let Some(h) = self.space(&key, false)? else {
            return Ok(None);
        };
        let mut g = lock(&h);
        self.ready(&key, &mut g, false)?;
        match g.db().query_opt("SELECT schema_doc FROM fw_space", &[])? {
            None => Ok(None),
            Some(r) => {
                Ok(Some(serde_json::from_str(r[0].text()?).map_err(|e| {
                    Error::Unavailable(format!("stored schema: {e}"))
                })?))
            }
        }
    }

    /// [`Executor::next_due`](fireweed_dsl::Executor::next_due), on the calling
    /// thread: the queues one after the other, reads only.
    pub fn blocking_next_due(
        &self,
        queues: &[QueueAddress],
    ) -> Result<Vec<Result<Option<String>>>> {
        let mut schemas: HashMap<(String, String), Option<Arc<Schema>>> = HashMap::new();
        let mut out = Vec::with_capacity(queues.len());
        for q in queues {
            out.push(self.next_due_one(q, &mut schemas));
        }
        Ok(out)
    }

    fn next_due_one(
        &self,
        q: &QueueAddress,
        schemas: &mut HashMap<(String, String), Option<Arc<Schema>>>,
    ) -> Result<Option<String>> {
        check::space_ids(&q.tenant, &q.space)?;
        let key = SpaceKey::new(&q.tenant, &q.space);
        let Some(h) = self.space(&key, false)? else {
            return Err(Error::SpaceNotFound);
        };
        let mut g = lock(&h);
        self.ready(&key, &mut g, false)?;
        let cache_key = (q.tenant.clone(), q.space.clone());
        let schema = match schemas.get(&cache_key) {
            Some(s) => s.clone(),
            None => {
                let loaded = match g.db().query_opt("SELECT schema_doc FROM fw_space", &[])? {
                    None => None,
                    Some(r) => Some(Arc::new(
                        serde_json::from_str::<Schema>(r[0].text()?)
                            .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?,
                    )),
                };
                schemas.insert(cache_key, loaded.clone());
                loaded
            }
        };
        let schema = schema.ok_or(Error::SpaceNotFound)?;
        let decl = schema
            .queues
            .get(&q.queue)
            .ok_or_else(|| Error::Invalid(format!("unknown queue {:?}", q.queue)))?;
        let paused = g
            .db()
            .query_opt(
                "SELECT paused FROM fw_queue_state WHERE queue = ?1",
                &[Val::T(q.queue.clone())],
            )?
            .map(|r| r[0].int())
            .transpose()?
            .unwrap_or(0);
        if paused != 0 {
            return Ok(None);
        }
        let exhausted = match decl.max_attempts {
            MaxAttempts::Unlimited => "0".to_string(),
            MaxAttempts::Count(n) => format!("o.attempts >= {n}"),
        };
        let table = ddl::queue_table(&q.queue);
        let sql = format!(
            "SELECT o.due_at FROM \"{table}\" AS o INDEXED BY \"{}\" \
             WHERE o.state IN {} AND (o.state = 'pending' OR NOT ({exhausted})) \
             ORDER BY o.due_at LIMIT 1",
            ddl::claim_index(&q.queue),
            lower::ACTIVE
        );
        match g.db().query_opt(&sql, &[])? {
            None => Ok(None),
            Some(r) => Ok(Some(time::format(r[0].int()?))),
        }
    }

    /// [`Executor::execute`](fireweed_dsl::Executor::execute), on the calling
    /// thread: runs a program as one transaction (API-008 §Transactions).
    pub fn blocking_execute(&self, tenant: &str, space: &str, p: &Program) -> Result<Response> {
        with_completion!(start_execute, execute; {
            check::space_ids(tenant, space)?;
            let request = check::request(p)?;
            let write = p.request_id.is_some() || p.statements.iter().any(|s| s.writes());
            let asked = asked_durability(p);
            let fsync = write && asked != Some(Durability::FireAndForget);
            let need_wait = asked == Some(Durability::Durable);
            let key = SpaceKey::new(tenant, space);
            let p = p.clone();
            let (mut resp, wait) = self.transaction(
                &key,
                false,
                write,
                fsync,
                need_wait,
                move |db, now, counters| program(db, now, &p, &request, asked, counters),
            )?;
            resp.durability = match asked {
                Some(d) => Some(Self::reached(d, &wait)?),
                None => None,
            };
            Ok(resp)
        })
    }

    pub fn blocking_execute_batch(
        &self,
        tenant: &str,
        space: &str,
        programs: &[Program],
    ) -> Result<Vec<Result<Response>>> {
        with_completion!(start_batch, batch, programs.len(); {
            check::space_ids(tenant, space)?;
            if programs.len() > check::MAX_BATCH {
                return Err(Error::Invalid(format!(
                    "a batch has at most {} programs",
                    check::MAX_BATCH
                )));
            }
            let key = SpaceKey::new(tenant, space);
            let any_write = programs
                .iter()
                .any(|p| p.request_id.is_some() || p.statements.iter().any(|s| s.writes()));
            let any_durable = programs
                .iter()
                .any(|p| asked_durability(p) == Some(Durability::Durable));
            let fsync = any_write
                && programs.iter().any(|p| {
                    matches!(
                        asked_durability(p),
                        Some(Durability::Tracked | Durability::Durable)
                    )
                });
            let owned = programs.to_vec();
            let (out, wait) = self.transaction(
                &key,
                false,
                any_write,
                fsync,
                any_durable,
                move |db, now, counters| {
                    let mut out = vec![];
                    let mut replays = true;
                    let mut state = TxPages::default();
                    for p in &owned {
                        let p_asked = asked_durability(p);
                        let r = check::request(p).and_then(|request| {
                            db.batch("SAVEPOINT open")?;
                            let r = program_in(db, now, p, &request, p_asked, counters, state.clone());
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
                        replays &= r.as_ref().is_ok_and(|(_, replay, _)| *replay);
                        if let Ok((_, _, after)) = &r {
                            state = after.clone();
                        }
                        out.push(r.map(|(resp, ..)| resp));
                    }
                    publish_revision(db, now, counters, &state.written)?;
                    Ok((out, replays))
                },
            )?;
            let mut durable_reached: Option<Result<Durability>> = None;
            let results = out
                .into_iter()
                .zip(programs)
                .map(|(r, p)| match r {
                    Ok(mut resp) => match asked_durability(p) {
                        Some(Durability::Durable) => durable_reached
                            .get_or_insert_with(|| Self::reached(Durability::Durable, &wait))
                            .clone()
                            .map(|reached| {
                                resp.durability = Some(reached);
                                resp
                            }),
                        Some(d) => {
                            resp.durability = Some(d);
                            Ok(resp)
                        }
                        None => {
                            resp.durability = None;
                            Ok(resp)
                        }
                    },
                    Err(e) => Err(e),
                })
                .collect();
            Ok(results)
        })
    }

    /// Expires lapsed leases and deletes what retention has expired, committing
    /// in chunks of at most 1,000 rows. An error can leave earlier chunks
    /// committed without returning their count; call again to continue
    /// (API-008 §Time).
    pub fn blocking_sweep(&self, tenant: &str, space: &str, batch: u32) -> Result<Swept> {
        check::space_ids(tenant, space)?;
        let batch = i64::from(batch.min(check::MAX_SWEEP_BATCH));
        let key = SpaceKey::new(tenant, space);
        let (schema, _) = self.transaction(&key, false, false, false, false, |db, _, _| {
            Ok((load_schema(db)?.0, false))
        })?;
        let mut steps = Vec::new();
        for name in schema.queues.keys() {
            steps.push((Sweep::Leases, name.clone()));
            steps.push((Sweep::Finished, name.clone()));
        }
        for (name, decl) in &schema.tables {
            if decl.expire_after_write.is_some() {
                steps.push((Sweep::Expired, name.clone()));
            }
        }
        steps.push((Sweep::Requests, String::new()));
        let mut out = Swept::default();
        for (step, name) in steps {
            let mut left = batch;
            loop {
                let limit = left.min(run::SWEEP_CHUNK);
                if limit == 0 && step != Sweep::Requests {
                    break;
                }
                let name = name.clone();
                let (done, _) =
                    self.transaction(&key, false, true, true, false, move |db, now, counters| {
                        let schema = load_schema(db)?.0;
                        let mut run = Run {
                            db,
                            schema: &schema,
                            now,
                            counters,
                        };
                        let n = match step {
                            Sweep::Leases => run.sweep_leases(&name, limit)?,
                            Sweep::Finished => run.sweep_finished(&name, limit)?,
                            Sweep::Expired => run.sweep_expired(&name, limit)?,
                            Sweep::Requests => {
                                run.sweep_requests(limit, schema.request_retention.0)?
                            }
                        };
                        Ok((n, false))
                    })?;
                match step {
                    Sweep::Leases => out.expired_leases += done,
                    _ => out.deleted += done,
                }
                left -= limit;
                if done < limit as u64 || left == 0 {
                    break;
                }
            }
        }
        #[cfg(feature = "telemetry")]
        telemetry::sweep(&out);
        Ok(out)
    }

    /// [`Executor::retire`](fireweed_dsl::Executor::retire), on the calling thread.
    /// With shipping, it returns once the removal is in the shipped log.
    pub fn blocking_retire(
        &self,
        tenant: &str,
        space: &str,
        kind: &str,
        value: &serde_json::Value,
        batch: u32,
    ) -> Result<Retired> {
        check::space_ids(tenant, space)?;
        let key = SpaceKey::new(tenant, space);
        let (kind, value) = (kind.to_owned(), value.clone());
        let (out, wait) =
            self.transaction(&key, false, true, true, true, move |db, now, counters| {
                let (schema, _) = cached_schema(db, counters)?;
                let mut progress = fireweed_dsl::retire::Progress::default();
                let mut run = Run {
                    db,
                    schema: &schema,
                    now,
                    counters,
                };
                for st in &fireweed_dsl::retire::plan(&schema, &kind, &value, batch)? {
                    progress.record(st, run.statement(st)?)?;
                }
                run.bump_revision(&progress.written)?;
                let unchanged = progress.retired.deleted == 0;
                Ok((progress.retired, unchanged))
            })?;
        if wait.is_some() && Self::reached(Durability::Durable, &wait)? != Durability::Durable {
            return Err(Error::Unavailable(
                "the removal is committed but not yet durable; call retire again".into(),
            ));
        }
        Ok(out)
    }

    #[cfg(feature = "probe")]
    pub fn stored_response(
        &self,
        tenant: &str,
        space: &str,
        request_id: &str,
    ) -> Result<Option<String>> {
        check::space_ids(tenant, space)?;
        let key = SpaceKey::new(tenant, space);
        let Some(h) = self.space(&key, false)? else {
            return Ok(None);
        };
        let mut g = lock(&h);
        self.ready(&key, &mut g, false)?;
        let r = g.db().query_opt(
            "SELECT response FROM fw_requests WHERE request_id = ?1",
            &[Val::T(request_id.into())],
        )?;
        Ok(r.and_then(|r| r[0].opt_text().ok().flatten().map(str::to_owned)))
    }

    #[cfg(feature = "probe")]
    pub fn last_sync(&self, tenant: &str, space: &str) -> Result<Option<bool>> {
        check::space_ids(tenant, space)?;
        let key = SpaceKey::new(tenant, space);
        let Some(h) = self.space(&key, false)? else {
            return Ok(None);
        };
        Ok(lock(&h).last_sync)
    }
}

fn shipped_truncate_checkpoint(
    before: impl FnOnce() -> err::DpResult<()>,
    truncate: impl FnOnce() -> err::DpResult<()>,
    after: impl FnOnce() -> err::DpResult<u64>,
) -> err::DpResult<()> {
    #[cfg(feature = "telemetry")]
    let start = telemetry::start_checkpoint();
    let result = before()
        .and_then(|()| truncate())
        .and_then(|()| after().map(drop));
    #[cfg(feature = "telemetry")]
    telemetry::checkpoint(start, "truncate", &result);
    result
}

fn upgrade_layout(db: &mut Db) -> Result<()> {
    db.run_unbounded(|db| {
        let Some(row) = db.query_opt("SELECT schema_doc FROM fw_space", &[])? else {
            return Ok(());
        };
        let schema: Schema = serde_json::from_str(row[0].text()?)
            .map_err(|e| DataPlaneError::Unavailable(format!("stored schema: {e}")))?;
        for (name, decl) in &schema.queues {
            let (index, stmts) = ddl::layout_upgrade(name, decl);
            let current = db.query_opt(
                "SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = ?1",
                &[Val::T(index)],
            )?;
            if current.is_some() {
                continue;
            }
            db.begin_ddl()?;
            let done = stmts
                .iter()
                .try_for_each(|s| db.batch(s))
                .and_then(|()| db.batch("COMMIT"));
            if done.is_err() {
                let _ = db.batch("ROLLBACK");
                done?;
            }
        }
        Ok(())
    })
    .map_err(Into::into)
}

fn asked_durability(p: &Program) -> Option<Durability> {
    let writes = p.request_id.is_some() || p.statements.iter().any(|s| s.writes());
    if writes {
        Some(p.durability.unwrap_or(Durability::Durable))
    } else if p.durability == Some(Durability::Durable) {
        Some(Durability::Durable)
    } else {
        None
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sweep {
    Leases,
    Finished,
    Expired,
    Requests,
}

fn load_schema(db: &mut Db) -> Result<(Schema, Option<i64>)> {
    let row = db
        .query_opt("SELECT schema_doc, horizon FROM fw_space", &[])?
        .ok_or(Error::SpaceNotFound)?;
    let schema = serde_json::from_str(row[0].text()?)
        .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
    Ok((schema, row[1].opt_int()?))
}

fn system_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

fn cached_schema(db: &mut Db, counters: &mut Counters) -> Result<(Arc<Schema>, Option<i64>)> {
    let row = db
        .query_opt("SELECT version, horizon FROM fw_space", &[])?
        .ok_or(Error::SpaceNotFound)?;
    let (version, horizon) = (row[0].int()?, row[1].opt_int()?);
    if let Some((v, s)) = &counters.schema
        && *v == version
    {
        return Ok((s.clone(), horizon));
    }
    let (schema, _) = load_schema(db)?;
    let schema = Arc::new(schema);
    counters.schema = Some((version, schema.clone()));
    Ok((schema, horizon))
}

fn program(
    db: &mut Db,
    now: i64,
    p: &Program,
    request: &check::Request,
    asked: Option<Durability>,
    counters: &mut Counters,
) -> Result<(Response, bool)> {
    let (resp, replay, after) =
        program_in(db, now, p, request, asked, counters, TxPages::default())?;
    publish_revision(db, now, counters, &after.written)?;
    Ok((resp, replay))
}

fn publish_revision(
    db: &mut Db,
    now: i64,
    counters: &mut Counters,
    written: &std::collections::BTreeSet<String>,
) -> Result<()> {
    if written.is_empty() {
        return Ok(());
    }
    let (schema, _) = cached_schema(db, counters)?;
    Run {
        db,
        schema: &schema,
        now,
        counters,
    }
    .bump_revision(written)
}

fn admit_request(
    db: &mut Db,
    now: i64,
    (schema, horizon): (&Schema, Option<i64>),
    request_id: &str,
    issued: i64,
) -> Result<Option<(String, Option<String>)>> {
    if issued > now + 300_000_000 {
        return Err(Error::Invalid(
            "issued_at is more than 5 minutes ahead of the clock".into(),
        ));
    }
    let retention = schema.request_retention.0.saturating_mul(1000);
    if issued < horizon.unwrap_or(i64::MIN).max(now - retention) {
        return Err(Error::RequestExpired);
    }
    let row = db.query_opt(
        "SELECT fingerprint, response FROM fw_requests WHERE request_id = ?1",
        &[Val::T(request_id.into())],
    )?;
    match row {
        None => Ok(None),
        Some(r) => Ok(Some((
            r[0].text()?.to_owned(),
            r[1].opt_text()?.map(str::to_owned),
        ))),
    }
}

fn program_in(
    db: &mut Db,
    now: i64,
    p: &Program,
    request: &check::Request,
    asked: Option<Durability>,
    counters: &mut Counters,
    before: TxPages,
) -> Result<(Response, bool, TxPages)> {
    let (schema, horizon) = cached_schema(db, counters)?;
    let schema = &*schema;
    let recorded = match (&p.request_id, request.issued_at) {
        (Some(rid), Some(issued)) => admit_request(db, now, (schema, horizon), rid, issued)?,
        _ => None,
    };
    let r = check::resolve_checked(schema, p)?;
    if let Some((rfp, resp)) = recorded {
        if Some(rfp.as_str()) != request.fingerprint.as_deref() {
            return Err(Error::RequestIdConflict);
        }
        let mut resp = record::decode(
            resp.as_deref().unwrap_or("null"),
            p.request_id.clone(),
            asked,
        )
        .map_err(|e| Error::Unavailable(format!("stored response: {e}")))?;
        Run {
            db,
            schema,
            now,
            counters,
        }
        .rehydrate_claims(&r, &mut resp)?;
        resp.replayed = true;
        return Ok((resp, true, before));
    }
    let (pending, mut after) = plan_pages(p, &r, before.clone())?;
    db.batch("SAVEPOINT program")?;
    let mut results = fireweed_dsl::exec::Results::default();
    {
        let mut run = Run {
            db: &mut *db,
            schema,
            now,
            counters: &mut *counters,
        };
        for (st, pending) in r.statements.iter().zip(pending) {
            let outcome = pending_revision(run.statement(st)?, pending);
            if !results.push(outcome) {
                break;
            }
        }
    }
    if results.is_rejected() {
        db.batch("ROLLBACK TO SAVEPOINT program")?;
        after = before;
    }
    db.batch("RELEASE SAVEPOINT program")?;
    let resp = results.response(p.request_id.clone(), asked);
    if let (Some(rid), Some(issued)) = (&p.request_id, request.issued_at) {
        let rec = fireweed_dsl::exec::compact_claims(&r, &resp);
        db.exec(
            "INSERT INTO fw_requests (request_id, fingerprint, response, issued_at) \
             VALUES (?1, ?2, ?3, ?4)",
            &[
                Val::T(rid.clone()),
                Val::T(
                    request
                        .fingerprint
                        .clone()
                        .expect("fingerprint whenever request_id is set"),
                ),
                Val::T(record::encode(&rec)),
                Val::I(issued),
            ],
        )?;
    }
    let no_write = p.request_id.is_none() && !p.statements.iter().any(|s| s.writes());
    Ok((resp, no_write, after))
}
