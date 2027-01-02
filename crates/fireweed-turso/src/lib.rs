#![forbid(unsafe_code)]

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
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};

use fireweed_dsl::exec::{TxPages, pending_revision, plan_pages};
use fireweed_dsl::time::Clock;
use fireweed_dsl::{
    Applied, Durability, Error, MaxAttempts, Program, QueueAddress, Response, Result, Retired,
    Schema, ScopeLimits, SpaceAddress, Swept,
};
use fireweed_dsl::{check, time};

pub use err::SpaceKey;
#[cfg(feature = "probe")]
pub use sql::ScanProbe;

use err::DataPlaneError;
use run::{Counters, Run};
use sql::{Db, STATEMENT_LIMIT, Val};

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
    grant: Arc<Mutex<GrantSlot>>,
    token: GrantToken,
    floor: i64,
    shipper: Option<Arc<ship::SpaceShipper>>,
    released: bool,
    schema: Option<(i64, Arc<Schema>)>,
    last_passive_off: u64,
    passive_pre_flushed: bool,
    #[cfg(feature = "probe")]
    last_sync: Option<bool>,
    lock: Option<File>,
    created: bool,
    mark_path: PathBuf,
}

const HOLDS_SPACE: &[u8] = b"space";
const HOLDS_NONE: &[u8] = b"none";

type OpenDbResult = Result<Option<(Db, Option<Arc<ship::SpaceShipper>>)>>;

fn mark_at(path: &Path, as_: &[u8]) -> std::io::Result<()> {
    #[cfg(test)]
    {
        let mut g = lock(&FAIL_MARK_FOR);
        if let Some(dir) = g.clone()
            && path.starts_with(&dir)
        {
            *g = None;
            return Err(std::io::Error::other("injected space-mark write failure"));
        }
    }
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)?;
    f.write_all(as_)
}

fn marked(dir: &Path) -> Result<Option<bool>> {
    match std::fs::read(dir.join("space.lock")) {
        Ok(m) if m == HOLDS_SPACE => Ok(Some(true)),
        Ok(m) if m == HOLDS_NONE => Ok(Some(false)),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_at(dir, e)),
    }
}

fn io_at(path: &Path, e: std::io::Error) -> Error {
    Error::Unavailable(format!("{}: {e}", path.display()))
}

impl OpenSpace {
    fn mark_created(&mut self) {
        if self.created {
            return;
        }
        let Some(db) = self.db.as_mut() else {
            return;
        };
        if let Ok(created) = stores_schema(db) {
            let as_ = if created { HOLDS_SPACE } else { HOLDS_NONE };
            if mark_at(&self.mark_path, as_).is_err() {
                let _ = std::fs::OpenOptions::new()
                    .write(true)
                    .open(&self.mark_path)
                    .and_then(|f| f.set_len(0));
            }
            self.created = created;
        }
    }

    fn db(&mut self) -> &mut Db {
        self.db.as_mut().expect("the space's database is open")
    }

    fn close_db(&mut self) {
        self.schema = None;
        let db = self.db.take();
        let _ = catch_unwind(AssertUnwindSafe(|| drop(db)));
    }

    fn roll_back(&mut self) {
        self.db().set_statement_limit(STATEMENT_LIMIT);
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

struct LaneSlot {
    lane: Arc<lane::Lane>,
    in_flight: usize,
    open: bool,
    release_gen: u64,
}

struct LaneLease {
    shared: Arc<Shared>,
    key: SpaceKey,
    lane: Arc<lane::Lane>,
}

impl Drop for LaneLease {
    fn drop(&mut self) {
        let mut lanes = lock(&self.shared.lanes);
        if let Some(slot) = lanes.get_mut(&self.key)
            && Arc::ptr_eq(&slot.lane, &self.lane)
        {
            slot.in_flight = slot.in_flight.saturating_sub(1);
            if slot.in_flight == 0 && !slot.open {
                lanes.remove(&self.key);
            }
        }
    }
}

struct Shared {
    cfg: Config,
    spaces: Mutex<HashMap<SpaceKey, Arc<Mutex<OpenSpace>>>>,
    grants: Mutex<HashMap<SpaceKey, Arc<Mutex<GrantSlot>>>>,
    lanes: Mutex<HashMap<SpaceKey, LaneSlot>>,
    opening: Mutex<HashMap<SpaceKey, Weak<Mutex<()>>>>,
    uploader: OnceLock<ship::Uploader>,
    checkpointer: OnceLock<Checkpointer>,
    abandoned: AtomicBool,
    shutdown: Mutex<()>,
}

impl Shared {
    fn check_running(&self) -> Result<()> {
        if self.abandoned.load(Ordering::Acquire) {
            return Err(Error::Unavailable("the engine was abandoned".into()));
        }
        Ok(())
    }

    fn effective_epoch(&self, slot: &GrantSlot) -> Result<Option<u64>> {
        match &self.cfg.shipping {
            None => Ok(None),
            Some(sh) => match (slot.epoch, sh.ownership) {
                (Some(e), _) | (None, ship::Ownership::All(e)) => Ok(Some(e)),
                (None, ship::Ownership::Granted) => Err(DataPlaneError::NotGranted.into()),
            },
        }
    }

    fn check_slot(&self, slot: Option<&Mutex<GrantSlot>>, token: GrantToken) -> err::DpResult<()> {
        self.with_slot(slot, token, || Ok(()))
    }

    fn with_slot<T>(
        &self,
        slot: Option<&Mutex<GrantSlot>>,
        token: GrantToken,
        f: impl FnOnce() -> err::DpResult<T>,
    ) -> err::DpResult<T> {
        let _held = slot.map(lock);
        self.check_running()
            .map_err(|e| DataPlaneError::Unavailable(e.to_string()))?;
        if let Some(g) = _held.as_deref()
            && (g.generation != token.generation
                || !self.effective_epoch(g).is_ok_and(|e| e == token.epoch))
        {
            return Err(DataPlaneError::NotGranted);
        }
        f()
    }

    fn grant_slot(&self, key: &SpaceKey) -> Arc<Mutex<GrantSlot>> {
        lock(&self.grants).entry(key.clone()).or_default().clone()
    }

    fn open_lock(&self, key: &SpaceKey) -> Result<Arc<Mutex<()>>> {
        let mut opening = lock(&self.opening);
        self.check_running()?;
        let g = opening.get(key).and_then(Weak::upgrade).unwrap_or_else(|| {
            let g = Arc::new(Mutex::new(()));
            opening.insert(key.clone(), Arc::downgrade(&g));
            g
        });
        Ok(g)
    }

    fn stop_opening(&self) {
        let active: Vec<_> = {
            let mut opening = lock(&self.opening);
            self.abandoned.store(true, Ordering::Release);
            opening.drain().filter_map(|(_, w)| w.upgrade()).collect()
        };
        for g in active {
            drop(lock(&g));
        }
    }
}

fn finish_release_space(h: Arc<Mutex<OpenSpace>>) -> Result<()> {
    let mut sp = lock(&h);
    sp.released = true;
    let shipped = sp.shipper.clone().map_or(Ok(()), |sh| {
        let r = sh.flush();
        sh.release();
        r
    });
    sp.close_db();
    sp.lock = None;
    Ok(shipped?)
}

impl Shared {
    fn acquire_lane(self: &Arc<Self>, key: &SpaceKey) -> LaneLease {
        let lane = {
            let mut lanes = lock(&self.lanes);
            let slot = lanes.entry(key.clone()).or_insert_with(|| LaneSlot {
                lane: Arc::new(lane::Lane::default()),
                in_flight: 0,
                open: false,
                release_gen: 0,
            });
            slot.in_flight += 1;
            slot.lane.clone()
        };
        LaneLease {
            shared: self.clone(),
            key: key.clone(),
            lane,
        }
    }

    fn acquire_existing_lane(self: &Arc<Self>, key: &SpaceKey) -> Option<LaneLease> {
        let lane = {
            let mut lanes = lock(&self.lanes);
            let slot = lanes.get_mut(key)?;
            slot.in_flight += 1;
            slot.lane.clone()
        };
        Some(LaneLease {
            shared: self.clone(),
            key: key.clone(),
            lane,
        })
    }

    fn lane_release_gen(&self, key: &SpaceKey, lane: &Arc<lane::Lane>) -> Option<u64> {
        let lanes = lock(&self.lanes);
        lanes
            .get(key)
            .filter(|slot| Arc::ptr_eq(&slot.lane, lane))
            .map(|slot| slot.release_gen)
    }

    fn note_space_open(
        &self,
        key: &SpaceKey,
        lane: &Arc<lane::Lane>,
        release_gen: Option<u64>,
        open: bool,
    ) {
        let mut lanes = lock(&self.lanes);
        if let Some(slot) = lanes.get_mut(key)
            && Arc::ptr_eq(&slot.lane, lane)
            && Some(slot.release_gen) == release_gen
        {
            slot.open = open;
        }
    }

    fn mark_lane_closed(&self, key: &SpaceKey) {
        let mut lanes = lock(&self.lanes);
        if let Some(slot) = lanes.get_mut(key) {
            slot.release_gen = slot.release_gen.wrapping_add(1);
            slot.open = false;
            if slot.in_flight == 0 {
                lanes.remove(key);
            }
        }
    }

    fn mark_all_lanes_closed(&self) {
        let mut lanes = lock(&self.lanes);
        lanes.retain(|_, slot| {
            slot.release_gen = slot.release_gen.wrapping_add(1);
            slot.open = false;
            slot.in_flight > 0
        });
    }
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
                uploader: OnceLock::new(),
                checkpointer: OnceLock::new(),
                abandoned: AtomicBool::new(false),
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
        self.shared.mark_all_lanes_closed();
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
            let slot = self.shared.grant_slot(key);
            let to_release = {
                let mut g = lock(&slot);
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
                self.shared.mark_lane_closed(key);
                let _ = finish_release_space(h);
            }
        }
        Ok(self.session().space(key, false)?.is_some())
    }

    pub fn release(&self, key: &SpaceKey) -> Result<()> {
        check::space_ids(&key.tenant, &key.space)?;
        let _lease = self.shared.acquire_existing_lane(key);
        let slot = self.shared.grant_slot(key);
        let h = {
            let mut g = lock(&slot);
            g.generation += 1;
            g.epoch = None;
            lock(&self.shared.spaces).remove(key)
        };
        self.shared.mark_lane_closed(key);
        let res = match h {
            Some(h) => finish_release_space(h),
            None => Ok(()),
        };
        if Arc::strong_count(&slot) == 2 {
            let mut grants = lock(&self.shared.grants);
            if grants.get(key).is_some_and(|s| Arc::ptr_eq(s, &slot))
                && Arc::strong_count(&slot) == 2
                && lock(&slot).epoch.is_none()
            {
                grants.remove(key);
            }
        }
        res
    }

    pub fn shipper(&self, key: &SpaceKey) -> Option<Arc<ship::SpaceShipper>> {
        let held = lock(&self.shared.spaces).get(key).cloned()?;
        lock(&held).shipper.clone()
    }

    /// Waits until everything committed has shipped, and closes the spaces.
    ///
    /// Closing is terminal: the engine is abandoned, and any later request on
    /// it fails with `Unavailable` (as after [`TursoExecutor::crash`], which
    /// unlike this does not flush).
    pub fn close(&self) -> Result<()> {
        let _shutdown = lock(&self.shared.shutdown);
        self.shared.stop_opening();
        let spaces: Vec<_> = lock(&self.shared.spaces).drain().map(|(_, v)| v).collect();
        self.shared.mark_all_lanes_closed();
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

struct Transaction {
    create: bool,
    write: bool,
    fsync: bool,
    need_wait: bool,
}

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

#[cfg(test)]
static AFTER_PREFETCH_HOOK: Mutex<Option<ship::PathHook>> = Mutex::new(None);
#[cfg(test)]
static BEFORE_SPACE_PUBLISH_HOOK: Mutex<Option<ship::PathHook>> = Mutex::new(None);
#[cfg(test)]
static BEFORE_TAKEOVER_HOOK: Mutex<Option<ship::PathHook>> = Mutex::new(None);
#[cfg(test)]
static AFTER_OPEN_HOOK: Mutex<Option<OpenHook>> = Mutex::new(None);
#[cfg(test)]
static FAIL_MARK_FOR: Mutex<Option<PathBuf>> = Mutex::new(None);
#[cfg(test)]
pub(crate) type OpenHook = Arc<dyn Fn(&Path, Option<&Arc<ship::SpaceShipper>>) + Send + Sync>;
#[cfg(test)]
#[cfg(test)]
pub(crate) type FlushHook = Arc<dyn Fn(&Arc<ship::SpaceShipper>) + Send + Sync>;
#[cfg(test)]
static BEFORE_FLUSH_HOOK: Mutex<Option<FlushHook>> = Mutex::new(None);

#[cfg(test)]
pub(crate) fn set_before_flush_hook(hook: Option<FlushHook>) {
    *lock(&BEFORE_FLUSH_HOOK) = hook;
}

#[cfg(test)]
pub(crate) fn set_after_prefetch_hook(hook: Option<ship::PathHook>) {
    *lock(&AFTER_PREFETCH_HOOK) = hook;
}

#[cfg(test)]
pub(crate) fn set_before_space_publish_hook(hook: Option<ship::PathHook>) {
    *lock(&BEFORE_SPACE_PUBLISH_HOOK) = hook;
}

#[cfg(test)]
pub(crate) fn set_before_takeover_hook(hook: Option<ship::PathHook>) {
    *lock(&BEFORE_TAKEOVER_HOOK) = hook;
}

#[cfg(test)]
pub(crate) fn set_after_open_hook(hook: Option<OpenHook>) {
    *lock(&AFTER_OPEN_HOOK) = hook;
}

#[cfg(test)]
pub(crate) fn set_fail_mark_for(dir: Option<PathBuf>) {
    *lock(&FAIL_MARK_FOR) = dir;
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

    fn lock_path(&self, key: &SpaceKey) -> PathBuf {
        self.shared
            .cfg
            .dir
            .join(ship::hex(&key.tenant))
            .join(format!("{}.lock", ship::hex(&key.space)))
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

    fn has_open_space(&self, key: &SpaceKey) -> bool {
        lock(&self.shared.spaces).contains_key(key)
    }

    fn space(&self, key: &SpaceKey, create: bool) -> Result<Option<Arc<Mutex<OpenSpace>>>> {
        self.shared.check_running()?;
        if let Some(s) = lock(&self.shared.spaces).get(key) {
            return Ok(Some(s.clone()));
        }
        let open_lock = self.shared.open_lock(key)?;
        let _open = lock(&open_lock);
        self.shared.check_running()?;
        if let Some(s) = lock(&self.shared.spaces).get(key) {
            return Ok(Some(s.clone()));
        }
        let grant = self.shared.grant_slot(key);
        let token = {
            let g = lock(&grant);
            self.shared.check_running()?;
            GrantToken {
                epoch: self.shared.effective_epoch(&g)?,
                generation: g.generation,
            }
        };
        let dir = self.path(key);
        let has_files = ship::has_space_files(&dir)?;
        let mut prefetched = if !create && !has_files {
            match &self.shared.cfg.shipping {
                None => return Ok(None),
                Some(ship_cfg) => {
                    let epoch = token.epoch.expect("an epoch whenever the engine ships");
                    let remote = ship::read_remote_log(ship_cfg, key, epoch)?;
                    #[cfg(test)]
                    {
                        let hook = lock(&AFTER_PREFETCH_HOOK).clone();
                        if let Some(h) = hook {
                            h(&dir);
                        }
                    }
                    if !remote.has_data() {
                        return Ok(None);
                    }
                    Some(remote)
                }
            }
        } else {
            None
        };
        let lock_path = self.lock_path(key);
        std::fs::create_dir_all(lock_path.parent().expect("the lock path has a parent"))
            .map_err(io)?;
        let lock_file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
            .map_err(io)?;
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Err(DataPlaneError::SpaceBusy.into()),
            Err(std::fs::TryLockError::Error(e)) => return Err(io(e)),
        }
        if prefetched.is_some() && ship::has_space_files(&dir)? {
            prefetched = None;
        }
        let Some((db, shipper)) =
            self.open_db(key, &dir, create, token, Some(&grant), prefetched)?
        else {
            return Ok(None);
        };
        #[cfg(test)]
        {
            let hook = lock(&AFTER_OPEN_HOOK).clone();
            if let Some(h) = hook {
                h(&dir, shipper.as_ref());
            }
        }
        let created = match marked(&dir) {
            Ok(mark) => mark.unwrap_or(false),
            Err(e) => {
                if let Some(sh) = &shipper {
                    sh.abandon();
                }
                drop(db);
                drop(lock_file);
                return Err(e);
            }
        };
        if !created {
            let marked = std::fs::create_dir_all(&dir)
                .map_err(io)
                .and_then(|()| mark_at(&dir.join("space.lock"), b"").map_err(io));
            if let Err(e) = marked {
                if let Some(sh) = &shipper {
                    sh.abandon();
                }
                drop(db);
                drop(lock_file);
                return Err(e);
            }
        }
        #[cfg(test)]
        {
            let hook = lock(&BEFORE_SPACE_PUBLISH_HOOK).clone();
            if let Some(h) = hook {
                h(&dir);
            }
        }
        let g = lock(&grant);
        let valid = self.shared.check_running().and_then(|()| {
            if g.generation != token.generation
                || !self
                    .shared
                    .effective_epoch(&g)
                    .is_ok_and(|e| e == token.epoch)
            {
                Err(DataPlaneError::NotGranted.into())
            } else {
                Ok(())
            }
        });
        if let Err(e) = valid {
            drop(g);
            if let Some(sh) = &shipper {
                sh.abandon();
            }
            drop(db);
            drop(lock_file);
            return Err(e);
        }
        let mut sp = OpenSpace {
            db: Some(db),
            grant: grant.clone(),
            token,
            floor: i64::MIN,
            shipper,
            released: false,
            schema: None,
            last_passive_off: 0,
            passive_pre_flushed: false,
            #[cfg(feature = "probe")]
            last_sync: None,
            lock: Some(lock_file),
            created,
            mark_path: dir.join("space.lock"),
        };
        sp.mark_created();
        let s = Arc::new(Mutex::new(sp));
        lock(&self.shared.spaces).insert(key.clone(), s.clone());
        drop(g);
        Ok(Some(s))
    }

    fn open_local_db(&self, db_path: &Path, allow_truncate: bool) -> Result<Db> {
        let mut db = Db::open(
            db_path,
            #[cfg(feature = "probe")]
            self.shared.cfg.probe.clone(),
        )?;
        db.set_allow_truncate(allow_truncate);
        for s in ddl::CATALOG {
            db.batch(&if_not_exists(s))?;
        }
        upgrade_layout(&mut db)?;
        Ok(db)
    }

    fn open_db(
        &self,
        key: &SpaceKey,
        dir: &Path,
        create: bool,
        token: GrantToken,
        grant: Option<&Mutex<GrantSlot>>,
        mut prefetched: Option<ship::RemoteLog>,
    ) -> OpenDbResult {
        let Some(ship_cfg) = &self.shared.cfg.shipping else {
            std::fs::create_dir_all(dir).map_err(io)?;
            let db = self.open_local_db(&dir.join("space.db"), true)?;
            self.shared.check_slot(grant, token)?;
            return Ok(Some((db, None)));
        };
        let uploader = self
            .shared
            .uploader
            .get_or_init(|| ship::Uploader::start(ship_cfg.upload_threads));
        let epoch = token.epoch.expect("an epoch whenever the engine ships");
        for _ in 0..16 {
            let remote = match prefetched.take() {
                Some(r) => r,
                None => ship::read_remote_log(ship_cfg, key, epoch)?,
            };
            let Some(prepared) = ship::SpaceShipper::prepare(
                ship_cfg,
                epoch,
                key,
                &self.shared.cfg.dir,
                dir,
                create,
                uploader,
                remote,
                |op| self.shared.with_slot(grant, token, op),
            )?
            else {
                return Ok(None);
            };
            #[cfg(test)]
            {
                let hook = lock(&BEFORE_TAKEOVER_HOOK).clone();
                if let Some(h) = hook {
                    h(dir);
                }
            }
            let opened = match self
                .shared
                .with_slot(grant, token, || prepared.take_over())?
            {
                ship::TakeoverOutcome::Opened(o) => o,
                ship::TakeoverOutcome::Retry => continue,
            };
            let run = (|| -> Result<Db> {
                if opened.expects_existing_db && !ship::has_valid_db_file(&dir.join("space.db"))? {
                    return Err(DataPlaneError::Unavailable(
                        "expected existing local database is missing".into(),
                    )
                    .into());
                }
                let mut db = self.open_local_db(&dir.join("space.db"), false)?;
                self.shared.check_slot(grant, token)?;
                if opened.needs_base || !opened.shipper.matches_local_log()? {
                    shipped_truncate_checkpoint(
                        || opened.shipper.before_checkpoint(),
                        || db.checkpoint(),
                        || opened.shipper.after_checkpoint(),
                    )?;
                } else {
                    opened.shipper.after_commit()?;
                }
                Ok(db)
            })();
            match run {
                Ok(db) => return Ok(Some((db, Some(opened.shipper)))),
                Err(e) => {
                    opened.shipper.abandon();
                    return Err(e);
                }
            }
        }
        Err(DataPlaneError::SpaceBusy.into())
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
        if let Some(sh) = sp.shipper.clone() {
            #[cfg(test)]
            if let Some(h) = lock(&BEFORE_FLUSH_HOOK).clone() {
                h(&sh);
            }
            sh.flush()?;
            sh.release();
            sp.shipper = None;
        }
        let (db, shipper) = self
            .open_db(key, &self.path(key), true, sp.token, Some(&sp.grant), None)?
            .expect("create=true opens the space");
        sp.created = false;
        if let Err(e) = self.shared.check_slot(Some(&sp.grant), sp.token) {
            if let Some(sh) = &shipper {
                sh.abandon();
            }
            drop(db);
            return Err(e.into());
        }
        sp.db = Some(db);
        sp.shipper = shipper;
        sp.last_passive_off = 0;
        sp.passive_pre_flushed = false;
        sp.created = matches!(marked(&self.path(key)), Ok(Some(true)));
        if !sp.created {
            sp.mark_created();
        }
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
        self.start_transaction(
            key,
            Transaction {
                create,
                write,
                fsync,
                need_wait,
            },
            None,
            f,
        )?
        .wait()
    }

    fn start_transaction<T: Send + 'static>(
        &self,
        key: &SpaceKey,
        tx: Transaction,
        limits: Option<&ScopeLimits>,
        f: impl FnOnce(&mut Db, i64, &mut Counters) -> Result<(T, bool)> + Send + 'static,
    ) -> Result<lane::Pending<Result<(T, Wait)>>> {
        self.start_call(key, tx.create, tx.write, limits, move |this, sp| {
            let uncommitted = Cell::new(false);
            let r = catch_unwind(AssertUnwindSafe(|| {
                let now = this.now(sp)?;
                sp.db().set_sync(tx.fsync)?;
                #[cfg(feature = "probe")]
                {
                    sp.last_sync = Some(tx.fsync);
                }
                if tx.create {
                    if !sp.created {
                        mark_at(&sp.mark_path, b"").map_err(io)?;
                    }
                    sp.db().begin_ddl()?;
                } else {
                    sp.db().begin()?;
                }
                uncommitted.set(true);
                if tx.create {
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
                        if tx.create {
                            sp.mark_created();
                        }
                        return Err(e);
                    }
                };
                if tx.create {
                    sp.mark_created();
                }
                let wait = if tx.write {
                    Self::settle(sp, replay)?
                } else if tx.need_wait {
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
                Ok(Ok((out, wait, replay))) => Ok((
                    (out, wait),
                    tx.write && !replay && this.prepare_checkpoint(sp),
                )),
                Ok(Err(e)) => Err(e),
                Err(panic) => {
                    if uncommitted.get() && !sp.db().interrupted() {
                        sp.roll_back();
                    } else {
                        sp.close_db();
                    }
                    resume_unwind(panic);
                }
            }
        })
    }

    fn start_call<T: Send + 'static>(
        &self,
        key: &SpaceKey,
        create: bool,
        write: bool,
        limits: Option<&ScopeLimits>,
        f: impl FnOnce(&Self, &mut OpenSpace) -> Result<(T, bool)> + Send + 'static,
    ) -> Result<lane::Pending<Result<T>>> {
        let lease = self.shared.acquire_lane(key);
        let lane = lease.lane.clone();
        let this = self.clone();
        let key = key.clone();
        let (wait_limit, statement_limit) = match limits {
            Some(limits) => (Some(limits.lock_wait), limits.statement),
            None => (None, STATEMENT_LIMIT),
        };
        let maintenance_expired =
            Error::Unavailable("the space did not become ready in time".into());
        lane.start_waiting(
            wait_limit,
            Error::Busy,
            maintenance_expired.clone(),
            move |reply, turn| {
                let result = (|| {
                    if !turn.claim() {
                        return Err(maintenance_expired);
                    }
                    let release_gen = this.shared.lane_release_gen(&key, &lease.lane);
                    let opened = if !this.has_open_space(&key) {
                        lease.lane.in_maintenance(|| this.space(&key, create))
                    } else {
                        this.space(&key, create)
                    };
                    this.shared.note_space_open(
                        &key,
                        &lease.lane,
                        release_gen,
                        matches!(opened, Ok(Some(_))),
                    );
                    let h = opened?.ok_or(Error::SpaceNotFound)?;
                    let mut sp = lock(&h);
                    if sp.db.is_none() || sp.db.as_ref().is_some_and(Db::interrupted) {
                        lease
                            .lane
                            .in_maintenance(|| this.ready(&key, &mut sp, write))?;
                    } else {
                        this.ready(&key, &mut sp, write)?;
                    }
                    let db = sp.db();
                    db.set_statement_limit(STATEMENT_LIMIT);
                    db.rollback()?;
                    db.set_statement_limit(statement_limit);
                    let (out, checkpoint) = f(&this, &mut sp)?;
                    if checkpoint {
                        reply.send(Ok(out));
                        lease.lane.in_maintenance(|| {
                            let _ = catch_unwind(AssertUnwindSafe(|| {
                                Self::run_truncate_checkpoint(&mut sp)
                            }));
                        });
                        return Ok(None);
                    }
                    Ok(Some(out))
                })();
                drop(this);
                drop(lease);
                match result {
                    Ok(Some(out)) => reply.send(Ok(out)),
                    Ok(None) => {}
                    Err(e) => reply.send(Err(e)),
                }
            },
        )
    }

    fn read<T: Send + 'static>(
        &self,
        key: &SpaceKey,
        f: impl FnOnce(&mut Db) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.start_call(key, false, false, None, move |_, sp| {
            Ok((f(sp.db())?, false))
        })?
        .wait()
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
        match self.read(&key, Self::read_schema) {
            Err(Error::SpaceNotFound) => Ok(None),
            result => result,
        }
    }

    fn read_schema(db: &mut Db) -> Result<Option<Schema>> {
        let Some(row) = db.query_opt("SELECT schema_doc FROM fw_space", &[])? else {
            return Ok(None);
        };
        serde_json::from_str(row[0].text()?)
            .map(Some)
            .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))
    }

    /// [`Executor::list_spaces`](fireweed_dsl::Executor::list_spaces), on the calling
    /// thread. Reads the marks written when a local space is opened or created.
    /// The list changes no files and opens no spaces. An unmarked directory
    /// returns [`Error::Unavailable`] with its path.
    pub fn blocking_list_spaces(&self) -> Result<Vec<SpaceAddress>> {
        if self.shared.abandoned.load(Ordering::Acquire) {
            return Err(Error::Unavailable("the engine was abandoned".into()));
        }
        let mut found = Vec::new();
        let tenants = match std::fs::read_dir(&self.shared.cfg.dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(found),
            Err(e) => return Err(io(e)),
        };
        for tenant in tenants {
            let tenant = tenant.map_err(io)?;
            let Some(tenant_id) = tenant.file_name().to_str().and_then(ship::unhex) else {
                continue;
            };
            let spaces = match std::fs::read_dir(tenant.path()) {
                Ok(rd) => rd,
                Err(e) if is_no_directory(&e) => continue,
                Err(e) => return Err(io_at(&tenant.path(), e)),
            };
            for space in spaces {
                let space = space.map_err(io)?;
                let Some(space_id) = space.file_name().to_str().and_then(ship::unhex) else {
                    continue;
                };
                let dir = space.path();
                match std::fs::metadata(&dir) {
                    Ok(meta) if meta.is_dir() => {}
                    Ok(_) => continue,
                    Err(e) if is_no_directory(&e) => continue,
                    Err(e) => return Err(io_at(&dir, e)),
                }
                match marked(&dir)? {
                    Some(true) => found.push(SpaceAddress::new(tenant_id.clone(), space_id)),
                    Some(false) => {}
                    None => {
                        return Err(Error::Unavailable(format!(
                            "{}: the directory has no space mark; opening the space once writes it",
                            dir.join("space.db").display()
                        )));
                    }
                }
            }
        }
        found.sort();
        Ok(found)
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
        let cache_key = (q.tenant.clone(), q.space.clone());
        let cached = schemas.get(&cache_key).cloned();
        let queue = q.queue.clone();
        let (schema, due) = self.read(&key, move |db| {
            let schema = match cached {
                Some(schema) => schema,
                None => Self::read_schema(db)?.map(Arc::new),
            };
            let due = match &schema {
                Some(schema) => Self::next_due_in(db, schema, &queue),
                None => Err(Error::SpaceNotFound),
            };
            Ok((schema, due))
        })?;
        schemas.entry(cache_key).or_insert(schema);
        due
    }

    fn next_due_in(db: &mut Db, schema: &Schema, queue: &str) -> Result<Option<String>> {
        let decl = schema
            .queues
            .get(queue)
            .ok_or_else(|| Error::Invalid(format!("unknown queue {queue:?}")))?;
        let paused = db
            .query_opt(
                "SELECT paused FROM fw_queue_state WHERE queue = ?1",
                &[Val::T(queue.into())],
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
        let table = ddl::queue_table(queue);
        let sql = format!(
            "SELECT o.due_at FROM \"{table}\" AS o INDEXED BY \"{}\" \
             WHERE o.state IN {} AND (o.state = 'pending' OR NOT ({exhausted})) \
             ORDER BY o.due_at LIMIT 1",
            ddl::claim_index(queue),
            lower::ACTIVE
        );
        match db.query_opt(&sql, &[])? {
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
        let request_id = request_id.to_owned();
        match self.read(&key, move |db| {
            let r = db.query_opt(
                "SELECT response FROM fw_requests WHERE request_id = ?1",
                &[Val::T(request_id)],
            )?;
            Ok(r.and_then(|r| r[0].opt_text().ok().flatten().map(str::to_owned)))
        }) {
            Err(Error::SpaceNotFound) => Ok(None),
            result => result,
        }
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

fn if_not_exists(s: &str) -> String {
    s.replacen("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1)
        .replacen("CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ", 1)
}

fn is_no_directory(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

fn stores_schema(db: &mut Db) -> Result<bool> {
    Ok(db.query_opt("SELECT 1 FROM fw_space", &[])?.is_some())
}

fn upgrade_layout(db: &mut Db) -> Result<()> {
    let Some(row) = db.query_opt("SELECT schema_doc FROM fw_space", &[])? else {
        return Ok(());
    };
    let schema: Schema = serde_json::from_str(row[0].text()?)
        .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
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
        if let Err(e) = done {
            let _ = db.batch("ROLLBACK");
            return Err(e.into());
        }
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::sync_channel;
    use std::time::{Duration, Instant};

    use fireweed_dsl::{ScopeOptions, from_yaml};

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fw-turso-lane-{tag}-{}-{}",
            std::process::id(),
            system_now()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn simple_schema() -> Schema {
        from_yaml(
            "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
        )
        .unwrap()
    }

    fn scope_opts(id: &str, lock_wait: Duration) -> ScopeOptions {
        let mut opts = ScopeOptions::new(id, time::format(system_now()), "digest-1");
        opts.limits.lock_wait = lock_wait;
        opts.limits.idle = Duration::from_secs(10);
        opts
    }

    #[test]
    fn absent_space_keeps_one_lane_until_queued_work_drains() {
        let dir = scratch("absent");
        let engine = TursoExecutor::open(Config::new(&dir)).unwrap();
        let key = SpaceKey::new("t", "missing");
        let schema = simple_schema();

        let (entered_tx, entered_rx) = sync_channel(1);
        let (release_tx, release_rx) = sync_channel(1);
        let blocker_lease = engine.shared.acquire_lane(&key);
        let lane_ptr = Arc::as_ptr(&blocker_lease.lane);
        let blocker = blocker_lease.lane.start(move |reply| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            reply.send(());
        });
        entered_rx.recv().unwrap();

        let s1 = engine.session();
        let read = std::thread::spawn(move || s1.blocking_get_schema("t", "missing"));
        let wait_start = Instant::now();
        while lock(&engine.shared.lanes).get(&key).map(|s| s.in_flight) != Some(2) {
            assert!(wait_start.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(20));
        let s2 = engine.session();
        let schema_clone = schema.clone();
        let create = std::thread::spawn(move || {
            s2.blocking_apply_schema("t", "missing", &schema_clone, None)
        });

        let wait_start = Instant::now();
        loop {
            let in_flight = lock(&engine.shared.lanes).get(&key).map(|s| s.in_flight);
            if in_flight == Some(3) {
                break;
            }
            assert!(
                wait_start.elapsed() < Duration::from_secs(2),
                "in_flight={in_flight:?}"
            );
            std::thread::yield_now();
        }
        assert_eq!(
            lock(&engine.shared.lanes)
                .get(&key)
                .map(|s| Arc::as_ptr(&s.lane)),
            Some(lane_ptr)
        );

        let opts = scope_opts("short-wait", Duration::from_millis(80));
        assert_eq!(
            engine
                .session()
                .blocking_open_scope("t", "missing", &opts)
                .err(),
            Some(Error::Busy)
        );
        assert_eq!(
            lock(&engine.shared.lanes)
                .get(&key)
                .map(|s| Arc::as_ptr(&s.lane)),
            Some(lane_ptr)
        );

        release_tx.send(()).unwrap();
        blocker.wait();
        drop(blocker_lease);
        assert_eq!(read.join().unwrap().unwrap(), None);
        assert!(create.join().unwrap().is_ok());

        let (b2_tx, b2_rx) = sync_channel(1);
        let (r2_tx, r2_rx) = sync_channel(1);
        let absent2 = SpaceKey::new("t", "still-missing");
        let b2_lease = engine.shared.acquire_lane(&absent2);
        let b2_job = b2_lease.lane.start(move |reply| {
            b2_tx.send(()).unwrap();
            r2_rx.recv().unwrap();
            reply.send(());
        });
        b2_rx.recv().unwrap();
        let s3 = engine.session();
        let read2 = std::thread::spawn(move || s3.blocking_get_schema("t", "still-missing"));
        let wait_start = Instant::now();
        while lock(&engine.shared.lanes)
            .get(&absent2)
            .map(|s| s.in_flight)
            != Some(2)
        {
            assert!(wait_start.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }
        r2_tx.send(()).unwrap();
        b2_job.wait();
        drop(b2_lease);
        assert_eq!(read2.join().unwrap().unwrap(), None);
        let wait_start = Instant::now();
        while lock(&engine.shared.lanes).contains_key(&absent2) {
            assert!(wait_start.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }

        engine.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn release_retains_live_lane_until_active_and_queued_work_drains() {
        let dir = scratch("release");
        let store = Arc::new(ship::DirLogStore::new(dir.join("log")));
        let mut cfg = Config::new(dir.join("db"));
        cfg.shipping = Some(ship::Shipping::new(store, "fw", ship::Ownership::Granted));
        let engine = TursoExecutor::open(cfg).unwrap();
        let key = SpaceKey::new("t", "s");
        engine.acquire(&key, 1).unwrap();
        engine
            .session()
            .blocking_apply_schema("t", "s", &simple_schema(), None)
            .unwrap();
        let lane_ptr = Arc::as_ptr(&lock(&engine.shared.lanes).get(&key).unwrap().lane);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let scope = match engine
            .session()
            .blocking_open_scope("t", "s", &scope_opts("hold", Duration::from_secs(5)))
            .unwrap()
        {
            fireweed_dsl::Opened::Fresh(s) => s,
            other => panic!("unexpected {other:?}"),
        };

        let e_rel = engine.clone();
        let k_rel = key.clone();
        let (rel_done_tx, rel_done_rx) = sync_channel(1);
        let rel_thread = std::thread::spawn(move || {
            let r = e_rel.release(&k_rel);
            rel_done_tx.send(()).unwrap();
            r
        });

        let wait_start = Instant::now();
        while lock(&engine.shared.lanes).get(&key).map(|s| s.in_flight) < Some(2) {
            assert!(wait_start.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }
        assert!(rel_done_rx.recv_timeout(Duration::from_millis(80)).is_err());
        assert_eq!(
            lock(&engine.shared.lanes)
                .get(&key)
                .map(|s| Arc::as_ptr(&s.lane)),
            Some(lane_ptr)
        );
        assert_eq!(
            engine
                .session()
                .blocking_open_scope("t", "s", &scope_opts("during", Duration::from_millis(80)))
                .err(),
            Some(Error::Busy)
        );

        let s_after = engine.session();
        let after = std::thread::spawn(move || s_after.blocking_get_schema("t", "s"));
        std::thread::sleep(Duration::from_millis(30));

        rt.block_on(scope.commit(serde_json::json!(1))).unwrap();
        assert!(rel_thread.join().unwrap().is_ok());
        assert_eq!(after.join().unwrap().unwrap_err(), Error::NotOwner);
        let wait_start = Instant::now();
        while lock(&engine.shared.lanes).contains_key(&key) {
            assert!(wait_start.elapsed() < Duration::from_secs(2));
            std::thread::yield_now();
        }

        engine.close().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
