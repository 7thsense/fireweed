//! The local executor for Fireweed's data-plane DSL (API-008): one Turso
//! MVCC database per space on local disk, with an optional log shipped to
//! object storage (ADR-027 §4, §Durability).
//!
//! [`TursoExecutor`] and [`Session`] implement [`fireweed_dsl::Executor`]:
//! `apply_schema` creates a space's tables and indexes from its schema,
//! `execute` runs a program as one transaction of SQL statements over them,
//! with the PostgreSQL executor's results, and `sweep` writes back
//! time-driven state and deletes what retention has expired. The trait's
//! calls run on tokio's blocking pool; a [`Session`]'s `blocking_*` methods
//! do the same work on the calling thread.
//!
//! **One writer per space.** An engine holds a space's files with a file
//! lock and runs its programs one at a time. It keeps open database handles
//! and, with shipping, each space's log state; it keeps no copies of rows,
//! no cached schemas and no loaded queues. Each call reads the space's
//! schema row, checks the program, and runs it.
//!
//! **Ownership** (ADR-027 §10). With shipping, the embedder's control plane
//! decides which engine writes a space and at what epoch.
//! [`ship::Ownership::Granted`] serves only the spaces granted with
//! [`TursoExecutor::acquire`]: any other request fails with `NotOwner` and
//! never takes the space over. [`TursoExecutor::release`] ends one space's
//! grant. [`ship::Ownership::All`] makes the engine the one writer for every
//! space under its prefix.
//!
//! The per-space grant mutex protects its epoch and generation. An opener
//! holds its per-space opening guard and file lock across restore and local
//! initialization. With an existing log, it validates the grant and writes
//! the takeover under the grant mutex before opening and upgrading the
//! database. It checks the grant again before queuing a base and publishing
//! the handle under that mutex. A new log starts with its base, so a stopped
//! open cannot leave a takeover without a restorable image.
//! Release invalidates the grant and waits for the published handle to flush
//! and close. An unpublished opener can finish local work but cannot publish.
//! Crash and close stop admission, wait for in-flight open guards, then close
//! published handles. Crash abandons their uploads and close flushes them.
//!
//! **Time.** By default each space uses the system clock with a
//! nondecreasing floor while the space is open. [`TursoExecutor::with_clock`]
//! supplies timestamps directly. A [`Session`] can also fix its timestamp,
//! as PostgreSQL's `fireweed.now` setting does in conformance tests.
//!
//! **Durability** (ADR-027 §Durability): `fire_and_forget` commits without
//! an fsync; `tracked` after an fsync; `durable` (the default) once the
//! commit's log frames and every earlier one are in object storage. Without
//! [`ship::Shipping`] a `durable` program reaches `tracked`. The response
//! reports the level reached.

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
mod run;
#[cfg(feature = "s3")]
pub mod s3;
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

use fireweed_dsl::time::Clock;
use fireweed_dsl::{Applied, Durability, Error, Program, Response, Result, Schema, Swept};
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

/// Logical log growth that triggers a concurrent background `Passive`
/// checkpoint to keep Turso's in-memory MVCC store small without blocking
/// commits.
const PASSIVE_CHECKPOINT_BYTES: u64 = 4 << 20;

/// Logical log size on a non-shipping space that triggers a post-reply
/// `Truncate` checkpoint if continuous writes kept `Passive` checkpoints from
/// reclaiming the logical log and WAL.
const LOCAL_TRUNCATE_BYTES: u64 = 32 << 20;

/// Minimum unflushed log bytes before running a pre-flush `Passive`
/// checkpoint ahead of a `Truncate` checkpoint.
const PREFLUSH_MIN_BYTES: u64 = 512 << 10;

struct CheckpointerQueue {
    jobs: VecDeque<sql::PassiveCheckpoint>,
    closed: bool,
}

/// Shared background pool running concurrent `Passive` MVCC checkpoints for
/// all spaces (zero per-space threads).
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
    /// `None` after a failure that left the database in an unknown state:
    /// the next request opens it again ([`Session::ready`]).
    db: Option<Db>,
    /// The latest request time used, so the clock never goes back.
    floor: i64,
    shipper: Option<Arc<ship::SpaceShipper>>,
    /// Released while a request waited for it: refuse the request.
    released: bool,
    /// The schema last read, with its version: programs reuse it while
    /// `fw_space` still holds that version. Cleared whenever a schema is
    /// applied.
    schema: Option<(i64, Arc<Schema>)>,
    /// Logical log offset when the last background `Passive` checkpoint
    /// started in the current generation.
    last_passive_off: u64,
    /// Whether a pre-flush `Passive` checkpoint has already been triggered
    /// ahead of the current generation's `Truncate` checkpoint.
    passive_pre_flushed: bool,
    /// Whether the last transaction on this space ran with fsync enabled
    /// (the crate's tests).
    #[cfg(feature = "probe")]
    last_sync: Option<bool>,
    lock: Option<File>,
}

impl OpenSpace {
    /// The database, which [`Session::ready`] has opened.
    fn db(&mut self) -> &mut Db {
        self.db.as_mut().expect("the space's database is open")
    }

    /// Closes the database, which drops any open transaction. The space
    /// keeps its file lock, and its shipper until the next request opens the
    /// database again.
    fn close_db(&mut self) {
        self.schema = None;
        let db = self.db.take();
        // After a panic inside Turso, closing may panic too.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(db)));
    }

    /// Ends a transaction that didn't commit. If it can't be rolled back,
    /// closes the database.
    fn roll_back(&mut self) {
        let r = catch_unwind(AssertUnwindSafe(|| self.db().rollback()));
        if !matches!(r, Ok(Ok(()))) {
            self.close_db();
        }
    }
}

/// A space's explicit epoch and the generation used to revoke openers.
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

/// One caller at a time opens a space while other callers wait; `users`
/// counts callers that hold or wait for the guard so its map entry is
/// removed only when the last one is done.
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
        // Registration and removal both hold the map lock, including on unwind.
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
    /// Each open space's thread (see [`lane`]).
    lanes: Mutex<HashMap<SpaceKey, Arc<lane::Lane>>>,
    /// Each space's open guard: one caller opens a space at a time, while
    /// the engine-wide `spaces` lock stays free for other spaces
    /// ([`Session::space`]).
    opening: Mutex<HashMap<SpaceKey, Arc<OpenGuard>>>,
    /// Test-only hook delaying a space's open, keyed by space, so tests can
    /// hold an open mid-flight without sleeping for seconds.
    #[cfg(test)]
    open_hook: Mutex<HashMap<SpaceKey, Arc<dyn Fn() + Send + Sync>>>,
    /// Test-only hook after an opener has taken its open guard and before it
    /// waits on it, so tests can observe a retry waiting on the same guard.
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

/// Closes a published space and waits for what it committed to ship, as a
/// release does once the entry is out of the cache.
fn finish_release_space(h: Arc<Mutex<OpenSpace>>) -> Result<()> {
    // Waits for the request running on the space, if any.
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
    fn grant_slot(&self, key: &SpaceKey) -> Arc<Mutex<GrantSlot>> {
        lock(&self.grants).entry(key.clone()).or_default().clone()
    }

    /// Drops a key's grant entry once nothing depends on it: no explicit
    /// epoch, and no other holder (an in-flight open keeps its clone and
    /// its generation check, so a release still invalidates it). Takes the
    /// caller's clone, which with the map's makes two. Holders clone under
    /// the map lock, so the count cannot rise while it is held.
    fn prune_grant(&self, key: &SpaceKey, slot: &Arc<Mutex<GrantSlot>>) {
        let mut grants = lock(&self.grants);
        if grants
            .get(key)
            .is_some_and(|cur| Arc::ptr_eq(cur, slot) && Arc::strong_count(slot) == 2)
            && lock(slot).epoch.is_none()
        {
            grants.remove(key);
        }
    }

    /// The epoch a slot currently grants: its explicit epoch, else the
    /// configured epoch under `Ownership::All`; `NotGranted` under
    /// `Ownership::Granted` without an explicit grant.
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

    /// Captures the exact grant an open starts under: its epoch and
    /// generation, read atomically from the grant slot.
    fn capture_grant(&self, key: &SpaceKey) -> Result<(Arc<Mutex<GrantSlot>>, GrantToken)> {
        let slot = self.grant_slot(key);
        let token = {
            let g = lock(&slot);
            let token = self.check_running().and_then(|()| {
                Ok(GrantToken {
                    epoch: self.effective_epoch(&g)?,
                    generation: g.generation,
                })
            });
            drop(g);
            match token {
                Ok(t) => t,
                Err(e) => {
                    self.prune_grant(key, &slot);
                    return Err(e);
                }
            }
        };
        Ok((slot, token))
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
            // A waiter that acquires this guard later will fail admission
            // before it touches any files.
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

    /// Uses the supplied clock for every transaction, schema changes
    /// included: each transaction samples it once, as PostgreSQL sets
    /// `fireweed.now` per transaction attempt.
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

    /// Abandons the engine in process, as a crash would: nothing more ships,
    /// queued log bytes are dropped, and the spaces' file locks are
    /// released.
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
        let space = lock(&self.shared.spaces).get(key).cloned();
        space.is_some_and(|s| lock(&s).shipper.as_ref().is_some_and(|sh| sh.is_fenced()))
    }

    /// Grants this engine the space at `epoch`, as the control plane
    /// decided (ADR-027 §10), and opens it now when it exists: restoring
    /// it from the log if a lower epoch wrote it last, and writing a
    /// takeover record. A space that doesn't exist yet is created at this
    /// epoch by its first `apply_schema`. Returns whether it exists.
    ///
    /// If the space is open at another epoch, it is released first. Without
    /// shipping there is no log and no epoch: this only opens the space.
    /// Blocks on object storage; call it from a blocking thread.
    pub fn acquire(&self, key: &SpaceKey, epoch: u64) -> Result<bool> {
        check::space_ids(&key.tenant, &key.space)?;
        if self.shared.cfg.shipping.is_some() {
            let slot = self.shared.grant_slot(key);
            let to_release = {
                let mut g = lock(&slot);
                self.shared.check_running()?;
                // A published space has the epoch current under this slot.
                // Remove it atomically with a change of grant.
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
                // The old grant's flush may fail (fenced, store down); the
                // new grant proceeds either way.
                let _ = finish_release_space(h);
            }
        }
        Ok(self.session().space(key, false)?.is_some())
    }

    /// Ends this engine's grant of the space, as when its lease ends: waits
    /// until what it committed has shipped, then closes it. Later requests
    /// fail with `NotOwner` (with [`ship::Ownership::All`] they open it
    /// again), as do `durable` waits that can no longer complete. Other
    /// spaces keep serving. Fails if the space's log could not be shipped
    /// (for example, a later owner fenced it); it is closed regardless.
    pub fn release(&self, key: &SpaceKey) -> Result<()> {
        check::space_ids(&key.tenant, &key.space)?;
        let slot = self.shared.grant_slot(key);
        let h = {
            // Invalidate every in-flight open of this key under the same
            // slot lock publication uses, and take any published entry out
            // of the cache atomically with the grant change.
            let mut g = lock(&slot);
            g.generation += 1;
            g.epoch = None;
            lock(&self.shared.spaces).remove(key)
        };
        lock(&self.shared.lanes).remove(key);
        let released = match h {
            Some(h) => finish_release_space(h),
            None => Ok(()),
        };
        // The key needs no entry once the release leaves no grant; an open
        // still in flight keeps it, and its generation check.
        self.shared.prune_grant(key, &slot);
        released
    }

    pub fn shipper(&self, key: &SpaceKey) -> Option<Arc<ship::SpaceShipper>> {
        let space = lock(&self.shared.spaces).get(key).cloned();
        space.and_then(|s| lock(&s).shipper.clone())
    }

    /// Stops accepting opens, waits for in-flight opens to leave their
    /// guards, then flushes and closes the published spaces.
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

/// What a commit waits on for `durable`: the shipper and the commit index.
type Wait = Option<(Arc<ship::SpaceShipper>, u64)>;

// Keep early returns inside the timed operation when telemetry is enabled.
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

    /// The request time now, as RFC 3339. Takes its sample the way a
    /// transaction does: the session's fixed instant, else one reading of
    /// the engine's clock rendered canonically, else the system clock. An
    /// unreadable clock reading is reported as it came; a transaction that
    /// reads it refuses it with [`Error::Invalid`].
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

    /// One sample of a transaction's time: the session's fixed instant,
    /// else the engine's clock, else the system clock held up by the space
    ///'s floor. Every transaction takes it this way, schema changes
    /// included.
    fn now(&self, sp: &mut OpenSpace) -> Result<i64> {
        match (self.now, &self.clock) {
            (Some(t), _) => Ok(t),
            (None, Some(clock)) => lower::timestamp(&clock()),
            (None, None) => {
                let t = system_now().max(sp.floor);
                sp.floor = t;
                Ok(t)
            }
        }
    }

    fn space(&self, key: &SpaceKey, create: bool) -> Result<Option<Arc<Mutex<OpenSpace>>>> {
        self.shared.check_running()?;
        if let Some(s) = lock(&self.shared.spaces).get(key) {
            return Ok(Some(s.clone()));
        }
        // One caller opens a given space at a time, on its own guard, so the
        // engine-wide `spaces` lock is never held across the open -- which can
        // run long over a big table's layout upgrade -- and other spaces keep
        // being served. Callers that arrive while the space opens wait on its
        // guard and then find it published, or try the open themselves if it
        // failed. Each caller holds a reference on the guard until its wait
        // ends, so a failed opener removes the entry only after the last
        // waiter/taker is done with it.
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

    /// Opens `key` while holding its open guard, and publishes it only while
    /// the grant captured before the open is still current.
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
        let (slot, token) = self.shared.capture_grant(key)?;
        let opened = self.open_granted(key, create, token, &slot);
        // A grant nothing holds or depends on goes with the open.
        self.shared.prune_grant(key, &slot);
        opened
    }

    fn open_granted(
        &self,
        key: &SpaceKey,
        create: bool,
        token: GrantToken,
        slot: &Arc<Mutex<GrantSlot>>,
    ) -> Result<Option<Arc<Mutex<OpenSpace>>>> {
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
        let s = self.open_space(key, &dir, &db_path, token, slot)?;
        Ok(Some(s))
    }

    fn open_space(
        &self,
        key: &SpaceKey,
        dir: &Path,
        db_path: &Path,
        token: GrantToken,
        slot: &Arc<Mutex<GrantSlot>>,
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
        // Test-only: hold this open mid-flight after it has taken the space's
        // file lock, without holding any engine-wide lock.
        #[cfg(test)]
        {
            let hook = lock(&self.shared.open_hook).get(key).cloned();
            if let Some(hook) = hook {
                hook();
            }
        }
        // Fail before restoring, taking over or uploading anything if the
        // grant changed while the open was held at the hook.
        self.shared.check_grant(&lock(slot), token)?;
        let Some(ship_cfg) = self.shared.cfg.shipping.as_ref() else {
            let db = self.open_local_db(db_path, true)?;
            let g = lock(slot);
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
                let g = lock(slot);
                self.shared.check_grant(&g, token)?;
                prepared.take_over()?
            };
            let Some(opened) = opened else {
                // Another writer took the sequence; restore its latest state.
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
            let g = lock(slot);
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

    /// Starts a new owner's log once its database is open. A takeover, kept
    /// local files and a new space queue a full base. A space restored at
    /// its own epoch whose initialization left the local log as restored
    /// queues nothing: the log already holds its image.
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

    /// Opens a space's database file, its catalog and any older-layout
    /// indexes, with the space's file lock already held.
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

    /// Reopens the database of an already-open space whose file lock is held
    /// and, with shipping, its log at `epoch`.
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

    /// Admits a request (see [`Session::admit`]), and opens the space's
    /// database again if a failure closed it. What committed is in the
    /// local files; with shipping, the log restarts from them with a new
    /// base. If that fails, so does the request, and the next one tries
    /// again.
    fn ready(&self, key: &SpaceKey, sp: &mut OpenSpace, write: bool) -> Result<()> {
        Self::admit(sp, write)?;
        // A read outside a transaction panicked inside Turso.
        if sp.db.as_ref().is_some_and(Db::interrupted) {
            sp.close_db();
        }
        if sp.db.is_some() {
            return Ok(());
        }
        self.shared.check_running()?;
        // Earlier commits ship first: requests may be waiting on them, and
        // their bytes are read from the local log.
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

    /// Before a request: refuses it if the space is fenced, or, for a
    /// write, if shipping is behind.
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

    /// Captures what a commit wrote to the local log and returns what
    /// `durable` waits on. A replay waits on the commits before it, which
    /// hold the effects it reports. Checkpointing runs afterwards, off the
    /// committing caller's path (see [`Session::maybe_checkpoint`]).
    fn settle(sp: &mut OpenSpace, replay: bool) -> Result<Wait> {
        let Some(sh) = sp.shipper.clone() else {
            return Ok(None);
        };
        let earlier = sh.watermarks().0;
        let n = sh.after_commit()?;
        Ok(Some((sh, if replay { earlier } else { n })))
    }

    /// Handles fast checkpoint bookkeeping (resetting counters and submitting
    /// non-blocking background `Passive` MVCC checkpoints) before replying to
    /// the caller, and returns `true` only when a synchronous `Truncate`
    /// checkpoint must run after `reply.send`.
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
                // A background `Passive` checkpoint reclaimed the log while idle.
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

    /// Runs the synchronous generation-cutting `Truncate` checkpoint after the
    /// committing caller has already received its reply.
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

    /// Runs `f` in a transaction on the space, commits, and ships. If `f`
    /// fails or panics, the transaction is rolled back and the space keeps
    /// serving; a panic is raised again in the caller.
    fn transaction<T: Send + 'static>(
        &self,
        key: &SpaceKey,
        create: bool,
        write: bool,
        fsync: bool,
        need_wait: bool,
        f: impl FnOnce(&mut Db, i64, &mut Counters) -> Result<(T, bool)> + Send + 'static,
    ) -> Result<(T, Wait)> {
        let h = self.space(key, create)?.ok_or(Error::SpaceNotFound)?;
        let lane = lock(&self.shared.lanes)
            .entry(key.clone())
            .or_default()
            .clone();
        // On the space's own thread; this caller waits for its result.
        let this = self.clone();
        let key = key.clone();
        lane.run_reply(move |reply| {
            let mut g = lock(&h);
            let sp = &mut *g;
            // Between `BEGIN` and `COMMIT`.
            let uncommitted = Cell::new(false);
            let r = catch_unwind(AssertUnwindSafe(|| {
                this.ready(&key, sp, write)?;
                let now = this.now(sp)?;
                sp.db().set_sync(fsync)?;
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
                // Taken, so a panic leaves no cached schema behind.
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
                    // Our own code panicked between statements: roll back. From
                    // inside Turso, or from `COMMIT` on, the database's state is
                    // unknown: close it, and the local files decide what committed
                    // when the next request opens it.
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
        })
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

    /// [`Executor::apply_schema`](fireweed_dsl::Executor::apply_schema), on the
    /// calling thread.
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

    /// [`Executor::get_schema`](fireweed_dsl::Executor::get_schema), on the
    /// calling thread.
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

    /// [`Executor::execute_batch`](fireweed_dsl::Executor::execute_batch), on
    /// the calling thread: runs independent programs in one space as one
    /// transaction with one commit (API-008 §Batches). Each runs under its own
    /// savepoint, so one that fails or rejects leaves the others alone.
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
                    for p in &owned {
                        let p_asked = asked_durability(p);
                        let r = check::request(p).and_then(|request| {
                            db.batch("SAVEPOINT open")?;
                            let r = program(db, now, p, &request, p_asked, counters);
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

    /// Writes back time-driven state and deletes what retention has
    /// expired, at most `batch` rows per object (API-008 §Time). Blocks the
    /// calling thread.
    pub fn blocking_sweep(&self, tenant: &str, space: &str, batch: u32) -> Result<Swept> {
        check::space_ids(tenant, space)?;
        let key = SpaceKey::new(tenant, space);
        let (out, _) =
            self.transaction(&key, false, true, true, false, move |db, now, counters| {
                let schema = load_schema(db)?.0;
                let mut run = Run {
                    db,
                    schema: &schema,
                    now,
                    counters,
                };
                Ok((run.sweep(batch as i64, schema.request_retention.0)?, false))
            })?;
        #[cfg(feature = "telemetry")]
        telemetry::sweep(&out);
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

    /// Whether the space's last transaction ran with fsync enabled (the
    /// crate's tests).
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

/// A shipped generation cut completes once its checkpoint image is queued.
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

/// `CREATE TABLE` / `CREATE INDEX` with `IF NOT EXISTS`, so opening a space
/// can create its catalog every time.
fn if_not_exists(s: &str) -> String {
    s.replacen("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1)
        .replacen("CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ", 1)
}

/// Opening a space made by an earlier release: gives each queue table the
/// current indexes (see [`ddl::layout_upgrade`]) in one transaction, once.
/// A space with no schema yet has nothing to upgrade. Index builds over big
/// tables outlast any short statement budget, so the whole upgrade runs
/// without one ([`Db::run_unbounded`]); each queue commits on its own, so an
/// interrupted upgrade retries cleanly on the next open.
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

/// The durability level a program asks for (API-008 §Durability, ADR-027 D73).
/// Writing or recorded programs default to `durable`; unrecorded read-only
/// programs wait for nothing (`None`) unless they explicitly name `durable`.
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

/// The space's schema and request horizon.
fn load_schema(db: &mut Db) -> Result<(Schema, Option<i64>)> {
    let row = db
        .query_opt("SELECT schema_doc, horizon FROM fw_space", &[])?
        .ok_or(Error::SpaceNotFound)?;
    let schema = serde_json::from_str(row[0].text()?)
        .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
    Ok((schema, row[1].opt_int()?))
}

/// The system clock in microseconds since the Unix epoch.
fn system_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// The space's schema and request horizon. The schema is parsed once per
/// version: a program reads the version and horizon, and the document only
/// when the cached version is not the stored one.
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

/// Runs one program inside the open transaction. Returns its response and
/// whether it was a replay. A rejection rolls back its statements but keeps
/// the request record (API-008 §Transactions).
fn program(
    db: &mut Db,
    now: i64,
    p: &Program,
    request: &check::Request,
    asked: Option<Durability>,
    counters: &mut Counters,
) -> Result<(Response, bool)> {
    let (schema, horizon) = cached_schema(db, counters)?;
    let schema = &*schema;
    let mut recorded: Option<(String, Option<String>)> = None;
    if let (Some(rid), Some(issued)) = (&p.request_id, request.issued_at) {
        if issued > now + 300_000_000 {
            return Err(Error::Invalid(
                "issued_at is more than 5 minutes ahead of the clock".into(),
            ));
        }
        let retention = schema.request_retention.0.saturating_mul(1000);
        if issued < horizon.unwrap_or(i64::MIN).max(now - retention) {
            return Err(Error::RequestExpired);
        }
        // The record is written once, with the response, when the program
        // ends. A duplicate is found by reading: this connection is the
        // space's only writer, and a batch's earlier programs have already
        // written theirs inside the same transaction.
        if let Some(r) = db.query_opt(
            "SELECT fingerprint, response FROM fw_requests WHERE request_id = ?1",
            &[Val::T(rid.clone())],
        )? {
            recorded = Some((r[0].text()?.to_owned(), r[1].opt_text()?.map(str::to_owned)));
        }
    }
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
        return Ok((resp, true));
    }
    db.batch("SAVEPOINT program")?;
    let mut results = fireweed_dsl::exec::Results::default();
    {
        let mut run = Run {
            db: &mut *db,
            schema,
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
    if let (Some(rid), Some(issued)) = (&p.request_id, request.issued_at) {
        // Claims are recorded as ids and tokens; a replay re-reads the items.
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
    Ok((resp, no_write))
}
