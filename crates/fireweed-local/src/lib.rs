//! Local engine for the Fireweed data-plane interface (API-006 §Local
//! engine; Turso-queue plan, phase L1).
//!
//! - One database per space under a root directory, with one writer: every
//!   request on a space runs under that space's mutex, and every write
//!   request is one transaction (rule 1).
//! - Two storage arms: Turso with `journal_mode = mvcc` (the engine) and
//!   SQLite in WAL mode (the comparison arm, plan §3.7).
//! - The request logic is `fireweed-interface-engine`, shared with the
//!   in-memory and PostgreSQL implementations. Like PostgreSQL's first
//!   increment, a request loads the objects it references and writes back
//!   the records that changed.
//! - Durability (§Durability): `FireAndForget` commits without fsync,
//!   `Tracked` (the default) after the local fsync. `Durable` is offered
//!   only when the engine ships its log (see [`ship`]).
//! - Sharing is `SingleProcess` per space: a second engine opening a space
//!   another live engine holds gets `SpaceBusy` (an advisory lock on the
//!   space's lock file). [`LocalDataPlane::peer`] gives another handle on
//!   the same engine, for the conformance suite's peer hook.
//!
//! Not yet done (plan §3.4, §3.5): indexed SQL claims and lazy lease expiry
//! in SQL, loading only the records a request touches, MVCC snapshot reads
//! concurrent with the writer, group batching of commits.

mod need;
#[cfg(feature = "s3")]
pub mod s3;
pub mod ship;
pub mod sql;
mod store;

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use fireweed_interface::*;
use fireweed_interface_engine::Space;
use fireweed_interface_engine::handlers::{self, Profile};
use sql::Sql as _;

pub use sql::Backend;

const LOCAL: Profile = Profile {
    offered: &[DurabilityLevel::FireAndForget, DurabilityLevel::Tracked],
    default_durability: DurabilityLevel::Tracked,
};

const SHIPPING: Profile = Profile {
    offered: &[
        DurabilityLevel::FireAndForget,
        DurabilityLevel::Tracked,
        DurabilityLevel::Durable,
    ],
    default_durability: DurabilityLevel::Tracked,
};

/// The per-space DDL (for tools and tests).
pub fn ddl() -> &'static [&'static str] {
    store::DDL
}

pub fn default_limits() -> ImplementationLimits {
    ImplementationLimits {
        max_ops_per_commit: 64,
        max_entries_per_commit: 10_000,
        max_request_bytes: 8 << 20,
        max_in_list: 1000,
        max_writer_scan_rows: 50_000,
        max_read_scan_rows: 5_000_000,
        max_cohort_size: 0,
        max_selector_affected: 10_000,
        max_body_bytes: 2 << 20,
        max_value_bytes: 256 << 10,
        max_set_values: 128,
        max_dry_run_count: 100_000,
        max_read_rows: 1000,
        max_claim_batch_size: 1000,
        max_lease_duration_ms: 3_600_000,
        max_request_id_retention_ms: 7 * 86_400_000,
        max_objects_per_space: 256,
    }
}

/// How to construct an engine.
#[derive(Clone)]
pub struct Config {
    /// Root directory; each space is a database under it.
    pub dir: PathBuf,
    pub backend: Backend,
    pub limits: ImplementationLimits,
    /// Log shipping and the ownership epoch (API-006 §Local engine rules
    /// 2–4). `None`: no shipping, no `Durable`.
    pub shipping: Option<ship::Shipping>,
}

impl Config {
    pub fn new(dir: impl Into<PathBuf>, backend: Backend) -> Self {
        Self {
            dir: dir.into(),
            backend,
            limits: default_limits(),
            shipping: None,
        }
    }
}

struct OpenSpace {
    db: Box<dyn sql::Sql>,
    /// The latest time a read fixed; no later write gets an earlier time
    /// (API-006 §Time rule 3).
    read_floor: i64,
    shipper: Option<Arc<ship::SpaceShipper>>,
    _lock: File,
}

struct Shared {
    cfg: Config,
    spaces: Mutex<HashMap<SpaceKey, Arc<Mutex<OpenSpace>>>>,
    uploader: OnceLock<ship::Uploader>,
    /// Set by [`LocalDataPlane::crash`]: the engine serves nothing more.
    abandoned: std::sync::atomic::AtomicBool,
}

pub struct LocalDataPlane {
    clock: Arc<dyn Clock>,
    shared: Arc<Shared>,
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

impl LocalDataPlane {
    pub fn open(cfg: Config, clock: Arc<dyn Clock>) -> DpResult<Self> {
        std::fs::create_dir_all(&cfg.dir)
            .map_err(|e| DataPlaneError::Unavailable(e.to_string()))?;
        Ok(Self {
            clock,
            shared: Arc::new(Shared {
                cfg,
                spaces: Mutex::new(HashMap::new()),
                uploader: OnceLock::new(),
                abandoned: std::sync::atomic::AtomicBool::new(false),
            }),
        })
    }

    /// Another handle on the same engine (same open spaces, same writer),
    /// with its own clock.
    pub fn peer(&self, clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            shared: self.shared.clone(),
        }
    }

    /// Abandons the engine as a crash would, for tests: every open space is
    /// dropped without a clean close (no flush, no shipping of what is still
    /// queued), its lock is released, and every later request fails. Only
    /// what the commits themselves made durable remains, as after a kill.
    pub fn crash(&self) {
        self.shared
            .abandoned
            .store(true, std::sync::atomic::Ordering::Release);
        let spaces: Vec<_> = {
            let mut m = self.shared.spaces.lock().unwrap_or_else(|p| p.into_inner());
            m.drain().map(|(_, v)| v).collect()
        };
        for s in &spaces {
            if let Some(sh) = &s.lock().unwrap_or_else(|p| p.into_inner()).shipper {
                sh.abandon();
            }
        }
    }

    /// The spaces this engine has open.
    pub fn open_spaces(&self) -> Vec<SpaceKey> {
        let m = self.shared.spaces.lock().unwrap_or_else(|p| p.into_inner());
        m.keys().cloned().collect()
    }

    /// Whether a higher epoch has fenced this engine's copy of `key`.
    pub fn is_fenced(&self, key: &SpaceKey) -> bool {
        let m = self.shared.spaces.lock().unwrap_or_else(|p| p.into_inner());
        m.get(key).is_some_and(|s| {
            s.lock()
                .unwrap_or_else(|p| p.into_inner())
                .shipper
                .as_ref()
                .is_some_and(|sh| sh.is_fenced())
        })
    }

    /// Opens `key` now rather than on its first request. With shipping,
    /// this is the takeover: it restores the space if a lower epoch wrote
    /// it last and writes the takeover record, which fences the previous
    /// owner. The control plane calls it when it grants this engine the
    /// space. Returns whether the space exists (locally or in the log).
    pub fn acquire(&self, key: &SpaceKey) -> DpResult<bool> {
        Ok(self.space(key, false)?.is_some())
    }

    /// The space's shipper, if it is open with shipping (for tests).
    pub fn shipper(&self, key: &SpaceKey) -> Option<Arc<ship::SpaceShipper>> {
        let m = self.shared.spaces.lock().unwrap_or_else(|p| p.into_inner());
        m.get(key)
            .and_then(|s| s.lock().unwrap_or_else(|p| p.into_inner()).shipper.clone())
    }

    /// Closes every open space, releasing their locks. With shipping, waits
    /// until every commit is shipped (a clean handover, rule 5).
    pub fn close(&self) -> DpResult<()> {
        let spaces: Vec<_> = {
            let mut m = self.shared.spaces.lock().unwrap_or_else(|p| p.into_inner());
            m.drain().map(|(_, v)| v).collect()
        };
        for s in spaces {
            let sp = s.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(sh) = &sp.shipper {
                sh.flush()?;
            }
        }
        Ok(())
    }

    fn profile(&self) -> &'static Profile {
        if self.shared.cfg.shipping.is_some() {
            &SHIPPING
        } else {
            &LOCAL
        }
    }

    fn limits(&self) -> &ImplementationLimits {
        &self.shared.cfg.limits
    }

    fn now(&self) -> i64 {
        self.clock.now().0
    }

    /// Before a request: a fenced space answers `InstanceSuperseded`; a
    /// write is also refused while shipping is behind.
    fn admit(sp: &OpenSpace, write: bool) -> DpResult<()> {
        match &sp.shipper {
            Some(sh) if write => sh.admit(),
            Some(sh) if sh.is_fenced() => Err(DataPlaneError::InstanceSuperseded),
            _ => Ok(()),
        }
    }

    fn path(&self, key: &SpaceKey) -> PathBuf {
        self.shared
            .cfg
            .dir
            .join(hex(key.tenant_id.as_str()))
            .join(key.space_id.as_str())
    }

    /// The open space, opening it if its database exists (or `create`).
    fn space(&self, key: &SpaceKey, create: bool) -> DpResult<Option<Arc<Mutex<OpenSpace>>>> {
        if self
            .shared
            .abandoned
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(DataPlaneError::Unavailable(
                "the engine was abandoned".into(),
            ));
        }
        let mut m = self.shared.spaces.lock().unwrap_or_else(|p| p.into_inner());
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

    fn open_space(&self, key: &SpaceKey, dir: &Path, db_path: &Path) -> DpResult<OpenSpace> {
        let io = |e: std::io::Error| DataPlaneError::Unavailable(e.to_string());
        std::fs::create_dir_all(dir).map_err(io)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join("space.lock"))
            .map_err(io)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Err(DataPlaneError::SpaceBusy),
            Err(std::fs::TryLockError::Error(e)) => return Err(io(e)),
        }
        let Some(cfg) = &self.shared.cfg.shipping else {
            let mut db = sql::open(self.shared.cfg.backend, db_path)?;
            for s in store::DDL {
                db.exec(s, &[])?;
            }
            return Ok(OpenSpace {
                db,
                read_floor: i64::MIN,
                shipper: None,
                _lock: lock,
            });
        };
        if self.shared.cfg.backend != Backend::TursoMvcc {
            return Err(DataPlaneError::FeatureUnsupported(Unsupported::Durability(
                DurabilityLevel::Durable,
            )));
        }
        let uploader = self
            .shared
            .uploader
            .get_or_init(|| ship::Uploader::start(cfg.interval));
        // Take over (restoring if a lower epoch wrote last) before opening.
        let opened = ship::SpaceShipper::open(cfg, key, db_path, uploader)?;
        let mut db = sql::TursoSql::open(db_path, None)?;
        // The engine runs checkpoints itself, so the log it ships never
        // restarts under it (module `ship`).
        db.exec("PRAGMA mvcc_checkpoint_threshold = -1", &[])?;
        for s in store::DDL {
            db.exec(s, &[])?;
        }
        let mut sp = OpenSpace {
            db: Box::new(db),
            read_floor: i64::MIN,
            shipper: Some(opened.shipper.clone()),
            _lock: lock,
        };
        if opened.needs_base || !opened.shipper.matches_local_log()? {
            sp.db.checkpoint()?;
            opened.shipper.after_checkpoint()?;
        } else {
            opened.shipper.after_commit()?;
        }
        Ok(sp)
    }

    /// Runs a write request in one transaction on the space.
    fn write<T: Reached>(
        &self,
        key: &SpaceKey,
        need: impl FnOnce(&SpaceSchema) -> need::Need,
        request: Option<&RequestId>,
        durability: Option<DurabilityLevel>,
        f: impl FnOnce(&mut Space, i64) -> DpResult<T>,
    ) -> DpResult<T> {
        let profile = self.profile();
        handlers::check_durability(profile, durability)?;
        let level = profile.level(durability);
        let h = self
            .space(key, false)?
            .ok_or(DataPlaneError::SpaceNotFound)?;
        let mut guard = h.lock().unwrap_or_else(|p| p.into_inner());
        let sp = &mut *guard;
        Self::admit(sp, true)?;
        let now = self.now().max(sp.read_floor);
        let limits = *self.limits();
        let (out, replay) = transaction(sp, level, |db| {
            let schema = store::load_schema(db)?.schema;
            let need = need::finish(need(&schema), &schema);
            let mut space = store::load(db, &need, request, now, &limits)?;
            // A stored record for this request id: the handler replays it
            // (or refuses a different request under the same id).
            let replay = request.is_some_and(|r| space.records.contains_key(r));
            let before = space.clone();
            let t = handlers::begin(&mut space, now);
            let out = f(&mut space, t)?;
            store::store(db, &before, &space, t)?;
            Ok((out, replay))
        })?;
        let wait = self.settle(sp, level, replay)?;
        drop(guard);
        let mut out = out;
        await_durable(wait, &mut out)?;
        Ok(out)
    }

    /// After a commit, under the space lock: queues its log bytes for
    /// shipping and checkpoints when the log is long. Returns the commit
    /// index the request's effects are in, and whether it must wait for
    /// `Durable`; the caller waits after releasing the space lock, so other
    /// writers go on meanwhile.
    fn settle(
        &self,
        sp: &mut OpenSpace,
        level: DurabilityLevel,
        replay: bool,
    ) -> DpResult<Option<DurableWait>> {
        let Some(sh) = sp.shipper.clone() else {
            return Ok(None);
        };
        // A replay's effects are in its original commit, which is at or
        // before every commit captured so far.
        let earlier = sh.watermarks().0;
        let mut n = sh.after_commit()?;
        if sh.checkpoint_due() {
            sp.db.checkpoint()?;
            n = sh.after_checkpoint()?;
        }
        let effects = if replay { earlier } else { n };
        Ok(Some((sh, effects, level == DurabilityLevel::Durable)))
    }

    /// Runs a read on the space. Request time is fixed under the space lock
    /// and recorded, so no later write gets an earlier time.
    fn read_space<T>(
        &self,
        key: &SpaceKey,
        need: impl FnOnce(&SpaceSchema) -> need::Need,
        request: Option<&RequestId>,
        f: impl FnOnce(&Space, i64) -> DpResult<T>,
    ) -> DpResult<T> {
        let h = self
            .space(key, false)?
            .ok_or(DataPlaneError::SpaceNotFound)?;
        let mut guard = h.lock().unwrap_or_else(|p| p.into_inner());
        let sp = &mut *guard;
        Self::admit(sp, false)?;
        let now = self.now().max(sp.read_floor);
        let schema = store::load_schema(sp.db.as_mut())?.schema;
        let need = need(&schema);
        let mut space = store::load(sp.db.as_mut(), &need, request, now, self.limits())?;
        let t = handlers::begin(&mut space, now);
        sp.read_floor = t;
        f(&space, t)
    }
}

/// Runs `f` in a write transaction and commits it, fsyncing if `level` is
/// `Tracked` or above. Rolls back on error.
fn transaction<T>(
    sp: &mut OpenSpace,
    level: DurabilityLevel,
    f: impl FnOnce(&mut dyn sql::Sql) -> DpResult<T>,
) -> DpResult<T> {
    let db = sp.db.as_mut();
    db.set_sync(level >= DurabilityLevel::Tracked)?;
    db.begin()?;
    match f(db) {
        Ok(out) => match db.exec("COMMIT", &[]) {
            Ok(()) => Ok(out),
            Err(e) => {
                let _ = db.exec("ROLLBACK", &[]);
                Err(e)
            }
        },
        Err(e) => {
            let _ = db.exec("ROLLBACK", &[]);
            Err(e)
        }
    }
}

/// A shipper, the commit index a request's effects are in, and whether
/// the request waits for `Durable`.
type DurableWait = (Arc<ship::SpaceShipper>, u64, bool);

/// A write response whose `durability` can be raised to what the commit
/// has reached.
trait Reached {
    fn raise(&mut self, level: DurabilityLevel);
}

macro_rules! reached {
    ($($t:ty),*) => {$(
        impl Reached for $t {
            fn raise(&mut self, level: DurabilityLevel) {
                self.durability = self.durability.max(level);
            }
        }
    )*};
}
reached!(
    EnqueueResponse,
    ClaimResponse,
    ClaimByItemIdsResponse,
    RenewResponse,
    FinalizeResponse,
    ApplySchemaResponse
);

impl Reached for CommitResponse {
    fn raise(&mut self, level: DurabilityLevel) {
        if let Some(d) = &mut self.durability {
            *d = (*d).max(level);
        }
    }
}

/// Waits for `Durable` if the request asked for it, then reports the level
/// the request's effects have reached. A replay reports the level its
/// commit has now: once every commit up to the space's latest is stored,
/// it is `Durable` too (levels are prefix-closed, API-006 §Durability
/// rule 6).
fn await_durable(wait: Option<DurableWait>, out: &mut impl Reached) -> DpResult<()> {
    let Some((sh, n, durable)) = wait else {
        return Ok(());
    };
    if durable {
        sh.await_durable(n, DurabilityLevel::Tracked)?;
    }
    if sh.is_stored(n) {
        out.raise(DurabilityLevel::Durable);
    }
    Ok(())
}

impl DataPlane for LocalDataPlane {
    fn guarantees(&self) -> Guarantees {
        Guarantees {
            durability: DurabilityLevel::FireAndForget,
            new_work_visibility: Visibility::Immediate,
            sharing: Sharing::SingleProcess,
        }
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            max_durability: self.profile().max(),
            shapes: [ShapeKind::Queue, ShapeKind::Table].into_iter().collect(),
            queue_features: [
                QueueFeature::DynamicGates,
                QueueFeature::MetadataBlockers,
                QueueFeature::Recurrence,
            ]
            .into_iter()
            .collect(),
            priority_kinds: [PriorityKind::Int64, PriorityKind::Timestamp]
                .into_iter()
                .collect(),
            ordering_modes: [OrderingMode::Strict].into_iter().collect(),
            limits: *self.limits(),
        }
    }

    fn apply_schema(&self, r: ApplySchemaRequest) -> DpFuture<'_, ApplySchemaResponse> {
        Box::pin(std::future::ready((|| {
            let caps = self.capabilities();
            let profile = self.profile();
            let h = self.space(&r.space, true)?.expect("created");
            let mut guard = h.lock().unwrap_or_else(|p| p.into_inner());
            let sp = &mut *guard;
            Self::admit(sp, true)?;
            let now = self.now().max(sp.read_floor);
            let level = profile.default_durability;
            let resp = transaction(sp, level, |db| {
                if !store::exists(db)? {
                    let (resp, new) = handlers::apply_schema(None, &r, &caps, profile, now)?;
                    let space = new.expect("new space");
                    store::create(db, &space)?;
                    let empty = Space {
                        queues: Default::default(),
                        tables: Default::default(),
                        ..space.clone()
                    };
                    store::store(db, &empty, &space, space.last_time)?;
                    return Ok(resp);
                }
                // A schema change loads every object, so the handler can
                // apply expirations due under the old policy before
                // installing the new one; request records are expired here
                // under the old retention for the same reason.
                let old = store::load_schema(db)?;
                store::expire_requests(db, now - old.schema.request_id_retention_ms as i64)?;
                let names = store::all_objects(db)?;
                let mut space = store::load(db, &need::all(names), None, now, &caps.limits)?;
                let before = space.clone();
                let (resp, _) = handlers::apply_schema(Some(&mut space), &r, &caps, profile, now)?;
                store::store(db, &before, &space, space.last_time)?;
                Ok(resp)
            })?;
            let wait = self.settle(sp, level, false)?;
            drop(guard);
            let mut resp = resp;
            await_durable(wait, &mut resp)?;
            Ok(resp)
        })()))
    }

    fn get_schema(&self, space: SpaceKey) -> DpFuture<'_, Option<SchemaState>> {
        Box::pin(std::future::ready(
            match self.read_space(
                &space,
                |_| need::Need::new(),
                None,
                |s, _| Ok(handlers::schema_state(s)),
            ) {
                Ok(s) => Ok(Some(s)),
                Err(DataPlaneError::SpaceNotFound) => Ok(None),
                Err(e) => Err(e),
            },
        ))
    }

    fn enqueue(&self, r: EnqueueRequest) -> DpFuture<'_, EnqueueResponse> {
        Box::pin(std::future::ready(self.write(
            &r.header.space,
            |_| need::enqueue(&r),
            Some(&r.header.request_id),
            r.header.min_durability,
            |sp, t| handlers::enqueue(sp, t, self.limits(), self.profile(), &r),
        )))
    }

    fn claim(&self, r: ClaimRequest) -> DpFuture<'_, ClaimResponse> {
        Box::pin(std::future::ready(self.write(
            &r.header.space,
            |_| need::claim(&r),
            Some(&r.header.request_id),
            r.header.min_durability,
            |sp, t| handlers::claim(sp, t, self.limits(), self.profile(), &r),
        )))
    }

    fn claim_by_item_ids(&self, r: ClaimByItemIdsRequest) -> DpFuture<'_, ClaimByItemIdsResponse> {
        Box::pin(std::future::ready(self.write(
            &r.header.space,
            |_| need::claim_by_item_ids(&r),
            Some(&r.header.request_id),
            r.header.min_durability,
            |sp, t| handlers::claim_by_item_ids(sp, t, self.limits(), self.profile(), &r),
        )))
    }

    fn renew(&self, r: RenewRequest) -> DpFuture<'_, RenewResponse> {
        Box::pin(std::future::ready(self.write(
            &r.header.space,
            |_| need::renew(&r),
            Some(&r.header.request_id),
            r.header.min_durability,
            |sp, t| handlers::renew(sp, t, self.limits(), self.profile(), &r),
        )))
    }

    fn finalize(&self, r: FinalizeRequest) -> DpFuture<'_, FinalizeResponse> {
        Box::pin(std::future::ready(self.write(
            &r.header.space,
            |_| need::finalize(&r),
            Some(&r.header.request_id),
            r.header.min_durability,
            |sp, t| handlers::finalize(sp, t, self.limits(), self.profile(), &r),
        )))
    }

    fn commit(&self, r: CommitRequest) -> DpFuture<'_, CommitResponse> {
        Box::pin(std::future::ready(self.write(
            &r.header.space,
            |schema| need::resolve_rows(need::commit(&r), &r, schema),
            Some(&r.header.request_id),
            r.header.min_durability,
            |sp, t| handlers::commit(sp, t, self.limits(), self.profile(), &r),
        )))
    }

    fn get_request(&self, r: GetRequestRequest) -> DpFuture<'_, Option<RequestRecord>> {
        Box::pin(std::future::ready(self.read_space(
            &r.space,
            |_| need::Need::new(),
            Some(&r.request_id),
            |sp, _| Ok(handlers::get_request(sp, &r)),
        )))
    }

    fn get(&self, r: GetRequest) -> DpFuture<'_, GetResponse> {
        Box::pin(std::future::ready(self.read_space(
            &r.space,
            |_| need::get(&r),
            None,
            |sp, t| handlers::get(sp, t, self.limits(), &r),
        )))
    }

    fn read(&self, r: ReadRequest) -> DpFuture<'_, ReadResponse> {
        Box::pin(std::future::ready(self.read_space(
            &r.space,
            |s| need::all(handlers::read_objects(s, &r)),
            None,
            |sp, t| handlers::read(sp, t, self.limits(), &r),
        )))
    }

    fn metrics(&self, r: MetricsRequest) -> DpFuture<'_, QueueMetrics> {
        Box::pin(std::future::ready(self.read_space(
            &r.space,
            |_| need::all([r.queue.clone()]),
            None,
            |sp, t| handlers::metrics(sp, t, &r),
        )))
    }

    fn discover_active_scopes(&self, r: DiscoverRequest) -> DpFuture<'_, DiscoverResponse> {
        Box::pin(std::future::ready(self.read_space(
            &r.space,
            |s| {
                need::all(
                    s.queues
                        .iter()
                        .map(|q| q.name.clone())
                        .filter(|n| r.queues.as_ref().is_none_or(|a| a.contains(n))),
                )
            },
            None,
            |sp, t| Ok(handlers::discover(sp, t, &r)),
        )))
    }
}
