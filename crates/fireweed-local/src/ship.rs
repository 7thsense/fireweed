//! Log shipping and the ownership fence (API-006 §Local engine rules 2–5;
//! Turso-queue plan §5.1, §5.2, phase L3).
//!
//! Each space has a log of objects in a [`LogStore`] under
//! `<prefix>/<tenant hex>/<space>/log/<seq>`, written in sequence order with
//! put-if-absent (S3 `If-None-Match: *`). An object is one of:
//!
//! - **Takeover**: written at the next sequence when an engine opens the
//!   space at its ownership epoch, before it accepts writes.
//! - **Base**: a full copy of the database file right after a checkpoint
//!   the engine ran itself. A new base starts a new generation.
//! - **Frames**: a contiguous byte range of the local Turso logical log
//!   (`space.db-log`) in the current generation.
//!
//! Turso's automatic checkpoints are turned off: a checkpoint truncates the
//! logical log, and a log restored across one is silently wrong (plan
//! §1.6). The engine checkpoints when the log passes a threshold, after
//! capturing the log bytes before it, and ships a base after it.
//!
//! After every commit the engine reads the new bytes of the local log and
//! queues them. One uploader thread per engine batches each space's queued
//! bytes every `interval` into one object. A `Durable` request waits until
//! its commit's bytes are stored (prefix order is the log order). Writes are
//! refused with `RateLimited` while more than `max_unshipped_bytes` wait.
//!
//! **Fence.** If a put finds its sequence taken by a higher epoch, the space
//! is fenced for good: every later request on it, and every request waiting
//! for `Durable`, fails with `InstanceSuperseded`. The fence is per space,
//! so one engine serving many spaces loses only the space that moved.
//!
//! **Restore.** Opening at a higher epoch than the log's newest object
//! replaces the local files with the latest base and the frames after it,
//! after checking that the frames are contiguous (plan §1.6 gap 2). Opening
//! at the same epoch keeps the local files and ships a fresh base, since the
//! local log may hold commits the log never got.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use fireweed_interface::{DataPlaneError, DpResult, DurabilityLevel, SpaceKey};

/// Object storage with put-if-absent. S3 with `If-None-Match: *` is the
/// production store; [`DirLogStore`] is a local stand-in for tests.
pub trait LogStore: Send + Sync {
    /// Stores `body` at `key` unless the key exists. `Ok(true)`: stored;
    /// `Ok(false)`: the key already existed and nothing was written.
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String>;
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String>;
    /// Keys starting with `prefix`, sorted.
    fn list(&self, prefix: &str) -> Result<Vec<String>, String>;
}

/// A [`LogStore`] in a local directory. A put writes a temporary file,
/// fsyncs it, and hard-links it into place, which fails if the key exists.
pub struct DirLogStore {
    root: PathBuf,
}

impl DirLogStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
}

impl LogStore for DirLogStore {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        use std::io::Write;
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = self.root.join(key);
        let parent = path.parent().ok_or("key has no parent")?;
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        let tmp = parent.join(format!(
            ".tmp-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut f = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
        f.write_all(body).map_err(|e| e.to_string())?;
        f.sync_all().map_err(|e| e.to_string())?;
        drop(f);
        let r = std::fs::hard_link(&tmp, &path);
        let _ = std::fs::remove_file(&tmp);
        match r {
            Ok(()) => {
                if let Ok(d) = std::fs::File::open(parent) {
                    let _ = d.sync_all();
                }
                Ok(true)
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(e) => Err(e.to_string()),
        }
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        match std::fs::read(self.root.join(key)) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        let (dir, stem) = match prefix.rfind('/') {
            Some(i) => (&prefix[..i + 1], &prefix[i + 1..]),
            None => ("", prefix),
        };
        let rd = match std::fs::read_dir(self.root.join(dir)) {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e.to_string()),
        };
        let mut keys = vec![];
        for e in rd {
            let name = e.map_err(|e| e.to_string())?.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(stem) && !name.starts_with(".tmp-") {
                keys.push(format!("{dir}{name}"));
            }
        }
        keys.sort();
        Ok(keys)
    }
}

/// Shipping settings and the ownership epoch the control plane granted.
#[derive(Clone)]
pub struct Shipping {
    pub store: Arc<dyn LogStore>,
    /// Key prefix for every space this engine serves.
    pub prefix: String,
    /// The ownership epoch (API-006 §Local engine rule 3).
    pub epoch: u64,
    /// How long the uploader gathers commits into one object.
    pub interval: Duration,
    /// How long a `Durable` request waits before `DurabilityPending`.
    pub durable_wait: Duration,
    /// Writes are refused while more than this many bytes wait to ship.
    pub max_unshipped_bytes: u64,
    /// The engine checkpoints (and ships a base) when the local log passes
    /// this size.
    pub checkpoint_bytes: u64,
}

impl Shipping {
    pub fn new(store: Arc<dyn LogStore>, prefix: impl Into<String>, epoch: u64) -> Self {
        Self {
            store,
            prefix: prefix.into(),
            epoch,
            interval: Duration::from_millis(10),
            durable_wait: Duration::from_secs(10),
            max_unshipped_bytes: 64 << 20,
            checkpoint_bytes: 16 << 20,
        }
    }
}

// ---------------------------------------------------------------- objects

const MAGIC: &[u8; 4] = b"FWL1";
const HEADER: usize = 4 + 1 + 8 + 8 + 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Takeover = 0,
    Frames = 1,
    Base = 2,
}

#[derive(Clone, Debug)]
struct Obj {
    kind: Kind,
    epoch: u64,
    generation: u64,
    /// Frames: offset of the first byte in the generation's log.
    start: u64,
    payload: Vec<u8>,
}

impl Obj {
    fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(HEADER + self.payload.len());
        v.extend_from_slice(MAGIC);
        v.push(self.kind as u8);
        v.extend_from_slice(&self.epoch.to_le_bytes());
        v.extend_from_slice(&self.generation.to_le_bytes());
        v.extend_from_slice(&self.start.to_le_bytes());
        v.extend_from_slice(&self.payload);
        v
    }

    fn decode(b: &[u8]) -> DpResult<Self> {
        let bad = || DataPlaneError::Internal("log object does not decode".into());
        if b.len() < HEADER || &b[..4] != MAGIC {
            return Err(bad());
        }
        let u = |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().expect("8 bytes"));
        let kind = match b[4] {
            0 => Kind::Takeover,
            1 => Kind::Frames,
            2 => Kind::Base,
            _ => return Err(bad()),
        };
        Ok(Self {
            kind,
            epoch: u(5),
            generation: u(13),
            start: u(21),
            payload: b[HEADER..].to_vec(),
        })
    }
}

fn store_err(e: String) -> DataPlaneError {
    DataPlaneError::Unavailable(format!("log store: {e}"))
}

// ---------------------------------------------------------------- uploader

/// One uploader thread per engine. It exits when every sender is gone.
pub(crate) struct Uploader {
    tx: Mutex<mpsc::Sender<Arc<SpaceShipper>>>,
}

impl Uploader {
    pub(crate) fn start(interval: Duration) -> Self {
        let (tx, rx) = mpsc::channel::<Arc<SpaceShipper>>();
        std::thread::Builder::new()
            .name("fireweed-local-ship".into())
            .spawn(move || {
                while let Ok(first) = rx.recv() {
                    std::thread::sleep(interval);
                    let mut batch = vec![first];
                    while let Ok(s) = rx.try_recv() {
                        if !batch.iter().any(|x| Arc::ptr_eq(x, &s)) {
                            batch.push(s);
                        }
                    }
                    for s in batch {
                        s.upload_pending();
                    }
                }
            })
            .expect("spawn the uploader");
        Self { tx: Mutex::new(tx) }
    }

    fn sender(&self) -> mpsc::Sender<Arc<SpaceShipper>> {
        self.tx.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }
}

// ---------------------------------------------------------------- per space

struct Job {
    obj: Obj,
    /// The commit index this job makes durable.
    upto: u64,
}

#[derive(Default)]
struct ShipState {
    next_seq: u64,
    generation: u64,
    /// Bytes of the current generation's local log already captured.
    read_off: u64,
    pending: VecDeque<Job>,
    unshipped_bytes: u64,
    /// Commits captured, in order; the index of the latest.
    captured: u64,
    /// Highest commit index whose bytes are stored.
    shipped: u64,
    fenced: bool,
    /// Set when the uploader last failed; cleared on success.
    last_error: Option<String>,
}

pub struct SpaceShipper {
    cfg: Shipping,
    log_prefix: String,
    db_path: PathBuf,
    log_path: PathBuf,
    st: Mutex<ShipState>,
    cv: Condvar,
    notify: mpsc::Sender<Arc<SpaceShipper>>,
}

/// What the engine must do after opening the database.
pub(crate) struct Opened {
    pub shipper: Arc<SpaceShipper>,
    /// The local files were kept (or are new): ship a fresh base once open.
    pub needs_base: bool,
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

fn seq_of(key: &str) -> DpResult<u64> {
    key.rsplit('/')
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| DataPlaneError::Internal(format!("unexpected log key {key}")))
}

fn log_prefix(cfg: &Shipping, key: &SpaceKey) -> String {
    format!(
        "{}/{}/{}/log/",
        cfg.prefix.trim_end_matches('/'),
        hex(key.tenant_id.as_str()),
        key.space_id.as_str()
    )
}

/// Whether the space has a log (so it exists, possibly on another host).
pub(crate) fn log_exists(cfg: &Shipping, key: &SpaceKey) -> DpResult<bool> {
    Ok(!cfg
        .store
        .list(&log_prefix(cfg, key))
        .map_err(store_err)?
        .is_empty())
}

impl SpaceShipper {
    /// Takes over the space at `cfg.epoch`: restores the local files from
    /// the log when a lower epoch wrote it last, then writes a takeover
    /// record at the next sequence. Fails with `InstanceSuperseded` if the
    /// log already has a higher epoch.
    pub(crate) fn open(
        cfg: &Shipping,
        key: &SpaceKey,
        db_path: &Path,
        uploader: &Uploader,
    ) -> DpResult<Opened> {
        let log_prefix = log_prefix(cfg, key);
        let log_path = PathBuf::from(format!("{}-log", db_path.display()));
        for _ in 0..16 {
            let keys = cfg.store.list(&log_prefix).map_err(store_err)?;
            let next_seq = match keys.last() {
                Some(k) => seq_of(k)? + 1,
                None => 0,
            };
            // Walk back to the latest base.
            let mut tail = vec![];
            let mut base = None;
            let mut newest_epoch = 0;
            for k in keys.iter().rev() {
                let b = cfg
                    .store
                    .get(k)
                    .map_err(store_err)?
                    .ok_or_else(|| DataPlaneError::Unavailable(format!("{k} vanished")))?;
                let o = Obj::decode(&b)?;
                newest_epoch = newest_epoch.max(o.epoch);
                if o.kind == Kind::Base {
                    base = Some(o);
                    break;
                }
                tail.push(o);
            }
            tail.reverse();
            if newest_epoch > cfg.epoch {
                return Err(DataPlaneError::InstanceSuperseded);
            }
            let restore = !keys.is_empty() && (!db_path.exists() || newest_epoch < cfg.epoch);
            let mut st = ShipState {
                next_seq,
                ..Default::default()
            };
            let needs_base = if restore {
                let base = base.ok_or_else(|| {
                    DataPlaneError::Internal("the space's log has no base".into())
                })?;
                let mut log = vec![];
                for o in tail.iter().filter(|o| o.kind == Kind::Frames) {
                    if o.generation != base.generation || o.start != log.len() as u64 {
                        return Err(DataPlaneError::Internal(format!(
                            "the space's log is not contiguous: generation {} offset {} after {} bytes of generation {}",
                            o.generation,
                            o.start,
                            log.len(),
                            base.generation
                        )));
                    }
                    log.extend_from_slice(&o.payload);
                }
                let io = |e: std::io::Error| DataPlaneError::Unavailable(e.to_string());
                for ext in ["", "-log", "-wal", "-shm"] {
                    let _ = std::fs::remove_file(format!("{}{ext}", db_path.display()));
                }
                std::fs::write(db_path, &base.payload).map_err(io)?;
                if !log.is_empty() {
                    std::fs::write(&log_path, &log).map_err(io)?;
                }
                st.generation = base.generation;
                st.read_off = log.len() as u64;
                false
            } else {
                st.generation = base.map_or(0, |b| b.generation + 1);
                true
            };
            let takeover = Obj {
                kind: Kind::Takeover,
                epoch: cfg.epoch,
                generation: st.generation,
                start: 0,
                payload: vec![],
            };
            let k = format!("{log_prefix}{next_seq:020}");
            if cfg
                .store
                .put_if_absent(&k, &takeover.encode())
                .map_err(store_err)?
            {
                st.next_seq += 1;
                let shipper = Arc::new(Self {
                    cfg: cfg.clone(),
                    log_prefix,
                    db_path: db_path.to_owned(),
                    log_path,
                    st: Mutex::new(st),
                    cv: Condvar::new(),
                    notify: uploader.sender(),
                });
                return Ok(Opened {
                    shipper,
                    needs_base,
                });
            }
            // Another writer took the sequence; look again.
        }
        Err(DataPlaneError::SpaceBusy)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ShipState> {
        self.st.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn log_len(&self) -> DpResult<u64> {
        match std::fs::metadata(&self.log_path) {
            Ok(m) => Ok(m.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(DataPlaneError::Unavailable(e.to_string())),
        }
    }

    /// After the database is open: whether the local log still matches what
    /// was restored. If not, a base must ship.
    pub(crate) fn matches_local_log(&self) -> DpResult<bool> {
        Ok(self.log_len()? == self.lock().read_off)
    }

    /// Before a write: refuses it if the space is fenced or shipping is
    /// behind.
    pub fn admit(&self) -> DpResult<()> {
        let st = self.lock();
        if st.fenced {
            return Err(DataPlaneError::InstanceSuperseded);
        }
        if st.unshipped_bytes > self.cfg.max_unshipped_bytes {
            return Err(DataPlaneError::RateLimited {
                retry_after_ms: Some(self.cfg.interval.as_millis() as u64),
            });
        }
        Ok(())
    }

    pub fn is_fenced(&self) -> bool {
        self.lock().fenced
    }

    fn enqueue(self: &Arc<Self>, st: &mut ShipState, obj: Obj) -> u64 {
        st.captured += 1;
        st.unshipped_bytes += obj.payload.len() as u64;
        st.pending.push_back(Job {
            obj,
            upto: st.captured,
        });
        let _ = self.notify.send(self.clone());
        st.captured
    }

    /// After a commit: queues the new bytes of the local log. Returns the
    /// commit index a `Durable` wait needs.
    pub(crate) fn after_commit(self: &Arc<Self>) -> DpResult<u64> {
        use std::io::{Read, Seek, SeekFrom};
        let mut st = self.lock();
        let len = self.log_len()?;
        if len < st.read_off {
            return Err(DataPlaneError::Internal(
                "the local log shrank without an engine checkpoint".into(),
            ));
        }
        if len == st.read_off {
            return Ok(st.captured);
        }
        let mut f = std::fs::File::open(&self.log_path)
            .map_err(|e| DataPlaneError::Unavailable(e.to_string()))?;
        f.seek(SeekFrom::Start(st.read_off))
            .map_err(|e| DataPlaneError::Unavailable(e.to_string()))?;
        let mut bytes = vec![0; (len - st.read_off) as usize];
        f.read_exact(&mut bytes)
            .map_err(|e| DataPlaneError::Unavailable(e.to_string()))?;
        let obj = Obj {
            kind: Kind::Frames,
            epoch: self.cfg.epoch,
            generation: st.generation,
            start: st.read_off,
            payload: bytes,
        };
        st.read_off = len;
        Ok(self.enqueue(&mut st, obj))
    }

    pub(crate) fn checkpoint_due(&self) -> bool {
        self.lock().read_off >= self.cfg.checkpoint_bytes
    }

    /// After an engine checkpoint (`TRUNCATE`): queues a base of the
    /// database file and starts a new generation.
    pub(crate) fn after_checkpoint(self: &Arc<Self>) -> DpResult<u64> {
        let io = |e: std::io::Error| DataPlaneError::Unavailable(e.to_string());
        let wal = PathBuf::from(format!("{}-wal", self.db_path.display()));
        if std::fs::metadata(&wal).is_ok_and(|m| m.len() > 0) {
            return Err(DataPlaneError::Internal(
                "the WAL is not empty after a TRUNCATE checkpoint".into(),
            ));
        }
        let db = std::fs::read(&self.db_path).map_err(io)?;
        let log_len = self.log_len()?;
        let mut st = self.lock();
        st.generation += 1;
        st.read_off = log_len;
        if log_len != 0 {
            return Err(DataPlaneError::Internal(
                "the logical log is not empty after a TRUNCATE checkpoint".into(),
            ));
        }
        let obj = Obj {
            kind: Kind::Base,
            epoch: self.cfg.epoch,
            generation: st.generation,
            start: 0,
            payload: db,
        };
        Ok(self.enqueue(&mut st, obj))
    }

    /// Waits until commit `n` is stored. Fails with `InstanceSuperseded`
    /// if the space is fenced, and with `DurabilityPending` after
    /// `durable_wait`.
    pub(crate) fn await_durable(&self, n: u64, reached: DurabilityLevel) -> DpResult<()> {
        let deadline = Instant::now() + self.cfg.durable_wait;
        let mut st = self.lock();
        loop {
            if st.fenced {
                return Err(DataPlaneError::InstanceSuperseded);
            }
            if st.shipped >= n {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(DataPlaneError::DurabilityPending { reached });
            }
            st = self
                .cv
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
    }

    /// Waits until every captured commit is stored.
    pub fn flush(&self) -> DpResult<()> {
        let n = self.lock().captured;
        self.await_durable(n, DurabilityLevel::Tracked)
    }

    /// The commit index of the latest captured commit, and the latest
    /// stored one (for tests and metrics).
    pub fn watermarks(&self) -> (u64, u64) {
        let st = self.lock();
        (st.captured, st.shipped)
    }

    /// Uploads everything queued, in order: consecutive frames as one
    /// object, each base on its own.
    fn upload_pending(self: &Arc<Self>) {
        loop {
            let (seq, obj, upto, nbytes, njobs) = {
                let st = self.lock();
                if st.fenced || st.pending.is_empty() {
                    return;
                }
                let first = &st.pending[0];
                let mut obj = first.obj.clone();
                let mut upto = first.upto;
                let mut n = 1;
                if obj.kind == Kind::Frames {
                    for j in st.pending.iter().skip(1) {
                        if j.obj.kind != Kind::Frames
                            || j.obj.generation != obj.generation
                            || j.obj.start != obj.start + obj.payload.len() as u64
                        {
                            break;
                        }
                        obj.payload.extend_from_slice(&j.obj.payload);
                        upto = j.upto;
                        n += 1;
                    }
                }
                let nbytes = obj.payload.len() as u64;
                (st.next_seq, obj, upto, nbytes, n)
            };
            let key = format!("{}{seq:020}", self.log_prefix);
            let body = obj.encode();
            let res = self.cfg.store.put_if_absent(&key, &body);
            let mut st = self.lock();
            match res {
                Ok(true) => {
                    st.next_seq += 1;
                    st.shipped = st.shipped.max(upto);
                    st.unshipped_bytes -= nbytes;
                    st.pending.drain(..njobs);
                    st.last_error = None;
                    self.cv.notify_all();
                }
                Ok(false) => {
                    drop(st);
                    // The sequence is taken. Ours (a retried put that had
                    // landed) or a newer owner's.
                    let theirs = self.cfg.store.get(&key);
                    let mut st = self.lock();
                    match theirs {
                        Ok(Some(b)) if b == body => {
                            st.next_seq += 1;
                            st.shipped = st.shipped.max(upto);
                            st.unshipped_bytes -= nbytes;
                            st.pending.drain(..njobs);
                            self.cv.notify_all();
                        }
                        Ok(Some(_)) => {
                            // A different object at our next sequence: a
                            // takeover by another epoch. Stop for good.
                            st.fenced = true;
                            self.cv.notify_all();
                            return;
                        }
                        Ok(None) | Err(_) => {
                            st.last_error = Some(format!("{key} taken but unreadable"));
                            drop(st);
                            self.retry_later();
                            return;
                        }
                    }
                }
                Err(e) => {
                    st.last_error = Some(e);
                    drop(st);
                    self.retry_later();
                    return;
                }
            }
        }
    }

    fn retry_later(self: &Arc<Self>) {
        let me = self.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            let _ = me.notify.send(me.clone());
        });
    }
}
