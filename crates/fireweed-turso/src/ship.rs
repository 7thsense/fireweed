//! Log shipping and the ownership fence (ADR-027 §Durability; Turso-queue
//! plan §5.1, §5.2, phase L3).
//!
//! Each space has a log of objects in a [`LogStore`] under
//! `<prefix>/<tenant hex>/<space hex>/log/<seq>`, written in sequence order with
//! put-if-absent (S3 `If-None-Match: *`). An object is one of:
//!
//! - **Takeover**: written at the next sequence when an engine opens the
//!   space at its ownership epoch, before it accepts writes.
//! - **Base**: a full copy of the database file right after a checkpoint
//!   the engine ran itself. It starts a new generation.
//! - **Delta**: the database pages that changed since the image the log
//!   already holds, right after a checkpoint; also a new generation. A full
//!   base replaces deltas once the deltas since the last base outgrow the
//!   database, which bounds a restore to one base plus deltas of at most
//!   the database's size.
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

use crate::err::{DataPlaneError, DpResult, DurabilityLevel, SpaceKey};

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

/// Which spaces an engine that ships its log may write, and at what epoch
/// (ADR-027 §10).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ownership {
    /// The embedder's control plane grants each space at its own epoch with
    /// [`TursoExecutor::acquire`](crate::TursoExecutor::acquire) and ends
    /// the grant with [`release`](crate::TursoExecutor::release). A request
    /// for a space this engine wasn't granted fails with `NotOwner` and
    /// never takes the space over.
    Granted,
    /// This engine owns every space under the prefix at this epoch: one
    /// writer for the whole prefix, such as a single node or a test. A
    /// request for any space opens it, taking it over from a lower epoch.
    All(u64),
}

/// Shipping settings, and who grants this engine its spaces.
#[derive(Clone)]
pub struct Shipping {
    pub store: Arc<dyn LogStore>,
    /// Key prefix for every space this engine serves.
    pub prefix: String,
    pub ownership: Ownership,
    /// How long the uploader gathers commits into one object.
    pub interval: Duration,
    /// How long a `Durable` request waits before `DurabilityPending`.
    pub durable_wait: Duration,
    /// Writes are refused while more than this many bytes wait to ship.
    pub max_unshipped_bytes: u64,
    /// The engine checkpoints (and ships a delta or base) when the local log
    /// passes this size.
    pub checkpoint_bytes: u64,
}

impl Shipping {
    pub fn new(store: Arc<dyn LogStore>, prefix: impl Into<String>, ownership: Ownership) -> Self {
        Self {
            store,
            prefix: prefix.into(),
            ownership,
            interval: Duration::from_millis(10),
            durable_wait: Duration::from_secs(10),
            max_unshipped_bytes: 64 << 20,
            // Turso's own default (about 4 MB). Larger thresholds grow the
            // in-memory MVCC store, and every index operation slows with it:
            // at 16 MB a B2 pass ran at a quarter of the speed.
            checkpoint_bytes: 4 << 20,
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
    Delta = 3,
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
            3 => Kind::Delta,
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

/// The database page size, from the SQLite header (offset 16, big-endian;
/// 1 means 65,536).
fn page_size(db: &[u8]) -> usize {
    match db.get(16..18) {
        Some(b) => match u16::from_be_bytes([b[0], b[1]]) {
            1 => 65_536,
            n if n >= 512 => n as usize,
            _ => 4096,
        },
        None => 4096,
    }
}

fn page_hashes(db: &[u8], ps: usize) -> Vec<u64> {
    use std::hash::{Hash, Hasher};
    db.chunks(ps)
        .map(|p| {
            let mut h = std::hash::DefaultHasher::new();
            p.hash(&mut h);
            h.finish()
        })
        .collect()
}

/// Delta payload: new length (u64), page size (u32), page count (u32),
/// then each page number (u32) and its bytes.
fn encode_delta(db: &[u8], ps: usize, pages: &[usize]) -> Vec<u8> {
    let mut v = Vec::with_capacity(16 + pages.len() * (4 + ps));
    v.extend_from_slice(&(db.len() as u64).to_le_bytes());
    v.extend_from_slice(&(ps as u32).to_le_bytes());
    v.extend_from_slice(&(pages.len() as u32).to_le_bytes());
    for &n in pages {
        v.extend_from_slice(&(n as u32).to_le_bytes());
        let end = ((n + 1) * ps).min(db.len());
        v.extend_from_slice(&db[n * ps..end]);
    }
    v
}

fn apply_delta(image: &mut Vec<u8>, d: &[u8]) -> DpResult<()> {
    let bad = || DataPlaneError::Internal("delta does not decode".into());
    let u32_at = |i: usize| -> DpResult<usize> {
        Ok(u32::from_le_bytes(d.get(i..i + 4).ok_or_else(bad)?.try_into().expect("4")) as usize)
    };
    let len = u64::from_le_bytes(d.get(0..8).ok_or_else(bad)?.try_into().expect("8")) as usize;
    let ps = u32_at(8)?;
    let n = u32_at(12)?;
    image.resize(len, 0);
    let mut at = 16;
    for _ in 0..n {
        let page = u32_at(at)?;
        at += 4;
        let start = page * ps;
        let end = ((page + 1) * ps).min(len);
        let bytes = d.get(at..at + (end - start)).ok_or_else(bad)?;
        image[start..end].copy_from_slice(bytes);
        at += end - start;
    }
    Ok(())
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
    /// The engine was abandoned (a crash in tests): nothing more ships.
    abandoned: bool,
    /// The grant ended: nothing more ships, and waits fail with `NotOwner`.
    released: bool,
    /// Set when the uploader last failed; cleared on success.
    last_error: Option<String>,
    /// Page hashes of the database image the log holds (empty: unknown, so
    /// the next checkpoint ships a full base).
    pages: Vec<u64>,
    page_size: usize,
    /// Delta bytes shipped since the last full base.
    delta_since_base: u64,
}

pub struct SpaceShipper {
    cfg: Shipping,
    /// The epoch this engine holds the space at.
    epoch: u64,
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

pub(crate) fn hex(s: &str) -> String {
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
        hex(&key.tenant),
        hex(&key.space)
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
    /// Takes over the space at `epoch`: restores the local files from the
    /// log when a lower epoch wrote it last, then writes a takeover record
    /// at the next sequence. Fails with `InstanceSuperseded` if the log
    /// already has a higher epoch.
    pub(crate) fn open(
        cfg: &Shipping,
        epoch: u64,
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
            if newest_epoch > epoch {
                return Err(DataPlaneError::InstanceSuperseded);
            }
            let restore = !keys.is_empty() && (!db_path.exists() || newest_epoch < epoch);
            let mut st = ShipState {
                next_seq,
                ..Default::default()
            };
            let needs_base = if restore {
                let base = base.ok_or_else(|| {
                    DataPlaneError::Internal("the space's log has no base".into())
                })?;
                // Apply deltas in order; keep the frames of the generation
                // the last image starts, checking they are contiguous.
                let mut image = base.payload.clone();
                let mut generation = base.generation;
                let mut since_base = 0u64;
                let mut log = vec![];
                for o in &tail {
                    match o.kind {
                        Kind::Delta => {
                            apply_delta(&mut image, &o.payload)?;
                            since_base += o.payload.len() as u64;
                            generation = o.generation;
                            log.clear();
                        }
                        Kind::Frames => {
                            if o.generation != generation || o.start != log.len() as u64 {
                                return Err(DataPlaneError::Internal(format!(
                                    "the space's log is not contiguous: generation {} offset {} after {} bytes of generation {}",
                                    o.generation,
                                    o.start,
                                    log.len(),
                                    generation
                                )));
                            }
                            log.extend_from_slice(&o.payload);
                        }
                        _ => {}
                    }
                }
                let io = |e: std::io::Error| DataPlaneError::Unavailable(e.to_string());
                for ext in ["", "-log", "-wal", "-shm"] {
                    let _ = std::fs::remove_file(format!("{}{ext}", db_path.display()));
                }
                std::fs::write(db_path, &image).map_err(io)?;
                if !log.is_empty() {
                    std::fs::write(&log_path, &log).map_err(io)?;
                }
                st.generation = generation;
                st.read_off = log.len() as u64;
                st.page_size = page_size(&image);
                st.pages = page_hashes(&image, st.page_size);
                st.delta_since_base = since_base;
                false
            } else {
                // The next generation after anything the log holds.
                st.generation = tail
                    .iter()
                    .map(|o| o.generation)
                    .chain(base.map(|b| b.generation))
                    .max()
                    .map_or(0, |g| g + 1);
                true
            };
            let takeover = Obj {
                kind: Kind::Takeover,
                epoch,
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
                    epoch,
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
        if st.released {
            return Err(DataPlaneError::NotGranted);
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

    /// The epoch this engine holds the space at.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Ends the grant: ships nothing more, and fails remaining `durable`
    /// waits with `NotOwner`. What is still queued is dropped; the caller
    /// flushes first for a clean handover.
    pub(crate) fn release(&self) {
        let mut st = self.lock();
        st.released = true;
        st.pending.clear();
        self.cv.notify_all();
    }

    /// Drops everything still queued and ships nothing more, as a crash
    /// would.
    pub(crate) fn abandon(&self) {
        let mut st = self.lock();
        st.abandoned = true;
        st.pending.clear();
        self.cv.notify_all();
    }

    /// Whether commit `n` and every commit before it are stored.
    pub fn is_stored(&self, n: u64) -> bool {
        self.lock().shipped >= n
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
            epoch: self.epoch,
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

    /// After an engine checkpoint (`TRUNCATE`): queues the pages that
    /// changed since the image the log holds (or a full base), and starts a
    /// new generation.
    pub(crate) fn after_checkpoint(self: &Arc<Self>) -> DpResult<u64> {
        let io = |e: std::io::Error| DataPlaneError::Unavailable(e.to_string());
        let wal = PathBuf::from(format!("{}-wal", self.db_path.display()));
        if std::fs::metadata(&wal).is_ok_and(|m| m.len() > 0) {
            return Err(DataPlaneError::Internal(
                "the WAL is not empty after a TRUNCATE checkpoint".into(),
            ));
        }
        let db = std::fs::read(&self.db_path).map_err(io)?;
        if self.log_len()? != 0 {
            return Err(DataPlaneError::Internal(
                "the logical log is not empty after a TRUNCATE checkpoint".into(),
            ));
        }
        let ps = page_size(&db);
        let hashes = page_hashes(&db, ps);
        let mut st = self.lock();
        st.generation += 1;
        st.read_off = 0;
        let changed: Vec<usize> = hashes
            .iter()
            .enumerate()
            .filter(|(i, h)| st.pages.get(*i) != Some(*h))
            .map(|(i, _)| i)
            .collect();
        let delta_bytes = (changed.len() * ps) as u64;
        let full = st.pages.is_empty()
            || st.page_size != ps
            || st.delta_since_base + delta_bytes > db.len() as u64;
        let obj = if full {
            st.delta_since_base = 0;
            Obj {
                kind: Kind::Base,
                epoch: self.epoch,
                generation: st.generation,
                start: 0,
                payload: db,
            }
        } else {
            let payload = encode_delta(&db, ps, &changed);
            st.delta_since_base += payload.len() as u64;
            Obj {
                kind: Kind::Delta,
                epoch: self.epoch,
                generation: st.generation,
                start: 0,
                payload,
            }
        };
        st.pages = hashes;
        st.page_size = ps;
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
            if st.abandoned {
                return Err(DataPlaneError::Unavailable(
                    "the engine was abandoned".into(),
                ));
            }
            if st.shipped >= n {
                return Ok(());
            }
            if st.released {
                return Err(DataPlaneError::NotGranted);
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
    /// object, each base or delta on its own. Jobs are taken off the queue
    /// under the lock and merged outside it, so the writer is never held up
    /// by a copy; only this uploader takes jobs, so a failed put puts them
    /// back at the front.
    fn upload_pending(self: &Arc<Self>) {
        loop {
            let (seq, jobs) = {
                let mut st = self.lock();
                if st.fenced || st.abandoned || st.released || st.pending.is_empty() {
                    return;
                }
                let mut jobs = vec![st.pending.pop_front().expect("non-empty")];
                if jobs[0].obj.kind == Kind::Frames {
                    let mut end = jobs[0].obj.start + jobs[0].obj.payload.len() as u64;
                    while let Some(j) = st.pending.front() {
                        if j.obj.kind != Kind::Frames
                            || j.obj.generation != jobs[0].obj.generation
                            || j.obj.start != end
                        {
                            break;
                        }
                        end += j.obj.payload.len() as u64;
                        jobs.push(st.pending.pop_front().expect("front"));
                    }
                }
                (st.next_seq, jobs)
            };
            let upto = jobs.last().expect("non-empty").upto;
            let nbytes: u64 = jobs.iter().map(|j| j.obj.payload.len() as u64).sum();
            let body = {
                let first = &jobs[0].obj;
                let mut v = Vec::with_capacity(HEADER + nbytes as usize);
                v.extend_from_slice(MAGIC);
                v.push(first.kind as u8);
                v.extend_from_slice(&first.epoch.to_le_bytes());
                v.extend_from_slice(&first.generation.to_le_bytes());
                v.extend_from_slice(&first.start.to_le_bytes());
                for j in &jobs {
                    v.extend_from_slice(&j.obj.payload);
                }
                v
            };
            let key = format!("{}{seq:020}", self.log_prefix);
            let mut stored = match self.cfg.store.put_if_absent(&key, &body) {
                Ok(true) => Ok(()),
                // The sequence is taken: ours (a retried put that landed)
                // or a newer owner's.
                Ok(false) => match self.cfg.store.get(&key) {
                    Ok(Some(b)) if b == body => Ok(()),
                    Ok(Some(_)) => Err(None),
                    Ok(None) | Err(_) => Err(Some(format!("{key} taken but unreadable"))),
                },
                Err(e) => Err(Some(e)),
            };
            let mut st = self.lock();
            match stored {
                Ok(()) => {
                    st.next_seq += 1;
                    st.shipped = st.shipped.max(upto);
                    st.unshipped_bytes -= nbytes;
                    st.last_error = None;
                    self.cv.notify_all();
                }
                Err(None) => {
                    // A different object at our next sequence: a takeover by
                    // another epoch. Stop for good.
                    st.fenced = true;
                    self.cv.notify_all();
                    return;
                }
                Err(Some(ref mut e)) => {
                    st.last_error = Some(std::mem::take(e));
                    for j in jobs.into_iter().rev() {
                        st.pending.push_front(j);
                    }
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
