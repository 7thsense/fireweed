//! Log shipping and the ownership fence (ADR-027 §Durability; Turso-queue
//! plan §5.1, §5.2, phase L3).
//!
//! Each space has a log of objects in a [`LogStore`] under
//! `<prefix>/<tenant hex>/<space hex>/log/<seq>`, written in sequence order with
//! put-if-absent (S3 `If-None-Match: *`). An object is one of:
//!
//! - **Takeover**: written at the next sequence when an engine opens the
//!   space at its ownership epoch, before it accepts writes. A new log
//!   starts with a base, which also records its initial ownership epoch.
//! - **Base** / **Delta**: a full copy of the database file, or the pages
//!   that changed since the image the log already holds, right after a
//!   checkpoint the engine ran itself; each starts a new generation. A full
//!   base replaces deltas once the deltas since the last base outgrow the
//!   database, which bounds a restore to one base plus deltas of at most
//!   the database's size. Current engines write the image to a side object
//!   under `<prefix>/<tenant hex>/<space hex>/img/` and ship a **BaseRef** /
//!   **DeltaRef** object in the sequence (with the generation's first
//!   frames), once the image exists; restore reads both forms.
//! - **Frames**: a contiguous byte range of the local Turso logical log
//!   (`space.db-log`) in the current generation.
//!
//! Turso's automatic checkpoints are turned off: a checkpoint truncates the
//! logical log, and a log restored across one is silently wrong (plan
//! §1.6). The engine checkpoints when the log passes a threshold, after
//! copying to memory the log bytes not yet uploaded, and an uploader thread
//! builds and stores the image after it, off the space lock.
//!
//! After every commit the engine queues the new byte range of the local
//! log; the uploader streams it from the file. Each space's puts are one at
//! a time, in order, at least `interval` apart; spaces ship in parallel. A
//! `Durable` request waits until its commit's bytes are stored (prefix
//! order is the log order). Writes are refused with `RateLimited` while more
//! than `max_unshipped_bytes` wait.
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

use std::collections::{BinaryHeap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::err::{DataPlaneError, DpResult, DurabilityLevel, SpaceKey};

/// Object storage with put-if-absent. S3 with `If-None-Match: *` is the
/// production store; [`DirLogStore`] is a local stand-in for tests.
pub trait LogStore: Send + Sync {
    /// Stores `body` at `key` unless the key exists. `Ok(true)`: stored;
    /// `Ok(false)`: the key already existed and nothing was written.
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String>;
    /// [`put_if_absent`](Self::put_if_absent) for a body that lives partly
    /// in files. A store that can stream (the directory store, S3) reads it
    /// in chunks; the default reads it whole.
    fn put_if_absent_body(&self, key: &str, body: &Body) -> Result<bool, String> {
        let bytes = body.to_vec().map_err(|e| e.to_string())?;
        self.put_if_absent(key, &bytes)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String>;
    /// Keys starting with `prefix`, sorted.
    fn list(&self, prefix: &str) -> Result<Vec<String>, String>;
}

/// The bytes a put stores: memory and byte ranges of files, read in order
/// and only as the store consumes them.
#[derive(Clone, Default)]
pub struct Body {
    segs: Vec<Seg>,
    len: u64,
}

#[derive(Clone)]
enum Seg {
    Mem(Arc<Vec<u8>>),
    /// `len` bytes of `file` at `offset`.
    File {
        file: Arc<std::fs::File>,
        offset: u64,
        len: u64,
    },
    /// A byte range of the local log; see [`FrameRange`].
    Frames(Arc<FrameRange>),
}

impl Seg {
    fn len(&self) -> u64 {
        match self {
            Seg::Mem(v) => v.len() as u64,
            Seg::File { len, .. } => *len,
            Seg::Frames(r) => r.len,
        }
    }

    /// Reads at `at` within the segment.
    fn read_at(&self, at: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        use std::os::unix::fs::FileExt;
        let n = (buf.len() as u64).min(self.len() - at) as usize;
        match self {
            Seg::Mem(v) => buf[..n].copy_from_slice(&v[at as usize..at as usize + n]),
            Seg::File { file, offset, .. } => file.read_exact_at(&mut buf[..n], offset + at)?,
            Seg::Frames(r) => r.read_at(at, &mut buf[..n])?,
        }
        Ok(n)
    }
}

impl Body {
    pub fn from_bytes(b: Vec<u8>) -> Self {
        let mut me = Self::default();
        me.push_mem(b);
        me
    }

    fn push_mem(&mut self, b: Vec<u8>) {
        self.len += b.len() as u64;
        self.segs.push(Seg::Mem(Arc::new(b)));
    }

    fn push(&mut self, s: Seg) {
        self.len += s.len();
        self.segs.push(s);
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// A reader over the whole body.
    pub fn reader(&self) -> BodyReader {
        BodyReader {
            body: self.clone(),
            seg: 0,
            at: 0,
        }
    }

    /// The whole body in memory.
    pub fn to_vec(&self) -> std::io::Result<Vec<u8>> {
        use std::io::Read;
        let mut v = Vec::with_capacity(self.len as usize);
        self.reader().read_to_end(&mut v)?;
        Ok(v)
    }

    /// The first `n` bytes.
    fn head(&self, n: usize) -> std::io::Result<Vec<u8>> {
        use std::io::Read;
        let mut v = vec![0; n.min(self.len as usize)];
        self.reader().read_exact(&mut v)?;
        Ok(v)
    }
}

/// Reads a [`Body`] in order.
pub struct BodyReader {
    body: Body,
    seg: usize,
    at: u64,
}

impl std::io::Read for BodyReader {
    /// Fills `buf` across segments, so a body of many small ones (a delta's
    /// page numbers and pages) costs few calls to the store.
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let mut filled = 0;
        while filled < buf.len() {
            let Some(s) = self.body.segs.get(self.seg) else {
                break;
            };
            if self.at >= s.len() {
                self.seg += 1;
                self.at = 0;
                continue;
            }
            let n = s.read_at(self.at, &mut buf[filled..])?;
            self.at += n as u64;
            filled += n;
        }
        Ok(filled)
    }
}

/// A byte range of the local log, shipped straight from the file. Before
/// the engine checkpoints (which truncates the file) the range is copied
/// into memory ([`spill`](Self::spill)), so a range still queued or being
/// uploaded then is read from there.
pub(crate) struct FrameRange {
    file: Arc<std::fs::File>,
    start: u64,
    len: u64,
    spilled: Mutex<Option<Vec<u8>>>,
}

impl FrameRange {
    fn read_at(&self, at: u64, buf: &mut [u8]) -> std::io::Result<()> {
        use std::os::unix::fs::FileExt;
        let g = self.spilled.lock().unwrap_or_else(|p| p.into_inner());
        match &*g {
            Some(v) => buf.copy_from_slice(&v[at as usize..at as usize + buf.len()]),
            None => self.file.read_exact_at(buf, self.start + at)?,
        }
        Ok(())
    }

    fn spill(&self) -> std::io::Result<u64> {
        use std::os::unix::fs::FileExt;
        let mut g = self.spilled.lock().unwrap_or_else(|p| p.into_inner());
        if g.is_some() {
            return Ok(0);
        }
        let mut v = vec![0; self.len as usize];
        self.file.read_exact_at(&mut v, self.start)?;
        *g = Some(v);
        Ok(self.len)
    }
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

    fn put(&self, key: &str, body: &Body) -> Result<bool, String> {
        use std::io::{Read, Write};
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = self.root.join(key);
        let parent = path.parent().ok_or("key has no parent")?;
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        let tmp = parent.join(format!(
            ".tmp-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let write = || -> std::io::Result<()> {
            let mut f = std::fs::File::create(&tmp)?;
            let mut r = body.reader();
            let mut buf = vec![0; 256 << 10];
            loop {
                let n = r.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                f.write_all(&buf[..n])?;
            }
            // The name is linked only after the data is on disk; the size
            // is part of the data.
            f.sync_data()
        };
        if let Err(e) = write() {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.to_string());
        }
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
}

impl LogStore for DirLogStore {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        self.put(key, &Body::from_bytes(body.to_vec()))
    }

    fn put_if_absent_body(&self, key: &str, body: &Body) -> Result<bool, String> {
        self.put(key, body)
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
    /// How long the uploader gathers commits into one object (a `Durable`
    /// request waiting ends the gathering).
    pub interval: Duration,
    /// How long a `Durable` request waits before `DurabilityPending`.
    pub durable_wait: Duration,
    /// Writes are refused while more than this many bytes wait to ship.
    pub max_unshipped_bytes: u64,
    /// The engine checkpoints (and ships a delta or base) when the local log
    /// passes this size.
    pub checkpoint_bytes: u64,
    /// Uploader threads for the engine's spaces; a space's puts are still
    /// one at a time.
    pub upload_threads: usize,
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
            // Background Passive checkpoints flush MVCC memory every 4 MiB,
            // so `checkpoint_bytes` bounds shipped generation size and image
            // write amplification without growing the in-memory MVCC store.
            checkpoint_bytes: 16 << 20,
            upload_threads: std::thread::available_parallelism().map_or(8, |n| n.get().max(8)),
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
    /// A base stored as a side object (see [`image_key`]); `start` holds
    /// the image's nonce, and the payload is the new generation's first
    /// frames, from offset 0 (possibly none).
    BaseRef = 4,
    /// Like `BaseRef`, for a delta.
    DeltaRef = 5,
}

#[derive(Clone, Debug)]
struct Obj {
    kind: Kind,
    epoch: u64,
    generation: u64,
    /// Frames: offset of the first byte in the generation's log. Image
    /// references: the image's nonce.
    start: u64,
    payload: Vec<u8>,
}

fn header_bytes(kind: Kind, epoch: u64, generation: u64, start: u64) -> Vec<u8> {
    let mut v = Vec::with_capacity(HEADER);
    v.extend_from_slice(MAGIC);
    v.push(kind as u8);
    v.extend_from_slice(&epoch.to_le_bytes());
    v.extend_from_slice(&generation.to_le_bytes());
    v.extend_from_slice(&start.to_le_bytes());
    v
}

impl Obj {
    fn encode(&self) -> Vec<u8> {
        let mut v = header_bytes(self.kind, self.epoch, self.generation, self.start);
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
            4 => Kind::BaseRef,
            5 => Kind::DeltaRef,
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

/// A 64-bit hash of a page (xxHash64's rounds on four lanes), several times
/// faster than SipHash. A collision would drop a changed page from a
/// delta, so the hash has to mix well.
fn page_hash(p: &[u8]) -> u64 {
    const P1: u64 = 0x9E37_79B1_85EB_CA87;
    const P2: u64 = 0xC2B2_AE3D_27D4_EB4F;
    const P3: u64 = 0x1656_67B1_9E37_79F9;
    const P4: u64 = 0x85EB_CA77_C2B2_AE63;
    let round = |acc: u64, v: u64| {
        acc.wrapping_add(v.wrapping_mul(P2))
            .rotate_left(31)
            .wrapping_mul(P1)
    };
    let mut acc = [P1.wrapping_add(P2), P2, 0, 0u64.wrapping_sub(P1)];
    let (stripes, rest) = p.as_chunks::<32>();
    for s in stripes {
        for (i, a) in acc.iter_mut().enumerate() {
            let v = u64::from_le_bytes(s[i * 8..i * 8 + 8].try_into().expect("8"));
            *a = round(*a, v);
        }
    }
    let mut h = acc[0]
        .rotate_left(1)
        .wrapping_add(acc[1].rotate_left(7))
        .wrapping_add(acc[2].rotate_left(12))
        .wrapping_add(acc[3].rotate_left(18));
    for a in acc {
        h = (h ^ round(0, a)).wrapping_mul(P1).wrapping_add(P4);
    }
    h = h.wrapping_add(p.len() as u64);
    for w in rest.chunks(8) {
        let mut b = [0u8; 8];
        b[..w.len()].copy_from_slice(w);
        h = (h ^ round(0, u64::from_le_bytes(b)))
            .rotate_left(27)
            .wrapping_mul(P1)
            .wrapping_add(P4);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^ (h >> 32)
}

fn page_hashes(db: &[u8], ps: usize) -> Vec<u64> {
    db.chunks(ps).map(page_hash).collect()
}

/// Page hashes of a file, read in chunks.
fn file_page_hashes(f: &std::fs::File, len: u64, ps: usize) -> std::io::Result<Vec<u64>> {
    use std::os::unix::fs::FileExt;
    let pages_per_chunk = ((1 << 20) / ps).max(1);
    let mut buf = vec![0u8; pages_per_chunk * ps];
    let mut out = Vec::with_capacity((len as usize).div_ceil(ps));
    let mut at = 0u64;
    while at < len {
        let n = (buf.len() as u64).min(len - at) as usize;
        f.read_exact_at(&mut buf[..n], at)?;
        out.extend(buf[..n].chunks(ps).map(page_hash));
        at += n as u64;
    }
    Ok(out)
}

/// Delta payload: new length (u64), page size (u32), page count (u32),
/// then each page number (u32) and its bytes.
fn delta_header(len: u64, ps: usize, pages: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(16);
    v.extend_from_slice(&len.to_le_bytes());
    v.extend_from_slice(&(ps as u32).to_le_bytes());
    v.extend_from_slice(&(pages as u32).to_le_bytes());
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

fn io_err(e: std::io::Error) -> DataPlaneError {
    DataPlaneError::Unavailable(e.to_string())
}

// ---------------------------------------------------------------- uploader

/// What the uploader threads run.
enum Task {
    /// Ship a space's queued objects.
    Round(Arc<SpaceShipper>),
    /// Build, then store, a space's checkpoint image.
    Image(Arc<SpaceShipper>, ImageWork),
}

struct Timed {
    due: Instant,
    n: u64,
    task: Task,
}

impl PartialEq for Timed {
    fn eq(&self, o: &Self) -> bool {
        (self.due, self.n) == (o.due, o.n)
    }
}
impl Eq for Timed {}
impl PartialOrd for Timed {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Timed {
    /// Earliest first, from a max-heap.
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (o.due, o.n).cmp(&(self.due, self.n))
    }
}

#[derive(Default)]
struct PoolQueue {
    heap: BinaryHeap<Timed>,
    n: u64,
    closed: bool,
}

/// The uploader threads' task queue, ordered by when each task is due.
pub(crate) struct Pool {
    q: Mutex<PoolQueue>,
    cv: Condvar,
}

impl Pool {
    fn schedule(&self, task: Task, due: Instant) {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        q.n += 1;
        let n = q.n;
        q.heap.push(Timed { due, n, task });
        self.cv.notify_one();
    }

    fn next(&self) -> Option<Task> {
        let mut q = self.q.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if q.closed {
                return None;
            }
            let now = Instant::now();
            match q.heap.peek().map(|t| t.due) {
                None => q = self.cv.wait(q).unwrap_or_else(|p| p.into_inner()),
                Some(due) if due <= now => return q.heap.pop().map(|t| t.task),
                Some(due) => {
                    q = self
                        .cv
                        .wait_timeout(q, due - now)
                        .unwrap_or_else(|p| p.into_inner())
                        .0
                }
            }
        }
    }
}

/// The engine's uploader threads. A space's puts are one at a time and in
/// order, but different spaces' puts, and a space's checkpoint image, run
/// in parallel. The threads exit when the engine drops this.
pub(crate) struct Uploader {
    pool: Arc<Pool>,
}

impl Uploader {
    pub(crate) fn start(threads: usize) -> Self {
        let pool = Arc::new(Pool {
            q: Mutex::new(PoolQueue::default()),
            cv: Condvar::new(),
        });
        for i in 0..threads.max(1) {
            let pool = pool.clone();
            std::thread::Builder::new()
                .name(format!("fireweed-local-ship-{i}"))
                .spawn(move || {
                    while let Some(task) = pool.next() {
                        match task {
                            Task::Round(s) => s.run_round(),
                            Task::Image(s, w) => s.run_image(w),
                        }
                    }
                })
                .expect("spawn an uploader");
        }
        Self { pool }
    }
}

impl Drop for Uploader {
    fn drop(&mut self) {
        let mut q = self.pool.q.lock().unwrap_or_else(|p| p.into_inner());
        q.closed = true;
        q.heap.clear();
        self.pool.cv.notify_all();
    }
}

// ---------------------------------------------------------------- per space

enum Work {
    /// A range of the local log.
    Frames(Arc<FrameRange>),
    /// A checkpoint's image; the object that references it is shipped once
    /// the image is stored.
    Image { kind: Kind, nonce: u64, ready: bool },
}

struct Job {
    work: Work,
    generation: u64,
    /// Frames: offset in the generation's log.
    start: u64,
    /// The commit index this job makes durable.
    upto: u64,
}

impl Job {
    fn ready(&self) -> bool {
        !matches!(self.work, Work::Image { ready: false, .. })
    }
    fn bytes(&self) -> u64 {
        match &self.work {
            Work::Frames(r) => r.len,
            Work::Image { .. } => 0,
        }
    }
}

#[derive(Default)]
struct ShipState {
    next_seq: u64,
    generation: u64,
    /// Bytes of the current generation's local log already captured.
    read_off: u64,
    pending: VecDeque<Job>,
    /// Ranges of the object being put, which a checkpoint must keep.
    inflight: Vec<Arc<FrameRange>>,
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
    /// A round of puts is running for this space.
    running: bool,
    /// When the round queued for this space is due, if one is.
    queued: Option<Instant>,
    /// `Durable` waits (and flushes) in progress: while any, puts do not
    /// wait out `interval`.
    waiters: u32,
    /// When the last put started: puts start at least `interval` apart.
    last_put: Option<Instant>,
    /// A checkpoint's image is being built or stored from the database
    /// file, which the next checkpoint would change.
    imaging: bool,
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
    img_prefix: String,
    db_path: PathBuf,
    log_path: PathBuf,
    /// The open local log and its inode.
    log_file: Mutex<Option<(Arc<std::fs::File>, u64)>>,
    st: Mutex<ShipState>,
    cv: Condvar,
    pool: Arc<Pool>,
}

/// What the engine must do after opening the database.
pub(crate) struct Opened {
    pub shipper: Arc<SpaceShipper>,
    /// The local files were kept (or are new): ship a fresh base once open.
    pub needs_base: bool,
    /// A lower epoch wrote the log last: this open takes the space over,
    /// and the log must carry a full base after the takeover record.
    pub took_over: bool,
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

fn space_prefix(cfg: &Shipping, key: &SpaceKey) -> String {
    format!(
        "{}/{}/{}/",
        cfg.prefix.trim_end_matches('/'),
        hex(&key.tenant),
        hex(&key.space)
    )
}

fn log_prefix(cfg: &Shipping, key: &SpaceKey) -> String {
    format!("{}log/", space_prefix(cfg, key))
}

/// Where a checkpoint image is stored: beside the sequence of log objects,
/// so uploading it does not hold up the frames before it, and under a key
/// no other attempt shares.
fn image_key(img_prefix: &str, epoch: u64, generation: u64, nonce: u64) -> String {
    format!("{img_prefix}{epoch:020}-{generation:020}-{nonce:016x}")
}

fn nonce() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.write_u32(std::process::id());
    h.finish()
}

/// Whether the space has a log (so it exists, possibly on another host).
pub(crate) fn log_exists(cfg: &Shipping, key: &SpaceKey) -> DpResult<bool> {
    Ok(!cfg
        .store
        .list(&log_prefix(cfg, key))
        .map_err(store_err)?
        .is_empty())
}

/// Writes a whole file and syncs it, so its name is only as good as its
/// bytes.
fn write_synced(path: &Path, bytes: &[u8]) -> DpResult<()> {
    use std::io::Write;
    let mut f = std::fs::File::create(path).map_err(io_err)?;
    f.write_all(bytes).map_err(io_err)?;
    f.sync_all().map_err(io_err)?;
    Ok(())
}

/// Syncs a directory so a rename inside it survives power loss. The restore
/// hand depends on this: a failure aborts the open rather than publishing an
/// unproven state.
fn sync_dir(path: &Path) -> std::io::Result<()> {
    let d = std::fs::File::open(path)?;
    d.sync_all()
}

/// Restore operations that can fail on demand in tests.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestoreFault {
    /// The directory sync after creating the marker.
    MarkerSync,
    /// The directory sync after both restored files are written.
    DirSyncAfterWrite,
    /// Removing the `.restoring` marker.
    MarkerUnlink,
    /// The last directory sync, before the takeover is published.
    FinalSync,
}

#[cfg(test)]
std::thread_local! {
    static RESTORE_FAULT: std::cell::Cell<Option<RestoreFault>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn take_restore_fault(point: RestoreFault) -> bool {
    RESTORE_FAULT.with(|fault| {
        if fault.get() == Some(point) {
            fault.set(None);
            return true;
        }
        false
    })
}

#[cfg(test)]
fn fail_restore_sync(point: RestoreFault) -> std::io::Result<()> {
    if take_restore_fault(point) {
        return Err(std::io::Error::other(format!(
            "injected restore directory sync failure at {point:?}"
        )));
    }
    Ok(())
}

/// A space whose local files have been restored from the log but whose
/// takeover record has not been written yet. The caller writes it only while
/// the grant the open started under is still current.
pub(crate) struct PreparedShipper {
    cfg: Shipping,
    epoch: u64,
    log_prefix: String,
    img_prefix: String,
    db_path: PathBuf,
    log_path: PathBuf,
    st: ShipState,
    pool: Arc<Pool>,
    needs_base: bool,
    took_over: bool,
}

impl PreparedShipper {
    /// Fences an existing log at its next sequence. A new log starts with
    /// its first base at sequence zero, so it is restorable as soon as it
    /// becomes visible. `Ok(None)` means a writer won the sequence and the
    /// caller must prepare again.
    pub(crate) fn take_over(self) -> DpResult<Option<Opened>> {
        let mut st = self.st;
        if st.next_seq != 0 {
            let takeover = Obj {
                kind: Kind::Takeover,
                epoch: self.epoch,
                generation: st.generation,
                start: 0,
                payload: vec![],
            };
            let key = format!("{}{:020}", self.log_prefix, st.next_seq);
            if !self
                .cfg
                .store
                .put_if_absent(&key, &takeover.encode())
                .map_err(store_err)?
            {
                return Ok(None);
            }
            st.next_seq += 1;
        }
        Ok(Some(Opened {
            shipper: Arc::new(SpaceShipper {
                cfg: self.cfg,
                epoch: self.epoch,
                log_prefix: self.log_prefix,
                img_prefix: self.img_prefix,
                db_path: self.db_path,
                log_path: self.log_path,
                log_file: Mutex::new(None),
                st: Mutex::new(st),
                cv: Condvar::new(),
                pool: self.pool,
            }),
            needs_base: self.needs_base,
            took_over: self.took_over,
        }))
    }
}

impl SpaceShipper {
    /// Restores the local files from the log when a lower epoch wrote it
    /// last, without writing a takeover record. Fails with
    /// `InstanceSuperseded` if the log already has a higher epoch.
    pub(crate) fn prepare(
        cfg: &Shipping,
        epoch: u64,
        key: &SpaceKey,
        db_path: &Path,
        uploader: &Uploader,
    ) -> DpResult<PreparedShipper> {
        let log_prefix = log_prefix(cfg, key);
        let img_prefix = format!("{}img/", space_prefix(cfg, key));
        let log_path = PathBuf::from(format!("{}-log", db_path.display()));
        // Stands beside the database while a restore is underway, so an
        // interrupted one cannot leave files behind that the next open
        // would mistake for complete.
        let marker = PathBuf::from(format!("{}.restoring", db_path.display()));
        let fetch_image = |o: &Obj| -> DpResult<Vec<u8>> {
            let k = image_key(&img_prefix, o.epoch, o.generation, o.start);
            cfg.store
                .get(&k)
                .map_err(store_err)?
                .ok_or_else(|| DataPlaneError::Internal(format!("the image {k} is missing")))
        };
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
            if matches!(o.kind, Kind::Base | Kind::BaseRef) {
                base = Some(o);
                break;
            }
            tail.push(o);
        }
        tail.reverse();
        if newest_epoch > epoch {
            return Err(DataPlaneError::InstanceSuperseded);
        }
        let restore =
            !keys.is_empty() && (!db_path.exists() || marker.exists() || newest_epoch < epoch);
        let parent = db_path.parent().expect("the database path has a parent");
        let mut st = ShipState {
            next_seq,
            ..Default::default()
        };
        let needs_base = if restore {
            let base =
                base.ok_or_else(|| DataPlaneError::Internal("the space's log has no base".into()))?;
            // Apply deltas in order; keep the frames of the generation
            // the last image starts, checking they are contiguous.
            let (mut image, mut log) = if base.kind == Kind::BaseRef {
                (fetch_image(&base)?, base.payload.clone())
            } else {
                (base.payload.clone(), vec![])
            };
            let mut generation = base.generation;
            let mut since_base = 0u64;
            for o in &tail {
                match o.kind {
                    Kind::Delta | Kind::DeltaRef => {
                        if o.kind == Kind::DeltaRef {
                            let d = fetch_image(o)?;
                            apply_delta(&mut image, &d)?;
                            since_base += d.len() as u64;
                            log = o.payload.clone();
                        } else {
                            apply_delta(&mut image, &o.payload)?;
                            since_base += o.payload.len() as u64;
                            log.clear();
                        }
                        generation = o.generation;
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
            // The marker goes up before anything is removed and comes
            // down only after both files and their directory entries
            // are synced. While the marker stands, the next open redoes
            // the restore.
            std::fs::File::create(&marker)
                .and_then(|f| f.sync_all())
                .map_err(io_err)?;
            #[cfg(test)]
            fail_restore_sync(RestoreFault::MarkerSync).map_err(io_err)?;
            sync_dir(parent).map_err(io_err)?;
            for ext in ["", "-log", "-wal", "-shm"] {
                match std::fs::remove_file(format!("{}{ext}", db_path.display())) {
                    Ok(()) => {}
                    // Gone already is the only failure a restore lives
                    // through; anything else would carry a stale sidecar
                    // into the new image.
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(io_err(e)),
                }
            }
            remove_staged(db_path);
            write_synced(db_path, &image)?;
            if !log.is_empty() {
                write_synced(&log_path, &log)?;
            }
            #[cfg(test)]
            fail_restore_sync(RestoreFault::DirSyncAfterWrite).map_err(io_err)?;
            sync_dir(parent).map_err(io_err)?;
            #[cfg(test)]
            if take_restore_fault(RestoreFault::MarkerUnlink) {
                // A directory in the marker's place makes the unlink fail.
                std::fs::remove_file(&marker).unwrap();
                std::fs::create_dir(&marker).unwrap();
            }
            // If the marker cannot come down the open fails: the engine
            // would take local writes that the next same-epoch restore
            // discards.
            std::fs::remove_file(&marker).map_err(io_err)?;
            st.generation = generation;
            st.read_off = log.len() as u64;
            st.page_size = page_size(&image);
            st.pages = page_hashes(&image, st.page_size);
            st.delta_since_base = since_base;
            false
        } else {
            remove_staged(db_path);
            // The next generation after anything the log holds.
            st.generation = tail
                .iter()
                .map(|o| o.generation)
                .chain(base.map(|b| b.generation))
                .max()
                .map_or(0, |g| g + 1);
            true
        };
        // A same-epoch retry may see restored files and no marker
        // after a failed final sync. Sync the directory before
        // publishing in either case so the marker removal is durable.
        if !keys.is_empty() {
            #[cfg(test)]
            fail_restore_sync(RestoreFault::FinalSync).map_err(io_err)?;
            sync_dir(parent).map_err(io_err)?;
        }
        Ok(PreparedShipper {
            cfg: cfg.clone(),
            epoch,
            log_prefix,
            img_prefix,
            db_path: db_path.to_owned(),
            log_path,
            st,
            pool: uploader.pool.clone(),
            needs_base,
            took_over: restore && newest_epoch < epoch,
        })
    }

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
        for _ in 0..16 {
            if let Some(opened) = Self::prepare(cfg, epoch, key, db_path, uploader)?.take_over()? {
                return Ok(opened);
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
            Err(e) => Err(io_err(e)),
        }
    }

    /// The local log's open file, reopened if the path now names another
    /// file.
    fn log_handle(&self, ino: u64) -> DpResult<Arc<std::fs::File>> {
        let mut g = self.log_file.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((f, i)) = &*g
            && *i == ino
        {
            return Ok(f.clone());
        }
        let f = Arc::new(std::fs::File::open(&self.log_path).map_err(io_err)?);
        *g = Some((f.clone(), ino));
        Ok(f)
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

    /// Queues a round of puts for the space unless one is running or queued
    /// as soon. A put starts at least `interval` after the last one
    /// started, so a commit on an idle space ships at once and a busy one
    /// ships about every `interval`; with a `Durable` request waiting, a put
    /// starts as soon as the one in flight is done.
    fn kick(self: &Arc<Self>, st: &mut ShipState) {
        if st.running || st.fenced || st.abandoned || st.released {
            return;
        }
        let now = Instant::now();
        let due = if st.waiters > 0 {
            now
        } else {
            st.last_put
                .map_or(now, |t| (t + self.cfg.interval).max(now))
        };
        if st.queued.is_some_and(|q| q <= due) {
            return;
        }
        st.queued = Some(due);
        self.pool.schedule(Task::Round(self.clone()), due);
    }

    fn enqueue(self: &Arc<Self>, st: &mut ShipState, work: Work, start: u64) -> u64 {
        st.captured += 1;
        let job = Job {
            work,
            generation: st.generation,
            start,
            upto: st.captured,
        };
        st.unshipped_bytes += job.bytes();
        let ready = job.ready();
        st.pending.push_back(job);
        if ready {
            self.kick(st);
        }
        st.captured
    }

    /// After a commit: queues the new bytes of the local log, which the
    /// uploader reads from the file as it stores them. Returns the commit
    /// index a `Durable` wait needs.
    pub(crate) fn after_commit(self: &Arc<Self>) -> DpResult<u64> {
        use std::os::unix::fs::MetadataExt;
        let mut st = self.lock();
        let (len, ino) = match std::fs::metadata(&self.log_path) {
            Ok(m) => (m.len(), m.ino()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (0, 0),
            Err(e) => return Err(io_err(e)),
        };
        if len < st.read_off {
            return Err(DataPlaneError::Internal(
                "the local log shrank without an engine checkpoint".into(),
            ));
        }
        if len == st.read_off {
            return Ok(st.captured);
        }
        let range = Arc::new(FrameRange {
            file: self.log_handle(ino)?,
            start: st.read_off,
            len: len - st.read_off,
            spilled: Mutex::new(None),
        });
        let start = st.read_off;
        st.read_off = len;
        let commit = self.enqueue(&mut st, Work::Frames(range), start);
        #[cfg(feature = "telemetry")]
        {
            let bytes = st.unshipped_bytes;
            let limit = self.cfg.max_unshipped_bytes;
            drop(st);
            crate::telemetry::backlog(bytes, limit, "captured");
        }
        Ok(commit)
    }

    /// Whether a checkpoint image is currently being hashed or uploaded from
    /// the database file.
    pub(crate) fn is_imaging(&self) -> bool {
        self.lock().imaging
    }

    /// Whether the log has passed the checkpoint threshold and the last
    /// checkpoint's image is out of the database file.
    pub(crate) fn checkpoint_due(&self) -> bool {
        let st = self.lock();
        !st.imaging && st.read_off >= self.cfg.checkpoint_bytes
    }

    /// Before an engine checkpoint, which truncates the local log: copies
    /// into memory the log bytes still queued or being uploaded.
    pub(crate) fn before_checkpoint(&self) -> DpResult<()> {
        let st = self.lock();
        for j in &st.pending {
            if let Work::Frames(r) = &j.work {
                r.spill().map_err(io_err)?;
            }
        }
        for r in &st.inflight {
            r.spill().map_err(io_err)?;
        }
        Ok(())
    }

    /// After an engine checkpoint (`TRUNCATE`): starts a new generation and
    /// queues its image, which an uploader thread builds from the database
    /// file (the pages that changed since the image the log holds, or a
    /// full base) and stores beside the log. The next checkpoint waits for
    /// that. The commit does no more than this.
    pub(crate) fn after_checkpoint(self: &Arc<Self>) -> DpResult<u64> {
        self.queue_checkpoint_image(false)
    }

    pub(crate) fn after_base_checkpoint(self: &Arc<Self>) -> DpResult<u64> {
        self.queue_checkpoint_image(true)
    }

    fn queue_checkpoint_image(self: &Arc<Self>, full_base: bool) -> DpResult<u64> {
        let wal = PathBuf::from(format!("{}-wal", self.db_path.display()));
        if std::fs::metadata(&wal).is_ok_and(|m| m.len() > 0) {
            return Err(DataPlaneError::Internal(
                "the WAL is not empty after a TRUNCATE checkpoint".into(),
            ));
        }
        if self.log_len()? != 0 {
            return Err(DataPlaneError::Internal(
                "the logical log is not empty after a TRUNCATE checkpoint".into(),
            ));
        }
        let mut st = self.lock();
        if full_base {
            st.pages.clear();
        }
        st.generation += 1;
        st.read_off = 0;
        st.imaging = true;
        let generation = st.generation;
        let nonce = nonce();
        let n = self.enqueue(
            &mut st,
            Work::Image {
                kind: Kind::BaseRef,
                nonce,
                ready: false,
            },
            0,
        );
        self.pool.schedule(
            Task::Image(self.clone(), ImageWork::Prepare { generation, nonce }),
            Instant::now(),
        );
        Ok(n)
    }

    /// Waits until commit `n` is stored. Fails with `InstanceSuperseded`
    /// if the space is fenced, and with `DurabilityPending` after
    /// `durable_wait`.
    pub(crate) fn await_durable(
        self: &Arc<Self>,
        n: u64,
        reached: DurabilityLevel,
    ) -> DpResult<()> {
        let deadline = Instant::now() + self.cfg.durable_wait;
        let mut st = self.lock();
        let mut counted = false;
        let out = loop {
            if st.fenced {
                break Err(DataPlaneError::InstanceSuperseded);
            }
            if st.abandoned {
                break Err(DataPlaneError::Unavailable(
                    "the engine was abandoned".into(),
                ));
            }
            if st.shipped >= n {
                break Ok(());
            }
            if st.released {
                break Err(DataPlaneError::NotGranted);
            }
            let now = Instant::now();
            if now >= deadline {
                break Err(DataPlaneError::DurabilityPending { reached });
            }
            if !counted {
                counted = true;
                st.waiters += 1;
                self.kick(&mut st);
            }
            st = self
                .cv
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        };
        if counted {
            st.waiters -= 1;
        }
        out
    }

    /// Waits until every captured commit is stored.
    pub fn flush(self: &Arc<Self>) -> DpResult<()> {
        let n = self.lock().captured;
        self.await_durable(n, DurabilityLevel::Tracked)
    }

    /// The commit index of the latest captured commit, and the latest
    /// stored one (for tests and metrics).
    pub fn watermarks(&self) -> (u64, u64) {
        let st = self.lock();
        (st.captured, st.shipped)
    }

    /// Stores what is queued, in order, one object per put: consecutive
    /// frames of a generation together (and with the image reference that
    /// starts it), each streamed from the local log. Jobs are taken off the
    /// queue under the lock and the put runs outside it; only this space's
    /// round takes jobs, so a failed put puts them back at the front. Runs
    /// on an uploader thread; another space's slow put does not delay it.
    fn run_round(self: &Arc<Self>) {
        {
            let mut st = self.lock();
            if st.running {
                return;
            }
            st.running = true;
            st.queued = None;
        }
        loop {
            let (seq, jobs) = {
                let mut st = self.lock();
                if st.fenced
                    || st.abandoned
                    || st.released
                    || !st.pending.front().is_some_and(Job::ready)
                {
                    st.running = false;
                    return;
                }
                let now = Instant::now();
                if st.waiters == 0
                    && let Some(due) = st.last_put.map(|t| t + self.cfg.interval)
                    && due > now
                {
                    st.running = false;
                    st.queued = Some(due);
                    drop(st);
                    self.pool.schedule(Task::Round(self.clone()), due);
                    return;
                }
                st.last_put = Some(now);
                let first = st.pending.pop_front().expect("non-empty");
                let (generation, mut end) = (first.generation, 0);
                if matches!(first.work, Work::Frames(_)) {
                    end = first.start + first.bytes();
                }
                let mut jobs = vec![first];
                while let Some(j) = st.pending.front() {
                    if !matches!(j.work, Work::Frames(_))
                        || j.generation != generation
                        || j.start != end
                    {
                        break;
                    }
                    end += j.bytes();
                    jobs.push(st.pending.pop_front().expect("front"));
                }
                st.inflight = jobs
                    .iter()
                    .filter_map(|j| match &j.work {
                        Work::Frames(r) => Some(r.clone()),
                        Work::Image { .. } => None,
                    })
                    .collect();
                (st.next_seq, jobs)
            };
            let upto = jobs.last().expect("non-empty").upto;
            let nbytes: u64 = jobs.iter().map(Job::bytes).sum();
            let first = &jobs[0];
            let mut body = Body::default();
            let (kind, start) = match &first.work {
                Work::Frames(_) => (Kind::Frames, first.start),
                Work::Image { kind, nonce, .. } => (*kind, *nonce),
            };
            body.push_mem(header_bytes(kind, self.epoch, first.generation, start));
            for j in &jobs {
                if let Work::Frames(r) = &j.work {
                    body.push(Seg::Frames(r.clone()));
                }
            }
            let key = format!("{}{seq:020}", self.log_prefix);
            let stored = match self.cfg.store.put_if_absent_body(&key, &body) {
                Ok(true) => Ok(()),
                // The sequence is taken: ours (a retried put that landed)
                // or a newer owner's.
                Ok(false) => match self.cfg.store.get(&key) {
                    Ok(Some(b))
                        if b.len() as u64 == body.len()
                            && body.head(HEADER).is_ok_and(|h| b[..HEADER] == h[..]) =>
                    {
                        Ok(())
                    }
                    Ok(Some(_)) => Err(None),
                    Ok(None) | Err(_) => Err(Some(format!("{key} taken but unreadable"))),
                },
                Err(e) => Err(Some(e)),
            };
            let mut st = self.lock();
            st.inflight.clear();
            match stored {
                Ok(()) => {
                    st.next_seq += 1;
                    st.shipped = st.shipped.max(upto);
                    st.unshipped_bytes -= nbytes;
                    st.last_error = None;
                    self.cv.notify_all();
                    #[cfg(feature = "telemetry")]
                    if nbytes > 0 {
                        let bytes = st.unshipped_bytes;
                        let limit = self.cfg.max_unshipped_bytes;
                        drop(st);
                        crate::telemetry::backlog(bytes, limit, "stored");
                    }
                }
                Err(None) => {
                    // A different object at our next sequence: a takeover by
                    // another epoch. Stop for good.
                    #[cfg(feature = "telemetry")]
                    let transitioned = !st.fenced;
                    st.fenced = true;
                    st.running = false;
                    self.cv.notify_all();
                    #[cfg(feature = "telemetry")]
                    {
                        drop(st);
                        if transitioned {
                            crate::telemetry::fenced();
                        }
                    }
                    return;
                }
                Err(Some(e)) => {
                    st.last_error = Some(e);
                    for j in jobs.into_iter().rev() {
                        st.pending.push_front(j);
                    }
                    let due = Instant::now() + Duration::from_millis(100);
                    st.running = false;
                    st.queued = Some(due);
                    drop(st);
                    self.pool.schedule(Task::Round(self.clone()), due);
                    return;
                }
            }
        }
    }

    /// Builds and stores a checkpoint's image, then lets its reference
    /// ship. The image goes to its own key, in parallel with the objects
    /// before it, so the sequence waits only for the image to exist.
    fn run_image(self: &Arc<Self>, work: ImageWork) {
        let retry = |work: ImageWork, err: String| {
            self.lock().last_error = Some(err);
            self.pool.schedule(
                Task::Image(self.clone(), work),
                Instant::now() + Duration::from_millis(100),
            );
        };
        let gone = {
            let mut st = self.lock();
            let gone = st.fenced || st.abandoned || st.released;
            if gone {
                st.imaging = false;
            }
            gone
        };
        if gone {
            if let ImageWork::Upload {
                staged: Some(p), ..
            } = &work
            {
                let _ = std::fs::remove_file(p);
            }
            return;
        }
        match work {
            ImageWork::Prepare { generation, nonce } => {
                match self.prepare_image(generation, nonce) {
                    Ok(up) => self.run_image(up),
                    Err(e) => retry(ImageWork::Prepare { generation, nonce }, format!("{e:?}")),
                }
            }
            ImageWork::Upload {
                generation,
                nonce,
                kind,
                body,
                staged,
            } => {
                let key = image_key(&self.img_prefix, self.epoch, generation, nonce);
                match self.cfg.store.put_if_absent_body(&key, &body) {
                    // Existing: our own earlier attempt (the key is ours).
                    Ok(_) => {
                        if let Some(p) = &staged {
                            let _ = std::fs::remove_file(p);
                        }
                        let mut st = self.lock();
                        if kind == Kind::DeltaRef {
                            // A delta was read from the database file all
                            // along; a base from its copy.
                            st.imaging = false;
                        }
                        for j in &mut st.pending {
                            if let Work::Image {
                                kind: k,
                                nonce: n,
                                ready,
                            } = &mut j.work
                                && *n == nonce
                            {
                                *k = kind;
                                *ready = true;
                            }
                        }
                        self.kick(&mut st);
                    }
                    Err(e) => retry(
                        ImageWork::Upload {
                            generation,
                            nonce,
                            kind,
                            body,
                            staged,
                        },
                        e,
                    ),
                }
            }
        }
    }

    /// Reads the database file after a checkpoint: hashes its pages,
    /// compares them with the image the log holds, and describes what to
    /// store. A delta streams from the database file, which the next
    /// checkpoint then waits for; a full base is first copied aside.
    fn prepare_image(&self, generation: u64, nonce: u64) -> DpResult<ImageWork> {
        use std::os::unix::fs::FileExt;
        let file = Arc::new(std::fs::File::open(&self.db_path).map_err(io_err)?);
        let len = file.metadata().map_err(io_err)?.len();
        let mut head = [0u8; 100];
        let n = (len as usize).min(100);
        file.read_exact_at(&mut head[..n], 0).map_err(io_err)?;
        let ps = page_size(&head[..n]);
        let hashes = file_page_hashes(&file, len, ps).map_err(io_err)?;
        let mut st = self.lock();
        let changed: Vec<usize> = hashes
            .iter()
            .enumerate()
            .filter(|(i, h)| st.pages.get(*i) != Some(*h))
            .map(|(i, _)| i)
            .collect();
        let delta_bytes = (changed.len() * ps) as u64;
        let full =
            st.pages.is_empty() || st.page_size != ps || st.delta_since_base + delta_bytes > len;
        let mut body = Body::default();
        if full {
            drop(st);
            let staged = PathBuf::from(format!("{}-img-{nonce:016x}", self.db_path.display()));
            std::fs::copy(&self.db_path, &staged).map_err(io_err)?;
            let f = Arc::new(std::fs::File::open(&staged).map_err(io_err)?);
            let n = f.metadata().map_err(io_err)?.len();
            body.push(Seg::File {
                file: f,
                offset: 0,
                len: n,
            });
            let mut st = self.lock();
            st.delta_since_base = 0;
            st.pages = hashes;
            st.page_size = ps;
            // The copy is the image: the next checkpoint may go ahead.
            st.imaging = false;
            Ok(ImageWork::Upload {
                generation,
                nonce,
                kind: Kind::BaseRef,
                body,
                staged: Some(staged),
            })
        } else {
            body.push_mem(delta_header(len, ps, changed.len()));
            for &n in &changed {
                body.push_mem((n as u32).to_le_bytes().to_vec());
                let at = (n * ps) as u64;
                body.push(Seg::File {
                    file: file.clone(),
                    offset: at,
                    len: (ps as u64).min(len - at),
                });
            }
            st.delta_since_base += body.len();
            st.pages = hashes;
            st.page_size = ps;
            Ok(ImageWork::Upload {
                generation,
                nonce,
                kind: Kind::DeltaRef,
                body,
                staged: None,
            })
        }
    }
}

/// A checkpoint image's two steps.
enum ImageWork {
    /// Hash the database file and decide what to store.
    Prepare { generation: u64, nonce: u64 },
    /// Store it.
    Upload {
        generation: u64,
        nonce: u64,
        kind: Kind,
        body: Body,
        /// A copy of the database file made for the upload.
        staged: Option<PathBuf>,
    },
}

/// Removes the copies of the database file left by a base upload that a
/// crash cut short.
fn remove_staged(db_path: &Path) {
    let (Some(dir), Some(name)) = (db_path.parent(), db_path.file_name()) else {
        return;
    };
    let stem = format!("{}-img-", name.to_string_lossy());
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            if e.file_name().to_string_lossy().starts_with(&stem) {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }
}

#[cfg(all(test, feature = "telemetry"))]
mod telemetry_tests {
    use super::*;
    use crate::telemetry_test::{Entries, Value};

    #[test]
    fn ship_subscriber_checks_and_events_run_after_releasing_state() {
        let dir = std::env::temp_dir().join(format!("fw-ship-telemetry-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("space.db");
        let log = dir.join("space.db-log");
        let store = Arc::new(DirLogStore::new(dir.join("store")));
        let mut cfg = Shipping::new(store.clone(), "fleet", Ownership::All(1));
        cfg.interval = Duration::ZERO;
        // Drive uploader rounds on this thread so the lock probe cannot race a worker.
        let uploader = Uploader {
            pool: Arc::new(Pool {
                q: Mutex::default(),
                cv: Condvar::new(),
            }),
        };
        let key = SpaceKey::new("tenant-private", "space-private");
        let shipper = SpaceShipper::open(&cfg, 1, &key, &db, &uploader)
            .unwrap()
            .shipper;
        let weak = Arc::downgrade(&shipper);
        let events = Entries::default();
        let _subscriber = tracing::subscriber::set_default(events.subscriber(move || {
            let shipper = weak.upgrade().unwrap();
            assert!(
                shipper.st.try_lock().is_ok(),
                "ship state held during dispatch"
            );
            true
        }));

        std::fs::write(&log, b"frames").unwrap();
        let commit = shipper.after_commit().unwrap();
        assert_eq!(shipper.after_commit().unwrap(), commit);
        shipper.run_round();
        {
            let mut st = shipper.lock();
            shipper.enqueue(
                &mut st,
                Work::Image {
                    kind: Kind::BaseRef,
                    nonce: 0,
                    ready: true,
                },
                0,
            );
        }
        shipper.run_round();
        let seq = shipper.lock().next_seq;
        assert!(
            store
                .put_if_absent(&format!("{}{seq:020}", shipper.log_prefix), b"conflict")
                .unwrap()
        );

        std::fs::write(&log, b"framesmore").unwrap();
        shipper.after_commit().unwrap();
        shipper.run_round();
        assert!(shipper.is_fenced());
        shipper.run_round();

        let events = events.take();
        assert_eq!(events.len(), 4, "{events:?}");
        for (event, (change, bytes)) in
            events
                .iter()
                .zip([("captured", 6), ("stored", 0), ("captured", 4)])
        {
            assert_eq!(event.name, "shipping_backlog");
            assert_eq!(event.fields["change"], Value::Str(change.into()));
            assert_eq!(event.fields["unshipped_bytes"], Value::U64(bytes));
            assert_eq!(
                event.fields["max_unshipped_bytes"],
                Value::U64(cfg.max_unshipped_bytes)
            );
        }
        assert_eq!(events[3].name, "ownership_fenced");
        assert_eq!(events[3].fields["reason"], Value::Str("newer_owner".into()));

        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The restore tail must fail closed: every step that publishes or completes
/// a restore either succeeds or fails the open, so an interrupted power loss
/// never leaves the engine taking local writes the next same-epoch restore
/// would discard.
#[cfg(test)]
mod restore_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn scratch(tag: &str) -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "fw-ship-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn uploader() -> Uploader {
        Uploader {
            pool: Arc::new(Pool {
                q: Mutex::default(),
                cv: Condvar::new(),
            }),
        }
    }

    /// A stand-in database image: two pages of bytes that say nothing about
    /// structure, which is all a restore checks.
    fn image() -> Vec<u8> {
        vec![0xab; 8192]
    }

    const KEY: (&str, &str) = ("tenant-private", "space-private");

    /// Seeds the store with a generation-0 log at epoch 1: one base carrying
    /// [`image`] and, when `frames` is not empty, the frames after it.
    /// Returns the shipping config for an epoch-2 open and the log prefix.
    fn seed(store: &Arc<dyn LogStore>, frames: &[u8]) -> (Shipping, String) {
        let cfg = Shipping::new(store.clone(), "fleet", Ownership::All(2));
        let lp = log_prefix(&cfg, &SpaceKey::new(KEY.0, KEY.1));
        store
            .put_if_absent(
                &format!("{lp}{:020}", 0),
                &Obj {
                    kind: Kind::Base,
                    epoch: 1,
                    generation: 0,
                    start: 0,
                    payload: image(),
                }
                .encode(),
            )
            .unwrap();
        if !frames.is_empty() {
            store
                .put_if_absent(
                    &format!("{lp}{:020}", 1),
                    &Obj {
                        kind: Kind::Frames,
                        epoch: 1,
                        generation: 0,
                        start: 0,
                        payload: frames.to_vec(),
                    }
                    .encode(),
                )
                .unwrap();
        }
        (cfg, lp)
    }

    /// An unlink of an old `-log`, `-wal` or `-shm` that fails for any reason
    /// but "not found" fails the open and publishes nothing: a stale sidecar
    /// must not survive into the new image.
    #[test]
    fn failed_unlink_of_old_sidecars_fails_open() {
        for ext in ["-log", "-wal", "-shm"] {
            let dir = scratch(&format!("sidecar{ext}"));
            let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(dir.join("store")));
            // No frames: the restore writes no log file, so the blocked name
            // is the only thing that can fail the open.
            let (cfg, lp) = seed(&store, b"");
            let db = dir.join("space.db");
            // A directory cannot be unlinked.
            std::fs::create_dir(dir.join(format!("space.db{ext}"))).unwrap();
            let err =
                match SpaceShipper::open(&cfg, 2, &SpaceKey::new(KEY.0, KEY.1), &db, &uploader()) {
                    Ok(_) => panic!("{ext}: open succeeded over a blocked sidecar"),
                    Err(e) => e,
                };
            assert!(
                matches!(err, DataPlaneError::Unavailable(_)),
                "{ext}: {err:?}"
            );
            // Nothing was published: the log still holds only the seed.
            assert_eq!(store.list(&lp).unwrap().len(), 1, "{ext}");
        }
    }

    /// A directory sync that fails aborts the restore before anything is
    /// removed: the old files stand, the marker is up, and the next open
    /// redoes the whole restore.
    #[test]
    fn failed_dir_sync_aborts_before_removal() {
        let dir = scratch("dirsync");
        let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(dir.join("store")));
        let (cfg, _lp) = seed(&store, b"frames-bytes");
        let key = SpaceKey::new(KEY.0, KEY.1);
        let db = dir.join("space.db");
        let log = dir.join("space.db-log");
        std::fs::write(&db, b"old database").unwrap();
        std::fs::write(&log, b"old log").unwrap();
        RESTORE_FAULT.with(|f| f.set(Some(RestoreFault::MarkerSync)));
        let err = match SpaceShipper::open(&cfg, 2, &key, &db, &uploader()) {
            Ok(_) => panic!("open succeeded with an unsyncable directory"),
            Err(e) => e,
        };
        assert!(matches!(err, DataPlaneError::Unavailable(_)), "{err:?}");
        // The old files were left exactly as they were...
        assert_eq!(std::fs::read(&db).unwrap(), b"old database");
        assert_eq!(std::fs::read(&log).unwrap(), b"old log");
        // ...and the marker stands, so the next open redoes the restore.
        assert!(dir.join("space.db.restoring").exists());
        let opened = SpaceShipper::open(&cfg, 2, &key, &db, &uploader()).unwrap();
        assert!(!opened.needs_base);
        assert_eq!(std::fs::read(&db).unwrap(), image());
        assert_eq!(std::fs::read(&log).unwrap(), b"frames-bytes");
        assert!(!dir.join("space.db.restoring").exists());
    }

    /// Each restore-tail step that fails fails the open and publishes
    /// nothing, and the next open redoes the restore over clean ground.
    #[test]
    fn failed_restore_tail_fails_open_and_redoes() {
        for fault in [
            RestoreFault::DirSyncAfterWrite,
            RestoreFault::MarkerUnlink,
            RestoreFault::FinalSync,
        ] {
            let dir = scratch(&format!("tail-{fault:?}"));
            let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(dir.join("store")));
            let (cfg, lp) = seed(&store, b"frames-bytes");
            let key = SpaceKey::new(KEY.0, KEY.1);
            let db = dir.join("space.db");
            let marker = dir.join("space.db.restoring");
            RESTORE_FAULT.with(|f| f.set(Some(fault)));
            let err = match SpaceShipper::open(&cfg, 2, &key, &db, &uploader()) {
                Ok(_) => panic!("open succeeded with a sabotaged restore tail"),
                Err(e) => e,
            };
            assert!(
                matches!(err, DataPlaneError::Unavailable(_)),
                "{fault:?}: {err:?}"
            );
            // Nothing was published.
            assert_eq!(store.list(&lp).unwrap().len(), 2, "{fault:?}");
            match fault {
                // The marker came down, but the last sync could not be proven.
                RestoreFault::FinalSync => assert!(!marker.exists(), "{fault:?}"),
                // The marker is still standing: the next open redoes.
                _ => assert!(marker.exists(), "{fault:?}"),
            }
            // Undo the sabotage and redo the restore.
            if marker.is_dir() {
                std::fs::remove_dir(&marker).unwrap();
            }
            let opened = SpaceShipper::open(&cfg, 2, &key, &db, &uploader()).unwrap();
            assert!(!opened.needs_base, "{fault:?}");
            assert_eq!(std::fs::read(&db).unwrap(), image(), "{fault:?}");
            assert_eq!(
                std::fs::read(dir.join("space.db-log")).unwrap(),
                b"frames-bytes",
                "{fault:?}"
            );
            assert!(!marker.exists(), "{fault:?}");
        }
    }

    #[test]
    fn same_epoch_retry_requires_durable_restore() {
        let dir = scratch("same-epoch-sync");
        let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(dir.join("store")));
        let (cfg, lp) = seed(&store, b"frames-bytes");
        let key = SpaceKey::new(KEY.0, KEY.1);
        let db = dir.join("space.db");
        let marker = dir.join("space.db.restoring");

        // First open restores the missing database. The retry sees both
        // files and no marker at the same epoch, but must still sync before
        // publishing. Neither open may publish while the sync fails.
        for attempt in ["restore", "retry"] {
            RESTORE_FAULT.with(|f| f.set(Some(RestoreFault::FinalSync)));
            let err = match SpaceShipper::open(&cfg, 1, &key, &db, &uploader()) {
                Ok(_) => panic!("{attempt} published without a directory sync"),
                Err(e) => e,
            };
            assert!(matches!(err, DataPlaneError::Unavailable(_)), "{err:?}");
            assert_eq!(store.list(&lp).unwrap().len(), 2);
            assert!(!marker.exists());
        }

        SpaceShipper::open(&cfg, 1, &key, &db, &uploader()).unwrap();
        assert_eq!(store.list(&lp).unwrap().len(), 3);
        assert_eq!(std::fs::read(&db).unwrap(), image());
        assert_eq!(
            std::fs::read(dir.join("space.db-log")).unwrap(),
            b"frames-bytes"
        );
    }
}
