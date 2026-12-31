use std::collections::{BinaryHeap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::err::{DataPlaneError, DpResult, DurabilityLevel, SpaceKey};

/// Object storage with put-if-absent. S3 with `If-None-Match: *` is the
/// production store; [`DirLogStore`] is a local stand-in for tests.
pub trait LogStore: Send + Sync {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String>;
    fn put_if_absent_body(&self, key: &str, body: &Body) -> Result<bool, String> {
        let bytes = body.to_vec().map_err(|e| e.to_string())?;
        self.put_if_absent(key, &bytes)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String>;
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
    File {
        file: Arc<std::fs::File>,
        offset: u64,
        len: u64,
    },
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
        if path.exists() {
            return Ok(false);
        }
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
    Granted,
    All(u64),
}

/// Shipping settings, and who grants this engine its spaces.
#[derive(Clone)]
pub struct Shipping {
    pub store: Arc<dyn LogStore>,
    pub prefix: String,
    pub ownership: Ownership,
    pub interval: Duration,
    pub durable_wait: Duration,
    pub max_unshipped_bytes: u64,
    pub checkpoint_bytes: u64,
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
            checkpoint_bytes: 16 << 20,
            upload_threads: std::thread::available_parallelism().map_or(8, |n| n.get().max(8)),
        }
    }
}

const MAGIC: &[u8; 4] = b"FWL1";
const HEADER: usize = 4 + 1 + 8 + 8 + 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Takeover = 0,
    Frames = 1,
    Base = 2,
    Delta = 3,
    BaseRef = 4,
    DeltaRef = 5,
}

#[derive(Clone, Debug)]
struct Obj {
    kind: Kind,
    epoch: u64,
    generation: u64,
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

enum Task {
    Round(Arc<SpaceShipper>),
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

enum Work {
    Frames(Arc<FrameRange>),
    Image { kind: Kind, nonce: u64, ready: bool },
}

struct Job {
    work: Work,
    generation: u64,
    start: u64,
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

#[derive(Clone)]
struct PendingRecord {
    record: LocalRecord,
    upto: u64,
    nbytes: u64,
}

#[derive(Default)]
struct ShipState {
    next_seq: u64,
    generation: u64,
    read_off: u64,
    pending: VecDeque<Job>,
    inflight: Vec<Arc<FrameRange>>,
    pending_record: Option<PendingRecord>,
    unshipped_bytes: u64,
    captured: u64,
    shipped: u64,
    fenced: bool,
    abandoned: bool,
    released: bool,
    last_error: Option<String>,
    running: bool,
    queued: Option<Instant>,
    waiters: u32,
    #[cfg(feature = "probe")]
    retry_pauses: Vec<Duration>,
    last_put: Option<Instant>,
    imaging: bool,
    pages: Vec<u64>,
    page_size: usize,
    delta_since_base: u64,
}

pub struct SpaceShipper {
    cfg: Shipping,
    epoch: u64,
    log_prefix: String,
    img_prefix: String,
    db_path: PathBuf,
    log_path: PathBuf,
    log_file: Mutex<Option<(Arc<std::fs::File>, u64)>>,
    record_lock: Mutex<()>,
    st: Mutex<ShipState>,
    cv: Condvar,
    pool: Arc<Pool>,
}

pub(crate) struct Opened {
    pub shipper: Arc<SpaceShipper>,
    pub needs_base: bool,
    pub expects_existing_db: bool,
}

pub(crate) fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<String> {
    if !s.len().is_multiple_of(2) || !s.is_ascii() {
        return None;
    }
    let bytes = (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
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

fn image_key(img_prefix: &str, epoch: u64, generation: u64, nonce: u64) -> String {
    format!("{img_prefix}{epoch:020}-{generation:020}-{nonce:016x}")
}

fn nonce() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.write_u32(std::process::id());
    h.write_u64(COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    h.finish()
}

const RECORD_FILE: &str = "space.record";
const SPACE_FILES: [&str; 5] = [
    "space.db",
    "space.db-log",
    "space.db-wal",
    "space.db-shm",
    RECORD_FILE,
];
const DIGEST_HEAD: usize = HEADER + 64;

fn digest_parts(len: u64, head: &[u8]) -> u64 {
    let mut buf = Vec::with_capacity(8 + head.len());
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(head);
    page_hash(&buf)
}

fn obj_digest(b: &[u8]) -> u64 {
    digest_parts(b.len() as u64, &b[..b.len().min(DIGEST_HEAD)])
}

fn body_digest(body: &Body) -> Option<u64> {
    Some(digest_parts(body.len(), &body.head(DIGEST_HEAD).ok()?))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LocalRecord {
    log_prefix: String,
    seq: u64,
    epoch: u64,
    digest: u64,
}

impl LocalRecord {
    fn encode(&self) -> Vec<u8> {
        format!(
            "FWLR1 {} {} {:016x} {}\n",
            self.seq,
            self.epoch,
            self.digest,
            hex(&self.log_prefix)
        )
        .into_bytes()
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut parts = std::str::from_utf8(bytes).ok()?.split_ascii_whitespace();
        if parts.next()? != "FWLR1" {
            return None;
        }
        let rec = Self {
            seq: parts.next()?.parse().ok()?,
            epoch: parts.next()?.parse().ok()?,
            digest: u64::from_str_radix(parts.next()?, 16).ok()?,
            log_prefix: unhex(parts.next()?)?,
        };
        parts.next().is_none().then_some(rec)
    }

    fn read(dir: &Path) -> DpResult<Option<Self>> {
        match std::fs::read(dir.join(RECORD_FILE)) {
            Ok(b) => Ok(Self::decode(&b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io_err(e)),
        }
    }

    fn write(&self, dir: &Path) -> DpResult<()> {
        let path = dir.join(RECORD_FILE);
        let tmp = dir.join(format!("{RECORD_FILE}.new-{:016x}", nonce()));
        let res = write_synced(&tmp, &self.encode())
            .and_then(|()| std::fs::rename(&tmp, &path).map_err(io_err))
            .and_then(|()| sync_dir(dir).map_err(io_err));
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        res
    }

    fn fits_log(&self, remote: &RemoteLog, cfg: &Shipping) -> DpResult<bool> {
        let Some((end_seq, end_obj, end_digest)) = (self.log_prefix == remote.log_prefix)
            .then(|| remote.tail.last())
            .flatten()
        else {
            return Ok(false);
        };
        if self.seq == *end_seq {
            return Ok(end_obj.epoch == self.epoch && *end_digest == self.digest);
        }
        if self.seq.checked_add(1) != Some(*end_seq)
            || end_obj.kind == Kind::Takeover
            || end_obj.epoch != self.epoch
        {
            return Ok(false);
        }
        if let Some((_, o, d)) = remote.tail.iter().find(|(s, _, _)| *s == self.seq) {
            return Ok(o.epoch == self.epoch && *d == self.digest);
        }
        let Some(prev_key) = remote.keys.len().checked_sub(2).map(|i| &remote.keys[i]) else {
            return Ok(false);
        };
        if seq_of(prev_key)? != self.seq {
            return Ok(false);
        }
        let Some(b) = cfg.store.get(prev_key).map_err(store_err)? else {
            return Ok(false);
        };
        Ok(Obj::decode(&b)?.epoch == self.epoch && obj_digest(&b) == self.digest)
    }
}

pub(crate) struct RemoteLog {
    log_prefix: String,
    img_prefix: String,
    keys: Vec<String>,
    tail: Vec<(u64, Obj, u64)>,
    next_seq: u64,
    newest_epoch: u64,
}

impl RemoteLog {
    pub(crate) fn has_data(&self) -> bool {
        self.tail
            .iter()
            .any(|(_, o, _)| matches!(o.kind, Kind::Base | Kind::BaseRef))
    }

    fn expected_log_len(&self) -> u64 {
        let mut len = 0u64;
        for (_, o, _) in &self.tail {
            match o.kind {
                Kind::Base | Kind::Delta => len = 0,
                Kind::BaseRef | Kind::DeltaRef => len = o.payload.len() as u64,
                Kind::Frames => len = o.start.saturating_add(o.payload.len() as u64),
                Kind::Takeover => {}
            }
        }
        len
    }
}

pub(crate) fn read_remote_log(cfg: &Shipping, key: &SpaceKey, epoch: u64) -> DpResult<RemoteLog> {
    let log_prefix = log_prefix(cfg, key);
    let img_prefix = format!("{}img/", space_prefix(cfg, key));
    let keys = cfg.store.list(&log_prefix).map_err(store_err)?;
    let next_seq = match keys.last() {
        Some(k) => seq_of(k)? + 1,
        None => 0,
    };
    let mut tail = vec![];
    let mut newest_epoch = 0;
    for k in keys.iter().rev() {
        let b = cfg
            .store
            .get(k)
            .map_err(store_err)?
            .ok_or_else(|| DataPlaneError::Unavailable(format!("{k} vanished")))?;
        let digest = obj_digest(&b);
        let o = Obj::decode(&b)?;
        newest_epoch = newest_epoch.max(o.epoch);
        let is_base = matches!(o.kind, Kind::Base | Kind::BaseRef);
        tail.push((seq_of(k)?, o, digest));
        if is_base {
            break;
        }
    }
    tail.reverse();
    if newest_epoch > epoch {
        return Err(DataPlaneError::InstanceSuperseded);
    }
    Ok(RemoteLog {
        log_prefix,
        img_prefix,
        keys,
        tail,
        next_seq,
        newest_epoch,
    })
}

pub(crate) fn has_space_files(dir: &Path) -> DpResult<bool> {
    for name in SPACE_FILES {
        if dir.join(name).try_exists().map_err(io_err)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn has_valid_db_file(db_path: &Path) -> DpResult<bool> {
    use std::io::Read;
    let mut f = match std::fs::File::open(db_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(io_err(e)),
    };
    let meta = f.metadata().map_err(io_err)?;
    if !meta.is_file() || meta.len() < 100 {
        return Ok(false);
    }
    let mut head = [0u8; 16];
    f.read_exact(&mut head).map_err(io_err)?;
    Ok(&head == b"SQLite format 3\0")
}

fn has_valid_local_db(
    db_path: &Path,
    log_path: &Path,
    expected_log_len: u64,
    record_matches_tail: bool,
) -> DpResult<bool> {
    if !has_valid_db_file(db_path)? {
        return Ok(false);
    }
    if expected_log_len > 0 {
        match std::fs::metadata(log_path) {
            // ADR-027
            Ok(m) if m.is_file() && (m.len() >= expected_log_len || record_matches_tail) => {}
            Ok(_) => return Ok(false),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(io_err(e)),
        }
    }
    Ok(true)
}

fn staging_dir(space_dir: &Path) -> DpResult<PathBuf> {
    let parent = space_dir.parent().expect("the space path has a parent");
    let name = space_dir.file_name().expect("the space path has a name");
    let staging = parent.join(format!(
        "{}.restoring-{:016x}",
        name.to_string_lossy(),
        nonce()
    ));
    std::fs::create_dir(&staging).map_err(io_err)?;
    Ok(staging)
}

fn clean_staging(space_dir: &Path) {
    let (Some(parent), Some(name)) = (space_dir.parent(), space_dir.file_name()) else {
        return;
    };
    let stem = format!("{}.restoring-", name.to_string_lossy());
    if let Ok(rd) = std::fs::read_dir(parent) {
        for e in rd.flatten() {
            if e.file_name().to_string_lossy().starts_with(&stem) {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
}

fn report_set_aside(aside_root: &Path) {
    #[cfg(feature = "telemetry")]
    let logged = crate::telemetry::set_aside(aside_root);
    #[cfg(not(feature = "telemetry"))]
    let logged = false;
    if !logged {
        eprintln!(
            "warning: local space files set aside at {}",
            aside_root.display()
        );
    }
}

type GrantOp<'a> = &'a mut dyn FnMut() -> DpResult<()>;
type GrantGuard<'a> = &'a mut dyn FnMut(GrantOp<'_>) -> DpResult<()>;

fn set_aside_dir(
    root: &Path,
    key: &SpaceKey,
    space_dir: &Path,
    with_grant: GrantGuard<'_>,
) -> DpResult<PathBuf> {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let container = root.join("set-aside");
    std::fs::create_dir_all(&container).map_err(io_err)?;
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    let aside_root = loop {
        let p = container.join(format!(
            "{ts}-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        match std::fs::create_dir(&p) {
            Ok(()) => break p,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(io_err(e)),
        }
    };
    let aside_tenant = aside_root.join(hex(&key.tenant));
    let aside_space = aside_tenant.join(hex(&key.space));
    let pre_rename = (|| -> DpResult<()> {
        std::fs::create_dir(&aside_tenant).map_err(io_err)?;
        #[cfg(test)]
        run_path_hook(&BEFORE_SET_ASIDE_LOCK, space_dir);
        with_grant(&mut || {
            #[cfg(test)]
            if take_open_fault(OpenFault::SetAsideFail) {
                return Err(io_err(std::io::Error::other(
                    "injected set-aside rename failure",
                )));
            }
            std::fs::rename(space_dir, &aside_space).map_err(io_err)
        })
    })();
    if let Err(e) = pre_rename {
        let _ = std::fs::remove_dir_all(&aside_root);
        return Err(e);
    }
    report_set_aside(&aside_root);
    let sync_res = (|| -> std::io::Result<()> {
        #[cfg(test)]
        if take_open_fault(OpenFault::SetAsideSyncFail) {
            return Err(std::io::Error::other(
                "injected set-aside post-rename sync failure",
            ));
        }
        sync_dir(&aside_tenant)?;
        sync_dir(&aside_root)?;
        sync_dir(&container)?;
        sync_dir(root)?;
        sync_dir(space_dir.parent().expect("the space path has a parent"))
    })();
    if let Err(e) = sync_res {
        return Err(DataPlaneError::Unavailable(format!(
            "local space files set aside at {} but directory sync failed: {e}",
            aside_root.display()
        )));
    }
    Ok(aside_root)
}

fn assemble(
    tail: &[(u64, Obj, u64)],
    fetch_image: impl Fn(&Obj) -> DpResult<Vec<u8>>,
) -> DpResult<(Vec<u8>, Vec<u8>, u64, u64)> {
    let base = tail
        .iter()
        .find_map(|(_, o, _)| matches!(o.kind, Kind::Base | Kind::BaseRef).then_some(o))
        .ok_or_else(|| DataPlaneError::Internal("the space's log has no base".into()))?;
    let (mut image, mut log) = if base.kind == Kind::BaseRef {
        (fetch_image(base)?, base.payload.clone())
    } else {
        (base.payload.clone(), vec![])
    };
    let mut generation = base.generation;
    let mut since_base = 0u64;
    let base_pos = tail
        .iter()
        .position(|(_, o, _)| matches!(o.kind, Kind::Base | Kind::BaseRef))
        .expect("base exists");
    for (_, o, _) in &tail[base_pos + 1..] {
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
            Kind::Takeover => {
                generation = generation.max(o.generation);
            }
            _ => {}
        }
    }
    Ok((image, log, generation, since_base))
}

fn write_synced(path: &Path, bytes: &[u8]) -> DpResult<()> {
    use std::io::Write;
    let mut f = std::fs::File::create(path).map_err(io_err)?;
    f.write_all(bytes).map_err(io_err)?;
    f.sync_all().map_err(io_err)?;
    Ok(())
}

fn sync_dir(path: &Path) -> std::io::Result<()> {
    let d = std::fs::File::open(path)?;
    d.sync_all()
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OpenFault {
    AfterStage,
    SetAsideFail,
    SetAsideSyncFail,
    AfterSetAside,
    AfterTakeoverBeforePublish,
}

#[cfg(test)]
pub(crate) type PathHook = Arc<dyn Fn(&Path) + Send + Sync>;
#[cfg(test)]
pub(crate) type PathResultHook = Arc<dyn Fn(&Path) -> DpResult<()> + Send + Sync>;

#[cfg(test)]
static BEFORE_SET_ASIDE_LOCK: Mutex<Option<PathHook>> = Mutex::new(None);
#[cfg(test)]
static BEFORE_RECORD_LOCK: Mutex<Option<PathHook>> = Mutex::new(None);
#[cfg(test)]
static RECORD_WRITE_HOOK: Mutex<Option<PathResultHook>> = Mutex::new(None);
#[cfg(test)]
static RECORD_ATTEMPT_DONE: Mutex<Option<Arc<dyn Fn() + Send + Sync>>> = Mutex::new(None);

#[cfg(test)]
fn run_path_hook(slot: &Mutex<Option<PathHook>>, path: &Path) {
    let hook = slot.lock().unwrap_or_else(|p| p.into_inner()).clone();
    if let Some(h) = hook {
        h(path);
    }
}

#[cfg(test)]
fn run_path_result_hook(slot: &Mutex<Option<PathResultHook>>, path: &Path) -> DpResult<()> {
    let hook = slot.lock().unwrap_or_else(|p| p.into_inner()).clone();
    if let Some(h) = hook { h(path) } else { Ok(()) }
}

#[cfg(test)]
pub(crate) fn set_before_set_aside_lock(hook: Option<PathHook>) {
    *BEFORE_SET_ASIDE_LOCK
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = hook;
}

#[cfg(test)]
pub(crate) fn set_before_record_lock(hook: Option<PathHook>) {
    *BEFORE_RECORD_LOCK.lock().unwrap_or_else(|p| p.into_inner()) = hook;
}

#[cfg(test)]
pub(crate) fn set_record_write_hook(hook: Option<PathResultHook>) {
    *RECORD_WRITE_HOOK.lock().unwrap_or_else(|p| p.into_inner()) = hook;
}

#[cfg(test)]
pub(crate) fn set_record_attempt_done_hook(hook: Option<Arc<dyn Fn() + Send + Sync>>) {
    *RECORD_ATTEMPT_DONE
        .lock()
        .unwrap_or_else(|p| p.into_inner()) = hook;
}

#[cfg(test)]
struct RecordAttemptGuard(Option<Arc<dyn Fn() + Send + Sync>>);

#[cfg(test)]
impl RecordAttemptGuard {
    fn new() -> Self {
        Self(
            RECORD_ATTEMPT_DONE
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone(),
        )
    }
}

#[cfg(test)]
impl Drop for RecordAttemptGuard {
    fn drop(&mut self) {
        if let Some(f) = self.0.as_ref() {
            f();
        }
    }
}

#[cfg(test)]
std::thread_local! {
    static OPEN_FAULT: std::cell::Cell<Option<OpenFault>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn inject_open_fault(fault: Option<OpenFault>) {
    OPEN_FAULT.with(|f| f.set(fault));
}

#[cfg(test)]
fn take_open_fault(point: OpenFault) -> bool {
    OPEN_FAULT.with(|fault| {
        if fault.get() == Some(point) {
            fault.set(None);
            return true;
        }
        false
    })
}

enum Plan {
    Keep,
    Restore { staging: PathBuf },
    Fresh,
}

impl Plan {
    fn cleanup(&self) {
        if let Plan::Restore { staging } = self {
            let _ = std::fs::remove_dir_all(staging);
        }
    }
}

pub(crate) enum TakeoverOutcome {
    Opened(Opened),
    Retry,
}

pub(crate) struct PreparedShipper {
    cfg: Shipping,
    epoch: u64,
    log_prefix: String,
    img_prefix: String,
    space_dir: PathBuf,
    db_path: PathBuf,
    log_path: PathBuf,
    st: ShipState,
    pool: Arc<Pool>,
    needs_base: bool,
    plan: Plan,
    pub(crate) set_aside: Option<PathBuf>,
}

impl PreparedShipper {
    pub(crate) fn take_over(self) -> DpResult<TakeoverOutcome> {
        let mut st = self.st;
        let takeover = Obj {
            kind: Kind::Takeover,
            epoch: self.epoch,
            generation: st.generation,
            start: nonce(),
            payload: vec![],
        };
        let bytes = takeover.encode();
        let digest = obj_digest(&bytes);
        let takeover_seq = st.next_seq;
        let key = format!("{}{takeover_seq:020}", self.log_prefix);
        match self.cfg.store.put_if_absent(&key, &bytes) {
            Ok(true) => {}
            Ok(false) => match self.cfg.store.get(&key) {
                Ok(Some(b)) if b == bytes => {}
                Ok(Some(b)) => {
                    self.plan.cleanup();
                    let o = Obj::decode(&b)?;
                    if o.epoch > self.epoch {
                        return Err(DataPlaneError::InstanceSuperseded);
                    }
                    if o.kind == Kind::Takeover && o.epoch == self.epoch {
                        return Err(DataPlaneError::SpaceBusy);
                    }
                    return Ok(TakeoverOutcome::Retry);
                }
                Ok(None) | Err(_) => {
                    self.plan.cleanup();
                    return Err(DataPlaneError::Unavailable(format!(
                        "{key} taken but unreadable"
                    )));
                }
            },
            Err(e) => {
                self.plan.cleanup();
                return Err(store_err(e));
            }
        }
        #[cfg(test)]
        if take_open_fault(OpenFault::AfterTakeoverBeforePublish) {
            self.plan.cleanup();
            return Err(io_err(std::io::Error::other(
                "injected stop after takeover before publish",
            )));
        }
        let record = LocalRecord {
            log_prefix: self.log_prefix.clone(),
            seq: takeover_seq,
            epoch: self.epoch,
            digest,
        };
        let parent = self
            .space_dir
            .parent()
            .expect("the space path has a parent");
        let expects_existing_db = matches!(self.plan, Plan::Keep | Plan::Restore { .. });
        match self.plan {
            Plan::Restore { staging } => {
                record.write(&staging)?;
                std::fs::rename(&staging, &self.space_dir).map_err(io_err)?;
                sync_dir(parent).map_err(io_err)?;
            }
            Plan::Keep | Plan::Fresh => {
                std::fs::create_dir_all(&self.space_dir).map_err(io_err)?;
                record.write(&self.space_dir)?;
            }
        }
        st.next_seq += 1;
        let shipper = Arc::new(SpaceShipper {
            cfg: self.cfg,
            epoch: self.epoch,
            log_prefix: self.log_prefix,
            img_prefix: self.img_prefix,
            db_path: self.db_path,
            log_path: self.log_path,
            log_file: Mutex::new(None),
            record_lock: Mutex::new(()),
            st: Mutex::new(st),
            cv: Condvar::new(),
            pool: self.pool,
        });
        Ok(TakeoverOutcome::Opened(Opened {
            shipper,
            needs_base: self.needs_base,
            expects_existing_db,
        }))
    }
}

impl SpaceShipper {
    #[expect(
        clippy::too_many_arguments,
        reason = "prepare takes store config, space target, create flag, prefetched log, and grant guard"
    )]
    pub(crate) fn prepare(
        cfg: &Shipping,
        epoch: u64,
        key: &SpaceKey,
        root: &Path,
        space_dir: &Path,
        create: bool,
        uploader: &Uploader,
        remote: RemoteLog,
        mut with_grant: impl FnMut(&mut dyn FnMut() -> DpResult<()>) -> DpResult<()>,
    ) -> DpResult<Option<PreparedShipper>> {
        let db_path = space_dir.join("space.db");
        let log_path = space_dir.join("space.db-log");
        clean_staging(space_dir);
        let has_files = has_space_files(space_dir)?;
        let record_fits = has_files
            && LocalRecord::read(space_dir)?
                .map(|r| r.fits_log(&remote, cfg))
                .transpose()?
                .unwrap_or(false);
        let fits = record_fits
            && has_valid_local_db(&db_path, &log_path, remote.expected_log_len(), record_fits)?;
        let mut st = ShipState {
            next_seq: remote.next_seq,
            ..Default::default()
        };
        let mut set_aside: Option<PathBuf> = None;
        let (plan, needs_base) = if has_files && fits {
            remove_staged(&db_path);
            st.generation = remote
                .tail
                .iter()
                .map(|(_, o, _)| o.generation)
                .max()
                .map_or(0, |g| g + 1);
            let log_len = match std::fs::metadata(&log_path) {
                Ok(m) => m.len(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                Err(e) => return Err(io_err(e)),
            };
            let covered = log_len == remote.expected_log_len();
            if covered {
                st.read_off = log_len;
            }
            // ADR-027: a Keep may skip the base upload only when the remote
            // tail provably carries the current state. An empty expected log
            // length is ambiguous: a tail of bare takeover objects (a crash
            // before the first base landed) would otherwise "cover" an empty
            // local log and leave the space baseless, and a checkpointed local
            // database can be ahead of an older empty-log base. Treat both
            // conservatively and ship a fresh base.
            (
                Plan::Keep,
                !covered || !remote.has_data() || remote.expected_log_len() == 0,
            )
        } else if remote.has_data() {
            let fetch_image = |o: &Obj| -> DpResult<Vec<u8>> {
                let k = image_key(&remote.img_prefix, o.epoch, o.generation, o.start);
                cfg.store
                    .get(&k)
                    .map_err(store_err)?
                    .ok_or_else(|| DataPlaneError::Internal(format!("the image {k} is missing")))
            };
            let (image, log, generation, since_base) = assemble(&remote.tail, fetch_image)?;
            let staging = staging_dir(space_dir)?;
            let write_res = (|| -> DpResult<()> {
                write_synced(&staging.join("space.db"), &image)?;
                if !log.is_empty() {
                    write_synced(&staging.join("space.db-log"), &log)?;
                }
                sync_dir(&staging).map_err(io_err)
            })();
            if let Err(e) = write_res {
                let _ = std::fs::remove_dir_all(&staging);
                return Err(e);
            }
            #[cfg(test)]
            if take_open_fault(OpenFault::AfterStage) {
                return Err(io_err(std::io::Error::other("injected stop after stage")));
            }
            if has_files {
                match set_aside_dir(root, key, space_dir, &mut with_grant) {
                    Ok(p) => set_aside = Some(p),
                    Err(e) => {
                        let _ = std::fs::remove_dir_all(&staging);
                        return Err(e);
                    }
                }
            } else if space_dir.exists() {
                // The directory holds no space files, but it may hold untracked
                // residue (a legacy lock, an old restoring marker, a record
                // temp file). remove_dir only clears an empty directory;
                // ignoring its failure would let the staged rename fail after
                // the takeover object was appended, wedging every retry. Set
                // the folder aside instead of deleting or ignoring the residue.
                match std::fs::remove_dir(space_dir) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) => match set_aside_dir(root, key, space_dir, &mut with_grant) {
                        Ok(p) => set_aside = Some(p),
                        Err(e) => {
                            let _ = std::fs::remove_dir_all(&staging);
                            return Err(e);
                        }
                    },
                }
            }
            #[cfg(test)]
            if take_open_fault(OpenFault::AfterSetAside) {
                let _ = std::fs::remove_dir_all(&staging);
                return Err(io_err(std::io::Error::other(
                    "injected stop after set-aside",
                )));
            }
            st.generation = generation;
            st.read_off = log.len() as u64;
            st.page_size = page_size(&image);
            st.pages = page_hashes(&image, st.page_size);
            st.delta_since_base = since_base;
            (Plan::Restore { staging }, false)
        } else {
            if has_files {
                set_aside = Some(set_aside_dir(root, key, space_dir, &mut with_grant)?);
                #[cfg(test)]
                if take_open_fault(OpenFault::AfterSetAside) {
                    return Err(io_err(std::io::Error::other(
                        "injected stop after set-aside",
                    )));
                }
            }
            if !create {
                return Ok(None);
            }
            st.generation = remote
                .tail
                .iter()
                .map(|(_, o, _)| o.generation)
                .max()
                .map_or(0, |g| g + 1);
            (Plan::Fresh, true)
        };
        let _ = remote.newest_epoch;
        Ok(Some(PreparedShipper {
            cfg: cfg.clone(),
            epoch,
            log_prefix: remote.log_prefix,
            img_prefix: remote.img_prefix,
            space_dir: space_dir.to_owned(),
            db_path,
            log_path,
            st,
            pool: uploader.pool.clone(),
            needs_base,
            plan,
            set_aside,
        }))
    }

    #[cfg(all(test, feature = "telemetry"))]
    pub(crate) fn open(
        cfg: &Shipping,
        epoch: u64,
        key: &SpaceKey,
        db_path: &Path,
        uploader: &Uploader,
    ) -> DpResult<Opened> {
        let space_dir = db_path.parent().expect("the database path has a parent");
        let root = space_dir.parent().unwrap_or(space_dir);
        for _ in 0..16 {
            let remote = read_remote_log(cfg, key, epoch)?;
            let prepared = Self::prepare(
                cfg,
                epoch,
                key,
                root,
                space_dir,
                true,
                uploader,
                remote,
                |op| op(),
            )?
            .expect("create=true prepares a shipper");
            match prepared.take_over()? {
                TakeoverOutcome::Opened(opened) => return Ok(opened),
                TakeoverOutcome::Retry => continue,
            }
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

    pub(crate) fn matches_local_log(&self) -> DpResult<bool> {
        Ok(self.log_len()? == self.lock().read_off)
    }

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

    pub(crate) fn release(&self) {
        let _record = self.record_lock.lock().unwrap_or_else(|p| p.into_inner());
        let mut st = self.lock();
        st.released = true;
        st.pending.clear();
        st.pending_record = None;
        self.cv.notify_all();
    }

    pub(crate) fn abandon(&self) {
        let _record = self.record_lock.lock().unwrap_or_else(|p| p.into_inner());
        let mut st = self.lock();
        st.abandoned = true;
        st.pending.clear();
        st.pending_record = None;
        self.cv.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn last_error(&self) -> Option<String> {
        self.lock().last_error.clone()
    }

    #[cfg(test)]
    pub(crate) fn next_seq(&self) -> u64 {
        self.lock().next_seq
    }

    /// Whether commit `n` and every commit before it are stored.
    pub fn is_stored(&self, n: u64) -> bool {
        self.lock().shipped >= n
    }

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

    pub(crate) fn is_imaging(&self) -> bool {
        self.lock().imaging
    }

    pub(crate) fn checkpoint_due(&self) -> bool {
        let st = self.lock();
        !st.imaging && st.read_off >= self.cfg.checkpoint_bytes
    }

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

    pub(crate) fn after_checkpoint(self: &Arc<Self>) -> DpResult<u64> {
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

    /// `Durable` waits registered now, including a flush in progress (it waits at `DurabilityLevel::Tracked`) (for tests).
    #[cfg(feature = "probe")]
    pub fn waiters(&self) -> u32 {
        self.lock().waiters
    }

    /// The pauses chosen for all failed puts queued to retry (for tests).
    #[cfg(feature = "probe")]
    pub fn retry_pauses(&self) -> Vec<Duration> {
        self.lock().retry_pauses.clone()
    }

    fn persist_record(self: &Arc<Self>, pending: PendingRecord, run_hook: bool) -> bool {
        let dir = self
            .db_path
            .parent()
            .expect("the database path has a parent");
        #[cfg(test)]
        if run_hook {
            run_path_hook(&BEFORE_RECORD_LOCK, dir);
        }
        #[cfg(not(test))]
        let _ = run_hook;
        #[cfg(test)]
        let _attempt_done = RecordAttemptGuard::new();
        let _record = self.record_lock.lock().unwrap_or_else(|p| p.into_inner());
        let active = {
            let st = self.lock();
            !st.abandoned && !st.released
        };
        if !active {
            drop(_record);
            let mut st = self.lock();
            st.inflight.clear();
            st.running = false;
            self.cv.notify_all();
            return false;
        }
        #[cfg(test)]
        let write_res =
            run_path_result_hook(&RECORD_WRITE_HOOK, dir).and_then(|()| pending.record.write(dir));
        #[cfg(not(test))]
        let write_res = pending.record.write(dir);
        drop(_record);
        let mut st = self.lock();
        st.inflight.clear();
        if st.abandoned || st.released {
            st.running = false;
            self.cv.notify_all();
            return false;
        }
        match write_res {
            Ok(()) => {
                let nbytes = pending.nbytes;
                st.pending_record = None;
                st.next_seq += 1;
                st.shipped = st.shipped.max(pending.upto);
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
                true
            }
            Err(e) => {
                st.pending_record = Some(pending);
                st.last_error = Some(format!("local record: {e:?}"));
                let pause = Duration::from_millis(if st.waiters > 0 { 10 } else { 100 });
                #[cfg(feature = "probe")]
                st.retry_pauses.push(pause);
                let due = Instant::now() + pause;
                st.running = false;
                st.queued = Some(due);
                drop(st);
                self.pool.schedule(Task::Round(self.clone()), due);
                false
            }
        }
    }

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
            let (seq, jobs, pending_rec) = {
                let mut st = self.lock();
                if st.fenced || st.abandoned || st.released {
                    st.running = false;
                    return;
                }
                if let Some(pending_rec) = st.pending_record.clone() {
                    (0, vec![], Some(pending_rec))
                } else {
                    if !st.pending.front().is_some_and(Job::ready) {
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
                    (st.next_seq, jobs, None)
                }
            };
            if let Some(pending_rec) = pending_rec {
                if self.persist_record(pending_rec, false) {
                    continue;
                }
                return;
            }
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
                Ok(true) => {
                    body_digest(&body).ok_or_else(|| Some("local frames unreadable".to_string()))
                }
                Ok(false) => match self.cfg.store.get(&key) {
                    Ok(Some(b))
                        if b.len() as u64 == body.len()
                            && body.head(HEADER).is_ok_and(|h| b[..HEADER] == h[..]) =>
                    {
                        Ok(obj_digest(&b))
                    }
                    Ok(Some(_)) => Err(None),
                    Ok(None) | Err(_) => Err(Some(format!("{key} taken but unreadable"))),
                },
                Err(e) => Err(Some(e)),
            };
            match stored {
                Ok(digest) => {
                    let pending = PendingRecord {
                        record: LocalRecord {
                            log_prefix: self.log_prefix.clone(),
                            seq,
                            epoch: self.epoch,
                            digest,
                        },
                        upto,
                        nbytes,
                    };
                    if !self.persist_record(pending, true) {
                        return;
                    }
                }
                Err(None) => {
                    let mut st = self.lock();
                    st.inflight.clear();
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
                    let mut st = self.lock();
                    st.inflight.clear();
                    st.last_error = Some(e);
                    for j in jobs.into_iter().rev() {
                        st.pending.push_front(j);
                    }
                    let pause = Duration::from_millis(if st.waiters > 0 { 10 } else { 100 });
                    #[cfg(feature = "probe")]
                    st.retry_pauses.push(pause);
                    let due = Instant::now() + pause;
                    st.running = false;
                    st.queued = Some(due);
                    drop(st);
                    self.pool.schedule(Task::Round(self.clone()), due);
                    return;
                }
            }
        }
    }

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
                    Ok(_) => {
                        if let Some(p) = &staged {
                            let _ = std::fs::remove_file(p);
                        }
                        let mut st = self.lock();
                        if kind == Kind::DeltaRef {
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

enum ImageWork {
    Prepare {
        generation: u64,
        nonce: u64,
    },
    Upload {
        generation: u64,
        nonce: u64,
        kind: Kind,
        body: Body,
        staged: Option<PathBuf>,
    },
}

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
