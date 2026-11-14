//! Spike: B1 (bulk enqueue) and B2 (claim, transition, finalize) on the plan's
//! fw_items schema, across SQLite, Turso WAL, Turso MVCC, and Turso MVCC with a
//! DurableStorage that holds each commit until it is stored in S3 (MinIO).

mod remote;

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Result};

#[derive(Clone, Debug)]
enum P {
    I(i64),
    T(String),
    B(Vec<u8>),
}

trait Engine {
    fn exec(&mut self, sql: &str, p: &[P]) -> Result<Vec<i64>>;
    fn begin_sql(&self) -> &'static str;
}

// ---------- SQLite ----------
struct Sqlite {
    conn: rusqlite::Connection,
}
impl Engine for Sqlite {
    fn exec(&mut self, sql: &str, p: &[P]) -> Result<Vec<i64>> {
        let mut st = self.conn.prepare_cached(sql)?;
        for (i, v) in p.iter().enumerate() {
            match v {
                P::I(x) => st.raw_bind_parameter(i + 1, x)?,
                P::T(x) => st.raw_bind_parameter(i + 1, x)?,
                P::B(x) => st.raw_bind_parameter(i + 1, x)?,
            }
        }
        let mut out = Vec::new();
        let mut rows = st.raw_query();
        while let Some(r) = rows.next()? {
            if let Ok(v) = r.get::<_, i64>(0) {
                out.push(v);
            }
        }
        Ok(out)
    }
    fn begin_sql(&self) -> &'static str {
        "BEGIN IMMEDIATE"
    }
}

// ---------- Turso ----------
struct Turso {
    conn: Arc<turso_core::Connection>,
    cache: HashMap<String, turso_core::Statement>,
    begin: &'static str,
}
impl Engine for Turso {
    fn exec(&mut self, sql: &str, p: &[P]) -> Result<Vec<i64>> {
        if !self.cache.contains_key(sql) {
            let st = self.conn.prepare(sql).map_err(|e| anyhow!("prepare {sql}: {e}"))?;
            self.cache.insert(sql.to_string(), st);
        }
        let st = self.cache.get_mut(sql).unwrap();
        st.reset().map_err(|e| anyhow!("{e}"))?;
        for (i, v) in p.iter().enumerate() {
            let val = match v {
                P::I(x) => turso_core::Value::from_i64(*x),
                P::T(x) => turso_core::Value::build_text(x.clone()),
                P::B(x) => turso_core::Value::from_slice(x).map_err(|e| anyhow!("{e:?}"))?,
            };
            st.bind_at(NonZero::new(i + 1).unwrap(), val).map_err(|e| anyhow!("{e}"))?;
        }
        let rows = st.run_collect_rows().map_err(|e| anyhow!("exec {sql}: {e}"))?;
        Ok(rows.iter().filter_map(|r| r.first().and_then(|v| v.as_int())).collect())
    }
    fn begin_sql(&self) -> &'static str {
        self.begin
    }
}

const SCHEMA: &[&str] = &[
    "CREATE TABLE fw_items (item_id INTEGER PRIMARY KEY, queue_id TEXT NOT NULL, state INTEGER NOT NULL, \
     priority_sort INTEGER NOT NULL, not_before INTEGER, attempt_count INTEGER NOT NULL DEFAULT 0, \
     max_attempts INTEGER NOT NULL, item_version INTEGER NOT NULL DEFAULT 1, lease_token_hash BLOB, \
     lease_expires_at INTEGER, worker_id TEXT, payload BLOB, metadata TEXT NOT NULL DEFAULT '{}', \
     updated_at INTEGER NOT NULL, terminal_at INTEGER)",
    "CREATE INDEX fw_items_ready ON fw_items (queue_id, priority_sort, item_id) WHERE state = 0",
    "CREATE INDEX fw_items_leased ON fw_items (queue_id, lease_expires_at) WHERE state = 1",
    "CREATE INDEX fw_items_terminal ON fw_items (queue_id, terminal_at) WHERE state >= 2",
];

const INSERT: &str = "INSERT INTO fw_items (item_id, queue_id, state, priority_sort, max_attempts, payload, updated_at) \
                      VALUES (?1, 'q', 0, ?2, 5, ?3, ?4)";

// Each branch is limited before the union, so a claim sorts at most 2*max rows.
const CLAIM: &str = "UPDATE fw_items SET state = 1, lease_token_hash = ?1, lease_expires_at = ?2, worker_id = 'w1', \
     attempt_count = attempt_count + 1, item_version = item_version + 1, updated_at = ?3 \
     WHERE item_id IN ( \
       SELECT item_id FROM ( \
         SELECT * FROM (SELECT item_id, priority_sort FROM fw_items \
            WHERE queue_id = 'q' AND state = 0 AND (not_before IS NULL OR not_before <= ?3) \
              AND attempt_count < max_attempts ORDER BY priority_sort, item_id LIMIT ?4) \
         UNION ALL \
         SELECT * FROM (SELECT item_id, priority_sort FROM fw_items \
            WHERE queue_id = 'q' AND state = 1 AND lease_expires_at < ?3 \
              AND attempt_count < max_attempts ORDER BY lease_expires_at LIMIT ?4)) \
       ORDER BY priority_sort, item_id LIMIT ?4) \
     RETURNING item_id";

const TRANSITION: &str = "UPDATE fw_items SET metadata = ?1, item_version = item_version + 1, updated_at = ?2 \
     WHERE item_id = ?3 AND lease_token_hash = ?4";

const FINALIZE: &str = "UPDATE fw_items SET state = 2, terminal_at = ?1, lease_token_hash = NULL, lease_expires_at = NULL, \
     worker_id = NULL, item_version = item_version + 1, updated_at = ?1 WHERE item_id = ?2 AND lease_token_hash = ?3";

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64
}

struct Args {
    engine: String,
    rows: i64,
    b1_batch: i64,
    claim: i64,
    b2_mode: String,
    dir: String,
    extra_ms: u64,
    upload: String,
    endpoint: String,
    ckpt: Option<i64>,
    verify: bool,
}

fn parse() -> Result<Args> {
    let mut a = Args {
        engine: "sqlite".into(),
        rows: 1_000_000,
        b1_batch: 10_000,
        claim: 1_000,
        b2_mode: "staged".into(),
        dir: "/tmp/spike".into(),
        extra_ms: 0,
        upload: "write".into(),
        endpoint: "http://127.0.0.1:19000".into(),
        ckpt: None,
        verify: false,
    };
    let v: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).cloned().ok_or_else(|| anyhow!("missing value for {}", v[i]))?;
        match v[i].as_str() {
            "--engine" => a.engine = val,
            "--rows" => a.rows = val.parse()?,
            "--b1-batch" => a.b1_batch = val.parse()?,
            "--claim" => a.claim = val.parse()?,
            "--b2" => a.b2_mode = val,
            "--dir" => a.dir = val,
            "--extra-ms" => a.extra_ms = val.parse()?,
            "--upload" => a.upload = val,
            "--endpoint" => a.endpoint = val,
            "--ckpt" => a.ckpt = Some(val.parse()?),
            "--verify" => a.verify = val == "1",
            o => bail!("unknown arg {o}"),
        }
        i += 2;
    }
    Ok(a)
}

fn open(a: &Args, prefix: &str) -> Result<(Box<dyn Engine>, Option<Arc<remote::Stats>>)> {
    std::fs::create_dir_all(&a.dir)?;
    let path = format!("{}/{}.db", a.dir, a.engine);
    for ext in ["", "-wal", "-shm", "-log"] {
        let _ = std::fs::remove_file(format!("{path}{ext}"));
    }
    let _ = std::fs::remove_file(format!("{}/{}.db-log", a.dir, a.engine));
    if a.engine == "sqlite" {
        let conn = rusqlite::Connection::open(&path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        conn.set_prepared_statement_cache_capacity(64);
        let mut e = Sqlite { conn };
        for s in SCHEMA {
            e.exec(s, &[])?;
        }
        return Ok((Box::new(e), None));
    }
    use turso_core::{Database, OpenFlags, OpenOptions, SqliteDialect, IO};
    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new()?);
    let mvcc = a.engine.starts_with("turso-mvcc");
    if mvcc {
        let db = Database::open(io.clone(), &path, OpenOptions::new(Arc::new(SqliteDialect)))?;
        let c = db.connect()?;
        c.execute("PRAGMA journal_mode = 'mvcc'")?;
        c.close()?;
        drop(db);
        if a.verify {
            // Base snapshot: the database files as they are before the first logged commit.
            let s3 = remote::S3::new(&a.endpoint, "spike");
            for ext in ["", "-wal"] {
                if let Ok(b) = std::fs::read(format!("{path}{ext}")) {
                    s3.put(&format!("{prefix}/base/db{ext}"), b)?;
                }
            }
        }
    }
    let mut stats = None;
    let mut opts = OpenOptions::new(Arc::new(SqliteDialect));
    if a.engine == "turso-mvcc-remote" {
        let log_path = format!("{}/{}.db-log", a.dir, a.engine);
        let f = io.open_file(&log_path, OpenFlags::default(), false)?;
        let inner: Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage> =
            Arc::new(turso_core::mvcc::persistent_storage::Storage::new(f, io.clone(), None));
        let point = if a.upload == "sync" { remote::UploadPoint::OnSync } else { remote::UploadPoint::OnWrite };
        let rs = remote::RemoteStorage::new(
            inner,
            remote::RemoteConfig {
                endpoint: a.endpoint.clone(),
                bucket: "spike".into(),
                prefix: format!("{prefix}/log"),
                extra_latency: Duration::from_millis(a.extra_ms),
                point,
            },
        );
        stats = Some(rs.stats.clone());
        opts = opts.durable_storage(rs as Arc<dyn turso_core::mvcc::persistent_storage::DurableStorage>);
    }
    let db = Database::open(io.clone(), &path, opts)?;
    let conn = db.connect()?;
    if let Err(e) = conn.execute("PRAGMA synchronous = FULL") {
        eprintln!("synchronous=FULL: {e}");
    }
    if let (true, Some(t)) = (mvcc, a.ckpt) {
        conn.execute(&format!("PRAGMA mvcc_checkpoint_threshold = {t}"))?;
    }
    let mut e = Turso { conn, cache: HashMap::new(), begin: if mvcc { "BEGIN CONCURRENT" } else { "BEGIN" } };
    for s in SCHEMA {
        e.exec(s, &[])?;
    }
    // keep db alive for the process lifetime
    std::mem::forget(db);
    Ok((Box::new(e), stats))
}

fn tx<F: FnMut(&mut dyn Engine) -> Result<()>>(e: &mut dyn Engine, mut f: F) -> Result<Duration> {
    let b = e.begin_sql();
    e.exec(b, &[])?;
    f(e)?;
    let t = Instant::now();
    e.exec("COMMIT", &[])?;
    Ok(t.elapsed())
}

fn pct(v: &mut [u64], p: f64) -> u64 {
    if v.is_empty() {
        return 0;
    }
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

fn main() -> Result<()> {
    let a = parse()?;
    let prefix = format!("run-{}", now_ms());
    let (mut e, stats) = open(&a, &prefix)?;
    let e: &mut dyn Engine = e.as_mut();
    let payload = vec![0x5au8; 200];
    let label = format!(
        "{} rows={} b2={} claim={} upload={} extra_ms={}",
        a.engine, a.rows, a.b2_mode, a.claim, a.upload, a.extra_ms
    );

    // B1
    let t = Instant::now();
    let mut id = 0i64;
    let ts = now_ms();
    while id < a.rows {
        let end = (id + a.b1_batch).min(a.rows);
        tx(e, |e| {
            for i in id..end {
                e.exec(INSERT, &[P::I(i + 1), P::I((i * 7919) % 1000), P::B(payload.clone()), P::I(ts)])?;
            }
            Ok(())
        })?;
        id = end;
    }
    let b1 = t.elapsed();
    println!("RESULT {label} B1 secs={:.2} rows_per_s={:.0}", b1.as_secs_f64(), a.rows as f64 / b1.as_secs_f64());
    let after_b1 = stats.as_ref().map(|s| (s.puts.load(std::sync::atomic::Ordering::Relaxed), s.bytes.load(std::sync::atomic::Ordering::Relaxed)));

    // B2
    let t = Instant::now();
    let mut done = 0i64;
    let mut commits = 0u64;
    let mut commit_us: Vec<u64> = Vec::new();
    let mut lease_seq = 0u64;
    let meta = "{\"step\":\"sent\",\"attempt\":1}".to_string();
    let mut new_token = || {
        lease_seq += 1;
        let mut t = lease_seq.to_le_bytes().to_vec();
        t.extend_from_slice(&[7u8; 8]);
        t
    };
    match a.b2_mode.as_str() {
        "staged" => loop {
            let tok = new_token();
            let now = now_ms();
            let mut ids = Vec::new();
            commit_us.push(tx(e, |e| {
                ids = e.exec(CLAIM, &[P::B(tok.clone()), P::I(now + 60_000), P::I(now), P::I(a.claim)])?;
                Ok(())
            })?.as_micros() as u64);
            if ids.is_empty() {
                break;
            }
            commit_us.push(tx(e, |e| {
                for i in &ids {
                    e.exec(TRANSITION, &[P::T(meta.clone()), P::I(now), P::I(*i), P::B(tok.clone())])?;
                }
                Ok(())
            })?.as_micros() as u64);
            commit_us.push(tx(e, |e| {
                for i in &ids {
                    e.exec(FINALIZE, &[P::I(now), P::I(*i), P::B(tok.clone())])?;
                }
                Ok(())
            })?.as_micros() as u64);
            commits += 3;
            done += ids.len() as i64;
        },
        "pipelined" => {
            // One commit per step: finalize batch k-2, transition batch k-1, claim batch k.
            let mut to_transition: Option<(Vec<u8>, Vec<i64>)> = None;
            let mut to_finalize: Option<(Vec<u8>, Vec<i64>)> = None;
            loop {
                let tok = new_token();
                let now = now_ms();
                let mut claimed = Vec::new();
                let fin = to_finalize.take();
                let tr = to_transition.take();
                if fin.is_none() && tr.is_none() && done > 0 {
                    break;
                }
                commit_us.push(tx(e, |e| {
                    if let Some((t, ids)) = &fin {
                        for i in ids {
                            e.exec(FINALIZE, &[P::I(now), P::I(*i), P::B(t.clone())])?;
                        }
                    }
                    if let Some((t, ids)) = &tr {
                        for i in ids {
                            e.exec(TRANSITION, &[P::T(meta.clone()), P::I(now), P::I(*i), P::B(t.clone())])?;
                        }
                    }
                    claimed = e.exec(CLAIM, &[P::B(tok.clone()), P::I(now + 60_000), P::I(now), P::I(a.claim)])?;
                    Ok(())
                })?.as_micros() as u64);
                commits += 1;
                if let Some((_, ids)) = &fin {
                    done += ids.len() as i64;
                }
                to_finalize = tr;
                if !claimed.is_empty() {
                    to_transition = Some((tok, claimed));
                } else if to_finalize.is_none() {
                    break;
                }
                if done == 0 && to_finalize.is_none() && to_transition.is_none() {
                    break;
                }
            }
        }
        m => bail!("unknown b2 mode {m}"),
    }
    let b2 = t.elapsed();
    let remaining = e.exec("SELECT count(*) FROM fw_items WHERE state <> 2", &[])?;
    println!(
        "RESULT {label} B2 secs={:.2} items={} items_per_s={:.0} commits={} commit_p50_us={} commit_p99_us={} not_final={:?}",
        b2.as_secs_f64(),
        done,
        done as f64 / b2.as_secs_f64(),
        commits,
        pct(&mut commit_us.clone(), 0.5),
        pct(&mut commit_us, 0.99),
        remaining
    );
    if let Some(s) = stats {
        let (p1, b1b) = after_b1.unwrap();
        let mut lat = s.put_micros.lock().unwrap().clone();
        println!(
            "RESULT {label} REMOTE puts={} bytes={} commits_uploaded={} b1_puts={} b1_bytes={} put_p50_us={} put_p99_us={}",
            s.puts.load(std::sync::atomic::Ordering::Relaxed),
            s.bytes.load(std::sync::atomic::Ordering::Relaxed),
            s.commits.load(std::sync::atomic::Ordering::Relaxed),
            p1,
            b1b,
            pct(&mut lat.clone(), 0.5),
            pct(&mut lat, 0.99)
        );
    }
    if a.verify && a.engine == "turso-mvcc-remote" {
        verify(&a, &prefix, e)?;
    }
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let hwm = status.lines().find(|l| l.starts_with("VmHWM")).unwrap_or("VmHWM: ?");
    let sizes: Vec<String> = std::fs::read_dir(&a.dir)?
        .filter_map(|d| d.ok())
        .filter(|d| d.file_name().to_string_lossy().starts_with(&a.engine))
        .map(|d| format!("{}={}MB", d.file_name().to_string_lossy(), d.metadata().map(|m| m.len() / 1_000_000).unwrap_or(0)))
        .collect();
    println!("RESULT {label} MEM {} files={:?}", hwm.split_whitespace().skip(1).collect::<Vec<_>>().join(""), sizes);
    Ok(())
}

const CHECKS: &[&str] = &[
    "SELECT count(*) FROM fw_items",
    "SELECT count(*) FROM fw_items WHERE state = 2",
    "SELECT sum(item_version) FROM fw_items",
    "SELECT sum(attempt_count) FROM fw_items",
];

/// Compare the uploaded log with the local log byte for byte, then rebuild a
/// database from S3 alone and compare query results with the live database.
fn verify(a: &Args, prefix: &str, live: &mut dyn Engine) -> Result<()> {
    let s3 = remote::S3::new(&a.endpoint, "spike");
    let keys = s3.list(&format!("{prefix}/log/"))?;
    let mut shipped = Vec::new();
    for k in &keys {
        shipped.extend(s3.get(k)?);
    }
    let local = std::fs::read(format!("{}/{}.db-log", a.dir, a.engine))?;
    let same = local == shipped;
    let first_diff = local.iter().zip(shipped.iter()).position(|(x, y)| x != y);
    println!(
        "RESULT VERIFY objects={} shipped_bytes={} local_log_bytes={} identical={} first_diff={:?}",
        keys.len(), shipped.len(), local.len(), same, first_diff
    );
    let rdir = format!("{}/restore", a.dir);
    let _ = std::fs::remove_dir_all(&rdir);
    std::fs::create_dir_all(&rdir)?;
    let rpath = format!("{rdir}/restored.db");
    for ext in ["", "-wal"] {
        if let Ok(b) = s3.get(&format!("{prefix}/base/db{ext}")) {
            std::fs::write(format!("{rpath}{ext}"), b)?;
        }
    }
    std::fs::write(format!("{rdir}/restored.db-log"), &shipped)?;
    use turso_core::{Database, OpenOptions, SqliteDialect, IO};
    let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new()?);
    let db = Database::open(io, &rpath, OpenOptions::new(Arc::new(SqliteDialect)))?;
    let conn = db.connect()?;
    let mut r = Turso { conn, cache: HashMap::new(), begin: "BEGIN" };
    for q in CHECKS {
        let lv = live.exec(q, &[])?;
        let rv = r.exec(q, &[])?;
        println!("RESULT VERIFY {q}: live={lv:?} restored={rv:?} match={}", lv == rv);
    }
    Ok(())
}
