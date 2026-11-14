//! A Turso MVCC `DurableStorage` that holds every commit until its logical-log
//! bytes are stored in S3 (MinIO here). Wraps the stock `Storage`, so the local
//! `.db-log` file is still written and fsynced as usual.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use turso_core::io::FileSyncType;
use turso_core::mvcc::database::{LogRecord, RowVersion};
use turso_core::mvcc::persistent_storage::logical_log::{
    LogHeader, LogTxFrameInfo, OnSerializationComplete,
};
use turso_core::mvcc::persistent_storage::{DurableStorage, LogicalLogTruncateOutcome};
use turso_core::storage::sqlite3_ondisk::DatabaseHeader;
use turso_core::{CheckpointResult, Completion, CompletionError, File, LimboError, Result, SharedBufferData};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadPoint {
    /// Upload in `on_log_write_complete`: one PUT per commit, commit waits.
    OnWrite,
    /// Buffer in `on_log_write_complete`, upload in `sync` (needs synchronous=FULL).
    OnSync,
}

pub struct Job {
    bytes: Vec<u8>,
    done: Completion,
    wait_for: Option<Completion>,
}

#[derive(Default)]
pub struct Stats {
    pub puts: AtomicU64,
    pub bytes: AtomicU64,
    pub commits: AtomicU64,
    pub put_micros: Mutex<Vec<u64>>,
}

pub struct RemoteStorage {
    inner: Arc<dyn DurableStorage>,
    point: UploadPoint,
    staged: Mutex<Vec<u8>>,
    group: Mutex<Vec<u8>>,
    tx: tokio::sync::mpsc::UnboundedSender<Job>,
    failed: Arc<AtomicBool>,
    pub stats: Arc<Stats>,
}

impl fmt::Debug for RemoteStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteStorage").field("point", &self.point).finish()
    }
}

pub struct RemoteConfig {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub extra_latency: Duration,
    pub point: UploadPoint,
}

impl RemoteStorage {
    pub fn new(inner: Arc<dyn DurableStorage>, cfg: RemoteConfig) -> Arc<Self> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Job>();
        let failed = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(Stats::default());
        let f2 = failed.clone();
        let s2 = stats.clone();
        std::thread::spawn(move || uploader(cfg.endpoint, cfg.bucket, cfg.prefix, cfg.extra_latency, rx, f2, s2));
        Arc::new(Self {
            inner,
            point: cfg.point,
            staged: Mutex::new(Vec::new()),
            group: Mutex::new(Vec::new()),
            tx,
            failed,
            stats,
        })
    }

    fn submit(&self, bytes: Vec<u8>, wait_for: Option<Completion>) -> Result<Completion> {
        if self.failed.load(Ordering::Acquire) {
            return Err(LimboError::InternalError("remote durability failed earlier".into()));
        }
        let done = Completion::new_wait();
        self.tx
            .send(Job { bytes, done: done.clone(), wait_for })
            .map_err(|_| LimboError::InternalError("uploader gone".into()))?;
        Ok(done)
    }
}

fn uploader(
    endpoint: String,
    bucket: String,
    prefix: String,
    extra: Duration,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<Job>,
    failed: Arc<AtomicBool>,
    stats: Arc<Stats>,
) {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async move {
        let creds = aws_credential_types::Credentials::new("spike", "spikespike", None, None, "static");
        let conf = aws_sdk_s3::config::Builder::new()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .endpoint_url(endpoint)
            .credentials_provider(creds)
            .force_path_style(true)
            .build();
        let client = aws_sdk_s3::Client::from_conf(conf);
        let _ = client.create_bucket().bucket(&bucket).send().await;
        let mut seq: u64 = 0;
        while let Some(first) = rx.recv().await {
            // Group commit: take everything already queued.
            let mut jobs = vec![first];
            while let Ok(j) = rx.try_recv() {
                jobs.push(j);
            }
            for j in &jobs {
                if let Some(w) = &j.wait_for {
                    while !w.finished() {
                        tokio::time::sleep(Duration::from_micros(50)).await;
                    }
                }
            }
            let mut body = Vec::new();
            for j in &jobs {
                body.extend_from_slice(&j.bytes);
            }
            seq += 1;
            let t0 = Instant::now();
            if !extra.is_zero() {
                tokio::time::sleep(extra).await;
            }
            let len = body.len() as u64;
            let res = client
                .put_object()
                .bucket(&bucket)
                .key(format!("{prefix}/{seq:020}"))
                .body(body.into())
                .send()
                .await;
            let us = t0.elapsed().as_micros() as u64;
            match res {
                Ok(_) => {
                    stats.puts.fetch_add(1, Ordering::Relaxed);
                    stats.bytes.fetch_add(len, Ordering::Relaxed);
                    stats.commits.fetch_add(jobs.len() as u64, Ordering::Relaxed);
                    stats.put_micros.lock().unwrap().push(us);
                    for j in jobs {
                        j.done.complete(0);
                    }
                }
                Err(e) => {
                    eprintln!("PUT failed: {e:?}");
                    // Fail permanently, so a later sync cannot acknowledge an unstored prefix.
                    failed.store(true, Ordering::Release);
                    for j in jobs {
                        j.done.error(CompletionError::Aborted);
                    }
                }
            }
        }
    });
}

impl DurableStorage for RemoteStorage {
    fn serialize_row_version(&self, r: &mut LogRecord, v: &RowVersion, ext: Option<&[u8]>) -> Result<()> {
        self.inner.serialize_row_version(r, v, ext)
    }
    fn serialize_database_header(&self, r: &mut LogRecord, h: &DatabaseHeader) -> Result<()> {
        self.inner.serialize_database_header(r, h)
    }
    fn log_tx(&self, m: LogRecord, c: OnSerializationComplete<'_>) -> Result<(Completion, u64)> {
        let capture = |buf: SharedBufferData, info: LogTxFrameInfo| -> Result<()> {
            {
                let mut s = self.staged.lock().unwrap();
                s.clear();
                s.extend_from_slice(buf.as_slice());
            }
            match c {
                Some(f) => f(buf, info),
                None => Ok(()),
            }
        };
        self.inner.log_tx(m, Some(&capture))
    }
    fn upgrade_header_for_log_tx(&self, m: &LogRecord) -> Result<Option<Completion>> {
        self.inner.upgrade_header_for_log_tx(m)
    }
    fn sync(&self, t: FileSyncType) -> Result<Completion> {
        let local = self.inner.sync(t)?;
        if self.point == UploadPoint::OnSync {
            let bytes = std::mem::take(&mut *self.group.lock().unwrap());
            if !bytes.is_empty() {
                return self.submit(bytes, Some(local));
            }
        }
        Ok(local)
    }
    fn on_log_write_complete(&self) -> Result<Completion> {
        let bytes = std::mem::take(&mut *self.staged.lock().unwrap());
        match self.point {
            UploadPoint::OnWrite => self.submit(bytes, None),
            UploadPoint::OnSync => {
                self.group.lock().unwrap().extend_from_slice(&bytes);
                self.inner.on_log_write_complete()
            }
        }
    }
    fn update_header(&self) -> Result<Completion> {
        self.inner.update_header()
    }
    fn truncate(&self, ts: u64) -> Result<(Completion, LogicalLogTruncateOutcome)> {
        self.inner.truncate(ts)
    }
    fn reset_to_fresh_header(&self) -> Result<Completion> {
        self.inner.reset_to_fresh_header()
    }
    fn get_logical_log_file(&self) -> Arc<dyn File> {
        self.inner.get_logical_log_file()
    }
    fn logical_log_offset(&self) -> u64 {
        self.inner.logical_log_offset()
    }
    fn should_checkpoint(&self) -> bool {
        self.inner.should_checkpoint()
    }
    fn set_checkpoint_threshold(&self, t: i64) {
        self.inner.set_checkpoint_threshold(t)
    }
    fn checkpoint_threshold(&self) -> i64 {
        self.inner.checkpoint_threshold()
    }
    fn advance_logical_log_offset_after_success(&self, b: u64) -> Result<()> {
        self.inner.advance_logical_log_offset_after_success(b)
    }
    fn discard_pending_log_write(&self) -> Result<()> {
        self.staged.lock().unwrap().clear();
        self.inner.discard_pending_log_write()
    }
    fn restore_logical_log_state_after_recovery(&self, o: u64, c: u32) {
        self.inner.restore_logical_log_state_after_recovery(o, c)
    }
    fn set_header(&self, h: LogHeader) {
        self.inner.set_header(h)
    }
    fn on_checkpoint_start(&self) -> Result<()> {
        self.inner.on_checkpoint_start()
    }
    fn on_checkpoint_end(&self, r: Result<&CheckpointResult>) -> Result<()> {
        self.inner.on_checkpoint_end(r)
    }
}

/// Blocking S3 helper for the harness (base snapshot upload and restore check).
pub struct S3 {
    rt: tokio::runtime::Runtime,
    client: aws_sdk_s3::Client,
    bucket: String,
}

impl S3 {
    pub fn new(endpoint: &str, bucket: &str) -> Self {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let creds = aws_credential_types::Credentials::new("spike", "spikespike", None, None, "static");
        let conf = aws_sdk_s3::config::Builder::new()
            .behavior_version_latest()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .endpoint_url(endpoint)
            .credentials_provider(creds)
            .force_path_style(true)
            .build();
        let client = aws_sdk_s3::Client::from_conf(conf);
        let _ = rt.block_on(client.create_bucket().bucket(bucket).send());
        Self { rt, client, bucket: bucket.into() }
    }
    pub fn put(&self, key: &str, body: Vec<u8>) -> anyhow::Result<()> {
        self.rt.block_on(self.client.put_object().bucket(&self.bucket).key(key).body(body.into()).send())?;
        Ok(())
    }
    pub fn list(&self, prefix: &str) -> anyhow::Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut token = None;
        loop {
            let r = self.rt.block_on(
                self.client.list_objects_v2().bucket(&self.bucket).prefix(prefix).set_continuation_token(token.clone()).send(),
            )?;
            keys.extend(r.contents().iter().filter_map(|o| o.key().map(String::from)));
            token = r.next_continuation_token().map(String::from);
            if token.is_none() {
                break;
            }
        }
        keys.sort();
        Ok(keys)
    }
    pub fn get(&self, key: &str) -> anyhow::Result<Vec<u8>> {
        let r = self.rt.block_on(self.client.get_object().bucket(&self.bucket).key(key).send())?;
        Ok(self.rt.block_on(r.body.collect())?.into_bytes().to_vec())
    }
}
