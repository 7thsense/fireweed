//! `fireweed --config FILE`: runs DSL requests against the backend the
//! config file names, one JSON request per line on stdin, and writes one
//! JSON response per line to stdout.
//!
//! The config is a [`fireweed::Config`] in YAML, for example:
//!
//! ```yaml
//! backend: turso          # turso | postgres
//! dir: /var/lib/fireweed  # turso: where the databases go
//! url: postgres://…       # postgres
//! ship:                   # optional, turso: ship the log
//!   dir: /var/lib/fw-log  # a directory standing in for S3, or `s3:` (feature `s3`)
//!   put_delay_ms: 40      # added before each put, to model S3 latency
//!   epoch: 1              # own every space; without it, `acquire` each
//! ```
//!
//! Requests name an `op` (`apply_schema`, `get_schema`, `execute`,
//! `execute_batch`, `sweep`), a `space`, an optional `tenant` (default
//! `default`), the op's arguments as the [`Executor`] takes them, and an
//! optional `id` the response repeats. `acquire` (with an `epoch`) and
//! `release` grant and end this engine's ownership of the space, as
//! [`fireweed::Backend::acquire`] and [`fireweed::Backend::release`] do:
//!
//! ```text
//! {"id": 1, "op": "execute", "space": "s", "program": {"statements": […]}}
//! {"id": 1, "ok": {"status": "committed", …}, "us": 812}
//! {"id": 2, "error": "…", "us": 40}
//! ```
//!
//! Requests run concurrently, so responses can come back out of order: a
//! client that needs one request to finish before the next waits for its
//! response. `us` is the time the executor took. At end of input the
//! command waits for running requests and exits.

use std::time::Instant;

use std::sync::Arc;

use fireweed::Backend;
use fireweed_dsl::{Program, Schema};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};

type R<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
struct Request {
    #[serde(default = "default_tenant")]
    tenant: String,
    space: String,
    #[serde(flatten)]
    op: Op,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Op {
    ApplySchema {
        schema: Schema,
        #[serde(default)]
        expected: Option<i64>,
    },
    GetSchema,
    Execute {
        program: Program,
    },
    ExecuteBatch {
        programs: Vec<Program>,
    },
    Sweep {
        batch: u32,
    },
    Acquire {
        epoch: u64,
    },
    Release,
}

fn default_tenant() -> String {
    "default".into()
}

/// Runs one request line and returns the response line.
async fn handle(b: &Arc<Backend>, line: &str) -> Value {
    let v: Value = serde_json::from_str(line).unwrap_or(Value::Null);
    let id = v.get("id").cloned().unwrap_or(Value::Null);
    let t = Instant::now();
    let r = match serde_json::from_value::<Request>(v) {
        Ok(req) => run(b, req).await,
        Err(err) => Err(format!("bad request: {err}").into()),
    };
    let us = t.elapsed().as_micros() as u64;
    match r {
        Ok(ok) => json!({"id": id, "ok": ok, "us": us}),
        Err(err) => json!({"id": id, "error": err.to_string(), "us": us}),
    }
}

async fn run(b: &Arc<Backend>, req: Request) -> R<Value> {
    let e = b.executor();
    let (t, s) = (req.tenant.as_str(), req.space.as_str());
    Ok(match req.op {
        Op::ApplySchema { schema, expected } => {
            let a = e.apply_schema(t, s, &schema, expected).await?;
            json!({"version": a.version, "changed": a.changed})
        }
        Op::GetSchema => json!(e.get_schema(t, s).await?),
        Op::Execute { program } => json!(e.execute(t, s, &program).await?),
        Op::ExecuteBatch { programs } => {
            let rs = e.execute_batch(t, s, &programs).await?;
            rs.into_iter()
                .map(|r| match r {
                    Ok(r) => json!({"ok": r}),
                    Err(err) => json!({"error": err.to_string()}),
                })
                .collect()
        }
        Op::Sweep { batch } => {
            let w = e.sweep(t, s, batch).await?;
            json!({"expired_leases": w.expired_leases, "deleted": w.deleted})
        }
        Op::Acquire { epoch } => {
            let b = b.clone();
            tokio::task::spawn_blocking(move || b.acquire(&req.tenant, &req.space, epoch))
                .await??;
            json!(null)
        }
        Op::Release => {
            let b = b.clone();
            tokio::task::spawn_blocking(move || b.release(&req.tenant, &req.space)).await??;
            json!(null)
        }
    })
}

/// The largest input line the command holds in memory, in bytes: 16 MiB.
/// A line whose content passes this limit fails the run instead of being
/// read whole.
const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Reads one newline-delimited line from `r`, keeping at most
/// [`MAX_LINE_BYTES`] of it in memory. Bytes past a line's newline stay in
/// `pending` for the next call. Returns `Ok(None)` at end of input; a line
/// whose content passes the limit fails with an error as soon as it is seen,
/// without reading the rest of the stream. A trailing `\r` before a newline
/// is stripped, as the old line reader did; bytes that are not valid UTF-8
/// fail with an [`std::io::ErrorKind::InvalidData`] error.
async fn read_line(
    r: &mut (impl AsyncRead + Unpin),
    pending: &mut Vec<u8>,
) -> std::io::Result<Option<String>> {
    let mut chunk = [0u8; 8192];
    // Where the newline search resumes: only newly read bytes are searched.
    // Any newline waiting in `pending` on entry is found first.
    let mut scanned = pending
        .iter()
        .position(|&b| b == b'\n')
        .unwrap_or(pending.len());
    loop {
        if let Some(pos) = pending[scanned..]
            .iter()
            .position(|&b| b == b'\n')
            .map(|i| scanned + i)
        {
            let content = &pending[..pos];
            // Strip a trailing carriage return, as the old line reader did.
            let content = match content.last() {
                Some(b'\r') => &content[..content.len() - 1],
                _ => content,
            };
            pending.drain(..=pos);
            if content.len() > MAX_LINE_BYTES {
                pending.clear();
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("input line exceeds the {MAX_LINE_BYTES} byte limit"),
                ));
            }
            return Ok(Some(String::from_utf8(content.to_vec()).map_err(
                |err| std::io::Error::new(std::io::ErrorKind::InvalidData, err),
            )?));
        }
        if pending.len() > MAX_LINE_BYTES {
            pending.clear();
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("input line exceeds the {MAX_LINE_BYTES} byte limit"),
            ));
        }
        let n = r.read(&mut chunk).await?;
        if n == 0 {
            if pending.is_empty() {
                return Ok(None);
            }
            // A final line without its newline.
            let content = std::mem::take(pending);
            return Ok(Some(String::from_utf8(content).map_err(|err| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, err)
            })?));
        }
        pending.extend_from_slice(&chunk[..n]);
        // The bytes just added start at `scanned`; they are searched next.
    }
}

async fn serve(cfg: fireweed::Config) -> R<()> {
    let backend = Arc::new(fireweed::open(&cfg)?);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let writer = tokio::spawn(async move {
        let mut out = tokio::io::stdout();
        while let Some(v) = rx.recv().await {
            let mut line = v.to_string();
            line.push('\n');
            out.write_all(line.as_bytes()).await?;
            out.flush().await?;
        }
        std::io::Result::Ok(())
    });
    let mut stdin = tokio::io::stdin();
    let mut pending: Vec<u8> = Vec::new();
    let mut read_err = None;
    loop {
        match read_line(&mut stdin, &mut pending).await {
            Ok(Some(line)) => {
                if line.trim().is_empty() {
                    continue;
                }
                let (b, tx) = (backend.clone(), tx.clone());
                tokio::spawn(async move {
                    let v = handle(&b, &line).await;
                    // Before the send, so the backend is ours once the writer ends.
                    drop(b);
                    let _ = tx.send(v);
                });
            }
            Ok(None) => break,
            Err(err) => {
                read_err = Some(err);
                break;
            }
        }
    }
    // Each request task holds a sender; the writer ends when the last ends.
    drop(tx);
    writer.await??;
    // Whether the input ended cleanly or failed, wait for running requests,
    // flush their responses, and close the backend before reporting an error.
    Arc::into_inner(backend)
        .ok_or("a request still holds the backend")?
        .close()?;
    match read_err {
        Some(err) => Err(format!("reading stdin: {err}").into()),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A line of exactly [`MAX_LINE_BYTES`] is read whole.
    #[tokio::test]
    async fn reads_a_line_at_the_limit() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let payload = vec![b'x'; MAX_LINE_BYTES];
        tokio::spawn(async move {
            writer.write_all(&payload).await.unwrap();
            writer.write_all(b"\n").await.unwrap();
        });
        let mut pending = Vec::new();
        let line = read_line(&mut reader, &mut pending).await.unwrap().unwrap();
        assert_eq!(line.len(), MAX_LINE_BYTES);
        assert!(line.bytes().all(|b| b == b'x'));
        // The newline is consumed; nothing else waits in the buffer.
        assert!(pending.is_empty());
    }

    /// A line one byte past the limit fails, rather than being read whole.
    #[tokio::test]
    async fn refuses_a_line_above_the_limit() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let payload = vec![b'y'; MAX_LINE_BYTES + 1];
        tokio::spawn(async move {
            writer.write_all(&payload).await.unwrap();
            writer.write_all(b"\nsecond line\n").await.unwrap();
        });
        let mut pending = Vec::new();
        let err = read_line(&mut reader, &mut pending).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("exceeds"));
        assert!(err.to_string().contains(&(MAX_LINE_BYTES.to_string())));
    }

    /// A line over the limit fails even when its newline arrives in the same
    /// read as the bytes that cross the limit, instead of slipping through
    /// the newline branch unchecked.
    #[tokio::test]
    async fn refuses_an_overlong_line_whose_newline_shares_its_read() {
        let (mut writer, mut reader) = tokio::io::duplex(8192);
        // MAX is a multiple of the 8192-byte read chunk, so the read that
        // crosses the limit also carries the newline below.
        let mut payload = vec![b'z'; MAX_LINE_BYTES + 100];
        payload.push(b'\n');
        tokio::spawn(async move {
            writer.write_all(&payload).await.unwrap();
        });
        let mut pending = Vec::new();
        let err = read_line(&mut reader, &mut pending).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("exceeds"));
    }

    /// Bytes that are not valid UTF-8 fail with InvalidData, as they did
    /// before the line reader changed.
    #[tokio::test]
    async fn refuses_invalid_utf8() {
        let (mut writer, mut reader) = tokio::io::duplex(8192);
        let mut payload = b"valid prefix \xff\xfe suffix".to_vec();
        payload.push(b'\n');
        tokio::spawn(async move {
            writer.write_all(&payload).await.unwrap();
        });
        let mut pending = Vec::new();
        let err = read_line(&mut reader, &mut pending).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    /// A CRLF-terminated line whose content sits exactly at the limit is read
    /// whole, with the carriage return stripped.
    #[tokio::test]
    async fn reads_a_crlf_line_at_the_limit() {
        let (mut writer, mut reader) = tokio::io::duplex(8192);
        let payload = vec![b'w'; MAX_LINE_BYTES];
        tokio::spawn(async move {
            writer.write_all(&payload).await.unwrap();
            writer.write_all(b"\r\n").await.unwrap();
        });
        let mut pending = Vec::new();
        let line = read_line(&mut reader, &mut pending).await.unwrap().unwrap();
        assert_eq!(line.len(), MAX_LINE_BYTES);
        assert!(line.bytes().all(|b| b == b'w'));
        // The newline is consumed; nothing else waits in the buffer.
        assert!(pending.is_empty());
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let path = match args.as_slice() {
        [flag, path] if flag == "--config" => path,
        _ => {
            eprintln!("usage: fireweed --config FILE");
            std::process::exit(2);
        }
    };
    let config = std::fs::read_to_string(path)
        .map_err(|e| e.to_string())
        .and_then(|text| fireweed::Config::from_yaml(&text).map_err(|e| e.to_string()));
    let r = match config {
        Ok(cfg) => serve(cfg).await,
        Err(e) => Err(format!("{path}: {e}").into()),
    };
    if let Err(e) = r {
        eprintln!("fireweed: {e}");
        std::process::exit(1);
    }
}
