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
//! `execute_batch`, `sweep`, `retire`), a `space`, an optional `tenant` (default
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
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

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
    Retire {
        #[serde(rename = "type")]
        kind: String,
        value: Value,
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
        Op::Retire { kind, value, batch } => {
            let r = e.retire(t, s, &kind, &value, batch).await?;
            json!({"deleted": r.deleted, "more": r.more})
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
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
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
    // Each request task holds a sender; the writer ends when the last ends.
    drop(tx);
    writer.await??;
    Arc::into_inner(backend)
        .ok_or("a request still holds the backend")?
        .close()?;
    Ok(())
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
