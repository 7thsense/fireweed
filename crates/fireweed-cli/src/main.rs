//! `fireweed --config FILE`: runs DSL requests against the backend the
//! config file names, one JSON request per line on stdin, and writes one
//! JSON response per line to stdout.
//!
//! Config (YAML):
//!
//! ```yaml
//! backend: turso          # sqlite | turso | postgres
//! dir: /var/lib/fireweed  # sqlite and turso: where the databases go
//! url: postgres://…       # postgres
//! tenant: default         # optional
//! ship:                   # optional, sqlite and turso: ship the log
//!   dir: /var/lib/fw-log  # a directory standing in for S3
//!   interval_ms: 10       # the default
//!   put_delay_ms: 40      # added before each put, to model S3 latency
//! ```
//!
//! Requests name an `op` (`apply_schema`, `get_schema`, `execute`,
//! `execute_batch`, `sweep`), a `space`, the op's arguments as the
//! [`Executor`] takes them, and an optional `id` the response repeats:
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

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fireweed_dsl::{Executor, Program, Schema, from_yaml};
use fireweed_dsl_local::ship::{DirLogStore, LogStore, Shipping};
use fireweed_dsl_local::{Backend, Local};
use fireweed_dsl_postgres::PgExecutor;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

type R<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    backend: Kind,
    dir: Option<PathBuf>,
    url: Option<String>,
    #[serde(default = "default_tenant")]
    tenant: String,
    ship: Option<Ship>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Sqlite,
    Turso,
    Postgres,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ship {
    dir: PathBuf,
    interval_ms: Option<u64>,
    #[serde(default)]
    put_delay_ms: u64,
}

fn default_tenant() -> String {
    "default".into()
}

#[derive(Deserialize)]
struct Request {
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
}

/// A log directory with a delay before each put.
struct Delayed(DirLogStore, Duration);

impl LogStore for Delayed {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        std::thread::sleep(self.1);
        self.0.put_if_absent(key, body)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.0.get(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.0.list(prefix)
    }
}

/// Opens the configured backend. The `Local` is returned too, to close it.
fn open(cfg: &Config) -> R<(Arc<dyn Executor>, Option<Local>)> {
    let backend = match cfg.backend {
        Kind::Postgres => {
            let url = cfg.url.as_deref().ok_or("postgres needs url")?;
            return Ok((Arc::new(PgExecutor::new(url.parse()?)), None));
        }
        Kind::Sqlite => Backend::Sqlite,
        Kind::Turso => Backend::TursoMvcc,
    };
    let dir = cfg.dir.clone().ok_or("sqlite and turso need dir")?;
    let mut lc = fireweed_dsl_local::Config::new(dir, backend);
    if let Some(s) = &cfg.ship {
        let store = Delayed(
            DirLogStore::new(&s.dir),
            Duration::from_millis(s.put_delay_ms),
        );
        let mut sh = Shipping::new(Arc::new(store), "fireweed", 1);
        if let Some(ms) = s.interval_ms {
            sh.interval = Duration::from_millis(ms);
        }
        lc.shipping = Some(sh);
    }
    let local = Local::open(lc)?;
    Ok((Arc::new(local.clone()), Some(local)))
}

/// Runs one request line and returns the response line.
async fn handle(e: &dyn Executor, tenant: &str, line: &str) -> Value {
    let v: Value = serde_json::from_str(line).unwrap_or(Value::Null);
    let id = v.get("id").cloned().unwrap_or(Value::Null);
    let t = Instant::now();
    let r = match serde_json::from_value::<Request>(v) {
        Ok(req) => run(e, tenant, req).await,
        Err(err) => Err(format!("bad request: {err}").into()),
    };
    let us = t.elapsed().as_micros() as u64;
    match r {
        Ok(ok) => json!({"id": id, "ok": ok, "us": us}),
        Err(err) => json!({"id": id, "error": err.to_string(), "us": us}),
    }
}

async fn run(e: &dyn Executor, t: &str, req: Request) -> R<Value> {
    let s = req.space.as_str();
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
    })
}

async fn serve(cfg: Config) -> R<()> {
    let (exec, local) = open(&cfg)?;
    let tenant: Arc<str> = cfg.tenant.into();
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
        let (e, t, tx) = (exec.clone(), tenant.clone(), tx.clone());
        tokio::spawn(async move {
            let _ = tx.send(handle(&*e, &t, &line).await);
        });
    }
    // Each request task holds a sender; the writer ends when the last ends.
    drop(tx);
    writer.await??;
    if let Some(l) = local {
        l.close()?;
    }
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
        .and_then(|text| from_yaml::<Config>(&text).map_err(|e| e.to_string()));
    let r = match config {
        Ok(cfg) => serve(cfg).await,
        Err(e) => Err(format!("{path}: {e}").into()),
    };
    if let Err(e) = r {
        eprintln!("fireweed: {e}");
        std::process::exit(1);
    }
}
