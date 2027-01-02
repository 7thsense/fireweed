use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use fireweed_conformance::{Conn, Harness, runtime, scope, suite};
use fireweed_dsl::BoxFuture;
use fireweed_dsl::time::Clock;
use fireweed_postgres::{BorrowError, PgExecutor, PgLoan, PgPool};
use tokio_postgres::{Client, NoTls};

struct Exclusive {
    _guard: std::sync::MutexGuard<'static, ()>,
}
// SAFETY: unlocking a `std` mutex from the dropping thread is well-defined,
// and every test here takes and drops its guard on the thread that ran it.
// The guard targets `()` — it protects scheduling, not data — so moving it
// between threads would also be sound; the `Send`/`Sync` impls exist only
// because the bare `MutexGuard` carries those bounds conservatively, and
// `Harness` requires `Send + Sync`.
unsafe impl Send for Exclusive {}
unsafe impl Sync for Exclusive {}

static SERVER_EXCLUSIVE: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct Pg {
    url: String,
    _exclusive: Exclusive,
}

impl Pg {
    fn require() -> Pg {
        let url = std::env::var("FIREWEED_PG_TEST_URL")
            .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests");
        Pg {
            url,
            _exclusive: Exclusive {
                _guard: SERVER_EXCLUSIVE
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
            },
        }
    }
}

#[derive(Clone)]
struct Now(Arc<Mutex<Option<String>>>);

impl Now {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(None)))
    }

    fn get(&self) -> String {
        if let Some(at) = self.0.lock().unwrap().clone() {
            return at;
        }
        let t = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        fireweed_dsl::time::format(t.as_micros() as i64)
    }

    fn set(&self, at: Option<&str>) {
        *self.0.lock().unwrap() = at.map(str::to_owned);
    }

    fn clock(&self) -> Clock {
        let now = self.clone();
        Arc::new(move || now.get())
    }
}

struct TestPool {
    url: String,
    idle: Arc<Mutex<Vec<Client>>>,
    sem: Arc<tokio::sync::Semaphore>,
}

impl TestPool {
    fn new(url: String, places: usize) -> Arc<Self> {
        Arc::new(Self {
            url,
            idle: Arc::new(Mutex::new(Vec::new())),
            sem: Arc::new(tokio::sync::Semaphore::new(places)),
        })
    }
}

impl PgPool for TestPool {
    fn borrow(&self) -> BoxFuture<'static, Result<PgLoan, BorrowError>> {
        let url = self.url.clone();
        let idle = Arc::clone(&self.idle);
        let sem = Arc::clone(&self.sem);
        Box::pin(async move {
            let permit = sem.acquire_owned().await.expect("the pool stays open");
            let client = match take_idle(&idle) {
                Some(client) => client,
                None => match connect(&url).await {
                    Ok(client) => client,
                    Err(e) => {
                        drop(permit);
                        return Err(e);
                    }
                },
            };
            let held = Arc::new(Mutex::new(Some(permit)));
            let back = Arc::clone(&idle);
            let lost = Arc::clone(&held);
            Ok(PgLoan::new(
                client,
                move |client| {
                    drop(held.lock().unwrap().take());
                    put_idle(&back, client);
                },
                move |_client| {
                    drop(lost.lock().unwrap().take());
                },
            ))
        })
    }
}

fn take_idle(idle: &Mutex<Vec<Client>>) -> Option<Client> {
    let mut clients = idle.lock().unwrap();
    while let Some(client) = clients.pop() {
        if !client.is_closed() {
            return Some(client);
        }
    }
    None
}

fn put_idle(idle: &Mutex<Vec<Client>>, client: Client) {
    if !client.is_closed() {
        idle.lock().unwrap().push(client);
    }
}

async fn connect(url: &str) -> Result<Client, BorrowError> {
    let (client, conn) = tokio_postgres::connect(url, NoTls)
        .await
        .map_err(|e| BorrowError::new(format!("connect: {e}")))?;
    tokio::spawn(conn);
    Ok(client)
}

struct PgConn {
    rt: tokio::runtime::Runtime,
    exec: PgExecutor,
    pool: Arc<TestPool>,
    now: Now,
}

impl Harness for Pg {
    type Conn = PgConn;
    fn connect(&self) -> PgConn {
        let rt = runtime();
        let now = Now::new();
        let pool = TestPool::new(self.url.clone(), 8);
        let exec = PgExecutor::with_pool(pool.clone()).with_clock(now.clock());
        PgConn {
            rt,
            exec,
            pool,
            now,
        }
    }
}

impl PgConn {
    fn on_client<T: Send>(
        &mut self,
        work: impl FnOnce(&mut Client) -> BoxFuture<'_, T> + Send,
    ) -> T {
        let pool = Arc::clone(&self.pool);
        self.rt.block_on(async move {
            let mut loan = pool.borrow().await.expect("borrow");
            let out = work(loan.client()).await;
            loan.return_to_pool();
            out
        })
    }

    fn schema_name(&mut self, t: &str, sp: &str) -> String {
        let t = t.to_owned();
        let sp = sp.to_owned();
        self.on_client(move |client| {
            Box::pin(async move {
                client
                    .query_one(
                        "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = $1 AND space = $2",
                        &[&t, &sp],
                    )
                    .await
                    .unwrap()
                    .get(0)
            })
        })
    }

    fn stat(&mut self, t: &str, sp: &str, sql: &str) -> i64 {
        let schema = self.schema_name(t, sp);
        let sql = sql.to_owned();
        self.on_client(move |client| {
            Box::pin(async move {
                client
                    .batch_execute(
                        "SELECT pg_stat_force_next_flush(); SELECT pg_stat_clear_snapshot();",
                    )
                    .await
                    .unwrap();
                client.query_one(&sql, &[&schema]).await.unwrap().get(0)
            })
        })
    }
}

impl Conn for PgConn {
    type Executor = PgExecutor;
    fn executor(&self) -> (&tokio::runtime::Runtime, &PgExecutor) {
        (&self.rt, &self.exec)
    }
    fn now(&mut self) -> String {
        self.now.get()
    }
    fn set_now(&mut self, at: Option<&str>) {
        self.now.set(at);
    }
    fn stored_response(&mut self, t: &str, sp: &str, rid: &str) -> Option<String> {
        let schema = self.schema_name(t, sp);
        let rid = rid.to_owned();
        self.on_client(move |client| {
            Box::pin(async move {
                client
                    .query_opt(
                        &format!(
                            "SELECT response::text FROM \"{schema}\".fw_requests WHERE request_id = $1"
                        ),
                        &[&rid],
                    )
                    .await
                    .unwrap()
                    .and_then(|row| row.get(0))
            })
        })
    }
    fn table_scans(&mut self, t: &str, sp: &str) -> i64 {
        self.stat(
            t,
            sp,
            "SELECT seq_scan FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 'q_work'",
        )
    }
    fn index_reads(&mut self, t: &str, sp: &str) -> Option<i64> {
        Some(self.stat(
            t,
            sp,
            "SELECT coalesce(sum(idx_tup_read), 0)::bigint FROM pg_stat_user_indexes WHERE schemaname = $1 AND relname = 'q_work'",
        ))
    }
    fn analyze(&mut self, t: &str, sp: &str) {
        let schema = self.schema_name(t, sp);
        self.on_client(move |client| {
            Box::pin(async move {
                client
                    .batch_execute(&format!("VACUUM ANALYZE \"{schema}\".q_work"))
                    .await
                    .unwrap();
            })
        });
    }
}

suite!(
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    Some(Pg::require())
);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn scopes_on_a_host_pool() {
    let pg = Pg::require();
    let pool = TestPool::new(pg.url, 8);
    let exec = PgExecutor::with_pool(pool);
    scope::all(Arc::new(exec)).await;
}
