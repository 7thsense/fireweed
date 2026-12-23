//! Scratch 1M-row acceptance for `page` on PostgreSQL (FIREWEED_PG_TEST_URL).

use fireweed_conformance::{Conn, Harness, runtime};
use fireweed_dsl::{Applied, BoxFuture, Program, Response, Result, Schema};
use tokio::sync::Mutex;
use tokio_postgres::{Client, NoTls};

/// The exclusive server lock, held for a test's lifetime.
///
/// SAFETY: unlocking a `std` mutex from the dropping thread is well-defined,
/// and every test here takes and drops its guard on the thread that ran it
/// (each `#[tokio::test]` gets its own current-thread runtime, and the plain
/// `#[test]` conformance cases run on libtest's threads). The guard targets
/// `()` — it protects scheduling, not data — so moving it between threads
/// would also be sound; the `Send`/`Sync` impls exist only because the bare
/// `MutexGuard` carries those bounds conservatively, and `Harness` requires
/// `Send + Sync`.
struct Exclusive(
    #[expect(dead_code, reason = "held only for its Drop")] std::sync::MutexGuard<'static, ()>,
);
unsafe impl Send for Exclusive {}
unsafe impl Sync for Exclusive {}

struct Pg {
    url: String,
    /// Session settings run on every fresh connection before use; empty
    /// unless a test pins a setting the emitted SQL must not depend on.
    session: Vec<String>,
    /// Serializes the whole binary; held until the `Pg` drops, that is until
    /// the test ends.
    _exclusive: Exclusive,
}

/// Every ignored test of this binary shares one server and measures things —
/// WAL flush positions, server-wide settings, replay state — that only hold
/// when no other test writes concurrently, so each test holds this lock for
/// its lifetime. [`Pg::require`] takes it, and the generated conformance
/// tests evaluate their `$make` expression (and thus call `require`) once per
/// test. Each `#[tokio::test]` runs on its own current-thread runtime, so a
/// test waiting here parks its own thread rather than a shared worker. A
/// panicking test poisons the lock; the next one recovers it.
static SERVER_EXCLUSIVE: std::sync::Mutex<()> = std::sync::Mutex::new(());

impl Pg {
    fn require() -> Pg {
        let url = std::env::var("FIREWEED_PG_TEST_URL")
            .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests");
        Pg {
            url,
            session: vec![],
            _exclusive: exclusive(),
        }
    }
}

fn exclusive() -> Exclusive {
    Exclusive(
        SERVER_EXCLUSIVE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
    )
}

/// One connection as an executor, over the crate's functions, so a
/// connection setting such as `fireweed.now` holds for every call.
struct OneConn(Mutex<Client>);

impl fireweed_dsl::Executor for OneConn {
    fn apply_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        schema: &'a Schema,
        expected: Option<i64>,
    ) -> BoxFuture<'a, Result<Applied>> {
        Box::pin(async move {
            let mut c = self.0.lock().await;
            fireweed_postgres::apply_schema(&mut c, tenant, space, schema, expected).await
        })
    }
    fn get_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
    ) -> BoxFuture<'a, Result<Option<Schema>>> {
        Box::pin(async move {
            let c = self.0.lock().await;
            fireweed_postgres::get_schema(&c, tenant, space).await
        })
    }
    fn execute<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        program: &'a Program,
    ) -> BoxFuture<'a, Result<Response>> {
        Box::pin(async move {
            let mut c = self.0.lock().await;
            fireweed_postgres::execute(&mut c, tenant, space, program).await
        })
    }
    fn execute_batch<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        programs: &'a [Program],
    ) -> BoxFuture<'a, Result<Vec<Result<Response>>>> {
        Box::pin(async move {
            let mut c = self.0.lock().await;
            fireweed_postgres::execute_batch(&mut c, tenant, space, programs).await
        })
    }
    fn sweep<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        batch: u32,
    ) -> BoxFuture<'a, Result<fireweed_dsl::Swept>> {
        Box::pin(async move {
            let mut c = self.0.lock().await;
            fireweed_postgres::sweep(&mut c, tenant, space, batch).await
        })
    }
}

/// A connection with its own single-threaded runtime: every call runs inside
/// `block_on`, which also drives the connection task.
struct PgConn {
    rt: tokio::runtime::Runtime,
    pg: OneConn,
}

impl Harness for Pg {
    type Conn = PgConn;
    fn connect(&self) -> PgConn {
        let rt = runtime();
        let c = rt.block_on(async {
            let (c, conn) = tokio_postgres::connect(&self.url, NoTls)
                .await
                .expect("connect");
            tokio::spawn(conn);
            for stmt in &self.session {
                c.batch_execute(stmt).await.expect("session setting");
            }
            c
        });
        PgConn {
            rt,
            pg: OneConn(Mutex::new(c)),
        }
    }
}

impl PgConn {
    /// The connection, for a probe's own query. Calls run one at a time.
    fn c(&self) -> tokio::sync::MutexGuard<'_, Client> {
        self.pg.0.try_lock().expect("no call in flight")
    }

    fn schema_name(&mut self, t: &str, sp: &str) -> String {
        self.rt.block_on(async {
            self.c()
                .query_one(
                    "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = $1 AND space = $2",
                    &[&t, &sp],
                )
                .await
                .unwrap()
                .get(0)
        })
    }

    fn stat(&mut self, t: &str, sp: &str, sql: &str) -> i64 {
        let schema = self.schema_name(t, sp);
        self.rt.block_on(async {
            let c = self.c();
            c.batch_execute("SELECT pg_stat_force_next_flush(); SELECT pg_stat_clear_snapshot();")
                .await
                .unwrap();
            c.query_one(sql, &[&schema]).await.unwrap().get(0)
        })
    }
}

impl Conn for PgConn {
    type Executor = OneConn;
    fn executor(&self) -> (&tokio::runtime::Runtime, &OneConn) {
        (&self.rt, &self.pg)
    }
    fn now(&mut self) -> String {
        self.rt.block_on(async {
            let c = self.c();
            match c
                .query_one("SELECT to_json(fireweed.now()) #>> '{}'", &[])
                .await
            {
                Ok(r) => r.get(0),
                // No catalog yet: the server's clock.
                Err(_) => c
                    .query_one("SELECT to_json(now()) #>> '{}'", &[])
                    .await
                    .unwrap()
                    .get(0),
            }
        })
    }
    fn set_now(&mut self, at: Option<&str>) {
        let sql = match at {
            Some(at) => format!("SET fireweed.now = '{at}'"),
            None => "RESET fireweed.now".into(),
        };
        self.rt.block_on(self.c().batch_execute(&sql)).unwrap();
    }
    fn stored_response(&mut self, t: &str, sp: &str, rid: &str) -> Option<String> {
        let schema = self.schema_name(t, sp);
        self.rt.block_on(async {
            self.c()
                .query_opt(
                    &format!(
                        "SELECT response::text FROM \"{schema}\".fw_requests WHERE request_id = $1"
                    ),
                    &[&rid],
                )
                .await
                .unwrap()
                .and_then(|r| r.get(0))
        })
    }
    fn table_scans(&mut self, t: &str, sp: &str) -> i64 {
        self.stat(
            t,
            sp,
            "SELECT seq_scan FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 't_items'",
        )
    }
    fn index_reads(&mut self, t: &str, sp: &str) -> Option<i64> {
        Some(self.stat(
            t,
            sp,
            "SELECT coalesce(sum(idx_tup_read), 0)::bigint FROM pg_stat_user_indexes WHERE schemaname = $1 AND relname = 't_items'",
        ))
    }
    fn analyze(&mut self, t: &str, sp: &str) {
        let schema = self.schema_name(t, sp);
        self.rt
            .block_on(
                self.c()
                    .batch_execute(&format!("VACUUM ANALYZE \"{schema}\".t_items")),
            )
            .unwrap();
    }
}

#[test]
#[ignore = "scratch acceptance: set FIREWEED_PG_TEST_URL and FIREWEED_ACCEPT"]
fn accept() {
    let pg = Pg::require();
    fireweed_conformance::accept::run(&pg);
}

/// Depth independence at 1,000,000 rows, ascending and descending, in every
/// order and under a leading equality. Slow, so it is ignored by default.
#[test]
#[ignore = "1,000,000 rows: set FIREWEED_PG_TEST_URL, run with --ignored --release"]
fn page_cost_is_independent_of_depth_at_one_million_rows() {
    let pg = Pg::require();
    fireweed_conformance::accept::depth_independence(&pg);
}

/// A 1,000,000-row space from before the revision counters: its first page
/// and first write fail until `upgrade_revision` runs. Times the upgrade, the
/// first page and the first write after it.
#[test]
#[ignore = "1,000,000 rows: set FIREWEED_PG_TEST_URL, run with --ignored --release"]
fn upgrade_revision_on_a_pre_counter_million_row_space() {
    let pg = Pg::require();
    fireweed_conformance::accept::migration(
        &pg,
        |c: &mut PgConn, sp: &str| {
            let schema = c.schema_name("t", sp);
            c.rt.block_on(
                c.c()
                    .batch_execute(&format!("DROP TABLE \"{schema}\".fw_revision")),
            )
            .unwrap();
        },
        |c: &mut PgConn| {
            c.rt.block_on(async {
                let mut cl = c.c();
                fireweed_postgres::upgrade_revision(&mut cl, &[])
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
        },
    );
}
