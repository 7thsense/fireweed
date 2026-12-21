//! Runs the shared DSL conformance suite (API-008 §Conformance) against
//! PostgreSQL, and the checks only PostgreSQL has: the indexes a schema
//! creates, and an insert that waits on a concurrent insert of the same key.
//! Marked `#[ignore]` so `cargo test` without `FIREWEED_PG_TEST_URL` reports
//! these tests as ignored rather than falsely passing; run them with
//! `FIREWEED_PG_TEST_URL=... cargo test -p fireweed-postgres -- --ignored`.
//! Each test uses its own space.

use fireweed_conformance::{Conn, Harness, SCHEMA, runtime, space, suite};
use fireweed_dsl::{Applied, BoxFuture, Program, Response, Result, Schema, Status, from_yaml};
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
        self.rt
            .block_on(
                self.c()
                    .batch_execute(&format!("VACUUM ANALYZE \"{schema}\".q_work")),
            )
            .unwrap();
    }
}

suite!(
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    Some(Pg::require())
);

/// The body timestamp regex is embedded in a string literal, so its meaning
/// must not shift with the session's `standard_conforming_strings`: with the
/// setting off, PostgreSQL eats backslashes in literals, so a pattern written
/// as `\.` would silently accept any character there. These cases run on a
/// connection pinned to the non-conforming setting and must hold either way.
#[test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
fn timestamp_grammar_holds_with_standard_conforming_strings_off() {
    let pg = Pg {
        url: std::env::var("FIREWEED_PG_TEST_URL")
            .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests"),
        session: vec!["SET standard_conforming_strings = off".into()],
        _exclusive: exclusive(),
    };
    fireweed_conformance::cases::body_timestamp_paths_follow_literal_grammar(&pg);
    fireweed_conformance::cases::invalid_body_timestamps_cannot_match_claims(&pg);
}

#[test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
fn schema_creates_tables_and_indexes() {
    let pg = Pg::require();
    let mut c = pg.connect();
    let sp = space("ddl-pg");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    c.apply_schema("t", &sp, &s, None).unwrap();
    let schema_name = c.schema_name("t", &sp);
    let idx: Vec<String> = c.rt.block_on(async {
        c.c()
            .query(
                "SELECT indexdef FROM pg_indexes WHERE schemaname = $1 ORDER BY indexdef",
                &[&schema_name],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect()
    });
    let has = |s: &str| idx.iter().any(|d| d.contains(s));
    assert!(
        has("q_work USING btree (due_at, priority, id) WHERE (state = ANY"),
        "{idx:#?}"
    );
    assert!(has("q_work USING gin (f_awaits)"), "{idx:#?}");
    assert!(
        has("UNIQUE INDEX") && has("t_slots USING btree (f_contact, f_hour)"),
        "{idx:#?}"
    );
}

/// An insert that waits on a concurrent insert of the same key reports the
/// winner's id, not null.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn insert_racing_the_same_key_reports_its_id() {
    let pg = Pg::require();
    let url = pg.url;
    let connect = || async {
        let (c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        c
    };
    let mut c = connect().await;
    let sp = space("race-key");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let schema: String = c
        .query_one(
            "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let doc = format!(
        "request_id: i1\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: k1}}]}}\n"
    );
    let p: Program = from_yaml(&doc).unwrap();
    let mut other = connect().await;
    let tx = other.transaction().await.unwrap();
    tx.batch_execute(&format!(
        "INSERT INTO \"{schema}\".q_work (key, state, priority, due_at, attempts, version, created_at, updated_at)
         VALUES ('k1', 'pending', 0, now(), 0, 1, now(), now())"
    ))
    .await
    .unwrap();
    let (sp2, p2) = (sp.clone(), p.clone());
    let mut c2 = connect().await;
    let waiting = tokio::spawn(async move {
        fireweed_postgres::execute(&mut c2, "t", &sp2, &p2)
            .await
            .unwrap()
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    tx.commit().await.unwrap();
    let r = waiting.await.unwrap();
    let e = &r.results[0][0];
    assert_eq!(e["status"], "exists");
    assert!(e["id"].is_i64(), "{e}");
    // The record replays the same id.
    let again = fireweed_postgres::execute(&mut c, "t", &sp, &p)
        .await
        .unwrap();
    assert!(again.replayed && again.status == Status::Committed);
    assert_eq!(again.results[0][0]["id"], e["id"]);
}

/// A consumer's view: the shared programs through `Arc<dyn Executor>`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn through_the_executor_trait() {
    let pg = Pg::require();
    let e = fireweed_postgres::PgExecutor::new(pg.url.parse().unwrap());
    fireweed_conformance::interface::through_executor(std::sync::Arc::new(e)).await;
}

/// On PostgreSQL, a read-only program asking for `durable` commits synchronously
/// after an earlier `fire_and_forget` write and reports `Durable` (API-008 §Durability).
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn durable_read_flushes_fire_and_forget_write() {
    let pg = Pg::require();
    let url = pg.url;
    let (mut c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("dur-read");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let write: Program = from_yaml(&format!(
        "request_id: w1\nissued_at: \"{at}\"\ndurability: fire_and_forget\nstatements:\n  - insert: {{into: work, rows: [{{key: k1}}]}}\n"
    ))
    .unwrap();
    let wr = fireweed_postgres::execute(&mut c, "t", &sp, &write)
        .await
        .unwrap();
    assert_eq!(wr.status, Status::Committed);
    let read: Program = from_yaml(
        "durability: durable\nstatements:\n  - select: {from: work, where: {eq: [key, k1]}, fields: [key], limit: 1}\n",
    )
    .unwrap();
    let rr = fireweed_postgres::execute(&mut c, "t", &sp, &read)
        .await
        .unwrap();
    assert!(rr.committed_at_least(fireweed_dsl::Durability::Durable));
    assert_eq!(rr.results[0][0]["key"], "k1");
}

/// PostgreSQL retries deadlock (`40P01`) up to 5 times, committing if a retry
/// succeeds and returning `Error::Contention` when all retries fail (API-008 §Transactions).
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn deadlock_retry_then_contention() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("deadlock-retry");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let schema: String = c
        .query_one(
            "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    // Sequence survives transaction rollback, so each retried attempt bumps it once.
    c.batch_execute(&format!(
        r#"
        CREATE SEQUENCE "{schema}".dl_attempts START 1;
        CREATE TABLE "{schema}".dl_cfg (fail_until bigint NOT NULL);
        INSERT INTO "{schema}".dl_cfg VALUES (2);
        CREATE FUNCTION "{schema}".dl_inject() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE n bigint; lim bigint;
        BEGIN
            n := nextval('"{schema}".dl_attempts');
            SELECT fail_until INTO lim FROM "{schema}".dl_cfg;
            IF n <= lim THEN
                RAISE EXCEPTION 'simulated deadlock' USING ERRCODE = '40P01';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER dl_trg BEFORE INSERT ON "{schema}".q_work
            FOR EACH ROW EXECUTE FUNCTION "{schema}".dl_inject();
        "#
    ))
    .await
    .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);

    // 2 deadlocks followed by success on attempt 3 -> commits cleanly.
    let p1: Program = from_yaml(&format!(
        "request_id: dl-ok\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: k1}}]}}\n"
    ))
    .unwrap();
    let execution = fireweed_postgres::execute(&mut c, "t", &sp, &p1);
    #[cfg(feature = "telemetry")]
    let (execution, mut events) = telemetry::record(execution).await;
    #[cfg(not(feature = "telemetry"))]
    let execution = execution.await;
    let r = execution.unwrap();
    #[cfg(feature = "telemetry")]
    {
        telemetry::assert_execute(&mut events, "committed");
        assert_eq!(
            events,
            [2, 3].map(|next| telemetry::retry("execute", "program", "40P01", next))
        );
    }
    assert_eq!(r.status, Status::Committed);

    // Fail for more than RETRIES (5) attempts -> returns Error::Contention.
    c.batch_execute(&format!("UPDATE \"{schema}\".dl_cfg SET fail_until = 100"))
        .await
        .unwrap();
    let p2: Program = from_yaml(&format!(
        "request_id: dl-fail\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: k2}}]}}\n"
    ))
    .unwrap();
    let execution = fireweed_postgres::execute(&mut c, "t", &sp, &p2);
    #[cfg(feature = "telemetry")]
    let (execution, mut events) = telemetry::record(execution).await;
    #[cfg(not(feature = "telemetry"))]
    let execution = execution.await;
    assert_eq!(execution.unwrap_err(), fireweed_dsl::Error::Contention);
    #[cfg(feature = "telemetry")]
    {
        telemetry::assert_execute(&mut events, "error");
        assert_eq!(
            events,
            [2, 3, 4, 5].map(|next| telemetry::retry("execute", "program", "40P01", next))
        );
    }
}

/// Guarded `assert` holds shared locks on matched rows so a concurrent update
/// past `max` serializes cleanly, and a dropped `PgExecutor` future never
/// returns a mid-transaction connection to the pool (API-008 §Transactions).
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn dropped_call_never_returns_mid_transaction_connection() {
    use fireweed_dsl::Executor;

    let pg = Pg::require();
    let exec = fireweed_postgres::PgExecutor::new(pg.url.parse().unwrap()).max_idle(1);
    let sp = space("drop-mid-tx");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    exec.apply_schema("t", &sp, &s, None).await.unwrap();

    let (mut blocker, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let schema: String = blocker
        .query_one(
            "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    let at: String = blocker
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);

    // Seed one row so we can lock it from `blocker`.
    let seed: Program = from_yaml(&format!(
        "request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: k1, step: 0}}]}}\n"
    ))
    .unwrap();
    exec.execute("t", &sp, &seed).await.unwrap();

    // Hold FOR UPDATE lock on k1, then start an execute() on `exec` and drop it mid-tx.
    let tx = blocker.transaction().await.unwrap();
    tx.query_one(
        &format!("SELECT id FROM \"{schema}\".q_work WHERE key = 'k1' FOR UPDATE"),
        &[],
    )
    .await
    .unwrap();

    let blocked: Program = from_yaml(&format!(
        "request_id: drop-me\nissued_at: \"{at}\"\nstatements:\n  - update: {{target: work, keys: [k1], set: {{step: 1}}, expect: {{min: 1, max: 1}}}}\n"
    ))
    .unwrap();
    let timed_out = tokio::time::timeout(
        std::time::Duration::from_millis(150),
        exec.execute("t", &sp, &blocked),
    )
    .await;
    assert!(timed_out.is_err(), "expected blocked execute to time out");

    tx.commit().await.unwrap();

    // Subsequent call on the same max_idle(1) pool must succeed on a fresh connection.
    let after: Program = from_yaml(&format!(
        "request_id: after-drop\nissued_at: \"{at}\"\nstatements:\n  - update: {{target: work, keys: [k1], set: {{step: 2}}, expect: {{min: 1, max: 1}}}}\n"
    ))
    .unwrap();
    let resp = exec.execute("t", &sp, &after).await.unwrap();
    assert_eq!(resp.status, Status::Committed);
}

/// A guarded `assert` holds shared locks on matched rows so a concurrent
/// `update` waiting on the same rows serializes cleanly and a later guard
/// past `max` rejects with `expect_unmet` (API-008 §Transactions).
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn guard_race_past_max_rejects() {
    let pg = Pg::require();
    let connect = || async {
        let (c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
        tokio::spawn(conn);
        c
    };
    let mut c = connect().await;
    let sp = space("guard-race");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let seed: Program = from_yaml(&format!(
        "request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: k1, campaign: g, step: 0}}, {{key: k2, campaign: g, step: 0}}]}}\n"
    ))
    .unwrap();
    fireweed_postgres::execute(&mut c, "t", &sp, &seed)
        .await
        .unwrap();

    // Two concurrent programs each guard `step == 0` with `min: 2, max: 2` and flip `step: 1`.
    // Row locks serialize them: exactly one commits, the other rejects with ExpectUnmet.
    let mut c1 = connect().await;
    let mut c2 = connect().await;
    let make = |rid: &str| -> Program {
        from_yaml(&format!(
            "request_id: {rid}\nissued_at: \"{at}\"\nstatements:\n  - update: {{target: work, where: {{and: [{{eq: [campaign, g]}}, {{eq: [step, 0]}}]}}, set: {{step: 1}}, expect: {{min: 2, max: 2}}}}\n"
        ))
        .unwrap()
    };
    let (p1, p2) = (make("race-1"), make("race-2"));
    let (sp1, sp2) = (sp.clone(), sp.clone());
    let (r1, r2) = tokio::join!(
        fireweed_postgres::execute(&mut c1, "t", &sp1, &p1),
        fireweed_postgres::execute(&mut c2, "t", &sp2, &p2),
    );
    let (r1, r2) = (r1.unwrap(), r2.unwrap());
    let committed = [r1.status, r2.status]
        .into_iter()
        .filter(|s| *s == Status::Committed)
        .count();
    let rejected = [&r1, &r2]
        .into_iter()
        .filter(|r| {
            r.status == Status::Rejected
                && r.rejected
                    .as_ref()
                    .is_some_and(|j| j.reason == fireweed_dsl::RejectReason::ExpectUnmet)
        })
        .count();
    assert_eq!((committed, rejected), (1, 1), "r1={r1:?} r2={r2:?}");
}

/// Restores `wal_writer_delay` to its previous value when dropped, even
/// on panic. Shared by the WAL-position tests below. The work runs on a fresh
/// thread: the calling test's runtime is still active during unwind.
struct RestoreWalWriterDelay {
    url: String,
    prev: String,
}
impl Drop for RestoreWalWriterDelay {
    fn drop(&mut self) {
        let url = self.url.clone();
        let restore = format!(
            "ALTER SYSTEM SET wal_writer_delay = '{}'",
            self.prev.replace('\'', "''")
        );
        let outcome = std::thread::spawn(move || -> std::result::Result<(), String> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            rt.block_on(async {
                let (c, conn) = match tokio_postgres::connect(&url, NoTls).await {
                    Ok(x) => x,
                    Err(e) => return Err(e.to_string()),
                };
                tokio::spawn(conn);
                c.execute(&restore, &[]).await.map_err(|e| e.to_string())?;
                c.execute("SELECT pg_reload_conf()", &[])
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
        })
        .join();
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(e)) => eprintln!("failed to restore wal_writer_delay: {e}"),
            Err(e) => eprintln!("restore-wal_writer_delay thread failed: {e:?}"),
        }
    }
}

/// On PostgreSQL a read-only program asking for `durable` must not report
/// `durable` while an earlier `fire_and_forget` commit is unflushed
/// (docs/helix/02-design/postgres-executor.md §Durability): the read ends with
/// a transactional logical message, so its commit carries a WAL record that
/// flushes everything before it. The test raises `wal_writer_delay` while it
/// runs (restored even on panic) so an unflushed tail stays unflushed, then
/// compares `pg_current_wal_flush_lsn()` with the insert position.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn durable_read_leaves_no_unflushed_fire_and_forget_wal() {
    let pg = Pg::require();
    let url = pg.url.clone();
    let prev: String;
    {
        let (admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        // Remember the server's current delay so the test restores it rather
        // than resetting it to the default.
        prev = admin
            .query_one("SHOW wal_writer_delay", &[])
            .await
            .unwrap()
            .get(0);
        admin
            .execute("ALTER SYSTEM SET wal_writer_delay = '10s'", &[])
            .await
            .expect("raise wal_writer_delay (needs a superuser connection)");
        admin.execute("SELECT pg_reload_conf()", &[]).await.unwrap();
        let _restore = RestoreWalWriterDelay {
            url: url.clone(),
            prev: prev.clone(),
        };

        let (mut c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        let sp = space("wal-flush");
        let s: Schema = from_yaml(SCHEMA).unwrap();
        fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
            .await
            .unwrap();
        // Let the walwriter finish any cycle still scheduled under the old
        // delay, so its next wake-up is a full 10s away.
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let at: String = c
            .query_one("SELECT to_json(now()) #>> '{}'", &[])
            .await
            .unwrap()
            .get(0);

        // Phase 1: a stand-alone read-only `durable` program reports
        // `durable` only once an earlier `fire_and_forget` insert is on disk.
        let (insert_pos, _flush_before, key) =
            unflushed_fire_and_forget(&mut c, "t", &sp, &at, "w", "k").await;
        let read: Program = from_yaml(&format!(
            "durability: durable\nstatements:\n  - select: {{from: work, where: {{eq: [key, {key}]}}, fields: [key], limit: 1}}\n"
        ))
        .unwrap();
        let rr = fireweed_postgres::execute(&mut c, "t", &sp, &read)
            .await
            .unwrap();
        assert!(rr.committed_at_least(fireweed_dsl::Durability::Durable));
        assert_eq!(rr.results[0][0]["key"], key.as_str());
        let (_, flush_after) = positions(&c).await;
        assert!(
            lsn(&flush_after) >= lsn(&insert_pos),
            "the durable read left the insert unflushed: {flush_after} < {insert_pos}"
        );

        // Phase 2: the same guarantee holds inside a batch of read-only programs.
        let (insert_pos2, _, key2) =
            unflushed_fire_and_forget(&mut c, "t", &sp, &at, "b", "kb").await;
        let read2: Program = from_yaml(&format!(
            "durability: durable\nstatements:\n  - select: {{from: work, where: {{eq: [key, {key2}]}}, fields: [key], limit: 1}}\n"
        ))
        .unwrap();
        let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, &[read2])
            .await
            .unwrap();
        let rr2 = out.into_iter().next().unwrap().unwrap();
        assert!(rr2.committed_at_least(fireweed_dsl::Durability::Durable));
        let (_, flush_after2) = positions(&c).await;
        assert!(
            lsn(&flush_after2) >= lsn(&insert_pos2),
            "the durable batch left the insert unflushed: {flush_after2} < {insert_pos2}"
        );
    }
    // The server setting is back to the value it had before the test ran.
    let (c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let delay: String = c
        .query_one("SHOW wal_writer_delay", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(delay, prev);
}

/// A replayed read-only `durable` program reports durable only once an earlier
/// unflushed `fire_and_forget` commit is on disk too (design §Durability). The
/// replay path re-runs no statements and writes no request record, so unless it
/// ends with the flush marker like every other durable read its transaction
/// carries no WAL at all and flushes nothing before it. Same shape as the sibling
/// test above: raise `wal_writer_delay` while running (restored even on panic) so
/// a tail stays unflushed, freeze the insert position, replay the recorded
/// request, then compare the flush position against it.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn replayed_durable_read_leaves_no_unflushed_fire_and_forget_wal() {
    let pg = Pg::require();
    let url = pg.url.clone();
    let prev: String;
    {
        let (admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        // Remember the server's current delay so the test restores it rather
        // than resetting it to the default.
        prev = admin
            .query_one("SHOW wal_writer_delay", &[])
            .await
            .unwrap()
            .get(0);
        admin
            .execute("ALTER SYSTEM SET wal_writer_delay = '10s'", &[])
            .await
            .expect("raise wal_writer_delay (needs a superuser connection)");
        admin.execute("SELECT pg_reload_conf()", &[]).await.unwrap();
        let _restore = RestoreWalWriterDelay {
            url: url.clone(),
            prev: prev.clone(),
        };

        let (mut c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        let sp = space("wal-replay");
        let s: Schema = from_yaml(SCHEMA).unwrap();
        fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
            .await
            .unwrap();
        // Let the walwriter finish any cycle still scheduled under the old
        // delay, so its next wake-up is a full 10s away.
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let at: String = c
            .query_one("SELECT to_json(now()) #>> '{}'", &[])
            .await
            .unwrap()
            .get(0);

        // Phase 1: first run records the request; replaying the same durable
        // read must flush the unflushed tail before reporting durable.
        let read: Program = from_yaml(&format!(
            "request_id: rp-read-1\nissued_at: \"{at}\"\ndurability: durable\nstatements:\n  - select: {{from: work, where: {{eq: [key, seed]}}, fields: [key], limit: 1}}\n"
        ))
        .unwrap();
        let first = fireweed_postgres::execute(&mut c, "t", &sp, &read)
            .await
            .unwrap();
        assert_eq!(first.status, Status::Committed);
        assert!(!first.replayed, "the first run records the request");
        let (insert_pos, _flush_before, _key) =
            unflushed_fire_and_forget(&mut c, "t", &sp, &at, "rpw", "kr").await;
        let second = fireweed_postgres::execute(&mut c, "t", &sp, &read)
            .await
            .unwrap();
        assert!(second.replayed, "the recorded request id replays");
        assert!(second.committed_at_least(fireweed_dsl::Durability::Durable));
        let (_, flush_after) = positions(&c).await;
        assert!(
            lsn(&flush_after) >= lsn(&insert_pos),
            "the replayed durable read left the insert unflushed: {flush_after} < {insert_pos}"
        );

        // Phase 2: the same guarantee through a batch replay.
        let read2: Program = from_yaml(&format!(
            "request_id: rp-read-2\nissued_at: \"{at}\"\ndurability: durable\nstatements:\n  - select: {{from: work, where: {{eq: [key, seed2]}}, fields: [key], limit: 1}}\n"
        ))
        .unwrap();
        let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, std::slice::from_ref(&read2))
            .await
            .unwrap();
        let f2 = out.into_iter().next().unwrap().unwrap();
        assert_eq!(f2.status, Status::Committed);
        assert!(!f2.replayed, "the first batch run records the request");
        let (insert_pos2, _, _) =
            unflushed_fire_and_forget(&mut c, "t", &sp, &at, "rpb", "kb").await;
        let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, std::slice::from_ref(&read2))
            .await
            .unwrap();
        let rr2 = out.into_iter().next().unwrap().unwrap();
        assert!(rr2.replayed, "the recorded request id replays in a batch");
        assert!(rr2.committed_at_least(fireweed_dsl::Durability::Durable));
        let (_, flush_after2) = positions(&c).await;
        assert!(
            lsn(&flush_after2) >= lsn(&insert_pos2),
            "the replayed durable batch left the insert unflushed: {flush_after2} < {insert_pos2}"
        );
    }
    // The server setting is back to the value it had before the test ran.
    let (c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let delay: String = c
        .query_one("SHOW wal_writer_delay", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(delay, prev);
}

/// A flush record the server refuses fails only the program that asked
/// `durable` (design §Durability): a hot standby or a revoked EXECUTE makes
/// `pg_logical_emit_message` raise, and no response may claim a durable
/// commit that never reached disk. In a batch the refusal stays with that
/// program: the ordinary reads beside it still run and commit. The test
/// shadows `pg_logical_emit_message` with a function that always raises: an
/// explicit `search_path` puts the shadow ahead of `pg_catalog`, and the
/// setting lives only on this session, so nothing else on the server sees
/// it. A shadow a panicked earlier run left behind is dropped and replanted
/// below; other sessions never resolve it because their default path searches
/// `pg_catalog` first.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn refused_flush_record_fails_only_the_durable_program() {
    let pg = Pg::require();
    let url = pg.url.clone();
    let (admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    admin
        .batch_execute(
            "DROP SCHEMA IF EXISTS fw_shadow CASCADE; \
             CREATE SCHEMA fw_shadow; \
             CREATE FUNCTION fw_shadow.pg_logical_emit_message(transactional boolean, prefix text, message text) \
             RETURNS text LANGUAGE plpgsql AS $fw$ \
             BEGIN RAISE EXCEPTION 'emit blocked by test'; END \
             $fw$;",
        )
        .await
        .unwrap();

    let (mut c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    // From here every unqualified `pg_logical_emit_message` on this
    // connection resolves to the raising shadow.
    c.simple_query("SET search_path TO fw_shadow, pg_catalog")
        .await
        .unwrap();

    let sp = space("refused-flush");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    // Seed one row so the reads have something to find. The insert asks
    // nothing durable, so the refused emit does not touch it.
    let seed: Program = from_yaml(&format!(
        "request_id: rf-seed\nissued_at: \"{at}\"\ndurability: fire_and_forget\nstatements:\n  - insert: {{into: work, rows: [{{key: rf-key}}]}}\n"
    ))
    .unwrap();
    assert_eq!(
        fireweed_postgres::execute(&mut c, "t", &sp, &seed)
            .await
            .unwrap()
            .status,
        Status::Committed
    );

    // A stand-alone durable read whose flush record is refused fails instead
    // of reporting a durable commit that never reached disk.
    let read: Program = from_yaml(
        "durability: durable\nstatements:\n  - select: {from: work, where: {eq: [key, rf-key]}, fields: [key], limit: 1}\n",
    )
    .unwrap();
    match fireweed_postgres::execute(&mut c, "t", &sp, &read).await {
        Err(fireweed_dsl::Error::Unavailable(m)) => {
            assert!(m.contains("emit blocked"), "unexpected error: {m}");
        }
        Ok(resp) => panic!(
            "the durable read reported {:?} while its flush record was refused",
            resp.status
        ),
        Err(e) => panic!("the refused flush record surfaced as {e:?}"),
    }

    // In a batch the refusal stays with the durable program: the ordinary
    // read beside it still runs and commits, and neither claims durable.
    let ordinary: Program = from_yaml(
        "statements:\n  - select: {from: work, where: {eq: [key, rf-key]}, fields: [key], limit: 1}\n",
    )
    .unwrap();
    let progs = vec![read, ordinary];
    let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, &progs)
        .await
        .unwrap();
    match out[0].as_ref() {
        Err(fireweed_dsl::Error::Unavailable(m)) => {
            assert!(m.contains("emit blocked"), "unexpected error: {m}");
        }
        other => panic!("the durable program did not fail alone: {other:?}"),
    }
    let rr = match &out[1] {
        Ok(resp) => resp,
        Err(e) => panic!("the ordinary read failed too: {e:?}"),
    };
    assert_eq!(rr.status, Status::Committed);
    assert!(!rr.committed_at_least(fireweed_dsl::Durability::Durable));
    assert_eq!(rr.results[0][0]["key"], "rf-key");

    // The shadow dies with the test; a panicking run leaves it for the next
    // one's drop-and-replant above.
    admin
        .simple_query("DROP SCHEMA IF EXISTS fw_shadow CASCADE")
        .await
        .unwrap();
}

/// A durable write must not inherit `synchronous_commit = off` from its role
/// or the server (API-008 §Durability): the transaction raises it to `on`
/// when it is off, so the commit itself waits for the WAL flush and reports
/// `durable` only once the insert is on disk. The test runs as a role pinned
/// to `synchronous_commit = off`: with the writer left at its normal cadence
/// and the rest of the binary serialized, the unflushed tail survives the
/// moment the commit returns unless the commit itself forced the flush.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn durable_write_does_not_inherit_synchronous_commit_off() {
    let pg = Pg::require();
    let url = pg.url.clone();
    const ROLE: &str = "fw_sync_commit_off";
    const PASS: &str = "syncoffpw";

    /// Removes the test role (and its backends) when dropped, even on panic.
    /// The work runs on a fresh thread: this test's runtime is still active
    /// during unwind.
    struct RestoreSyncOff {
        url: String,
    }
    impl Drop for RestoreSyncOff {
        fn drop(&mut self) {
            let url = self.url.clone();
            let outcome = std::thread::spawn(move || -> std::result::Result<(), String> {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?;
                rt.block_on(async {
                    let (c, conn) = match tokio_postgres::connect(&url, NoTls).await {
                        Ok(x) => x,
                        Err(e) => return Err(e.to_string()),
                    };
                    tokio::spawn(conn);
                    c.batch_execute(&format!(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '{ROLE}'; \
                         DROP ROLE IF EXISTS {ROLE};"
                    ))
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
                })
            })
            .join();
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(e)) => eprintln!("failed to restore the sync-off environment: {e}"),
                Err(e) => eprintln!("restore-sync-off thread failed: {e:?}"),
            }
        }
    }

    let (mut admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    admin
        .batch_execute(&format!(
            "DROP ROLE IF EXISTS {ROLE}; \
             CREATE ROLE {ROLE} LOGIN SUPERUSER PASSWORD '{PASS}'; \
             ALTER ROLE {ROLE} SET synchronous_commit = off;"
        ))
        .await
        .expect("create the synchronous-commit-off role (needs a superuser connection)");
    let _restore = RestoreSyncOff { url: url.clone() };

    let mut cfg: tokio_postgres::Config = url.parse().unwrap();
    cfg.user(ROLE).password(PASS);
    let (mut c, conn) = cfg
        .connect(NoTls)
        .await
        .expect("connect as the sync-off role");
    tokio::spawn(conn);
    let sync: String = c
        .query_one("SHOW synchronous_commit", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        sync, "off",
        "the role must inherit synchronous_commit = off for this test to mean anything"
    );

    let sp = space("sync-off");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut admin, "t", &sp, &s, None)
        .await
        .unwrap();
    let at: String = admin
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);

    // Phase 1: a stand-alone durable write commits only once its WAL is on
    // disk, even though the role turns synchronous commit off.
    let write: Program = from_yaml(&format!(
        "request_id: sync-1\nissued_at: \"{at}\"\ndurability: durable\nstatements:\n  - insert: {{into: work, rows: [{{key: k1}}]}}\n"
    ))
    .unwrap();
    let rr = fireweed_postgres::execute(&mut c, "t", &sp, &write)
        .await
        .unwrap();
    assert_eq!(rr.status, Status::Committed);
    assert!(rr.committed_at_least(fireweed_dsl::Durability::Durable));
    let (insert_pos, flush_after) = positions(&admin).await;
    assert!(
        lsn(&flush_after) >= lsn(&insert_pos),
        "the durable write reported durable with the tail unflushed: {flush_after} < {insert_pos}"
    );

    // Phase 2: the same holds for a batch whose pending program asks durable.
    let write2: Program = from_yaml(&format!(
        "request_id: sync-2\nissued_at: \"{at}\"\ndurability: durable\nstatements:\n  - insert: {{into: work, rows: [{{key: k2}}]}}\n"
    ))
    .unwrap();
    let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, &[write2])
        .await
        .unwrap();
    let rr2 = out.into_iter().next().unwrap().unwrap();
    assert_eq!(rr2.status, Status::Committed);
    assert!(rr2.committed_at_least(fireweed_dsl::Durability::Durable));
    let (insert_pos2, flush_after2) = positions(&admin).await;
    assert!(
        lsn(&flush_after2) >= lsn(&insert_pos2),
        "the durable batch reported durable with the tail unflushed: {flush_after2} < {insert_pos2}"
    );
}

/// Commits one `fire_and_forget` insert and waits for its WAL tail to be
/// observably unflushed, returning `(insert position, flush position, key)`.
/// A concurrent commit elsewhere can flush the tail first (the suite shares
/// the server), so each attempt uses a fresh request id and key and retries.
async fn unflushed_fire_and_forget(
    c: &mut tokio_postgres::Client,
    tenant: &str,
    space: &str,
    at: &str,
    tag: &str,
    key_prefix: &str,
) -> (String, String, String) {
    for attempt in 1..=8 {
        let key = format!("{key_prefix}-{attempt}");
        let p: Program = from_yaml(&format!(
            "request_id: {tag}-write-{attempt}\nissued_at: \"{at}\"\ndurability: fire_and_forget\nstatements:\n  - insert: {{into: work, rows: [{{key: {key}}}]}}\n"
        ))
        .unwrap();
        assert_eq!(
            fireweed_postgres::execute(c, tenant, space, &p)
                .await
                .unwrap()
                .status,
            Status::Committed
        );
        let (insert_pos, flush_before) = positions(c).await;
        if lsn(&flush_before) < lsn(&insert_pos) {
            return (insert_pos, flush_before, key);
        }
        // Something else flushed our tail (a concurrent test's synchronous
        // commit, or a checkpoint); try again with a fresh insert.
        eprintln!("attempt {attempt}: the tail already flushed ({flush_before}); retrying");
    }
    panic!(
        "no unflushed fire_and_forget tail could be observed; the server flushes too eagerly for this test"
    );
}

/// `(pg_current_wal_insert_lsn(), pg_current_wal_flush_lsn())`, as text.
async fn positions(c: &tokio_postgres::Client) -> (String, String) {
    let r = c
        .query_one(
            "SELECT pg_current_wal_insert_lsn()::text, pg_current_wal_flush_lsn()::text",
            &[],
        )
        .await
        .unwrap();
    (r.get(0), r.get(1))
}

/// An LSN ("0/1A2B3C4") as a comparable integer.
fn lsn(s: &str) -> u64 {
    let (h, l) = s.split_once('/').unwrap();
    (u64::from_str_radix(h, 16).unwrap() << 32) | u64::from_str_radix(l, 16).unwrap()
}

#[cfg(feature = "telemetry")]
mod telemetry;
