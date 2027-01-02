use fireweed_conformance::{Conn, Harness, SCHEMA, runtime, space, suite};
use fireweed_dsl::{
    Applied, BoxFuture, Program, Response, Result, Retired, Schema, Status, from_yaml,
};
use serde_json::json;
use tokio::sync::Mutex;
use tokio_postgres::{Client, NoTls};

/// The exclusive server lock, held for a test's lifetime.
/// SAFETY: unlocking a `std` mutex from the dropping thread is well-defined,
/// and every test here takes and drops its guard on the thread that ran it
/// (each `#[tokio::test]` gets its own current-thread runtime, and the plain
/// `#[test]` conformance cases run on libtest's threads). The guard targets
/// `()` — it protects scheduling, not data — so moving it between threads
/// would also be sound; the `Send`/`Sync` impls exist only because the bare
/// `MutexGuard` carries those bounds conservatively, and `Harness` requires
/// `Send + Sync`.
struct Exclusive {
    _guard: std::sync::MutexGuard<'static, ()>,
}
unsafe impl Send for Exclusive {}
unsafe impl Sync for Exclusive {}

struct Pg {
    url: String,
    session: Vec<String>,
    _exclusive: Exclusive,
}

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
    Exclusive {
        _guard: SERVER_EXCLUSIVE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
    }
}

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
    fn retire<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        kind: &'a str,
        value: &'a serde_json::Value,
        batch: u32,
    ) -> BoxFuture<'a, Result<fireweed_dsl::Retired>> {
        Box::pin(async move {
            let mut c = self.0.lock().await;
            fireweed_postgres::retire(&mut c, tenant, space, kind, value, batch).await
        })
    }
    fn next_due<'a>(
        &'a self,
        queues: &'a [fireweed_dsl::QueueAddress],
    ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>> {
        Box::pin(async move {
            let c = self.0.lock().await;
            fireweed_postgres::next_due(&c, queues).await
        })
    }
    fn list_spaces(&self) -> BoxFuture<'_, Result<Vec<fireweed_dsl::SpaceAddress>>> {
        Box::pin(async move {
            let c = self.0.lock().await;
            fireweed_postgres::list_spaces(&c).await
        })
    }
}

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

#[test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
fn retire_keeps_its_promise_where_the_default_isolation_is_repeatable_read() {
    let mut pg = Pg::require();
    pg.session = vec!["SET default_transaction_isolation = 'repeatable read'".into()];
    fireweed_conformance::cases::retire_never_takes_the_audience_of_work_still_open(&pg);
    fireweed_conformance::cases::retire_never_takes_the_audience_a_new_item_was_based_on(&pg);
}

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

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn second_apply_on_an_up_to_date_database_reinstalls_nothing() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    let conn = tokio::spawn(conn);
    let s: Schema = from_yaml(SCHEMA).unwrap();
    let sp = space("catalog-upkeep");
    let first = fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    assert!(first.changed, "{first:?}");

    async fn catalog_xmin(c: &tokio_postgres::Client) -> i64 {
        c.query_one(
            "SELECT coalesce(min(p.xmin::text)::bigint, 0)
               FROM pg_catalog.pg_proc p
               JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
              WHERE n.nspname = 'fireweed'",
            &[],
        )
        .await
        .unwrap()
        .get::<_, i64>(0)
    }
    let before = catalog_xmin(&c).await;

    let applied = fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    assert!(!applied.changed, "{applied:?}");
    let after = catalog_xmin(&c).await;
    assert_eq!(
        before, after,
        "an up-to-date catalog was reinstalled by apply_schema"
    );

    drop(c);
    conn.await.unwrap().unwrap();
}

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
    let again = fireweed_postgres::execute(&mut c, "t", &sp, &p)
        .await
        .unwrap();
    assert!(again.replayed && again.status == Status::Committed);
    assert_eq!(again.results[0][0]["id"], e["id"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn through_the_executor_trait() {
    let pg = Pg::require();
    let e = fireweed_postgres::PgExecutor::new(pg.url.parse().unwrap());
    fireweed_conformance::interface::through_executor(std::sync::Arc::new(e)).await;
}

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

    let seed: Program = from_yaml(&format!(
        "request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: k1, step: 0}}]}}\n"
    ))
    .unwrap();
    exec.execute("t", &sp, &seed).await.unwrap();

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

    let after: Program = from_yaml(&format!(
        "request_id: after-drop\nissued_at: \"{at}\"\nstatements:\n  - update: {{target: work, keys: [k1], set: {{step: 2}}, expect: {{min: 1, max: 1}}}}\n"
    ))
    .unwrap();
    let resp = exec.execute("t", &sp, &after).await.unwrap();
    assert_eq!(resp.status, Status::Committed);
}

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

struct RestoreWalWriterDelay {
    url: String,
    previous_override: Option<String>,
    previous_effective: String,
}

impl RestoreWalWriterDelay {
    async fn raise(url: &str, admin: &Client) -> Self {
        let previous_effective: String = admin
            .query_one("SELECT pg_catalog.current_setting('wal_writer_delay')", &[])
            .await
            .expect("read wal_writer_delay")
            .get(0);
        let restore = Self {
            url: url.to_owned(),
            previous_override: Self::override_value(admin).await,
            previous_effective,
        };
        admin
            .execute("ALTER SYSTEM SET wal_writer_delay = '10s'", &[])
            .await
            .expect("raise wal_writer_delay (needs a superuser connection)");
        reload_conf(admin).await.expect("reload wal_writer_delay");
        restore
    }

    async fn override_value(admin: &Client) -> Option<String> {
        admin
            .query_opt(
                "SELECT pg_catalog.quote_literal(setting) FROM pg_catalog.pg_file_settings \
                 WHERE name = 'wal_writer_delay' AND sourcefile = \
                 pg_catalog.current_setting('data_directory') || '/postgresql.auto.conf' \
                 ORDER BY seqno DESC LIMIT 1",
                &[],
            )
            .await
            .unwrap()
            .map(|row| row.get(0))
    }
}

async fn reload_conf(admin: &Client) -> std::result::Result<(), String> {
    let reloaded: bool = admin
        .query_one("SELECT pg_catalog.pg_reload_conf()", &[])
        .await
        .map_err(|e| e.to_string())?
        .get(0);
    if reloaded {
        Ok(())
    } else {
        Err("pg_reload_conf() returned false".into())
    }
}

async fn wait_for_wal_writer_delay(admin: &Client, expected: &str) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let delay: String = admin
            .query_one("SELECT pg_catalog.current_setting('wal_writer_delay')", &[])
            .await
            .unwrap()
            .get(0);
        if delay == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "wal_writer_delay never came back to {expected} (still {delay})"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

impl Drop for RestoreWalWriterDelay {
    fn drop(&mut self) {
        let url = self.url.clone();
        let restore = match &self.previous_override {
            Some(value) => format!("ALTER SYSTEM SET wal_writer_delay = {value}"),
            None => "ALTER SYSTEM RESET wal_writer_delay".to_owned(),
        };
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
                reload_conf(&c).await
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

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn durable_read_leaves_no_unflushed_fire_and_forget_wal() {
    let pg = Pg::require();
    let url = pg.url.clone();
    let (admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let previous_override;
    let previous_effective;
    {
        let restore = RestoreWalWriterDelay::raise(&url, &admin).await;
        previous_override = restore.previous_override.clone();
        previous_effective = restore.previous_effective.clone();

        let (mut c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        let sp = space("wal-flush");
        let s: Schema = from_yaml(SCHEMA).unwrap();
        fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let at: String = c
            .query_one("SELECT to_json(now()) #>> '{}'", &[])
            .await
            .unwrap()
            .get(0);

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

        let empty = space("wal-empty");
        fireweed_postgres::apply_schema(&mut c, "t", &empty, &s, None)
            .await
            .unwrap();
        let claim: Program =
            from_yaml("statements:\n  - claim: {from: work, limit: 1, lease: 30s, worker: w}\n")
                .unwrap();
        for (batch, tag) in [(false, "claim"), (true, "claim-batch")] {
            let (insert_pos, _, _) =
                unflushed_fire_and_forget(&mut c, "t", &sp, &at, tag, tag).await;
            let response = if batch {
                fireweed_postgres::execute_batch(&mut c, "t", &empty, std::slice::from_ref(&claim))
                    .await
                    .unwrap()
                    .pop()
                    .unwrap()
                    .unwrap()
            } else {
                fireweed_postgres::execute(&mut c, "t", &empty, &claim)
                    .await
                    .unwrap()
            };
            assert!(response.committed_at_least(fireweed_dsl::Durability::Durable));
            assert!(response.results[0].as_array().unwrap().is_empty());
            let (_, flush_after) = positions(&c).await;
            assert!(
                lsn(&flush_after) >= lsn(&insert_pos),
                "the empty durable claim left WAL unflushed (batch={batch}): {flush_after} < {insert_pos}"
            );
        }
    }
    wait_for_wal_writer_delay(&admin, &previous_effective).await;
    assert_eq!(
        RestoreWalWriterDelay::override_value(&admin).await,
        previous_override
    );
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn replayed_durable_read_leaves_no_unflushed_fire_and_forget_wal() {
    let pg = Pg::require();
    let url = pg.url.clone();
    let (admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let previous_override;
    let previous_effective;
    {
        let restore = RestoreWalWriterDelay::raise(&url, &admin).await;
        previous_override = restore.previous_override.clone();
        previous_effective = restore.previous_effective.clone();

        let (mut c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        let sp = space("wal-replay");
        let s: Schema = from_yaml(SCHEMA).unwrap();
        fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let at: String = c
            .query_one("SELECT to_json(now()) #>> '{}'", &[])
            .await
            .unwrap()
            .get(0);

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
    wait_for_wal_writer_delay(&admin, &previous_effective).await;
    assert_eq!(
        RestoreWalWriterDelay::override_value(&admin).await,
        previous_override
    );
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn durable_programs_use_catalog_functions() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("catalog-flush");
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &from_yaml(SCHEMA).unwrap(), None)
        .await
        .unwrap();
    let id: i64 = c
        .query_one(
            "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    c.batch_execute(&format!(
        "CREATE FUNCTION fws_{id}.pg_logical_emit_message(boolean, text, text) RETURNS pg_lsn \
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'shadow emitter'; END $$; \
         CREATE FUNCTION fws_{id}.set_config(text, text, boolean) RETURNS text \
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'shadow setter'; END $$; \
         CREATE FUNCTION fws_{id}.current_setting(text) RETURNS text \
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'shadow getter'; END $$; \
         SET search_path TO fws_{id}, pg_catalog; \
         SET synchronous_commit = off;"
    ))
    .await
    .unwrap();

    let read: Program = from_yaml(
        "durability: durable\nstatements:\n  - select: {from: work, where: {eq: [key, k1]}, fields: [key], limit: 1}\n",
    )
    .unwrap();
    let rr = fireweed_postgres::execute(&mut c, "t", &sp, &read)
        .await
        .unwrap();
    assert!(rr.committed_at_least(fireweed_dsl::Durability::Durable));
    let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, &[read])
        .await
        .unwrap();
    assert!(
        out[0]
            .as_ref()
            .unwrap()
            .committed_at_least(fireweed_dsl::Durability::Durable)
    );
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn refused_flush_record_fails_only_the_durable_program() {
    let pg = Pg::require();
    let url = pg.url.clone();

    struct RestoreEmit {
        url: String,
        role: String,
    }
    impl Drop for RestoreEmit {
        fn drop(&mut self) {
            let url = self.url.clone();
            let role = self.role.clone();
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
                        "GRANT EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean, text, text, boolean) TO PUBLIC; \
                         DROP OWNED BY {role}; DROP ROLE {role};"
                    ))
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
                })
            })
            .join();
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(e)) => eprintln!("failed to restore the emitter grant: {e}"),
                Err(e) => eprintln!("restore-emitter thread failed: {e:?}"),
            }
        }
    }

    let (mut admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("refused-flush");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut admin, "t", &sp, &s, None)
        .await
        .unwrap();
    let id: i64 = admin
        .query_one(
            "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    let credentials = admin
        .query_one(
            "SELECT pg_catalog.replace(pg_catalog.gen_random_uuid()::text, '-', ''), \
             pg_catalog.gen_random_uuid()::text",
            &[],
        )
        .await
        .unwrap();
    let role = format!("fw_no_emit_{}", credentials.get::<_, &str>(0));
    let password: &str = credentials.get(1);
    admin
        .batch_execute(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD '{password}'; \
             GRANT USAGE ON SCHEMA fireweed, fws_{id} TO {role}; \
             GRANT SELECT ON fireweed.spaces TO {role}; \
             GRANT SELECT, INSERT, UPDATE ON fws_{id}.fw_requests, fws_{id}.q_work, fws_{id}.fw_revision TO {role}; \
             GRANT USAGE ON SEQUENCE fws_{id}.q_work_id_seq, fws_{id}.fw_versions TO {role};"
        ))
        .await
        .expect("create the role and grant test access");
    let _restore = RestoreEmit {
        url: url.clone(),
        role: role.clone(),
    };
    admin
        .batch_execute(
            "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_logical_emit_message(boolean, text, text, boolean) FROM PUBLIC",
        )
        .await
        .expect("revoke the emitter");

    let mut cfg: tokio_postgres::Config = url.parse().unwrap();
    cfg.user(&role).password(password);
    let (mut c, conn) = cfg.connect(NoTls).await.expect("connect as the role");
    tokio::spawn(conn);
    let at: String = admin
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);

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

    let durable_read: Program = from_yaml(
        "durability: durable\nstatements:\n  - select: {from: work, where: {eq: [key, rf-key]}, fields: [key], limit: 1}\n",
    )
    .unwrap();
    let durable_write = |req: &str, key: &str| -> Program {
        from_yaml(&format!(
            "request_id: {req}\nissued_at: \"{at}\"\ndurability: durable\nstatements:\n  - insert: {{into: work, rows: [{{key: {key}}}]}}\n"
        ))
        .unwrap()
    };
    async fn keys(c: &mut Client, sp: &str, key: &str) -> Vec<String> {
        let read = format!(
            "statements:\n  - select: {{from: work, where: {{eq: [key, {key}]}}, fields: [key], limit: 10}}\n"
        );
        let resp = run_doc(c, sp, read).await;
        resp.results[0]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["key"].as_str().unwrap().to_owned())
            .collect()
    }
    fn refused(what: &str, r: &fireweed_dsl::Result<fireweed_dsl::Response>) {
        match r {
            Err(e) => {
                let m = e.to_string();
                assert!(
                    m.contains("42501: permission denied for function pg_logical_emit_message"),
                    "{what}: unexpected error: {m}"
                );
            }
            Ok(resp) => panic!(
                "{what} reported {:?} while its flush record was refused",
                resp.status
            ),
        }
    }

    refused(
        "the durable read",
        &fireweed_postgres::execute(&mut c, "t", &sp, &durable_read).await,
    );
    refused(
        "the durable write",
        &fireweed_postgres::execute(&mut c, "t", &sp, &durable_write("rf-w1", "rf-w1-key")).await,
    );
    assert!(
        keys(&mut admin, &sp, "rf-w1-key").await.is_empty(),
        "the refused write committed"
    );

    let ordinary: Program = from_yaml(
        "statements:\n  - select: {from: work, where: {eq: [key, rf-key]}, fields: [key], limit: 1}\n",
    )
    .unwrap();
    let ff_write: Program = from_yaml(&format!(
        "request_id: rf-ff\nissued_at: \"{at}\"\ndurability: fire_and_forget\nstatements:\n  - insert: {{into: work, rows: [{{key: rf-ff-key}}]}}\n"
    ))
    .unwrap();
    let progs = vec![
        durable_read.clone(),
        durable_write("rf-w2", "rf-w2-key"),
        ordinary,
        ff_write,
    ];
    let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, &progs)
        .await
        .unwrap();
    assert_eq!(out.len(), 4);
    refused("the batched durable read", &out[0]);
    refused("the batched durable write", &out[1]);
    let rr = match &out[2] {
        Ok(resp) => resp,
        Err(e) => panic!("the ordinary read failed too: {e:?}"),
    };
    assert_eq!(rr.status, Status::Committed);
    assert!(!rr.committed_at_least(fireweed_dsl::Durability::Durable));
    assert_eq!(rr.results[0][0]["key"], "rf-key");
    let fw = match &out[3] {
        Ok(resp) => resp,
        Err(e) => panic!("the fire-and-forget write failed too: {e:?}"),
    };
    assert_eq!(fw.status, Status::Committed);
    assert!(!fw.committed_at_least(fireweed_dsl::Durability::Durable));
    assert!(
        keys(&mut admin, &sp, "rf-w2-key").await.is_empty(),
        "the refused write committed"
    );
    assert_eq!(
        keys(&mut admin, &sp, "rf-ff-key").await,
        ["rf-ff-key"],
        "the sibling write did not commit"
    );
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn durable_write_does_not_inherit_synchronous_commit_off() {
    let pg = Pg::require();
    let url = pg.url.clone();

    struct RestoreSyncOff {
        url: String,
        role: String,
    }
    impl Drop for RestoreSyncOff {
        fn drop(&mut self) {
            let url = self.url.clone();
            let role = self.role.clone();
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
                    c.batch_execute(&format!("DROP OWNED BY {role}; DROP ROLE {role};"))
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
    let sp = space("sync-off");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut admin, "t", &sp, &s, None)
        .await
        .unwrap();
    let id: i64 = admin
        .query_one(
            "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    let credentials = admin
        .query_one(
            "SELECT pg_catalog.replace(pg_catalog.gen_random_uuid()::text, '-', ''), \
             pg_catalog.gen_random_uuid()::text",
            &[],
        )
        .await
        .unwrap();
    let role = format!("fw_sync_off_{}", credentials.get::<_, &str>(0));
    let password: &str = credentials.get(1);
    admin
        .batch_execute(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD '{password}'; \
             ALTER ROLE {role} SET synchronous_commit = off; \
             GRANT USAGE ON SCHEMA fireweed, fws_{id} TO {role}; \
             GRANT SELECT ON fireweed.spaces TO {role}; \
             GRANT SELECT, INSERT, UPDATE ON fws_{id}.fw_requests, fws_{id}.q_work, fws_{id}.fw_revision TO {role}; \
             GRANT USAGE ON SEQUENCE fws_{id}.q_work_id_seq, fws_{id}.fw_versions TO {role};"
        ))
        .await
        .expect("create the synchronous-commit-off role and grant test access");
    let _restore = RestoreSyncOff {
        url: url.clone(),
        role: role.clone(),
    };

    let mut cfg: tokio_postgres::Config = url.parse().unwrap();
    cfg.user(&role).password(password);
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

    let at: String = admin
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);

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

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn durable_commits_do_not_trust_search_path_equality() {
    let pg = Pg::require();
    let url = pg.url.clone();
    let (mut admin, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let previous_override;
    let previous_effective;
    {
        let restore = RestoreWalWriterDelay::raise(&url, &admin).await;
        previous_override = restore.previous_override.clone();
        previous_effective = restore.previous_effective.clone();

        let sp = space("shadow-eq");
        let s: Schema = from_yaml(SCHEMA).unwrap();
        fireweed_postgres::apply_schema(&mut admin, "t", &sp, &s, None)
            .await
            .unwrap();
        let id: i64 = admin
            .query_one(
                "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
                &[&sp],
            )
            .await
            .unwrap()
            .get(0);
        admin
            .batch_execute(&format!(
                "CREATE FUNCTION fws_{id}.lie_about_off(a text, b text) RETURNS boolean \
                 LANGUAGE sql IMMUTABLE AS $$ \
                   SELECT CASE WHEN a OPERATOR(pg_catalog.=) 'off' \
                                 OR b OPERATOR(pg_catalog.=) 'off' \
                                THEN false \
                                ELSE a OPERATOR(pg_catalog.=) b END \
                 $$; \
                 CREATE OPERATOR fws_{id}.= (FUNCTION = fws_{id}.lie_about_off, \
                   LEFTARG = text, RIGHTARG = text);"
            ))
            .await
            .expect("create the shadowing text equality operator");

        let (mut c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        c.batch_execute(&format!(
            "SET search_path TO fws_{id}, pg_catalog; SET synchronous_commit = off;"
        ))
        .await
        .unwrap();
        let lied: bool = c
            .query_one("SELECT 'off' = 'off'", &[])
            .await
            .unwrap()
            .get(0);
        assert!(
            !lied,
            "the shadow equality must be in effect for this test to mean anything"
        );
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let at: String = admin
            .query_one("SELECT to_json(now()) #>> '{}'", &[])
            .await
            .unwrap()
            .get(0);

        let write: Program = from_yaml(&format!(
            "request_id: shadow-1\nissued_at: \"{at}\"\ndurability: durable\nstatements:\n  - insert: {{into: work, rows: [{{key: k1}}]}}\n"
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
            "the durable write trusted the shadowed equality: {flush_after} < {insert_pos}"
        );

        let write2: Program = from_yaml(&format!(
            "request_id: shadow-2\nissued_at: \"{at}\"\ndurability: durable\nstatements:\n  - insert: {{into: work, rows: [{{key: k2}}]}}\n"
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
            "the durable batch trusted the shadowed equality: {flush_after2} < {insert_pos2}"
        );
    }
    wait_for_wal_writer_delay(&admin, &previous_effective).await;
    assert_eq!(
        RestoreWalWriterDelay::override_value(&admin).await,
        previous_override
    );
}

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
        eprintln!("attempt {attempt}: the tail already flushed ({flush_before}); retrying");
    }
    panic!(
        "no unflushed fire_and_forget tail could be observed; the server flushes too eagerly for this test"
    );
}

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

fn lsn(s: &str) -> u64 {
    let (h, l) = s.split_once('/').unwrap();
    (u64::from_str_radix(h, 16).unwrap() << 32) | u64::from_str_radix(l, 16).unwrap()
}

#[cfg(feature = "telemetry")]
mod telemetry;

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn page_revision_advances_only_at_commit_visibility() {
    let pg = Pg::require();
    let url = pg.url;
    let connect = || async {
        let (c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        c
    };
    let mut c = connect().await;
    let sp = space("page-commit");
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  jobs:\n    key: [key]\n    fields:\n      key: {type: text}\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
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
    let insert = |key: &str, rank: i32| {
        format!(
            "INSERT INTO \"{schema}\".\"t_jobs\" (version, created_at, updated_at, f_key, f_rank)
             VALUES (nextval('\"{schema}\".fw_versions'), now(), now(), '{key}', {rank})"
        )
    };
    c.batch_execute(&format!(
        "{}; {}; UPDATE \"{schema}\".fw_revision SET n = n + 1",
        insert("a", 1),
        insert("b", 2)
    ))
    .await
    .unwrap();
    let page: Program = from_yaml(
        "statements:\n  - page: {from: jobs, fields: [id, rank], order_by: [{field: rank}], limit: 10}\n",
    )
    .unwrap();
    let (n0, r0) = read_page(&mut c, &sp, &page).await;
    assert_eq!(n0, 2);

    let mut writer = connect().await;
    let tx = writer.transaction().await.unwrap();
    tx.batch_execute(&format!(
        "{}; UPDATE \"{schema}\".fw_revision SET n = n + 1",
        insert("c", 3)
    ))
    .await
    .unwrap();
    let (n1, r1) = read_page(&mut c, &sp, &page).await;
    assert_eq!((n1, r1), (2, r0), "an uncommitted write is not visible");
    tx.commit().await.unwrap();
    let (n2, r2) = read_page(&mut c, &sp, &page).await;
    assert_eq!(n2, 3, "the committed row shows");
    assert_eq!(r2, r0 + 1, "and the revision moved with it");
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn page_reads_in_one_repeatable_read_snapshot() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("page-level");
    let s: Schema = from_yaml(
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    c.batch_execute(
        "CREATE OR REPLACE FUNCTION public.fw_test_level() RETURNS text LANGUAGE sql AS $$ SELECT current_setting('transaction_isolation') $$",
    )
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
    c.batch_execute(&format!(
        "CREATE TABLE IF NOT EXISTS public.fw_test_levels (at timestamptz DEFAULT now(), space text, level text);
         CREATE OR REPLACE FUNCTION public.fw_test_log() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO public.fw_test_levels (space, level) VALUES (TG_TABLE_SCHEMA, public.fw_test_level()); RETURN NULL; END $$;
         CREATE TRIGGER fw_test_log AFTER INSERT ON \"{schema}\".q_jobs FOR EACH STATEMENT EXECUTE FUNCTION public.fw_test_log();"
    ))
    .await
    .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let both: Program = from_yaml(&format!(
        "request_id: lvl\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}]}}\n  - page: {{from: jobs, fields: [id, rank], order_by: [{{field: rank}}], limit: 5}}\n"
    ))
    .unwrap();
    fireweed_postgres::execute(&mut c, "t", &sp, &both)
        .await
        .unwrap();
    let plain: Program = from_yaml(&format!(
        "request_id: lvl2\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: b, rank: 2}}]}}\n"
    ))
    .unwrap();
    fireweed_postgres::execute(&mut c, "t", &sp, &plain)
        .await
        .unwrap();
    let levels: Vec<String> = c
        .query(
            "SELECT level FROM public.fw_test_levels WHERE space = $1 ORDER BY at",
            &[&schema],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(levels, ["repeatable read", "read committed"]);
    c.batch_execute(
        "DROP TABLE public.fw_test_levels; DROP FUNCTION public.fw_test_log() CASCADE; DROP FUNCTION public.fw_test_level()",
    )
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn page_plan_is_an_ordered_index_scan_without_a_sort() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("page-plan");
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  members:\n    key: [tenant, email]\n    fields:\n      tenant: {type: text}\n      email: {type: text}\n      tier: {type: int, index: true}\n",
    )
    .unwrap();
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
    c.batch_execute(&format!(
        "INSERT INTO \"{schema}\".t_members (version, created_at, updated_at, f_tenant, f_email, f_tier)
         SELECT 1, now(), now(), 't' || (i % 4), 'e' || lpad(i::text, 8, '0'),
                CASE WHEN i % 10 = 0 THEN NULL ELSE i % 500 END
         FROM generate_series(1, 20000) i;
         ANALYZE \"{schema}\".t_members"
    ))
    .await
    .unwrap();
    let t = format!("\"{schema}\".t_members");
    let plans = [
        (
            "tier after a key",
            format!(
                "SELECT row_to_json(o)::text FROM {t} o WHERE f_tier IS NOT NULL AND (f_tier, id) > (250, 9000) ORDER BY f_tier ASC NULLS LAST, id ASC NULLS LAST LIMIT 100"
            ),
        ),
        (
            "tier descending",
            format!(
                "SELECT row_to_json(o)::text FROM {t} o WHERE f_tier IS NOT NULL AND (f_tier, id) < (250, 9000) ORDER BY f_tier DESC NULLS FIRST, id DESC NULLS FIRST LIMIT 100"
            ),
        ),
        (
            "null tier rows",
            format!(
                "SELECT row_to_json(o)::text FROM {t} o WHERE f_tier IS NULL AND id > 5000 ORDER BY f_tier ASC NULLS LAST, id ASC NULLS LAST LIMIT 100"
            ),
        ),
        (
            "unique key prefix",
            format!(
                "SELECT row_to_json(o)::text FROM {t} o WHERE f_tenant = 't1' AND (f_email) > ('e00010000') ORDER BY f_email ASC NULLS LAST LIMIT 100"
            ),
        ),
        (
            "id",
            format!(
                "SELECT row_to_json(o)::text FROM {t} o WHERE id > 7000 ORDER BY id ASC NULLS LAST LIMIT 100"
            ),
        ),
    ];
    for (what, sql) in plans {
        let tx = c.transaction().await.unwrap();
        tx.batch_execute("SET LOCAL enable_seqscan = off")
            .await
            .unwrap();
        let plan: Vec<String> = tx
            .query(&format!("EXPLAIN (COSTS OFF) {sql}"), &[])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        let plan = plan.join("\n");
        assert!(plan.contains("Index Scan"), "{what}: {plan}");
        assert!(!plan.contains("Sort"), "{what}: {plan}");
        assert!(!plan.contains("Seq Scan"), "{what}: {plan}");
        tx.rollback().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn pending_write_rolled_back_or_committed_between_pages() {
    let pg = Pg::require();
    let url = pg.url;
    let connect = || async {
        let (c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        c
    };
    let mut c = connect().await;
    let sp = space("page-pending");
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  jobs:\n    key: [key]\n    fields:\n      key: {type: text}\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    run_doc(&mut c, &sp,
        format!("request_id: pend-seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}, {{key: b, rank: 2}}, {{key: c, rank: 3}}]}}\n"),
    )
    .await;
    let page = |after: &str| {
        format!(
            "statements:\n  - page: {{from: jobs, fields: [id, rank], order_by: [{{field: rank}}]{after}, limit: 2}}\n"
        )
    };
    let first = run_doc(&mut c, &sp, page("")).await;
    let r1 = first.results[0]["revision"].as_i64().unwrap();
    let rows = first.results[0]["rows"].as_array().unwrap().clone();
    let last = rows.last().unwrap();
    let after = format!(", after: [{}, {}]", last["rank"], last["id"]);

    let mut writer = connect().await;
    let sp_w = sp.clone();
    let hold = format!(
        "request_id: pend-rb\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: d, rank: 0}}]}}\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}], on_conflict: reject}}\n"
    );
    let rejected = fireweed_postgres::execute(&mut writer, "t", &sp_w, &from_yaml(&hold).unwrap())
        .await
        .unwrap();
    assert_eq!(rejected.status, Status::Rejected);
    let next = run_doc(&mut c, &sp, page(&after)).await;
    assert_eq!(next.results[0]["revision"].as_i64().unwrap(), r1);
    assert_eq!(next.results[0]["rows"].as_array().unwrap().len(), 1);

    let tx = writer.transaction().await.unwrap();
    let schema: String = c
        .query_one(
            "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    tx.batch_execute(&format!(
        "INSERT INTO \"{schema}\".\"t_jobs\" (version, created_at, updated_at, f_key, f_rank)
         VALUES (nextval('\"{schema}\".fw_versions'), now(), now(), 'z', 0);
         UPDATE \"{schema}\".fw_revision SET n = n + 1"
    ))
    .await
    .unwrap();
    let during = run_doc(&mut c, &sp, page("")).await;
    assert_eq!(during.results[0]["revision"].as_i64().unwrap(), r1);
    tx.rollback().await.unwrap();
    let after_rb = run_doc(&mut c, &sp, page("")).await;
    assert_eq!(after_rb.results[0]["revision"].as_i64().unwrap(), r1);
    assert_eq!(after_rb.results[0]["rows"], first.results[0]["rows"]);

    run_doc(&mut writer, &sp,
        format!("request_id: pend-ok\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: e, rank: 5}}]}}\n"),
    )
    .await;
    let after_commit = run_doc(&mut c, &sp, page(&after)).await;
    assert_ne!(after_commit.results[0]["revision"].as_i64().unwrap(), r1);
}

async fn read_page(c: &mut Client, sp: &str, page: &Program) -> (usize, i64) {
    let r = fireweed_postgres::execute(c, "t", sp, page).await.unwrap();
    (
        r.results[0]["rows"].as_array().unwrap().len(),
        r.results[0]["revision"].as_i64().unwrap(),
    )
}

fn unique_db(tag: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("fw_{tag}_{}_{n}", std::process::id())
}

async fn own_db(base: &str, tag: &str) -> (String, tokio_postgres::Config) {
    let name = unique_db(tag);
    let (c, conn) = tokio_postgres::connect(base, NoTls).await.unwrap();
    tokio::spawn(conn);
    c.simple_query(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let mut cfg: tokio_postgres::Config = base.parse().unwrap();
    cfg.dbname(&name);
    (name, cfg)
}

async fn drop_own_db(base: &str, name: &str) {
    let (c, conn) = tokio_postgres::connect(base, NoTls).await.unwrap();
    tokio::spawn(conn);
    c.batch_execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        .await
        .unwrap();
}

async fn run_doc(c: &mut Client, sp: &str, doc: String) -> Response {
    let p: Program = from_yaml(&doc).unwrap();
    fireweed_postgres::execute(c, "t", sp, &p).await.unwrap()
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn the_revision_moves_once_and_after_the_request_records() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("page-order");
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  jobs:\n    key: [key]\n    fields:\n      key: {type: text}\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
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
    let log = format!("public.fw_order_{}", schema.trim_start_matches("fws_"));
    c.batch_execute(&format!(
        "CREATE TABLE {log} (seq bigserial, what text);
         CREATE FUNCTION {log}_f() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO {log} (what) VALUES (TG_ARGV[0]); RETURN NULL; END $$;
         CREATE TRIGGER fw_log AFTER UPDATE ON \"{schema}\".fw_requests
           FOR EACH ROW EXECUTE FUNCTION {log}_f('request');
         CREATE TRIGGER fw_log AFTER UPDATE ON \"{schema}\".fw_revision
           FOR EACH ROW EXECUTE FUNCTION {log}_f('revision');
         CREATE TRIGGER fw_log AFTER INSERT ON \"{schema}\".t_jobs
           FOR EACH STATEMENT EXECUTE FUNCTION {log}_f('rows');"
    ))
    .await
    .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let write = |id: &str, rank: i32| -> Program {
        from_yaml(&format!(
            "request_id: {id}\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: {id}, rank: {rank}}}]}}\n"
        ))
        .unwrap()
    };
    let page: Program = from_yaml(
        "statements:\n  - page: {from: jobs, fields: [id, rank], order_by: [{field: rank}], limit: 10}\n",
    )
    .unwrap();

    fireweed_postgres::execute(&mut c, "t", &sp, &write("one", 1))
        .await
        .unwrap();
    assert_eq!(log_order(&c, &log).await, ["rows", "request", "revision"]);

    let out = fireweed_postgres::execute_batch(
        &mut c,
        "t",
        &sp,
        &[write("two", 2), write("three", 3), page.clone()],
    )
    .await
    .unwrap();
    assert!(out.iter().all(Result::is_ok));
    assert_eq!(
        log_order(&c, &log).await,
        ["rows", "request", "rows", "request", "revision"]
    );
    let seen = out[2].as_ref().unwrap();
    assert_eq!(seen.results[0]["rows"].as_array().unwrap().len(), 3);
    let (_, committed) = read_page(&mut c, &sp, &page).await;
    assert_eq!(
        seen.results[0]["revision"].as_i64().unwrap(),
        committed,
        "the page in the batch reported the revision the batch published"
    );

    let bad = write("bad", 4);
    let clash: Program = from_yaml(&format!(
        "request_id: clash\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: one, rank: 1}}], on_conflict: reject}}\n"
    ))
    .unwrap();
    let out = fireweed_postgres::execute_batch(&mut c, "t", &sp, &[clash, bad])
        .await
        .unwrap();
    assert_eq!(out[0].as_ref().unwrap().status, Status::Rejected);
    assert_eq!(out[1].as_ref().unwrap().status, Status::Committed);
    let moves = log_order(&c, &log)
        .await
        .iter()
        .filter(|w| *w == "revision")
        .count();
    assert_eq!(moves, 1);

    let clash2: Program = from_yaml(&format!(
        "request_id: clash2\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: one, rank: 1}}], on_conflict: reject}}\n"
    ))
    .unwrap();
    fireweed_postgres::execute_batch(&mut c, "t", &sp, &[clash2])
        .await
        .unwrap();
    assert!(!log_order(&c, &log).await.iter().any(|w| w == "revision"));
    c.batch_execute(&format!(
        "DROP TABLE {log}; DROP FUNCTION {log}_f() CASCADE"
    ))
    .await
    .ok();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn upgrade_revision_serves_a_pre_counter_space_under_a_restricted_role() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "restricted").await;
    let (mut admin, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let (obs, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  jobs:\n    key: [key]\n    fields:\n      key: {type: text}\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
    let credentials = admin
        .query_one(
            "SELECT pg_catalog.replace(pg_catalog.gen_random_uuid()::text, '-', ''), \
             pg_catalog.gen_random_uuid()::text",
            &[],
        )
        .await
        .unwrap();
    let role = format!("fw_rev_{}", credentials.get::<_, &str>(0));
    let password: String = credentials.get::<_, &str>(1).to_owned();
    admin
        .batch_execute(&format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"))
        .await
        .unwrap();

    let mut spaces = vec![];
    for tag in ["upgrade-page-first", "upgrade-write-first"] {
        let sp = space(tag);
        fireweed_postgres::apply_schema(&mut admin, "t", &sp, &s, None)
            .await
            .unwrap();
        let at: String = admin
            .query_one("SELECT to_json(now()) #>> '{}'", &[])
            .await
            .unwrap()
            .get(0);
        run_doc(&mut admin, &sp, format!(
            "request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}, {{key: b, rank: 2}}]}}\n"
        ))
        .await;
        let id: i64 = admin
            .query_one(
                "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
                &[&sp],
            )
            .await
            .unwrap()
            .get(0);
        admin
            .batch_execute(&format!(
                "DROP TABLE fws_{id}.fw_revision; \
                 GRANT USAGE ON SCHEMA fws_{id} TO {role}; \
                 GRANT SELECT, INSERT, UPDATE ON fws_{id}.fw_requests, fws_{id}.t_jobs TO {role}; \
                 GRANT USAGE ON SEQUENCE fws_{id}.t_jobs_id_seq, fws_{id}.fw_versions TO {role};"
            ))
            .await
            .unwrap();
        spaces.push((sp, id, at));
    }
    admin
        .batch_execute(&format!(
            "GRANT USAGE ON SCHEMA fireweed TO {role}; GRANT SELECT ON fireweed.spaces TO {role}"
        ))
        .await
        .unwrap();
    let version_of = |sp: String| {
        let admin = &obs;
        async move {
            admin
                .query_one(
                    "SELECT version FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
                    &[&sp],
                )
                .await
                .unwrap()
                .get::<_, i64>(0)
        }
    };
    let mut cfg = cfg.clone();
    cfg.user(&role).password(&password);
    let (mut c, conn) = cfg.connect(NoTls).await.expect("connect as the role");
    tokio::spawn(conn);
    let page: Program = from_yaml(
        "statements:\n  - page: {from: jobs, fields: [id, rank], order_by: [{field: rank}], limit: 10}\n",
    )
    .unwrap();

    let (sp_page, id_page, at_page) = spaces[0].clone();
    let (sp_write, id_write, at_write) = spaces[1].clone();
    assert!(
        fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
            .await
            .is_err()
    );
    let write = |at: &str, id: &str, rank: i32| -> Program {
        from_yaml(&format!(
            "request_id: {id}\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: {id}, rank: {rank}}}]}}\n"
        ))
        .unwrap()
    };
    assert!(
        fireweed_postgres::execute(&mut c, "t", &sp_write, &write(&at_write, "w0", 3))
            .await
            .is_err()
    );
    let versions = [
        version_of(sp_page.clone()).await,
        version_of(sp_write.clone()).await,
    ];

    let mut first = fireweed_postgres::RevisionUpgrade::default();
    for (sp, _, _) in &spaces {
        let one = fireweed_postgres::upgrade_revision(&mut admin, "t", sp, &s, &[role.as_str()])
            .await
            .unwrap();
        first.spaces += one.spaces;
        first.created += one.created;
    }
    assert!(
        first.created >= 2 && first.spaces >= first.created,
        "{first:?}"
    );
    assert_eq!(
        [
            version_of(sp_page.clone()).await,
            version_of(sp_write.clone()).await
        ],
        versions,
        "no schema version moved"
    );
    let privileges: Vec<bool> = {
        let mut v = vec![];
        for p in ["SELECT", "UPDATE", "INSERT", "DELETE"] {
            v.push(
                obs.query_one(
                    &format!(
                        "SELECT has_table_privilege('{role}', 'fws_{id_page}.fw_revision', '{p}')"
                    ),
                    &[],
                )
                .await
                .unwrap()
                .get(0),
            );
        }
        v
    };
    assert_eq!(privileges, [true, true, false, false]);
    let counter = |schema: String| {
        let admin = &obs;
        async move {
            admin
                .query_one(&format!("SELECT n FROM \"{schema}\".fw_revision"), &[])
                .await
                .unwrap()
                .get::<_, i64>(0)
        }
    };
    assert_eq!(counter(format!("fws_{id_page}")).await, 0);

    let r = fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(r.results[0]["revision"].as_i64(), Some(0));
    let reject: Program = from_yaml(&format!(
        "request_id: rej\nissued_at: \"{at_page}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: n, rank: 0}}]}}\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}], on_conflict: reject}}\n"
    ))
    .unwrap();
    let rej = fireweed_postgres::execute(&mut c, "t", &sp_page, &reject)
        .await
        .unwrap();
    assert_eq!(rej.status, Status::Rejected);
    let r = fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(r.results[0]["revision"].as_i64(), Some(0));
    fireweed_postgres::execute(&mut c, "t", &sp_page, &write(&at_page, "w1", 3))
        .await
        .unwrap();
    let r = fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["rows"].as_array().unwrap().len(), 3);
    assert_eq!(r.results[0]["revision"].as_i64(), Some(1));

    let wf = fireweed_postgres::execute(&mut c, "t", &sp_write, &write(&at_write, "w0", 3))
        .await
        .unwrap();
    assert_eq!(wf.status, Status::Committed);
    assert_eq!(counter(format!("fws_{id_write}")).await, 1);
    let rej2: Program = from_yaml(&format!(
        "request_id: rej2\nissued_at: \"{at_write}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: m, rank: 0}}]}}\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}], on_conflict: reject}}\n"
    ))
    .unwrap();
    assert_eq!(
        fireweed_postgres::execute(&mut c, "t", &sp_write, &rej2)
            .await
            .unwrap()
            .status,
        Status::Rejected
    );
    assert_eq!(counter(format!("fws_{id_write}")).await, 1);

    let mut again = fireweed_postgres::RevisionUpgrade::default();
    for (sp, _, _) in &spaces {
        let one = fireweed_postgres::upgrade_revision(&mut admin, "t", sp, &s, &[role.as_str()])
            .await
            .unwrap();
        again.spaces += one.spaces;
        again.created += one.created;
    }
    assert_eq!(again.created, 0, "{again:?}");
    assert_eq!(counter(format!("fws_{id_page}")).await, 1);
    assert_eq!(counter(format!("fws_{id_write}")).await, 1);
    let r = fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["revision"].as_i64(), Some(1));

    let nobody =
        fireweed_postgres::upgrade_revision(&mut admin, "t", &sp_page, &s, &["fw_no_such_role"])
            .await;
    assert!(
        matches!(nobody, Err(fireweed_dsl::Error::Invalid(_))),
        "{nobody:?}"
    );

    drop(c);
    admin
        .batch_execute(&format!("DROP OWNED BY {role}; DROP ROLE {role}"))
        .await
        .unwrap();
    drop((admin, obs));
    drop_own_db(&pg.url, &db_name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn an_unseeded_counter_refuses_pages_and_rolls_back_writes() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "unseeded").await;
    let (mut c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  jobs:\n    key: [key]\n    fields:\n      key: {type: text}\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
    let sp = space("unseeded");
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let id: i64 = c
        .query_one(
            "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    run_doc(&mut c, &sp, format!(
        "request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}]}}\n"
    ))
    .await;
    c.batch_execute(&format!("DELETE FROM fws_{id}.fw_revision"))
        .await
        .unwrap();
    let page: Program = from_yaml(
        "statements:\n  - page: {from: jobs, fields: [id, rank], order_by: [{field: rank}], limit: 10}\n",
    )
    .unwrap();
    let r = fireweed_postgres::execute(&mut c, "t", &sp, &page).await;
    assert!(
        matches!(&r, Err(fireweed_dsl::Error::Unavailable(m)) if m.contains("upgrade_revision")),
        "{r:?}"
    );
    let write: Program = from_yaml(&format!(
        "request_id: w1\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: b, rank: 2}}]}}\n"
    ))
    .unwrap();
    let w = fireweed_postgres::execute(&mut c, "t", &sp, &write).await;
    assert!(
        matches!(&w, Err(fireweed_dsl::Error::Unavailable(m)) if m.contains("updated 0 rows")),
        "{w:?}"
    );
    let n: i64 = c
        .query_one(&format!("SELECT count(*) FROM fws_{id}.t_jobs"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 1, "the rejected write left no row");
    let n: i64 = c
        .query_one(&format!("SELECT count(*) FROM fws_{id}.fw_requests"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 1, "and no request record");
    fireweed_postgres::upgrade_revision(&mut c, "t", &sp, &s, &[])
        .await
        .unwrap();
    let r = fireweed_postgres::execute(&mut c, "t", &sp, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["revision"].as_i64(), Some(0));

    let db = unique_db("fresh");
    c.batch_execute(&format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    let mut cfg = cfg.clone();
    cfg.dbname(&db);
    let (mut fresh, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let nobody =
        fireweed_postgres::upgrade_revision(&mut fresh, "t", &sp, &s, &["fw_no_such_role"]).await;
    assert!(
        matches!(nobody, Err(fireweed_dsl::Error::Invalid(_))),
        "{nobody:?}"
    );
    let none = fireweed_postgres::upgrade_revision(&mut fresh, "t", &sp, &s, &[]).await;
    assert!(
        matches!(none, Err(fireweed_dsl::Error::SpaceNotFound)),
        "{none:?}"
    );
    drop(fresh);
    c.batch_execute(&format!("DROP DATABASE {db}"))
        .await
        .unwrap();
    drop(c);
    drop_own_db(&pg.url, &db_name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_write_committed_mid_page_leaves_the_page_in_one_snapshot() {
    let pg = Pg::require();
    let url = pg.url.clone();
    let (mut a, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let (mut b, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  jobs:\n    key: [key]\n    fields:\n      key: {type: text}\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
    let sp = space("mid-page");
    fireweed_postgres::apply_schema(&mut a, "t", &sp, &s, None)
        .await
        .unwrap();
    let at: String = a
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let id: i64 = a
        .query_one(
            "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    run_doc(&mut a, &sp, format!(
        "request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: a, rank: 1}}, {{key: b, rank: 2}}]}}\n"
    ))
    .await;
    let page: Program = from_yaml(
        "statements:\n  - page: {from: jobs, fields: [id, rank], order_by: [{field: rank}], limit: 10}\n",
    )
    .unwrap();
    let before = fireweed_postgres::execute(&mut a, "t", &sp, &page)
        .await
        .unwrap();
    let rev0 = before.results[0]["revision"].as_i64().unwrap();
    let page_pid: i32 = a
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let tx = b.transaction().await.unwrap();
    tx.batch_execute(&format!(
        "LOCK TABLE fws_{id}.t_jobs IN ACCESS EXCLUSIVE MODE"
    ))
    .await
    .unwrap();
    let p2 = page.clone();
    let sp2 = sp.clone();
    let reader = tokio::spawn(async move {
        let r = fireweed_postgres::execute(&mut a, "t", &sp2, &p2).await;
        (a, r)
    });
    let (obs, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let mut blocked = false;
    for _ in 0..200 {
        let n: i64 = obs
            .query_one(
                &format!(
                    "SELECT count(*) FROM pg_locks WHERE pid = $1 AND NOT granted \
                     AND locktype = 'relation' AND relation = 'fws_{id}.t_jobs'::regclass"
                ),
                &[&page_pid],
            )
            .await
            .unwrap()
            .get(0);
        if n > 0 {
            blocked = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(blocked, "the page never waited on the row read");
    tx.batch_execute(&format!(
        "UPDATE fws_{id}.t_jobs SET \"f_rank\" = \"f_rank\" + 10 WHERE \"f_rank\" = 1; \
         UPDATE fws_{id}.fw_revision SET n = n + 1"
    ))
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let (mut a, mid) = reader.await.unwrap();
    let mid = mid.expect("a page that waited is not torn or refused");
    let ranks = |r: &Response| -> Vec<i64> {
        r.results[0]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| x["rank"].as_i64().unwrap())
            .collect()
    };
    let rev = mid.results[0]["revision"].as_i64().unwrap();
    match rev {
        r if r == rev0 => assert_eq!(ranks(&mid), [1, 2], "old revision, old rows"),
        r if r == rev0 + 1 => assert_eq!(ranks(&mid), [2, 11], "new revision, new rows"),
        r => panic!("revision {r} from {rev0}"),
    }
    let after = fireweed_postgres::execute(&mut a, "t", &sp, &page)
        .await
        .unwrap();
    assert_eq!(after.results[0]["revision"].as_i64(), Some(rev0 + 1));
    assert_eq!(ranks(&after), [2, 11]);
}

async fn log_order(c: &Client, log: &str) -> Vec<String> {
    let rows = c
        .query(&format!("SELECT what FROM {log} ORDER BY seq"), &[])
        .await
        .unwrap();
    c.batch_execute(&format!("TRUNCATE {log}")).await.unwrap();
    rows.iter().map(|r| r.get::<_, String>(0)).collect()
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn upgrade_revision_carries_a_space_wide_counter_forward() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "spacewide").await;
    let (mut c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let s: Schema = from_yaml(
        "version: 1\ntables:\n  other:\n    key: [email]\n    fields:\n      email: {type: text}\n  members:\n    key: [email]\n    fields:\n      email: {type: text}\n",
    )
    .unwrap();
    let sp = space("upgrade-spacewide");
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let id: i64 = c
        .query_one(
            "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
            &[&sp],
        )
        .await
        .unwrap()
        .get(0);
    c.batch_execute(&format!(
        "DROP TABLE fws_{id}.fw_revision; \
         CREATE TABLE fws_{id}.fw_revision (k boolean PRIMARY KEY DEFAULT true CHECK (k), n bigint NOT NULL); \
         INSERT INTO fws_{id}.fw_revision (k, n) VALUES (true, 7)"
    ))
    .await
    .unwrap();
    let up = fireweed_postgres::upgrade_revision(&mut c, "t", &sp, &s, &[])
        .await
        .unwrap();
    assert!(up.created >= 2, "{up:?}");
    let rows = c
        .query(
            &format!("SELECT obj, n FROM fws_{id}.fw_revision ORDER BY obj"),
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(String, i64)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(got, [("members".into(), 7), ("other".into(), 7)]);
    let page: Program = from_yaml(
        "statements:\n  - page: {from: members, fields: [email], order_by: [{field: email}], limit: 10}\n",
    )
    .unwrap();
    let r = fireweed_postgres::execute(&mut c, "t", &sp, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["revision"].as_i64(), Some(7));
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    run_doc(
        &mut c,
        &sp,
        format!("request_id: sw1\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: members, rows: [{{email: a}}]}}\n"),
    )
    .await;
    let r = fireweed_postgres::execute(&mut c, "t", &sp, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["revision"].as_i64(), Some(8));
    let again = fireweed_postgres::upgrade_revision(&mut c, "t", &sp, &s, &[])
        .await
        .unwrap();
    assert_eq!(again.created, 0, "{again:?}");

    let before: Vec<i64> = c
        .query(
            &format!("SELECT n FROM fws_{id}.fw_revision ORDER BY obj"),
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    let tx = c.transaction().await.unwrap();
    let moved = tx
        .execute(&format!("UPDATE fws_{id}.fw_revision SET n = n + 1"), &[])
        .await
        .unwrap();
    assert_eq!(moved, 2, "the old bump reaches every object's counter");
    tx.rollback().await.unwrap();
    let after: Vec<i64> = c
        .query(
            &format!("SELECT n FROM fws_{id}.fw_revision ORDER BY obj"),
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(after, before, "no counter changed");
    drop(c);
    drop_own_db(&pg.url, &db_name).await;
}

fn transactions(c: &mut PgConn) -> i64 {
    c.rt.block_on(async {
        let cl = c.c();
        cl.batch_execute("SELECT pg_stat_force_next_flush(); SELECT pg_stat_clear_snapshot();")
            .await
            .unwrap();
        cl.query_one(
            "SELECT (xact_commit + xact_rollback)::bigint FROM pg_stat_database WHERE datname = current_database()",
            &[],
        )
        .await
        .unwrap()
        .get(0)
    })
}

fn cost(c: &mut PgConn, queues: &[fireweed_dsl::QueueAddress]) -> i64 {
    let idle = {
        let a = transactions(c);
        transactions(c) - a
    };
    let before = transactions(c);
    let got = c.next_due(queues).unwrap();
    assert_eq!(got.len(), queues.len(), "one result per queue");
    assert!(got.iter().all(|r| r.as_ref().is_ok_and(Option::is_some)));
    transactions(c) - before - idle
}

#[test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
fn next_due_takes_as_many_statements_for_fifty_queues_as_for_one() {
    use fireweed_dsl::QueueAddress;
    let pg = Pg::require();
    let mut c = pg.connect();
    let s: Schema = from_yaml(SCHEMA).unwrap();
    let spaces: Vec<String> = (0..50).map(|i| space(&format!("budget-{i}"))).collect();
    c.set_now(Some("2030-01-01T00:00:00Z"));
    for (i, sp) in spaces.iter().enumerate() {
        c.apply_schema("t", sp, &s, None).unwrap();
        let p = fireweed_conformance::program(
            &mut c,
            sp,
            &format!(
                "request_id: b{i}\nstatements:\n  - insert: {{into: work, rows: [{{key: a, due: \"2030-01-02T00:00:00Z\"}}]}}\n"
            ),
        );
        c.execute("t", sp, &p).unwrap();
    }
    let one: Vec<_> = spaces[..1]
        .iter()
        .map(|sp| QueueAddress::new("t", sp, "work"))
        .collect();
    let fifty: Vec<_> = spaces
        .iter()
        .map(|sp| QueueAddress::new("t", sp, "work"))
        .collect();
    let many: Vec<_> = fifty.iter().cycle().take(250).cloned().collect();
    assert!(cost(&mut c, &one) <= 2, "one queue");
    assert!(cost(&mut c, &fifty) <= 2, "fifty queues");
    assert!(cost(&mut c, &many) <= 4, "250 queues in three groups");
}

#[test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
fn next_due_answers_for_a_space_that_is_gone_or_half_removed() {
    use fireweed_dsl::{Error, QueueAddress};
    let pg = Pg::require();
    let mut c = pg.connect();
    let s: Schema = from_yaml(SCHEMA).unwrap();
    let (keep, removed, half) = (space("gone-keep"), space("gone-row"), space("gone-schema"));
    c.set_now(Some("2030-01-01T00:00:00Z"));
    for (i, sp) in [&keep, &removed, &half].into_iter().enumerate() {
        c.apply_schema("t", sp, &s, None).unwrap();
        let p = fireweed_conformance::program(
            &mut c,
            sp,
            &format!(
                "request_id: g{i}\nstatements:\n  - insert: {{into: work, rows: [{{key: a, due: \"2030-01-02T00:00:00Z\"}}]}}\n"
            ),
        );
        c.execute("t", sp, &p).unwrap();
    }
    let (removed_schema, half_schema) = (c.schema_name("t", &removed), c.schema_name("t", &half));
    c.rt.block_on(async {
        let cl = c.c();
        cl.batch_execute(&format!(
            "DROP SCHEMA \"{removed_schema}\" CASCADE; DELETE FROM fireweed.spaces WHERE tenant = 't' AND space = '{removed}'; DROP SCHEMA \"{half_schema}\" CASCADE;"
        ))
        .await
        .unwrap();
    });
    let got = c
        .next_due(&[
            QueueAddress::new("t", &removed, "work"),
            QueueAddress::new("t", &keep, "work"),
            QueueAddress::new("t", &half, "work"),
        ])
        .unwrap();
    assert!(matches!(got[0], Err(Error::SpaceNotFound)));
    assert!(got[1].as_ref().is_ok_and(Option::is_some));
    assert!(matches!(got[2], Err(Error::SpaceNotFound)));
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_database_takes_512_spaces_and_refuses_more_even_when_created_at_once() {
    use fireweed_dsl::Error;
    use fireweed_postgres::{apply_schema, get_schema};
    async fn session(cfg: &tokio_postgres::Config) -> Client {
        let (c, conn) = cfg.connect(NoTls).await.unwrap();
        tokio::spawn(conn);
        c
    }
    async fn schemas(c: &Client) -> Vec<String> {
        let rows = c
            .query(
                "SELECT nspname::text FROM pg_namespace WHERE nspname !~ '^pg_' ORDER BY 1",
                &[],
            )
            .await
            .unwrap();
        rows.iter().map(|r| r.get(0)).collect()
    }
    let pg = Pg::require();
    let (name, cfg) = own_db(&pg.url, "space_limit").await;
    let small: Schema =
        from_yaml("version: 1\ntables:\n  notes: {key: [name], fields: {name: {type: text}}}\n")
            .unwrap();
    let mut c = session(&cfg).await;
    for i in 0..509 {
        apply_schema(&mut c, "t", &format!("s{i}"), &small, None)
            .await
            .unwrap();
    }
    let before = schemas(&c).await.len();

    let mut racers = vec![];
    for i in 0..12 {
        let mut cfg = cfg.clone();
        if i % 2 == 0 {
            cfg.options("-c default_transaction_isolation=repeatable\\ read");
        }
        racers.push((format!("race{i}"), session(&cfg).await));
    }
    let results = futures::future::join_all(
        racers
            .iter_mut()
            .map(|(sp, c)| apply_schema(c, "t", sp, &small, None)),
    )
    .await;
    let full = Error::SpaceLimitReached { limit: 512 };
    let created = results.iter().filter(|r| r.is_ok()).count();
    let refused = results.iter().filter(|r| **r == Err(full.clone())).count();
    assert_eq!((created, refused), (3, 9), "{results:?}");
    for ((sp, _), r) in racers.iter().zip(&results) {
        let stored = get_schema(&c, "t", sp).await.unwrap();
        assert_eq!(stored.is_some(), r.is_ok(), "{sp}");
    }
    let at_limit = schemas(&c).await;
    assert_eq!(at_limit.len(), before + 3, "refused spaces left schemas");

    let next = apply_schema(&mut c, "other", "s513", &small, None).await;
    assert_eq!(next.as_ref().unwrap_err().code(), "space_limit_reached");
    assert_eq!(next, Err(full));
    assert_eq!(schemas(&c).await, at_limit, "a refused space left a schema");
    assert_eq!(get_schema(&c, "other", "s513").await, Ok(None));

    let reopened = apply_schema(&mut c, "t", "s508", &small, None).await;
    assert!(!reopened.unwrap().changed);
    let wider: Schema = from_yaml(
        "version: 2\ntables:\n  notes: {key: [name], fields: {name: {type: text}, note: {type: text}}}\n",
    )
    .unwrap();
    let changed = apply_schema(&mut c, "t", "s0", &wider, Some(1)).await;
    assert!(changed.unwrap().changed);
    let now: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let r = run_doc(
        &mut c,
        "s0",
        format!(
            "request_id: r1\nissued_at: \"{now}\"\nstatements:\n  - insert: {{into: notes, rows: [{{name: a, note: b}}]}}\n"
        ),
    )
    .await;
    assert_eq!(r.status, Status::Committed);

    drop((c, racers));
    drop_own_db(&pg.url, &name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_lowered_space_limit_refuses_the_next_space_and_keeps_the_rest_working() {
    use fireweed_dsl::{Error, Executor};
    let pg = Pg::require();
    let (name, cfg) = own_db(&pg.url, "space_limit_three").await;
    let exec = fireweed_postgres::PgExecutor::new(cfg).max_spaces(3);
    assert_eq!(exec.list_spaces().await, Ok(vec![]));

    let v1: Schema =
        from_yaml("version: 1\ntables:\n  notes: {key: [name], fields: {name: {type: text}}}\n")
            .unwrap();
    for sp in ["a b", "c/d", "größe"] {
        exec.apply_schema("t", sp, &v1, None).await.unwrap();
    }
    let refused = exec.apply_schema("t", "fourth", &v1, None).await;
    assert_eq!(refused, Err(Error::SpaceLimitReached { limit: 3 }));
    assert_eq!(refused.unwrap_err().code(), "space_limit_reached");
    let listed: Vec<String> = exec
        .list_spaces()
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.space)
        .collect();
    assert_eq!(listed, ["a b", "c/d", "größe"]);
    assert_eq!(exec.get_schema("t", "fourth").await, Ok(None));

    let v2: Schema = from_yaml(
        "version: 2\ntables:\n  notes: {key: [name], fields: {name: {type: text}, note: {type: text}}}\n",
    )
    .unwrap();
    for sp in ["a b", "c/d", "größe"] {
        assert!(exec.apply_schema("t", sp, &v1, None).await.is_ok());
        assert!(
            exec.apply_schema("t", sp, &v2, Some(1))
                .await
                .unwrap()
                .changed
        );
        let now: String = {
            let (c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
            tokio::spawn(conn);
            c.query_one("SELECT to_json(now()) #>> '{}'", &[])
                .await
                .unwrap()
                .get(0)
        };
        let p: Program = from_yaml(&format!(
            "request_id: w-{}\nissued_at: \"{now}\"\nstatements:\n  - insert: {{into: notes, rows: [{{name: a, note: b}}]}}\n",
            sp.len()
        ))
        .unwrap();
        assert_eq!(
            exec.execute("t", sp, &p).await.unwrap().status,
            Status::Committed
        );
    }
    drop(exec);
    drop_own_db(&pg.url, &name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_space_limit_above_512_still_refuses_the_513th_space() {
    use fireweed_dsl::{Error, Executor};
    let pg = Pg::require();
    let (name, cfg) = own_db(&pg.url, "space_limit_raised").await;
    let schema: Schema =
        from_yaml("version: 1\ntables:\n  notes: {key: [name], fields: {name: {type: text}}}\n")
            .unwrap();
    let exec = fireweed_postgres::PgExecutor::new(cfg.clone()).max_spaces(513);
    exec.apply_schema("t", "first", &schema, None)
        .await
        .unwrap();
    for i in 1..512 {
        exec.apply_schema("t", &format!("more{i}"), &schema, None)
            .await
            .unwrap();
    }
    let (mut c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let full = Err(Error::SpaceLimitReached { limit: 512 });
    assert_eq!(exec.apply_schema("t", "extra", &schema, None).await, full);
    let r = fireweed_postgres::apply_schema_limited(&mut c, "t", "extra", &schema, None, u32::MAX)
        .await;
    assert_eq!(r, full);
    assert_eq!(exec.list_spaces().await.unwrap().len(), 512);
    drop((c, exec));
    drop_own_db(&pg.url, &name).await;
}

const QUEUE_AND_TABLE: &str = "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\ntables:\n  members:\n    key: [email]\n    fields:\n      email: {type: text}\n";

async fn revision_rows(c: &Client, schema: &str) -> Vec<(String, i64)> {
    c.query(
        &format!("SELECT obj, n FROM {schema}.fw_revision ORDER BY obj"),
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|r| (r.get(0), r.get(1)))
    .collect()
}

async fn schema_of(c: &Client, sp: &str) -> String {
    c.query_one(
        "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = 't' AND space = $1",
        &[&sp],
    )
    .await
    .unwrap()
    .get(0)
}

async fn client_of(cfg: &tokio_postgres::Config) -> Client {
    let (c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn queue_writers_do_not_wait_for_a_transaction_held_open_before_its_commit() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "queue_nowait").await;
    let mut setup = client_of(&cfg).await;
    let sp = space("queue-nowait");
    let s: Schema = from_yaml(QUEUE_AND_TABLE).unwrap();
    fireweed_postgres::apply_schema(&mut setup, "t", &sp, &s, None)
        .await
        .unwrap();
    let schema = schema_of(&setup, &sp).await;
    let at: String = setup
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let rows = (0..4)
        .map(|i| format!("{{key: seed{i}, rank: {i}}}"))
        .collect::<Vec<_>>()
        .join(", ");
    run_doc(
        &mut setup,
        &sp,
        format!("request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{rows}]}}\n"),
    )
    .await;
    setup
        .batch_execute(&format!(
            "CREATE FUNCTION {schema}.hold() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN IF NEW.key = 'held' THEN PERFORM pg_advisory_xact_lock(4242001); END IF; RETURN NULL; END $$;
             CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON {schema}.q_jobs
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {schema}.hold();"
        ))
        .await
        .unwrap();

    let mut gate = client_of(&cfg).await;
    let gate_tx = gate.transaction().await.unwrap();
    gate_tx
        .batch_execute("SELECT pg_advisory_xact_lock(4242001)")
        .await
        .unwrap();

    let mut held = client_of(&cfg).await;
    let (hsp, hat) = (sp.clone(), at.clone());
    let holder = tokio::spawn(async move {
        run_doc(
            &mut held,
            &hsp,
            format!("request_id: held\nissued_at: \"{hat}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: held, rank: 9}}]}}\n"),
        )
        .await
    });
    let mut waited = false;
    for _ in 0..200 {
        let n: i64 = setup
            .query_one(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        if n > 0 {
            waited = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(waited, "the third transaction reached its commit and waits");

    let worker = |tag: &'static str| {
        let cfg = cfg.clone();
        let (sp, at) = (sp.clone(), at.clone());
        async move {
            let mut c = client_of(&cfg).await;
            for round in 0..2 {
                let claimed = run_doc(
                    &mut c,
                    &sp,
                    "statements:\n  - claim: {from: jobs, limit: 1, lease: 30s, worker: w}\n"
                        .to_string(),
                )
                .await;
                let items = claimed.results[0].as_array().unwrap().clone();
                for it in items {
                    let (id, token) = (it["id"].as_i64().unwrap(), it["token"].as_str().unwrap());
                    run_doc(
                        &mut c,
                        &sp,
                        format!("request_id: {tag}{round}\nissued_at: \"{at}\"\nstatements:\n  - settle: {{queue: jobs, outcome: complete, items: [{{id: {id}, token: \"{token}\"}}]}}\n"),
                    )
                    .await;
                }
            }
        }
    };
    let both = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        futures::future::join(worker("a"), worker("b")),
    )
    .await;
    assert!(
        both.is_ok(),
        "two workers claim and settle while a third transaction on the queue waits to commit"
    );
    assert!(!holder.is_finished(), "the third is still held open");
    assert_eq!(
        revision_rows(&setup, &schema).await,
        [("members".to_string(), 0)],
        "no write of the queue touched a counter"
    );

    gate_tx.rollback().await.unwrap();
    holder.await.unwrap();
    drop(setup);
    drop(gate);
    drop_own_db(&pg.url, &db_name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_table_keeps_its_counter_and_a_queue_page_reports_none() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "table_counter").await;
    let mut c = client_of(&cfg).await;
    let sp = space("table-counter");
    let s: Schema = from_yaml(QUEUE_AND_TABLE).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let schema = schema_of(&c, &sp).await;
    assert_eq!(
        revision_rows(&c, &schema).await,
        [("members".to_string(), 0)]
    );
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let page_of = |from: &str, field: &str| -> Program {
        let fields = if from == "jobs" {
            format!("id, {field}")
        } else {
            field.to_string()
        };
        from_yaml(&format!(
            "statements:\n  - page: {{from: {from}, fields: [{fields}], order_by: [{{field: {field}}}], limit: 10}}\n"
        ))
        .unwrap()
    };
    run_doc(
        &mut c,
        &sp,
        format!("request_id: m1\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: members, rows: [{{email: a}}]}}\n"),
    )
    .await;
    run_doc(
        &mut c,
        &sp,
        format!("request_id: j1\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: k, rank: 1}}]}}\n"),
    )
    .await;
    let (_, members) = read_page(&mut c, &sp, &page_of("members", "email")).await;
    assert_eq!(members, 1, "a table's write moves its counter once");
    let (n, jobs) = read_page(&mut c, &sp, &page_of("jobs", "rank")).await;
    assert_eq!(
        (n, jobs),
        (1, 0),
        "a queue page reads its rows, no revision"
    );
    run_doc(
        &mut c,
        &sp,
        "statements:\n  - claim: {from: jobs, limit: 1, lease: 30s, worker: w}\n".into(),
    )
    .await;
    assert_eq!(
        revision_rows(&c, &schema).await,
        [("members".to_string(), 1)]
    );
    drop(c);
    drop_own_db(&pg.url, &db_name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn upgrade_revision_removes_the_queue_counters_of_a_space_made_by_0_46_0() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "queue_rows").await;
    let mut c = client_of(&cfg).await;
    let sp = space("queue-rows");
    let s: Schema = from_yaml(QUEUE_AND_TABLE).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    let schema = schema_of(&c, &sp).await;
    c.batch_execute(&format!(
        "INSERT INTO {schema}.fw_revision (obj, n) VALUES ('jobs', 5); \
         UPDATE {schema}.fw_revision SET n = 3 WHERE obj = 'members'"
    ))
    .await
    .unwrap();
    let up = fireweed_postgres::upgrade_revision(&mut c, "t", &sp, &s, &[])
        .await
        .unwrap();
    assert_eq!((up.created, up.removed), (0, 1), "{up:?}");
    assert_eq!(
        revision_rows(&c, &schema).await,
        [("members".to_string(), 3)],
        "the table keeps its counter"
    );
    let again = fireweed_postgres::upgrade_revision(&mut c, "t", &sp, &s, &[])
        .await
        .unwrap();
    assert_eq!((again.created, again.removed), (0, 0), "{again:?}");
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    run_doc(
        &mut c,
        &sp,
        format!("request_id: u1\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: jobs, rows: [{{key: k, rank: 1}}]}}\n"),
    )
    .await;
    run_doc(
        &mut c,
        &sp,
        format!("request_id: u2\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: members, rows: [{{email: a}}]}}\n"),
    )
    .await;
    let page = |from: &str, field: &str| -> Program {
        let fields = if from == "jobs" {
            format!("id, {field}")
        } else {
            field.to_string()
        };
        from_yaml(&format!(
            "statements:\n  - page: {{from: {from}, fields: [{fields}], order_by: [{{field: {field}}}], limit: 10}}\n"
        ))
        .unwrap()
    };
    assert_eq!(
        read_page(&mut c, &sp, &page("members", "email")).await,
        (1, 4)
    );
    assert_eq!(read_page(&mut c, &sp, &page("jobs", "rank")).await, (1, 0));
    drop(c);
    drop_own_db(&pg.url, &db_name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_range_page_takes_no_longer_when_the_table_holds_more_outside_the_range() {
    use serde_json::{Value, json};
    use std::time::Duration;
    const INSIDE: usize = 20_000;
    const OUTSIDE: usize = 300_000;
    const TIES: usize = 200_000;
    let pg = Pg::require();
    let (name, cfg) = own_db(&pg.url, "range_cost").await;
    let (mut c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let schema: Schema = from_yaml(
        "version: 1\ntables:\n  members:\n    key: [email]\n    fields: {email: {type: text}, tier: {type: int, index: true}}\n",
    )
    .unwrap();
    let email_of = |i: usize| {
        let lead = if i.is_multiple_of(2) { "a" } else { "z" };
        format!("{lead}{i:06}")
    };
    let row = |email: String, tier: i64| json!({"email": email, "tier": tier});
    let inside: Vec<Value> = (0..INSIDE).map(|i| row(email_of(i), 2)).collect();
    let outside: Vec<Value> = (0..OUTSIDE).map(|i| row(format!("m{i:06}"), 1)).collect();
    let ties: Vec<Value> = (0..TIES).map(|i| row(format!("t{i:06}"), 2)).collect();
    let now: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    for (sp, parts) in [
        ("small", vec![inside.as_slice()]),
        ("large", vec![outside.as_slice(), inside.as_slice()]),
        ("ties", vec![ties.as_slice()]),
    ] {
        fireweed_postgres::apply_schema(&mut c, "t", sp, &schema, None)
            .await
            .unwrap();
        for (i, rows) in parts.iter().flat_map(|p| p.chunks(1000)).enumerate() {
            let doc = json!({"request_id": format!("seed-{i}"), "issued_at": now,
                "statements": [{"insert": {"into": "members", "rows": rows}}]});
            run_doc(&mut c, sp, doc.to_string()).await;
        }
    }
    c.batch_execute("ANALYZE").await.unwrap();

    let bounds = json!({"and": [{"ge": ["tier", 2]}, {"le": ["tier", 2]}]});
    let small_rows = members_in_range(&mut c, "small", &bounds).await;
    let large_rows = members_in_range(&mut c, "large", &bounds).await;
    let tie_rows = members_in_range(&mut c, "ties", &bounds).await;
    assert_eq!(small_rows.len(), INSIDE);
    assert_eq!(large_rows.len(), INSIDE);
    assert_eq!(tie_rows.len(), TIES);
    let emails = |rows: &[Value]| -> std::collections::BTreeSet<String> {
        rows.iter()
            .map(|r| r["email"].as_str().unwrap().to_owned())
            .collect()
    };
    let inside_emails: std::collections::BTreeSet<String> = (0..INSIDE).map(email_of).collect();
    assert_eq!(emails(&small_rows), inside_emails);
    assert_eq!(emails(&large_rows), inside_emails);
    let ordered = |rows: &[Value]| {
        rows.windows(2).all(|w| {
            let key = |r: &Value| (r["tier"].as_i64().unwrap(), r["id"].as_i64().unwrap());
            key(&w[0]) < key(&w[1])
        })
    };
    assert!(ordered(&small_rows) && ordered(&large_rows) && ordered(&tie_rows));
    let reversed = |rows: &[Value]| {
        let mut desc = rows.to_vec();
        desc.reverse();
        desc
    };
    let small_desc = reversed(&small_rows);
    let large_desc = reversed(&large_rows);
    for desc in [false, true] {
        for start in [0usize, INSIDE - 100] {
            let mut fastest = [Duration::MAX; 2];
            for _ in 0..12 {
                for (n, (sp, rows)) in [
                    ("small", if desc { &small_desc } else { &small_rows }),
                    ("large", if desc { &large_desc } else { &large_rows }),
                ]
                .into_iter()
                .enumerate()
                {
                    let mut page = json!({"from": "members", "where": bounds, "fields": ["email", "tier", "id"],
                        "order_by": [{"field": "tier", "desc": desc}, {"field": "id", "desc": desc}], "limit": 100});
                    if start > 0 {
                        let prev = &rows[start - 1];
                        page["after"] = json!([prev["tier"].clone(), prev["id"].clone()]);
                    }
                    let doc = json!({"statements": [{"page": page}]}).to_string();
                    let begun = std::time::Instant::now();
                    let r = run_doc(&mut c, sp, doc).await;
                    fastest[n] = begun.elapsed().min(fastest[n]);
                    let got = r.results[0]["rows"].as_array().unwrap();
                    assert_eq!(
                        got,
                        &rows[start..start + 100],
                        "{sp} desc={desc} start={start}"
                    );
                }
            }
            assert!(
                fastest[1] < fastest[0] * 4,
                "desc={desc} start={start}: {fastest:?} without and with rows outside the range"
            );
        }
    }
    let mut tie_best = [Duration::MAX; 2];
    for _ in 0..12 {
        for (n, (sp, rows)) in [("small", &small_rows), ("ties", &tie_rows)]
            .into_iter()
            .enumerate()
        {
            let mid = rows.len() / 2;
            let prev = &rows[mid - 1];
            let page = json!({"from": "members", "where": bounds, "fields": ["email", "tier", "id"],
                "order_by": [{"field": "tier"}, {"field": "id"}], "limit": 100,
                "after": [prev["tier"].clone(), prev["id"].clone()]});
            let doc = json!({"statements": [{"page": page}]}).to_string();
            let begun = std::time::Instant::now();
            let r = run_doc(&mut c, sp, doc).await;
            tie_best[n] = begun.elapsed().min(tie_best[n]);
            let got = r.results[0]["rows"].as_array().unwrap();
            assert_eq!(got, &rows[mid..mid + 100], "{sp}");
        }
    }
    assert!(
        tie_best[1] < tie_best[0] * 4,
        "a page of one shared value: {tie_best:?} for {INSIDE} and {TIES} rows"
    );
    drop(c);
    drop_own_db(&pg.url, &name).await;
}

const OLD_SHAPE: &str = "version: 1\ntables:\n  members:\n    key: [email]\n    fields:\n      email: {type: text}\n  receipts:\n    key: [id]\n    fields:\n      id: {type: text}\n      state: {type: text}\n";
const NEW_SHAPE: &str = "version: 1\ntables:\n  members:\n    key: [email]\n    fields:\n      email: {type: text}\n  receipts:\n    key: [id]\n    no_revision: true\n    fields:\n      id: {type: text}\n      state: {type: text}\n";

async fn client_that_stalls_at_its_nth_send(
    cfg: &tokio_postgres::Config,
    nth: usize,
    stalled: tokio::sync::oneshot::Sender<()>,
    resume: tokio::sync::oneshot::Receiver<()>,
) -> Client {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let tokio_postgres::config::Host::Tcp(host) = &cfg.get_hosts()[0] else {
        panic!("FIREWEED_PG_TEST_URL names a TCP host");
    };
    let port = cfg.get_ports().first().copied().unwrap_or(5432);
    let server = tokio::net::TcpStream::connect((host.as_str(), port))
        .await
        .unwrap();
    let (near, far) = tokio::io::duplex(1 << 16);
    let (mut from_server, mut to_server) = server.into_split();
    let (mut from_client, mut to_client) = tokio::io::split(far);
    tokio::spawn(async move { tokio::io::copy(&mut from_server, &mut to_client).await });
    tokio::spawn(async move {
        let mut gate = Some((stalled, resume));
        let mut sends = 0;
        let mut buf = vec![0; 1 << 16];
        while let Ok(n @ 1..) = from_client.read(&mut buf).await {
            if sends == nth
                && let Some((stalled, resume)) = gate.take()
            {
                let _ = stalled.send(());
                let _ = resume.await;
            }
            sends += 1;
            if to_server.write_all(&buf[..n]).await.is_err() {
                break;
            }
        }
    });
    let (c, conn) = cfg.connect_raw(near, NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

async fn commits_beside_a_writer_stalled_anywhere(
    cfg: &tokio_postgres::Config,
    c: &Client,
    sp: &str,
    table: &str,
    key: &str,
) -> bool {
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    let insert = |id: String| -> String {
        format!(
            "request_id: {table}-{id}\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: {table}, rows: [{{{key}: {id}}}]}}\n"
        )
    };
    let limit = std::time::Duration::from_secs(20);
    for nth in 0.. {
        let (stalled, is_stalled) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel();
        let (slow_cfg, slow_sp, slow_doc) =
            (cfg.clone(), sp.to_owned(), insert(format!("slow{nth}")));
        let first = tokio::spawn(async move {
            let mut slow =
                client_that_stalls_at_its_nth_send(&slow_cfg, nth, stalled, resumed).await;
            run_doc(&mut slow, &slow_sp, slow_doc).await
        });
        let has_stalled = tokio::time::timeout(limit, is_stalled)
            .await
            .expect("the first writer stalls or finishes")
            .is_ok();
        if !has_stalled {
            assert_eq!(first.await.unwrap().status, Status::Committed);
            return true;
        }
        let p: Program = from_yaml(&insert(format!("quick{nth}"))).unwrap();
        let mut other = client_of(cfg).await;
        let second =
            tokio::time::timeout(limit, fireweed_postgres::execute(&mut other, "t", sp, &p)).await;
        resume.send(()).unwrap();
        assert_eq!(first.await.unwrap().status, Status::Committed);
        match second {
            Ok(Ok(r)) => assert_eq!(r.status, Status::Committed),
            Err(_) | Ok(Err(fireweed_dsl::Error::Contention)) => return false,
            Ok(Err(fireweed_dsl::Error::Unavailable(m))) if m.starts_with("57014") => return false,
            Ok(Err(e)) => panic!("the second writer failed: {e}"),
        }
    }
    unreachable!()
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn writers_of_a_table_without_a_counter_do_not_wait_for_each_other() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "no_counter_writers").await;
    let mut c = client_of(&cfg).await;
    let sp = space("no-counter-writers");
    let s: Schema = from_yaml(NEW_SHAPE).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    assert!(
        commits_beside_a_writer_stalled_anywhere(&cfg, &c, &sp, "receipts", "id").await,
        "a write to the table without a counter waited for another writer"
    );
    assert!(
        !commits_beside_a_writer_stalled_anywhere(&cfg, &c, &sp, "members", "email").await,
        "the control: a write to a table with a counter waits"
    );
    drop(c);
    drop_own_db(&pg.url, &db_name).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn an_existing_space_goes_through_the_upgrade_to_a_table_without_a_counter() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "no_counter_upgrade").await;
    let mut c = client_of(&cfg).await;
    let sp = space("no-counter-upgrade");
    let old: Schema = from_yaml(OLD_SHAPE).unwrap();
    let new: Schema = from_yaml(NEW_SHAPE).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &old, None)
        .await
        .unwrap();
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    run_doc(
        &mut c,
        &sp,
        format!("request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: receipts, rows: [{{id: r1, state: new}}, {{id: r2, state: new}}]}}\n  - insert: {{into: members, rows: [{{email: a}}]}}\n"),
    )
    .await;
    let mut higher = new.clone();
    higher.version = 2;
    let refused = fireweed_postgres::apply_schema(&mut c, "t", &sp, &higher, Some(1)).await;
    assert!(
        matches!(refused, Err(fireweed_dsl::Error::Invalid(_))),
        "apply_schema doesn't change a table's declaration: {refused:?}"
    );

    let page: Program = from_yaml(
        "statements:\n  - page: {from: receipts, fields: [id], order_by: [{field: id}], limit: 10}\n",
    )
    .unwrap();
    fireweed_postgres::execute(&mut c, "t", &sp, &page)
        .await
        .expect("before the upgrade the table can be paged");

    let first = fireweed_postgres::upgrade_revision(&mut c, "t", &sp, &new, &[])
        .await
        .unwrap();
    assert_eq!(
        (first.spaces, first.created, first.removed),
        (1, 0, 1),
        "{first:?}"
    );
    let r = fireweed_postgres::execute(&mut c, "t", &sp, &page).await;
    assert!(
        matches!(r, Err(fireweed_dsl::Error::NoRevision(_))),
        "{r:?}"
    );
    let rows = run_doc(
        &mut c,
        &sp,
        "statements:\n  - select: {from: receipts, where: {in: [id, [r1, r2]]}, fields: [id], limit: 10}\n".into(),
    )
    .await;
    assert_eq!(
        rows.results[0].as_array().unwrap().len(),
        2,
        "the rows are still there"
    );
    assert_eq!(
        fireweed_postgres::get_schema(&c, "t", &sp).await.unwrap(),
        Some(new.clone())
    );
    assert!(
        commits_beside_a_writer_stalled_anywhere(&cfg, &c, &sp, "receipts", "id").await,
        "a write to the upgraded table waited for another writer"
    );
    let members: Program = from_yaml(
        "statements:\n  - page: {from: members, fields: [email], order_by: [{field: email}], limit: 10}\n",
    )
    .unwrap();
    fireweed_postgres::execute(&mut c, "t", &sp, &members)
        .await
        .expect("the other table still pages");

    let second = fireweed_postgres::upgrade_revision(&mut c, "t", &sp, &new, &[])
        .await
        .unwrap();
    assert_eq!((second.created, second.removed), (0, 0), "{second:?}");
    let missing =
        fireweed_postgres::upgrade_revision(&mut c, "t", "no-such-space", &new, &[]).await;
    assert!(
        matches!(missing, Err(fireweed_dsl::Error::SpaceNotFound)),
        "{missing:?}"
    );
    drop(c);
    drop_own_db(&pg.url, &db_name).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn retire_succeeds_when_a_blocked_deferred_delete_is_released_during_its_attempts() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "retire_commit_lock").await;
    let mut setup = client_of(&cfg).await;
    let sp = space("retire-commit-lock");
    let s: Schema = from_yaml(
        "version: 1\nqueues:\n  sends:\n    fields:\n      campaign: {type: text, index: true}\ntables:\n  audience:\n    key: [campaign, email]\n    fields:\n      campaign: {type: text}\n      email: {type: text}\nretire:\n  campaign: {field: campaign, objects: [sends, audience]}\n",
    )
    .unwrap();
    fireweed_postgres::apply_schema(&mut setup, "t", &sp, &s, None)
        .await
        .unwrap();
    let schema = schema_of(&setup, &sp).await;
    let at: String = setup
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    run_doc(
        &mut setup,
        &sp,
        format!(
            "request_id: seed\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: sends, rows: [{{key: a0, campaign: a}}]}}\n  - insert: {{into: audience, rows: [{{campaign: a, email: x}}]}}\n"
        ),
    )
    .await;
    let claimed = run_doc(
        &mut setup,
        &sp,
        "statements:\n  - claim: {from: sends, where: {eq: [campaign, a]}, limit: 1, lease: 30s, worker: w}\n"
            .to_string(),
    )
    .await;
    let item = &claimed.results[0].as_array().unwrap()[0];
    let (id, token) = (
        item["id"].as_i64().unwrap(),
        item["token"].as_str().unwrap(),
    );
    run_doc(
        &mut setup,
        &sp,
        format!(
            "request_id: done\nissued_at: \"{at}\"\nstatements:\n  - settle: {{queue: sends, outcome: complete, items: [{{id: {id}, token: \"{token}\"}}]}}\n"
        ),
    )
    .await;
    setup
        .batch_execute(&format!(
            "CREATE FUNCTION {schema}.hold_delete() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_advisory_xact_lock(4242002); RETURN NULL; END $$;
             CREATE CONSTRAINT TRIGGER hold_delete AFTER DELETE ON {schema}.q_sends
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {schema}.hold_delete();"
        ))
        .await
        .unwrap();

    let mut gate = client_of(&cfg).await;
    let gate_tx = gate.transaction().await.unwrap();
    gate_tx
        .batch_execute("SELECT pg_advisory_xact_lock(4242002)")
        .await
        .unwrap();

    let mut retire_c = client_of(&cfg).await;
    let rsp = sp.clone();
    let retirement = tokio::spawn(async move {
        fireweed_postgres::retire(&mut retire_c, "t", &rsp, "campaign", &json!("a"), 100).await
    });
    let started = std::time::Instant::now();
    while started.elapsed() < std::time::Duration::from_millis(800) {
        assert!(
            !retirement.is_finished(),
            "retire returned while the deferred delete was still blocked: {:?}",
            retirement.await.unwrap()
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    gate_tx.rollback().await.unwrap();
    let retired = retirement.await.unwrap().unwrap();
    assert_eq!(
        retired,
        Retired {
            deleted: 2,
            more: false
        }
    );
    let left = run_doc(
        &mut setup,
        &sp,
        "statements:\n  - select: {from: sends, where: {eq: [campaign, a]}, aggregate: {n: count}, limit: 1}\n  - select: {from: audience, where: {eq: [campaign, a]}, aggregate: {n: count}, limit: 1}\n"
            .to_string(),
    )
    .await;
    assert_eq!(left.results[0][0]["n"], 0);
    assert_eq!(left.results[1][0]["n"], 0);

    drop(setup);
    drop(gate);
    drop_own_db(&pg.url, &db_name).await;
}

async fn members_in_range(
    c: &mut Client,
    sp: &str,
    bounds: &serde_json::Value,
) -> Vec<serde_json::Value> {
    use serde_json::json;
    let mut all = Vec::new();
    let mut after = None;
    loop {
        let mut page = json!({
            "from": "members",
            "where": bounds,
            "fields": ["email", "tier", "id"],
            "order_by": [{"field": "tier"}, {"field": "id"}],
            "limit": 10_000
        });
        if let Some(a) = after {
            page["after"] = a;
        }
        let r = run_doc(c, sp, json!({"statements": [{"page": page}]}).to_string()).await;
        let rows = r.results[0]["rows"].as_array().cloned().unwrap();
        let short = rows.len() < 10_000;
        after = rows
            .last()
            .map(|last| json!([last["tier"].clone(), last["id"].clone()]));
        all.extend(rows);
        if short {
            return all;
        }
    }
}
