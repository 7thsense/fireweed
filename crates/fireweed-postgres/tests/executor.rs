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

/// An existing database keeps its installed catalog functions across releases,
/// so a fix to `fireweed.json_set` must be noticed by `apply_schema` instead
/// of skipped: the old body replaced an array parent with `{}` and could not
/// set through an array element. The installed body carries no revision tag of
/// this build, so the next `apply_schema` reinstalls the catalog, which fixes
/// `json_set` in place.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn catalog_upgrade_fixes_json_set() {
    // The catalog is rolled back below, so run away from the shared one.
    let pg = Pg::require();
    let url = pg.url;
    let admin = {
        let (c, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
        tokio::spawn(conn);
        c
    };
    let db = space("catalog-upgrade");
    admin
        .batch_execute(&format!("CREATE DATABASE \"{db}\""))
        .await
        .unwrap();
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    let (mut c, conn) = config.dbname(&db).connect(NoTls).await.unwrap();
    let conn = tokio::spawn(conn);
    let sp = space("upgrade");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();

    // Roll the install back to before the fix: the old body, no revision tag.
    c.batch_execute(
        r#"CREATE OR REPLACE FUNCTION fireweed.json_set(j jsonb, p text[], v jsonb) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE i int;
BEGIN
  j := coalesce(j, '{}'::jsonb);
  FOR i IN 1 .. coalesce(array_length(p, 1), 0) - 1 LOOP
    IF jsonb_typeof(j #> p[1:i]) IS DISTINCT FROM 'object' THEN
      j := jsonb_set(j, p[1:i], '{}'::jsonb, true);
    END IF;
  END LOOP;
  RETURN jsonb_set(j, p, v, true);
END $$;
"#,
    )
    .await
    .unwrap();

    // Applying the unchanged schema again must reinstall the catalog, not
    // skip it as ready.
    let applied = fireweed_postgres::apply_schema(&mut c, "t", &sp, &s, None)
        .await
        .unwrap();
    assert!(!applied.changed, "{applied:?}");

    let fixed: bool = c
        .query_one(
            "SELECT fireweed.json_set('{\"items\":[\"a\",\"b\"]}'::jsonb, ARRAY['items','0'], '\"g\"'::jsonb) = '{\"items\":[\"g\",\"b\"]}'::jsonb",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(fixed, "json_set must set through an array element");
    let appended: bool = c
        .query_one(
            "SELECT fireweed.json_append('{\"items\":[[\"a\"],[\"b\"]]}'::jsonb, ARRAY['items','0'], '\"z\"'::jsonb, NULL) = '{\"items\":[[\"a\",\"z\"],[\"b\"]]}'::jsonb",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(appended, "json_append must append inside an array element");

    drop(c);
    conn.await.unwrap().unwrap();
    admin
        .batch_execute(&format!("DROP DATABASE \"{db}\""))
        .await
        .unwrap();
}

/// A second `apply_schema` on a database whose catalog is already current must
/// not rewrite the catalog: every function row's `xmin` moves when
/// `CREATE OR REPLACE FUNCTION` reinstalls it, and queueing that DDL is exactly
/// what the readiness check exists to avoid (concurrent applies otherwise each
/// reinstall the whole catalog behind their ACCESS EXCLUSIVE locks).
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

    // The smallest xmin across the fireweed catalog's functions: reinstalling
    // any of them rewrites its row and moves this value.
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

/// An array index one past the end appends at the next index, like
/// `jsonb_set` with `create_missing`; every other unstoreable index refuses
/// instead of dropping the value or nesting it inside a placeholder.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn json_set_array_indices_beyond_the_end_are_refused_or_appended() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    let conn = tokio::spawn(conn);
    let s: Schema = from_yaml(SCHEMA).unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", &space("json-indices"), &s, None)
        .await
        .unwrap();

    // JSONB text output puts spaces after commas and colons; compare shape.
    async fn set(c: &tokio_postgres::Client, j: &str, p: Vec<&str>, v: &str) -> String {
        c.query_one(
            r#"SELECT regexp_replace(fireweed.json_set($1::text::jsonb, $2::text[], $3::text::jsonb)::text, '\s', '', 'g')"#,
            &[&j, &p, &v],
        )
        .await
        .unwrap()
        .get(0)
    }
    async fn append(c: &tokio_postgres::Client, j: &str, p: Vec<&str>, v: &str) -> String {
        c.query_one(
            r#"SELECT regexp_replace(fireweed.json_append($1::text::jsonb, $2::text[], $3::text::jsonb, NULL)::text, '\s', '', 'g')"#,
            &[&j, &p, &v],
        )
        .await
        .unwrap()
        .get(0)
    }
    async fn expect_set_err(c: &tokio_postgres::Client, j: &str, p: Vec<&str>, v: &str, msg: &str) {
        let e = c
            .query_one(
                "SELECT fireweed.json_set($1::text::jsonb, $2::text[], $3::text::jsonb)",
                &[&j, &p, &v],
            )
            .await
            .expect_err("an unstoreable index must raise");
        let d = e.as_db_error().expect("a server error");
        assert_eq!(d.code().code(), "22023", "{}", d.message());
        assert!(d.message().contains(msg), "{}", d.message());
    }
    async fn expect_append_err(
        c: &tokio_postgres::Client,
        j: &str,
        p: Vec<&str>,
        v: &str,
        msg: &str,
    ) {
        let e = c
            .query_one(
                "SELECT fireweed.json_append($1::text::jsonb, $2::text[], $3::text::jsonb, NULL)",
                &[&j, &p, &v],
            )
            .await
            .expect_err("an unstoreable index must raise");
        let d = e.as_db_error().expect("a server error");
        assert_eq!(d.code().code(), "22023", "{}", d.message());
        assert!(d.message().contains(msg), "{}", d.message());
    }

    let items = r#"{"items":["a","b"]}"#;
    // Indices run from 0 and replace in range.
    assert_eq!(
        set(&c, items, vec!["items", "0"], r#""g""#).await,
        r#"{"items":["g","b"]}"#
    );
    assert_eq!(
        set(&c, items, vec!["items", "1"], r#""g""#).await,
        r#"{"items":["a","g"]}"#
    );
    // One past the end appends at the next index, like jsonb_set(create_missing).
    assert_eq!(
        set(&c, items, vec!["items", "2"], r#""g""#).await,
        r#"{"items":["a","b","g"]}"#
    );
    assert_eq!(
        set(&c, r#"{"items":[]}"#, vec!["items", "0"], r#""g""#).await,
        r#"{"items":["g"]}"#
    );
    // Anything further out refuses instead of landing somewhere surprising.
    expect_set_err(&c, items, vec!["items", "3"], r#""g""#, "past the end").await;
    expect_set_err(&c, items, vec!["items", "9"], r#""g""#, "past the end").await;
    // Zero-below, non-integer, and malformed indices refuse too.
    for seg in ["-1", "x", "01", ""] {
        expect_set_err(
            &c,
            items,
            vec!["items", seg],
            r#""g""#,
            "not an array index",
        )
        .await;
    }
    // An intermediate at the length appends an object holding the value, the
    // same slot jsonb_set(create_missing) would append; past it, the path
    // refuses instead of appending a placeholder and losing the value below.
    assert_eq!(
        set(&c, items, vec!["items", "2", "x"], r#""g""#).await,
        r#"{"items":["a","b",{"x":"g"}]}"#
    );
    expect_set_err(&c, items, vec!["items", "3", "x"], r#""g""#, "past the end").await;
    // Scalar parents are still replaced with objects (conformance semantics).
    assert_eq!(
        set(&c, r#"{"v":5}"#, vec!["v", "w"], "1").await,
        r#"{"v":{"w":1}}"#
    );
    // json_append still appends onto the array a path addresses...
    assert_eq!(
        append(&c, r#"{"tags":["x"]}"#, vec!["tags"], r#""y""#).await,
        r#"{"tags":["x","y"]}"#
    );
    // ...and refuses a path past an array's end instead of nesting the value.
    expect_append_err(&c, items, vec!["items", "3"], r#""g""#, "past the end").await;

    drop(c);
    conn.await.unwrap().unwrap();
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

/// Restores the ALTER SYSTEM entry, even if reload or a test assertion fails.
struct RestoreWalWriterDelay {
    url: String,
    previous_override: Option<String>,
    /// The server's effective delay before the test raised it, as reported by
    /// `current_setting`: the file entry alone does not say what the server
    /// was running with.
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

/// Polls until the server's effective `wal_writer_delay` is `expected`:
/// `pg_reload_conf()` returns once the signal is delivered, but applying it
/// is asynchronous, so the restored value can lag the file entry.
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
        // A separate thread can drive cleanup while the test runtime unwinds.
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

        // An empty requestless claim can mutate rows but produces no WAL here.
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
    // The server setting is back to the value it had before the test ran; the
    // reload it depends on lands asynchronously, so poll for it.
    wait_for_wal_writer_delay(&admin, &previous_effective).await;
    assert_eq!(
        RestoreWalWriterDelay::override_value(&admin).await,
        previous_override
    );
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
    // The server setting is back to the value it had before the test ran; the
    // reload it depends on lands asynchronously, so poll for it.
    wait_for_wal_writer_delay(&admin, &previous_effective).await;
    assert_eq!(
        RestoreWalWriterDelay::override_value(&admin).await,
        previous_override
    );
}

/// A caller's search_path cannot replace the WAL emitter or the functions
/// that inspect and set synchronous_commit.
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

    /// Removes the test role and its grants when dropped, even on panic.
    /// The work runs on a fresh thread: this test's runtime is still active
    /// during unwind.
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

/// A caller's `search_path` cannot replace the equality that decides whether
/// a durable commit must raise `synchronous_commit` (API-008 §Durability): the
/// settings step compares with `OPERATOR(pg_catalog.=)`, so a schema earlier
/// in the path defining a lying `text =` operator cannot keep the commit from
/// waiting for the WAL flush. Same shape as the sync-off sibling above: raise
/// `wal_writer_delay` while running (restored even on panic) so an unflushed
/// tail survives the moment the commit returns unless the commit itself forced
/// the flush. The shadow lies only about `'off'`, so the executor's other
/// equality comparisons still behave.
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
        // Let the walwriter finish any cycle still scheduled under the old
        // delay, so its next wake-up is a full 10s away.
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        let at: String = admin
            .query_one("SELECT to_json(now()) #>> '{}'", &[])
            .await
            .unwrap()
            .get(0);

        // Phase 1: a stand-alone durable write commits only once its WAL is
        // on disk, even though the session turns syncing off and shadows `=`.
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

        // Phase 2: the same holds for a batch whose pending program asks durable.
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
    // The server setting is back to the value it had before the test ran; the
    // reload it depends on lands asynchronously, so poll for it.
    wait_for_wal_writer_delay(&admin, &previous_effective).await;
    assert_eq!(
        RestoreWalWriterDelay::override_value(&admin).await,
        previous_override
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

/// The revision a page reports advances only when a writer commits, never
/// while it is in flight. A writer that has taken a row version and bumped
/// the revision but not committed is invisible to a page; once it commits, the
/// next page reports a larger revision and the new row. (A sequence would
/// have shown the in-flight value, so page one and page two could have
/// reported the same revision over different rows.)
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
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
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
            "INSERT INTO \"{schema}\".q_jobs (key, state, priority, due_at, attempts, version, created_at, updated_at, f_rank)
             VALUES ('{key}', 'pending', 0, now(), 0, nextval('\"{schema}\".fw_versions'), now(), now(), {rank})"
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

    // A writer in flight: version taken, revision bumped, not committed.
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

/// A page reads its revision and every row range in one snapshot: the
/// transaction runs at REPEATABLE READ, where a plain program runs READ
/// COMMITTED. Observed from inside, with a statement that reports the level.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn page_reads_in_one_repeatable_read_snapshot() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    // Seen from the server: the level of the transaction the library opens
    // for a page, and for a program with none.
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
    // The page's statements run in the library's transaction; observe it
    // through a log of isolation levels the revision UPDATE trigger records.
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
    // A write and a page in one program: the page forces REPEATABLE READ.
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

/// The planner reads an ordered index scan with no sort for statements of
/// the shape the page executor emits, at a size where it could have chosen
/// otherwise: 20,000 rows, in every segment of the seek (rows after the key
/// among the non-null values, and the null rows). The statements here are
/// written by hand with literal values, and not the executor's own
/// parameterized text, and run under `enable_seqscan = off`, which the
/// executor's transaction also sets but which only discourages a sequential
/// scan. So this shows the planner can and does take the index in order for
/// that shape; it does not prove the plan of every statement the executor
/// emits, which the planner chooses (API-008 §Seek paging says so).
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
    // The statements the page executor emits, one per segment, under the
    // settings its transaction runs with.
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

/// A write open on a second connection while page one is read: when it rolls
/// back, no rows are lost and the revision is unchanged on the next page;
/// when it commits, the next page reports a different revision.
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
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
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

    // A real write held open on a second connection, then rolled back.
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

    // A raw open transaction rolled back: nothing it did is visible, and the
    // revision stays.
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
        "INSERT INTO \"{schema}\".q_jobs (key, state, priority, due_at, attempts, version, created_at, updated_at, f_rank)
         VALUES ('z', 'pending', 0, now(), 0, nextval('\"{schema}\".fw_versions'), now(), now(), 0);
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

    // A commit between the pages is detectable.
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

/// A database name no other run or test shares: process id and a counter.
fn unique_db(tag: &str) -> String {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("fw_{tag}_{}_{n}", std::process::id())
}

/// A database of its own for a test that runs `upgrade_revision`, which
/// converts every space of its database: no other test's fixture is in it.
/// Returns its name and connection config; [`drop_own_db`] removes it. The
/// name is unique to this run, so nothing else is ever dropped.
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

/// The revision moves once per committing transaction, and last: after every
/// program of a batch and after every request record it writes, so no page
/// of the transaction and no later program can read it moved. Observed
/// through row triggers that log the order of the updates.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn the_revision_moves_once_and_after_the_request_records() {
    let pg = Pg::require();
    let (mut c, conn) = tokio_postgres::connect(&pg.url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let sp = space("page-order");
    let s: Schema = from_yaml(
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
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
         CREATE TRIGGER fw_log AFTER INSERT ON \"{schema}\".q_jobs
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

    // One program, one request record: rows, record, then the revision.
    fireweed_postgres::execute(&mut c, "t", &sp, &write("one", 1))
        .await
        .unwrap();
    assert_eq!(log_order(&c, &log).await, ["rows", "request", "revision"]);

    // A batch of two writers and a page: the revision moves once, at the end.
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

    // A batch where one program fails after its statements: still one move.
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

    // Only rejected programs: no move at all.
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

/// A space made before the revision counter, under a runtime role granted its
/// tables one by one. Before the migration its first page and its first write
/// fail; `upgrade_revision` creates and seeds the counter and grants the role
/// `SELECT` and `UPDATE` on it (not `INSERT`), changes no schema version,
/// leaves rows and the counter as they are on a repeat, and from then on a
/// rejected program changes neither rows nor revision and a commit moves the
/// revision by one.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn upgrade_revision_serves_a_pre_counter_space_under_a_restricted_role() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "restricted").await;
    let (mut admin, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    // Reads the migration's effects without borrowing the owner's connection.
    let (obs, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let s: Schema = from_yaml(
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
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

    // Two pre-counter spaces with data: one met by a page, one by a write.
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
        // The old layout: no counter, and grants as the old build needed.
        admin
            .batch_execute(&format!(
                "DROP TABLE fws_{id}.fw_revision; \
                 GRANT USAGE ON SCHEMA fws_{id} TO {role}; \
                 GRANT SELECT, INSERT, UPDATE ON fws_{id}.fw_requests, fws_{id}.q_jobs TO {role}; \
                 GRANT USAGE ON SEQUENCE fws_{id}.q_jobs_id_seq, fws_{id}.fw_versions TO {role};"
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

    // Before the migration, a page and a write both fail.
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

    // The migration, as the owner, before traffic.
    let first = fireweed_postgres::upgrade_revision(&mut admin, &[role.as_str()])
        .await
        .unwrap();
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

    // Page first: the rows are as they were, at revision 0.
    let r = fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(r.results[0]["revision"].as_i64(), Some(0));
    // A rejection changes neither rows nor revision.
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
    // A commit moves it by one.
    fireweed_postgres::execute(&mut c, "t", &sp_page, &write(&at_page, "w1", 3))
        .await
        .unwrap();
    let r = fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["rows"].as_array().unwrap().len(), 3);
    assert_eq!(r.results[0]["revision"].as_i64(), Some(1));

    // Write first, on the other space: the commit is the first thing met.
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

    // A repeat preserves the counter and the grants, and creates nothing.
    let again = fireweed_postgres::upgrade_revision(&mut admin, &[role.as_str()])
        .await
        .unwrap();
    assert_eq!(again.created, 0, "{again:?}");
    assert_eq!(counter(format!("fws_{id_page}")).await, 1);
    assert_eq!(counter(format!("fws_{id_write}")).await, 1);
    let r = fireweed_postgres::execute(&mut c, "t", &sp_page, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["revision"].as_i64(), Some(1));

    // A role that is not there is refused, and nothing is changed.
    let nobody = fireweed_postgres::upgrade_revision(&mut admin, &["fw_no_such_role"]).await;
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

/// A space whose counter row is not visible (a pre-counter snapshot with no
/// seed): a page refuses, instead of reading row zero blindly, and a write
/// that would bump an absent counter fails and rolls back, leaving its rows
/// out. A fresh database refuses an unknown role like any other.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn an_unseeded_counter_refuses_pages_and_rolls_back_writes() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "unseeded").await;
    let (mut c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let s: Schema = from_yaml(
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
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
    // The bump finds no row to move: the write errors and rolls back.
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
        .query_one(&format!("SELECT count(*) FROM fws_{id}.q_jobs"), &[])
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
    // The migration seeds it again.
    fireweed_postgres::upgrade_revision(&mut c, &[])
        .await
        .unwrap();
    let r = fireweed_postgres::execute(&mut c, "t", &sp, &page)
        .await
        .unwrap();
    assert_eq!(r.results[0]["revision"].as_i64(), Some(0));

    // A fresh database has no catalog; an unknown role is still refused.
    let db = unique_db("fresh");
    c.batch_execute(&format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    let mut cfg = cfg.clone();
    cfg.dbname(&db);
    let (mut fresh, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let nobody = fireweed_postgres::upgrade_revision(&mut fresh, &["fw_no_such_role"]).await;
    assert!(
        matches!(nobody, Err(fireweed_dsl::Error::Invalid(_))),
        "{nobody:?}"
    );
    let none = fireweed_postgres::upgrade_revision(&mut fresh, &[])
        .await
        .unwrap();
    assert_eq!(none, Default::default());
    drop(fresh);
    c.batch_execute(&format!("DROP DATABASE {db}"))
        .await
        .unwrap();
    drop(c);
    drop_own_db(&pg.url, &db_name).await;
}

/// A write that commits between a page's revision read and its row read does
/// not tear the page: the page holds the rows and the revision of one
/// snapshot, and the next page shows the larger revision. The second
/// connection holds the table lock, so the row read waits after the revision
/// was read, and commits its update and its bump while the page waits.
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
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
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
    // B locks the rows' table, so the page's row read waits.
    let tx = b.transaction().await.unwrap();
    tx.batch_execute(&format!(
        "LOCK TABLE fws_{id}.q_jobs IN ACCESS EXCLUSIVE MODE"
    ))
    .await
    .unwrap();
    let p2 = page.clone();
    let sp2 = sp.clone();
    let reader = tokio::spawn(async move {
        let r = fireweed_postgres::execute(&mut a, "t", &sp2, &p2).await;
        (a, r)
    });
    // Wait until the page's own connection waits on the q_jobs relation lock, past
    // its revision read.
    let (obs, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    let mut blocked = false;
    for _ in 0..200 {
        let n: i64 = obs
            .query_one(
                &format!(
                    "SELECT count(*) FROM pg_locks WHERE pid = $1 AND NOT granted \
                     AND locktype = 'relation' AND relation = 'fws_{id}.q_jobs'::regclass"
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
        "UPDATE fws_{id}.q_jobs SET \"f_rank\" = \"f_rank\" + 10 WHERE \"f_rank\" = 1; \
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
    // Either the page retried and saw the write whole, or it saw none of it.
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

/// The updates the order triggers logged since the last call, in order.
async fn log_order(c: &Client, log: &str) -> Vec<String> {
    let rows = c
        .query(&format!("SELECT what FROM {log} ORDER BY seq"), &[])
        .await
        .unwrap();
    c.batch_execute(&format!("TRUNCATE {log}")).await.unwrap();
    rows.iter().map(|r| r.get::<_, String>(0)).collect()
}

/// A space whose counter is the space-wide one of a build before the
/// per-object counters (`fw_revision (k, n)`, one row): `upgrade_revision`
/// carries its value into every object's counter, so no revision a cursor
/// holds is reported again for a different state, and a page and a write
/// work on the new shape.
#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn upgrade_revision_carries_a_space_wide_counter_forward() {
    let pg = Pg::require();
    let (db_name, cfg) = own_db(&pg.url, "spacewide").await;
    let (mut c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let s: Schema = from_yaml(
        "version: 1\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\ntables:\n  members:\n    key: [email]\n    fields:\n      email: {type: text}\n",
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
    let up = fireweed_postgres::upgrade_revision(&mut c, &[])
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
    assert_eq!(got, [("jobs".into(), 7), ("members".into(), 7)]);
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
    let again = fireweed_postgres::upgrade_revision(&mut c, &[])
        .await
        .unwrap();
    assert_eq!(again.created, 0, "{again:?}");

    // A legacy writer that slips through after the swap runs the old
    // unqualified bump and its exactly-one-row check: it moves every counter
    // of the space, sees two rows, and rolls back, so no counter changes.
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
    tx.rollback().await.unwrap(); // the old writer's check fails: not exactly one row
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
