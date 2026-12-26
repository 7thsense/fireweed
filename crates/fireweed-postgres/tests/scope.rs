use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use fireweed_conformance::lists::{add, changed, commit, item, lock, run};
use fireweed_conformance::scope::{
    count_run, counted, finished_run, insert, keys, new_space, next_send, numbered, open, options,
    retire_run,
};
use fireweed_conformance::{TENANT, lists, scope, space};
use fireweed_dsl::{Error, Executor, Opened, Retired, Scope, ScopeOptions, ScopeSupport};
use fireweed_postgres::{PgExecutor, scope_sql};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, NoTls};

fn url() -> String {
    std::env::var("FIREWEED_PG_TEST_URL")
        .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests")
}

fn executor() -> PgExecutor {
    PgExecutor::new(url().parse().unwrap())
}

async fn client() -> Client {
    let (c, conn) = tokio_postgres::connect(&url(), NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

async fn host_table(c: &Client) -> String {
    let name = space("host").replace('-', "_");
    c.batch_execute(&format!(
        "CREATE TABLE {name} (id text PRIMARY KEY, n int NOT NULL)"
    ))
    .await
    .unwrap();
    name
}

async fn host_rows(c: &Client, table: &str) -> Vec<(String, i32)> {
    c.query(&format!("SELECT id, n FROM {table} ORDER BY id"), &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect()
}

async fn work(s: &mut dyn Scope, table: &str, key: &str) {
    s.execute(&insert(key)).await.unwrap();
    let n = scope_sql(s)
        .unwrap()
        .execute_typed(
            &format!("INSERT INTO {table} VALUES ($1, 1)"),
            &[(&key, Type::TEXT)],
        )
        .await
        .unwrap();
    assert_eq!(n, 1);
}

const COMMIT: &[u8] = b"COMMIT\0";
const SPLITS_EVERY_COMMIT: usize = COMMIT.len() - 2;
const PASS: u8 = 0;
const LOSE_THE_COMMIT: u8 = 1;
const LOSE_THE_ANSWER: u8 = 2;
const HOLD_THE_COMMIT: u8 = 3;

#[derive(Default)]
struct Line {
    mode: AtomicU8,
    held: Notify,
    released: Notify,
}

struct Wire(Arc<Line>);

impl Wire {
    async fn new() -> (Wire, PgExecutor) {
        let mut config: tokio_postgres::Config = url().parse().unwrap();
        let tokio_postgres::config::Host::Tcp(host) = config.get_hosts()[0].clone() else {
            panic!("the test server is reached over TCP");
        };
        let server = (host, config.get_ports().first().copied().unwrap_or(5432));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut through = tokio_postgres::Config::new();
        through.host("127.0.0.1").port(port);
        if let Some(user) = config.get_user() {
            through.user(user);
        }
        if let Some(password) = config.get_password() {
            through.password(password);
        }
        if let Some(name) = config.get_dbname() {
            through.dbname(name);
        }
        config = through;
        let line = Arc::new(Line::default());
        let shared = line.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect((server.0.as_str(), server.1))
                    .await
                    .unwrap();
                tokio::spawn(relay(client, server, shared.clone()));
            }
        });
        (Wire(line), PgExecutor::new(config))
    }

    fn cut(&self, mode: u8) {
        self.0.mode.store(mode, Ordering::SeqCst);
    }
}

async fn relay(client: TcpStream, server: TcpStream, line: Arc<Line>) {
    server.set_nodelay(true).unwrap();
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let answers = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
    });
    let mut buf = [0; SPLITS_EVERY_COMMIT];
    let mut recent = Vec::new();
    let (cut, last) = loop {
        let Ok(n @ 1..) = from_client.read(&mut buf).await else {
            return;
        };
        recent.extend_from_slice(&buf[..n]);
        let found = recent.windows(COMMIT.len()).any(|w| w == COMMIT);
        recent.drain(..recent.len().saturating_sub(COMMIT.len() - 1));
        if found {
            match line.mode.swap(PASS, Ordering::SeqCst) {
                PASS => {}
                HOLD_THE_COMMIT => {
                    line.held.notify_one();
                    line.released.notified().await;
                }
                cut => break (cut, &buf[..n]),
            }
        }
        if to_server.write_all(&buf[..n]).await.is_err() {
            return;
        }
    };
    answers.abort();
    let _ = answers.await;
    if cut == LOSE_THE_ANSWER {
        to_server.write_all(last).await.unwrap();
        drop(from_client);
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn scopes_through_the_executor_trait() {
    let e = executor();
    assert_eq!(e.scope_support(), ScopeSupport::HostSql);
    scope::all(Arc::new(e)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_statement_timeout_rolls_back_the_scope() {
    scope::a_statement_timeout_rolls_back_the_scope(&executor()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_scope_and_a_retirement_take_turns() {
    scope::a_scope_and_a_retirement_take_turns(
        Arc::new(executor()),
        scope::Retirement::FailsWithContention,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_scope_that_starts_during_a_retirement_waits_as_a_program_does() {
    let e = Arc::new(executor());
    let sp = finished_run(&*e, "scope-during-retire").await;
    let (wire, through) = Wire::new().await;
    wire.cut(HOLD_THE_COMMIT);
    let retirement = tokio::spawn({
        let sp = sp.clone();
        async move { retire_run(&through, &sp).await }
    });
    wire.0.held.notified().await;

    let program = tokio::spawn({
        let (e, sp) = (e.clone(), sp.clone());
        async move {
            let p = numbered("p", next_send("a1"));
            e.execute(TENANT, &sp, &p).await
        }
    });
    let patient = tokio::spawn({
        let (e, sp) = (e.clone(), sp.clone());
        async move {
            let mut o = options("m/patient");
            o.limits.lock_wait = Duration::from_secs(20);
            let mut s = open(&*e, &sp, &o).await;
            let [_, audience] = counted(&s.execute(&count_run()).await.unwrap());
            s.execute(&next_send("a2")).await.unwrap();
            s.commit(json!(1)).await.unwrap();
            audience
        }
    });
    let mut hasty = options("m/hasty");
    hasty.limits.lock_wait = Duration::from_millis(200);
    let turned_away = match e.open_scope(TENANT, &sp, &hasty).await {
        Ok(Opened::Fresh(mut s)) => s.execute(&next_send("a3")).await.unwrap_err(),
        r => r.unwrap_err(),
    };
    assert_eq!(turned_away, Error::Busy);
    assert!(!program.is_finished() && !patient.is_finished());

    wire.0.released.notify_one();
    let gone = Retired {
        deleted: 2,
        more: false,
    };
    assert_eq!(retirement.await.unwrap(), Ok(gone));
    program.await.unwrap().unwrap();
    assert_eq!(patient.await.unwrap(), 0, "the scope reads after it");
    let r = e.execute(TENANT, &sp, &count_run()).await.unwrap();
    assert_eq!(counted(&r), [2, 0], "both writes are kept");
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn the_hosts_rows_share_the_fate_of_the_programs() {
    let (e, c) = (executor(), client().await);
    let (sp, table) = (new_space(&e, "scope-host").await, host_table(&c).await);

    let mut s = open(&e, &sp, &options("m/1")).await;
    work(&mut *s, &table, "a").await;
    drop(s);

    let mut s = open(&e, &sp, &options("m/2")).await;
    work(&mut *s, &table, "b").await;
    let broken = scope_sql(&mut *s)
        .unwrap()
        .execute(&format!("INSERT INTO {table} VALUES ('b', 2)"), &[])
        .await
        .unwrap_err();
    assert!(
        matches!(&broken, Error::Invalid(m) if m.starts_with("23505")) && !broken.is_retryable(),
        "{broken}"
    );
    assert_eq!(s.commit(json!(1)).await.unwrap_err(), Error::ScopeEnded);

    let mut s = open(&e, &sp, &options("m/3")).await;
    work(&mut *s, &table, "c").await;
    let nope = fireweed_conformance::scope::doc(
        "statements:\n  - insert: {into: nope, rows: [{key: x}]}\n",
    );
    assert!(s.execute(&nope).await.is_err());

    let mut s = open(&e, &sp, &options("m/4")).await;
    work(&mut *s, &table, "d").await;
    let pid: i32 = scope_sql(&mut *s)
        .unwrap()
        .query("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()[0]
        .get(0);
    c.execute("SELECT pg_terminate_backend($1, 5000)", &[&pid])
        .await
        .unwrap();
    let cut = s.commit(json!(1)).await.unwrap_err();
    assert!(matches!(cut, Error::Unavailable(_)), "{cut}");

    assert_eq!(keys(&e, &sp).await, Vec::<String>::new());
    assert_eq!(host_rows(&c, &table).await, []);

    let mut s = open(&e, &sp, &options("m/5")).await;
    work(&mut *s, &table, "e").await;
    s.commit(json!(1)).await.unwrap();
    assert_eq!(keys(&e, &sp).await, ["e"]);
    assert_eq!(host_rows(&c, &table).await, [("e".into(), 1)]);
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_scope_that_waited_for_a_lock_sees_what_the_holder_committed() {
    let (e, mut c) = (executor(), client().await);
    let (sp, table) = (new_space(&e, "scope-lock").await, host_table(&c).await);
    let key: i64 = i64::from(std::process::id()) << 20;
    let take = format!("SELECT pg_advisory_xact_lock({key})");
    let look = format!("SELECT n FROM {table} WHERE id = 'state'");
    c.batch_execute(&format!("INSERT INTO {table} VALUES ('state', 1)"))
        .await
        .unwrap();

    let holder = c.transaction().await.unwrap();
    holder.batch_execute(&take).await.unwrap();

    let mut hasty = options("m/1");
    hasty.limits.lock_wait = Duration::from_millis(200);
    let mut s = open(&e, &sp, &hasty).await;
    s.execute(&insert("a")).await.unwrap();
    let err = scope_sql(&mut *s)
        .unwrap()
        .query(&take, &[])
        .await
        .unwrap_err();
    assert_eq!(err, Error::Busy);
    assert_eq!(s.commit(json!(1)).await.unwrap_err(), Error::ScopeEnded);

    let mut patient = options("m/2");
    patient.limits.lock_wait = Duration::from_secs(4);
    let mut s = open(&e, &sp, &patient).await;
    let waits = async {
        let mut sql = scope_sql(&mut *s).unwrap();
        sql.query(&take, &[]).await.unwrap();
        let state: i32 = sql.query(&look, &[]).await.unwrap()[0].get(0);
        state
    };
    let pauses = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let sql = format!("UPDATE {table} SET n = 2 WHERE id = 'state'");
        holder.batch_execute(&sql).await.unwrap();
        holder.commit().await.unwrap();
    };
    let (state, ()) = tokio::join!(waits, pauses);
    assert_eq!(state, 2);
    s.execute(&insert("b")).await.unwrap();
    s.commit(json!(1)).await.unwrap();
    assert_eq!(keys(&e, &sp).await, ["b"]);
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_program_that_waits_too_long_for_a_row_stores_nothing() {
    let e = executor();
    let sp = new_space(&e, "scope-row").await;
    let mut s = open(&e, &sp, &options("m/1")).await;
    s.execute(&insert("a")).await.unwrap();
    s.commit(json!(1)).await.unwrap();
    let step = fireweed_conformance::scope::doc(
        "statements:\n  - update: {target: work, keys: [a], set: {step: 1}}\n",
    );
    let mut holder = open(&e, &sp, &options("m/2")).await;
    holder.execute(&step).await.unwrap();
    let mut o = options("m/3");
    o.limits.lock_wait = Duration::from_millis(200);
    let mut s = open(&e, &sp, &o).await;
    s.execute(&insert("b")).await.unwrap();
    assert_eq!(s.execute(&step).await.unwrap_err(), Error::Busy);
    holder.commit(json!(1)).await.unwrap();
    assert_eq!(keys(&e, &sp).await, ["a"]);
}

async fn again(e: &PgExecutor, sp: &str, table: &str, o: &ScopeOptions) -> &'static str {
    match e.open_scope(TENANT, sp, o).await.unwrap() {
        Opened::Stored { answer, .. } => {
            assert_eq!(answer, json!("first"));
            "stored"
        }
        Opened::Fresh(mut s) => {
            work(&mut *s, table, "a").await;
            s.commit(json!("second")).await.unwrap();
            "done now"
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn work_is_there_once_after_a_connection_is_cut_during_the_commit() {
    let c = client().await;
    let (wire, e) = Wire::new().await;
    for (cut, outcome) in [(LOSE_THE_COMMIT, "done now"), (LOSE_THE_ANSWER, "stored")] {
        let (sp, table) = (new_space(&e, "scope-cut").await, host_table(&c).await);
        let o = options("m/1");
        let mut s = open(&e, &sp, &o).await;
        work(&mut *s, &table, "a").await;
        wire.cut(cut);
        let err = s.commit(json!("first")).await.unwrap_err();
        assert!(matches!(err, Error::Unavailable(_)), "{err}");
        assert_eq!(again(&e, &sp, &table, &o).await, outcome);
        assert_eq!(keys(&e, &sp).await, ["a"]);
        assert_eq!(host_rows(&c, &table).await, [("a".into(), 1)]);
        let other = ScopeOptions {
            digest: "another".into(),
            ..o
        };
        assert_eq!(
            e.open_scope(TENANT, &sp, &other).await.unwrap_err(),
            Error::RequestIdConflict
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn opening_again_waits_for_a_commit_that_is_still_under_way() {
    let c = client().await;
    let (wire, e) = Wire::new().await;
    for (then, outcome) in [
        ("RETURN NULL", "stored"),
        ("RAISE EXCEPTION 'no'", "done now"),
    ] {
        let (sp, table) = (new_space(&e, "scope-slow").await, host_table(&c).await);
        c.batch_execute(&format!(
            "CREATE FUNCTION {table}_slow() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_sleep(1); {then}; END $$; \
             CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON {table} DEFERRABLE INITIALLY DEFERRED \
             FOR EACH ROW EXECUTE FUNCTION {table}_slow();"
        ))
        .await
        .unwrap();
        let mut o = options("m/1");
        o.limits.lock_wait = Duration::from_secs(10);
        let mut s = open(&e, &sp, &o).await;
        work(&mut *s, &table, "a").await;
        wire.cut(LOSE_THE_ANSWER);
        assert!(s.commit(json!("first")).await.is_err());
        let next = e.open_scope(TENANT, &sp, &o).await.unwrap();
        c.batch_execute(&format!("DROP TRIGGER slow ON {table}"))
            .await
            .unwrap();
        match next {
            Opened::Stored { answer, .. } => {
                assert_eq!((answer, outcome), (json!("first"), "stored"));
            }
            Opened::Fresh(s) => {
                assert_eq!(outcome, "done now");
                s.rollback().await.unwrap();
                assert_eq!(again(&e, &sp, &table, &o).await, "done now");
            }
        }
        assert_eq!(keys(&e, &sp).await, ["a"]);
        assert_eq!(host_rows(&c, &table).await, [("a".into(), 1)]);
    }
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn the_hosts_handle_cannot_end_or_divide_the_transaction() {
    let (e, c) = (executor(), client().await);
    let (sp, table) = (new_space(&e, "scope-handle").await, host_table(&c).await);
    for (i, sql) in [
        "COMMIT",
        "commit and chain",
        "  END",
        ";COMMIT",
        "-- now\nCOMMIT",
        "/* a /* b */ c */ COMMIT",
        "ROLLBACK",
        "ABORT",
        "SAVEPOINT x",
        "ROLLBACK TO SAVEPOINT x",
        "RELEASE x",
        "BEGIN",
        "START TRANSACTION",
        "PREPARE TRANSACTION 'x'",
        "SET lock_timeout = 0",
        "RESET ALL",
    ]
    .iter()
    .enumerate()
    {
        let mut s = open(&e, &sp, &options(&format!("m/{i}"))).await;
        work(&mut *s, &table, "a").await;
        let err = scope_sql(&mut *s)
            .unwrap()
            .execute(sql, &[])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::NotInScope(_)), "{sql}: {err}");
        assert_eq!(s.commit(json!(1)).await.unwrap_err(), Error::ScopeEnded);
    }
    for (i, sql) in ["SELECT 1; COMMIT", "DO $$ BEGIN COMMIT; END $$"]
        .iter()
        .enumerate()
    {
        let mut s = open(&e, &sp, &options(&format!("n/{i}"))).await;
        work(&mut *s, &table, "a").await;
        let r = scope_sql(&mut *s).unwrap().execute(sql, &[]).await;
        assert!(r.is_err(), "{sql}");
    }
    assert_eq!(keys(&e, &sp).await, Vec::<String>::new());
    assert_eq!(host_rows(&c, &table).await, []);
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn lists_in_a_scope() {
    lists::all(Arc::new(executor())).await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn two_workers_never_hold_the_same_item() {
    let (e, c) = (executor(), client().await);
    let sp = new_space(&e, "list-workers").await;
    add(&e, &sp, &["a", "b", "c"]).await;
    let of = |taken: &[(String, String)]| taken.iter().map(|t| t.0.clone()).collect::<Vec<_>>();

    let mut first = open(&e, &sp, &options("m/1")).await;
    let held = lock(&mut *first, 2).await;
    assert_eq!(of(&held), ["a", "b"]);
    let mut second = open(&e, &sp, &options("m/2")).await;
    assert_eq!(of(&lock(&mut *second, 5).await), ["c"]);

    let mark = json!({"mark": {"queue": "work", "lease": "1h", "worker": "w1",
        "items": [{"handle": held[0].1}]}});
    run(&mut *first, mark).await;
    let pid: i32 = scope_sql(&mut *first)
        .unwrap()
        .query("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()[0]
        .get(0);
    c.execute("SELECT pg_terminate_backend($1, 5000)", &[&pid])
        .await
        .unwrap();
    assert_eq!(
        of(&lock(&mut *second, 5).await),
        ["a", "b"],
        "what the dead worker held is due again"
    );
    assert!(first.commit(json!(1)).await.is_err());
    commit(second).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn two_lists_in_a_different_order_both_get_through() {
    let e = executor();
    let sp = new_space(&e, "list-order").await;
    let keys: Vec<String> = (0..200).map(|n| format!("k{n:03}")).collect();
    add(
        &e,
        &sp,
        &keys.iter().map(String::as_str).collect::<Vec<_>>(),
    )
    .await;
    let list = async |name: &str, backwards: bool, turn: usize| {
        let mut items: Vec<_> = keys.iter().map(|k| json!({"key": k})).collect();
        if backwards {
            items.reverse();
        }
        let mut o = options(&format!("{name}/{turn}"));
        o.limits.lock_wait = Duration::from_secs(20);
        o.limits.statement = Duration::from_secs(20);
        let mut s = open(&e, &sp, &o).await;
        let change = json!({"change": {"target": "work", "items": items,
            "set": {"step": {"add": [{"field": "step"}, 1]}}}});
        let answer = run(&mut *s, change).await;
        assert!(changed(&answer).iter().all(|c| *c));
        commit(s).await;
    };
    for turn in 0..10 {
        tokio::join!(list("a", false, turn), list("b", true, turn));
    }
    assert_eq!(item(&e, &sp, "k000").await["step"], 20);
    assert_eq!(item(&e, &sp, "k199").await["step"], 20);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_list_that_waited_judges_the_item_as_it_is_now() {
    let e = executor();
    let sp = new_space(&e, "list-late").await;
    add(&e, &sp, &["a", "b"]).await;
    let mut newer = open(&e, &sp, &options("m/1")).await;
    let held = lock(&mut *newer, 1).await;
    let mark = json!({"mark": {"queue": "work", "lease": "1h", "worker": "w",
        "items": [{"handle": held[0].1}], "set": {"step": 1}}});
    run(&mut *newer, mark).await;

    let mut o = options("m/2");
    o.limits.lock_wait = Duration::from_secs(4);
    let mut late = open(&e, &sp, &o).await;
    let save = json!({"finish": {"queue": "work", "outcome": "fail",
        "where": {"eq": ["step", 0]}, "items": [{"key": "a"}, {"key": "b"}]}});
    let (answer, ()) = tokio::join!(run(&mut *late, save), async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        commit(newer).await;
    });
    assert_eq!(changed(&answer), [false, true]);
    commit(late).await;
    assert_eq!(item(&e, &sp, "a").await["state"], "leased");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_list_waits_for_a_held_item_whether_or_not_it_fits_yet() {
    let e = executor();
    for (stored, expected) in [(true, [true, false]), (false, [false, true])] {
        let sp = new_space(&e, "list-fits").await;
        add(&e, &sp, &["a", "b"]).await;
        let mut holder = open(&e, &sp, &options("m/1")).await;
        let step = json!({"change": {"target": "work", "set": {"step": 1},
            "items": [{"key": "a"}, {"key": "b"}]}});
        run(&mut *holder, step).await;

        let mut o = options("m/2");
        o.limits.lock_wait = Duration::from_secs(4);
        let mut late = open(&e, &sp, &o).await;
        let save = json!({"finish": {"queue": "work", "outcome": "complete",
            "where": {"eq": ["step", {"param": "step"}]},
            "items": [{"key": "a", "params": {"step": 1}}, {"key": "b", "params": {"step": 0}}]}});
        let (answer, ()) = tokio::join!(run(&mut *late, save), async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            if stored {
                commit(holder).await;
            } else {
                holder.rollback().await.unwrap();
            }
        });
        assert_eq!(changed(&answer), expected, "stored: {stored}");
        commit(late).await;
        for (key, done) in ["a", "b"].into_iter().zip(expected) {
            let state = if done { "complete" } else { "pending" };
            assert_eq!(item(&e, &sp, key).await["state"], state, "{key}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn retirement_after_a_scope_writes_an_uncounted_table() {
    scope::retirement_after_a_scope_writes_an_uncounted_table(Arc::new(executor())).await;
}
