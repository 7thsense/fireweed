#[cfg(any(feature = "turso", feature = "postgres"))]
use std::path::PathBuf;
#[cfg(any(feature = "turso", feature = "postgres"))]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(any(feature = "turso", feature = "postgres"))]
use fireweed::open;
use fireweed::{Config, PostgresTlsMode};
#[cfg(any(feature = "turso", feature = "postgres"))]
use fireweed_dsl::{Durability, Program, Schema, Status};
#[cfg(any(feature = "turso", feature = "postgres"))]
use serde_json::json;

#[cfg(any(feature = "turso", feature = "postgres"))]
fn unique(tag: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{tag}-{}-{t}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    )
}

#[cfg(any(feature = "turso", feature = "postgres"))]
fn tmp(tag: &str) -> PathBuf {
    std::env::temp_dir().join(unique(tag))
}

#[cfg(any(feature = "turso", feature = "postgres"))]
fn schema() -> Schema {
    serde_json::from_value(json!({"version": 1, "queues": {"work": {"fields": {}}}})).unwrap()
}

#[cfg(any(feature = "turso", feature = "postgres"))]
fn now() -> String {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    fireweed_dsl::time::format(t.as_micros() as i64)
}

#[cfg(any(feature = "turso", feature = "postgres"))]
fn enqueue(durability: Option<&str>) -> Program {
    let mut p = json!({
        "request_id": unique("r"),
        "issued_at": now(),
        "statements": [{"insert": {"into": "work", "rows": [{}, {}]}}],
    });
    if let Some(d) = durability {
        p["durability"] = json!(d);
    }
    serde_json::from_value(p).unwrap()
}

#[cfg(any(feature = "turso", feature = "postgres"))]
async fn roundtrip(config: &Config, tenant: &str) -> Durability {
    let backend = open(config).unwrap();
    let exec = backend.executor();
    let space = unique("s");
    tokio::task::block_in_place(|| backend.acquire(tenant, &space, 1)).unwrap();
    let a = exec
        .apply_schema(tenant, &space, &schema(), None)
        .await
        .unwrap();
    assert_eq!((a.version, a.changed), (1, true));
    let r = exec.execute(tenant, &space, &enqueue(None)).await.unwrap();
    assert_eq!(r.status, Status::Committed, "{r:?}");
    drop(exec);
    backend.close().unwrap();
    r.durability.expect("write response has durability")
}

#[test]
fn reads_each_backend() {
    let c = Config::from_yaml("backend: turso\ndir: /d\nship: {dir: /l, epoch: 3}\n").unwrap();
    let Config::Turso(t) = c else { panic!() };
    let s = t.ship.unwrap();
    assert_eq!(
        (s.prefix.as_str(), s.epoch, s.put_delay_ms),
        ("fireweed", Some(3), 0)
    );
    let c = Config::from_yaml("backend: turso\ndir: /d\nship: {dir: /l}\n").unwrap();
    let Config::Turso(t) = c else { panic!() };
    assert_eq!(t.ship.unwrap().epoch, None);

    let c = Config::from_yaml("backend: postgres\nurl: postgres://h/db\n").unwrap();
    assert!(matches!(c, Config::Postgres(p) if p.url == "postgres://h/db" && p.tls.is_none()));

    let c = Config::from_yaml(
        "backend: postgres\nurl: postgres://h/db\ntls:\n  mode: verify\n  ca_cert: /etc/ssl/ca.pem\n",
    )
    .unwrap();
    let Config::Postgres(p) = c else { panic!() };
    let tls = p.tls.expect("tls config");
    assert_eq!(tls.mode, PostgresTlsMode::Verify);
    assert_eq!(
        tls.ca_cert.as_deref(),
        Some(std::path::Path::new("/etc/ssl/ca.pem"))
    );

    let c = Config::from_yaml("backend: postgres\nurl: postgres://h/db\ntls: {}\n").unwrap();
    let Config::Postgres(p) = c else { panic!() };
    assert_eq!(p.tls.unwrap().mode, PostgresTlsMode::Verify);

    let c = Config::from_yaml("backend: postgres\nurl: postgres://h/db\ntls: {mode: require}\n")
        .unwrap();
    let Config::Postgres(p) = c else { panic!() };
    assert_eq!(p.tls.unwrap().mode, PostgresTlsMode::Require);

    for bad in [
        "backend: sqlite\ndir: /d\n",
        "backend: turso\ndir: /d\nurl: x\n",
        "backend: turso\n",
        "backend: postgres\nurl: x\nship: {dir: /l}\n",
        "backend: turso\ndir: /d\nship: {dir: /l, every_ms: 1}\n",
        "backend: postgres\nurl: postgres://h/db\ntls: {mode: bogus}\n",
        "backend: postgres\nurl: postgres://h/db\ntls: {mode: verify, extra: 1}\n",
    ] {
        assert!(Config::from_yaml(bad).is_err(), "accepted: {bad}");
    }
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_tls_validation() {
    let bad_ca = tmp("missing-ca.pem");
    for (yaml, needle) in [
        (
            "backend: postgres\nurl: postgres://h/db\ntls: {mode: disable, ca_cert: /x.pem}\n",
            "ca_cert requires mode: verify",
        ),
        (
            "backend: postgres\nurl: postgres://h/db\ntls: {mode: require, ca_cert: /x.pem}\n",
            "only used with mode: verify",
        ),
        (
            "backend: postgres\nurl: postgres://h/db?sslmode=disable\ntls: {mode: require}\n",
            "conflicts with tls",
        ),
        (
            &format!(
                "backend: postgres\nurl: postgres://h/db\ntls: {{mode: verify, ca_cert: {}}}\n",
                bad_ca.display()
            ),
            "ca_cert",
        ),
    ] {
        let c = Config::from_yaml(yaml).unwrap();
        let e = open(&c).err().expect("expected open error");
        assert!(e.to_string().contains(needle), "got: {e}");
    }

    let empty_pem = tmp("empty-ca.pem");
    std::fs::write(&empty_pem, "").unwrap();
    let c = Config::from_yaml(&format!(
        "backend: postgres\nurl: postgres://h/db\ntls: {{mode: verify, ca_cert: {}}}\n",
        empty_pem.display()
    ))
    .unwrap();
    let e = open(&c).err().expect("empty PEM rejected");
    assert!(e.to_string().contains("no certificates"), "got: {e}");
    let _ = std::fs::remove_file(&empty_pem);

    let c = Config::from_yaml("backend: postgres\nurl: postgres://h/db\ntls: {mode: require}\n")
        .unwrap();
    let b = open(&c).unwrap();
    b.close().unwrap();
}

#[cfg(feature = "turso")]
#[test]
fn ship_needs_exactly_one_store() {
    let dir = tmp("fw-open");
    for ship in ["{}", "{dir: /l, s3: {bucket: b}}"] {
        let c = Config::from_yaml(&format!(
            "backend: turso\ndir: {}\nship: {ship}\n",
            dir.display()
        ))
        .unwrap();
        let e = open(&c).err().expect("opened");
        assert!(e.to_string().contains("exactly one"), "{e}");
    }
}

#[cfg(feature = "turso")]
#[tokio::test(flavor = "multi_thread")]
async fn turso_without_shipping_reaches_tracked() {
    let dir = tmp("fw-open");
    let c = Config::from_yaml(&format!(
        "backend: turso\ndir: {}\n",
        dir.join("db").display()
    ))
    .unwrap();
    assert_eq!(roundtrip(&c, "t").await, Durability::Tracked);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "turso")]
#[tokio::test(flavor = "multi_thread")]
async fn turso_ships_to_a_directory() {
    let dir = tmp("fw-open");
    let c = Config::from_yaml(&format!(
        "backend: turso\ndir: {}\nship: {{dir: {}, put_delay_ms: 5}}\n",
        dir.join("db").display(),
        dir.join("log").display()
    ))
    .unwrap();
    assert_eq!(roundtrip(&c, "t").await, Durability::Durable);
    assert!(std::fs::read_dir(dir.join("log")).unwrap().next().is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "turso")]
#[tokio::test(flavor = "multi_thread")]
async fn turso_serves_only_granted_spaces() {
    let dir = tmp("fw-open");
    let c = Config::from_yaml(&format!(
        "backend: turso\ndir: {}\nship: {{dir: {}}}\n",
        dir.join("db").display(),
        dir.join("log").display()
    ))
    .unwrap();
    let backend = open(&c).unwrap();
    let exec = backend.executor();
    let e = exec
        .apply_schema("t", "s", &schema(), None)
        .await
        .unwrap_err();
    assert!(e.is_busy(), "{e}");
    tokio::task::block_in_place(|| backend.acquire("t", "s", 1)).unwrap();
    exec.apply_schema("t", "s", &schema(), None).await.unwrap();
    let r = exec.execute("t", "s", &enqueue(None)).await.unwrap();
    assert_eq!(r.durability, Some(Durability::Durable));
    tokio::task::block_in_place(|| backend.release("t", "s")).unwrap();
    let e = exec.execute("t", "s", &enqueue(None)).await.unwrap_err();
    assert!(e.is_busy(), "{e}");
    drop(exec);
    backend.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(any(feature = "turso", feature = "postgres"))]
async fn clock_roundtrip(config: &Config) {
    use std::sync::Arc;
    use std::sync::atomic::AtomicI64;

    use fireweed::open_with_clock;
    use fireweed_dsl::{Error, from_yaml, time};

    const HOUR: i64 = 3_600_000_000;
    let start = time::parse(&now()).unwrap();
    let at = Arc::new(AtomicI64::new(start));
    let backend = open_with_clock(
        config,
        Arc::new({
            let at = at.clone();
            move || time::format(at.load(Ordering::Relaxed))
        }),
    )
    .unwrap();
    let standard = open(config).unwrap();
    let (tenant, space) = (unique("clock"), unique("space"));
    let exec = backend.executor();
    let default_exec = standard.executor();
    let default_space = unique("default");
    exec.apply_schema(&tenant, &space, &schema(), None)
        .await
        .unwrap();
    default_exec
        .apply_schema(&tenant, &default_space, &schema(), None)
        .await
        .unwrap();

    let request = |issued: i64, statements: &str| -> Program {
        from_yaml(&format!(
            "request_id: {}\nissued_at: {}\nstatements:\n{statements}",
            unique("clock-request"),
            time::format(issued),
        ))
        .unwrap()
    };
    let insert = request(
        start,
        "  - insert: {into: work, rows: [{key: later, after: 1h}]}",
    );
    assert_eq!(
        exec.execute(&tenant, &space, &insert).await.unwrap().status,
        Status::Committed
    );

    let claim = "  - claim: {from: work, limit: 1, lease: 30s, worker: w}";
    let before = exec
        .execute(&tenant, &space, &request(start, claim))
        .await
        .unwrap();
    assert_eq!(before.results[0], json!([]));

    let later = start + HOUR;
    let future_claim = request(later, claim);
    let err = exec
        .execute(&tenant, &space, &future_claim)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(message) if message.contains("ahead")));
    let err = default_exec
        .execute(&tenant, &default_space, &future_claim)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(message) if message.contains("ahead")));
    assert_eq!(
        default_exec
            .execute(&tenant, &default_space, &enqueue(None))
            .await
            .unwrap()
            .status,
        Status::Committed
    );
    assert_eq!(
        default_exec
            .execute(&tenant, &default_space, &request(start, claim))
            .await
            .unwrap()
            .results[0]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    at.store(later, Ordering::Relaxed);
    let claimed = exec
        .execute_batch(&tenant, &space, &[future_claim])
        .await
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    assert_eq!(claimed.results[0][0]["key"], "later");

    let select_later = "  - select: {from: work, where: {eq: [key, later]}, fields: [created_at, due_at], limit: 1}";
    let selected = exec
        .execute(&tenant, &space, &request(later, select_later))
        .await
        .unwrap();
    assert_eq!(
        selected.results[0],
        json!([{
            "created_at": time::format(start),
            "due_at": time::format(later + 30_000_000),
        }])
    );

    let insert_default = request(later, "  - insert: {into: work, rows: [{key: immediate}]}");
    assert_eq!(
        exec.execute(&tenant, &space, &insert_default)
            .await
            .unwrap()
            .status,
        Status::Committed
    );
    let select = "  - select: {from: work, where: {eq: [key, immediate]}, fields: [created_at, due_at], limit: 1}";
    let selected = exec
        .execute(&tenant, &space, &request(later, select))
        .await
        .unwrap();
    assert_eq!(
        selected.results[0],
        json!([{"created_at": time::format(later), "due_at": time::format(later)}])
    );

    let old = request(start - 24 * HOUR + HOUR / 2, claim);
    assert!(matches!(
        exec.execute(&tenant, &space, &old).await,
        Err(Error::RequestExpired)
    ));
    let live = exec.sweep(&tenant, &space, 10).await.unwrap();
    assert_eq!(live.expired_leases, 0, "{live:?}");
    at.store(later + 60_000_000, Ordering::Relaxed);
    let swept = exec.sweep(&tenant, &space, 10).await.unwrap();
    assert_eq!(swept.expired_leases, 1, "{swept:?}");
    drop((exec, default_exec));
    backend.close().unwrap();
    standard.close().unwrap();
}

#[cfg(feature = "turso")]
#[tokio::test(flavor = "multi_thread")]
async fn turso_clock() {
    let dir = tmp("clock");
    let config = Config::from_yaml(&format!("backend: turso\ndir: {}\n", dir.display())).unwrap();
    clock_roundtrip(&config).await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn postgres_clock() {
    let url = std::env::var("FIREWEED_PG_TEST_URL")
        .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests");
    let config = Config::from_yaml(&format!("backend: postgres\nurl: {url}\n")).unwrap();
    clock_roundtrip(&config).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn postgres() {
    let url = std::env::var("FIREWEED_PG_TEST_URL")
        .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests");
    let c = Config::from_yaml(&format!("backend: postgres\nurl: {url}\nmax_idle: 2\n")).unwrap();
    assert_eq!(roundtrip(&c, &unique("t")).await, Durability::Durable);
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires FIREWEED_PG_TLS_TEST_URL"]
async fn postgres_tls() {
    let url = std::env::var("FIREWEED_PG_TLS_TEST_URL")
        .expect("FIREWEED_PG_TLS_TEST_URL must be set to run ignored PostgreSQL TLS tests");
    let req = Config::from_yaml(&format!(
        "backend: postgres\nurl: {url}\ntls: {{mode: require}}\n"
    ))
    .unwrap();
    assert_eq!(roundtrip(&req, &unique("t")).await, Durability::Durable);

    if let Ok(ca) = std::env::var("FIREWEED_PG_TLS_CA") {
        let ver = Config::from_yaml(&format!(
            "backend: postgres\nurl: {url}\ntls: {{mode: verify, ca_cert: '{ca}'}}\n"
        ))
        .unwrap();
        assert_eq!(roundtrip(&ver, &unique("t")).await, Durability::Durable);
    }
}

#[cfg(any(feature = "turso", feature = "postgres"))]
fn assert_empty_ids_refused(backend: &fireweed::Backend) {
    for (tenant, space) in [("", "acme"), ("acme", ""), ("", "")] {
        let name = if tenant.is_empty() { "tenant" } else { "space" };
        let expected = format!("invalid: the {name} id is empty");
        let e = backend
            .acquire(tenant, space, 1)
            .expect_err("empty id refused");
        assert_eq!(e.to_string(), expected, "acquire {tenant:?}/{space:?}");
        let e = backend
            .release(tenant, space)
            .expect_err("empty id refused");
        assert_eq!(e.to_string(), expected, "release {tenant:?}/{space:?}");
    }
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_refuses_empty_ids_at_the_backend() {
    let c = Config::from_yaml("backend: postgres\nurl: postgres://h/db\n").unwrap();
    let backend = open(&c).unwrap();
    assert_empty_ids_refused(&backend);
    backend.close().unwrap();
}

#[cfg(feature = "turso")]
#[test]
fn turso_refuses_empty_ids_at_the_backend() {
    let dir = tmp("empty-ids");
    let c = Config::from_yaml(&format!(
        "backend: turso\ndir: {}\n",
        dir.join("db").display()
    ))
    .unwrap();
    let backend = open(&c).unwrap();
    assert_empty_ids_refused(&backend);
    backend.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "s3")]
#[tokio::test(flavor = "multi_thread")]
async fn turso_ships_to_s3() {
    let Ok(ep) = std::env::var("FIREWEED_S3_TEST_ENDPOINT") else {
        eprintln!("FIREWEED_S3_TEST_ENDPOINT is not set; skipping");
        return;
    };
    let dir = tmp("fw-open");
    let c = Config::from_yaml(&format!(
        "backend: turso\ndir: {}\nship:\n  prefix: {}\n  s3: {{bucket: fireweed-local-test, \
         endpoint: '{ep}', access_key_id: spike, secret_access_key: spikespike, path_style: true}}\n",
        dir.join("db").display(),
        unique("open")
    ))
    .unwrap();
    assert_eq!(roundtrip(&c, "t").await, Durability::Durable);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "postgres")]
mod host_pool {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use fireweed::PgPool;
    use fireweed::open_postgres_pool;
    use fireweed_dsl::{BoxFuture, Error, Opened, Program, ScopeOptions, Status};
    use serde_json::json;
    use tokio_postgres::Client;

    use super::{enqueue, now, schema, unique};

    struct HostPool {
        config: tokio_postgres::Config,
        limit: Arc<tokio::sync::Semaphore>,
        idle: Arc<Mutex<Vec<Client>>>,
        inflight: Arc<AtomicUsize>,
        high: Arc<AtomicUsize>,
        pause: Duration,
        fail: Arc<Mutex<Option<String>>>,
    }

    impl HostPool {
        fn new(config: tokio_postgres::Config, places: usize, pause: Duration) -> Arc<Self> {
            Arc::new(Self {
                config,
                limit: Arc::new(tokio::sync::Semaphore::new(places)),
                idle: Arc::new(Mutex::new(Vec::new())),
                inflight: Arc::new(AtomicUsize::new(0)),
                high: Arc::new(AtomicUsize::new(0)),
                pause,
                fail: Arc::new(Mutex::new(None)),
            })
        }

        fn shared(self: &Arc<Self>) -> Arc<dyn fireweed::PgPool> {
            self.clone()
        }

        fn high(&self) -> usize {
            self.high.load(Ordering::SeqCst)
        }

        fn fail_with(&self, message: &str) {
            *self.fail.lock().unwrap() = Some(message.to_owned());
        }

        fn stop_failing(&self) {
            *self.fail.lock().unwrap() = None;
        }
    }

    impl fireweed::PgPool for HostPool {
        fn borrow(&self) -> BoxFuture<'static, Result<fireweed::PgLoan, fireweed::BorrowError>> {
            let config = self.config.clone();
            let limit = Arc::clone(&self.limit);
            let idle = Arc::clone(&self.idle);
            let inflight = Arc::clone(&self.inflight);
            let high = Arc::clone(&self.high);
            let pause = self.pause;
            let fail = Arc::clone(&self.fail);
            Box::pin(async move {
                if let Some(message) = fail.lock().unwrap().clone() {
                    return Err(fireweed::BorrowError::new(message));
                }
                let permit = limit.acquire_owned().await.expect("the pool stays open");
                let n = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                high.fetch_max(n, Ordering::SeqCst);
                if !pause.is_zero() {
                    tokio::time::sleep(pause).await;
                }
                let client = match take_idle(&idle) {
                    Some(client) => client,
                    None => match connect(&config).await {
                        Ok(client) => client,
                        Err(e) => {
                            inflight.fetch_sub(1, Ordering::SeqCst);
                            drop(permit);
                            return Err(e);
                        }
                    },
                };
                let held = Arc::new(Mutex::new(Some(permit)));
                let back = Arc::clone(&idle);
                let back_count = Arc::clone(&inflight);
                let lost_held = Arc::clone(&held);
                let lost_count = Arc::clone(&inflight);
                Ok(fireweed::PgLoan::new(
                    client,
                    move |client| {
                        put_idle(&back, client);
                        back_count.fetch_sub(1, Ordering::SeqCst);
                        drop(held.lock().unwrap().take());
                    },
                    move |client| {
                        drop(client);
                        lost_count.fetch_sub(1, Ordering::SeqCst);
                        drop(lost_held.lock().unwrap().take());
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

    async fn connect(config: &tokio_postgres::Config) -> Result<Client, fireweed::BorrowError> {
        let (client, conn) = config
            .connect(tokio_postgres::NoTls)
            .await
            .map_err(|e| fireweed::BorrowError::new(format!("connect: {e}")))?;
        tokio::spawn(conn);
        Ok(client)
    }

    fn config() -> tokio_postgres::Config {
        std::env::var("FIREWEED_PG_TEST_URL")
            .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests")
            .parse()
            .unwrap()
    }

    fn one_row() -> Program {
        serde_json::from_value(json!({
            "statements": [{"insert": {"into": "work", "rows": [{"key": "kept"}]}}]
        }))
        .unwrap()
    }

    fn listed() -> Program {
        serde_json::from_value(json!({
            "statements": [{"select": {"from": "work", "where": {"eq": ["key", "kept"]}, "fields": ["key"], "limit": 10}}]
        }))
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    async fn a_host_pool_of_two_serves_twenty_calls() {
        let pool = HostPool::new(config(), 2, Duration::from_millis(40));
        let backend = open_postgres_pool(pool.shared(), None, None);
        let exec = backend.executor();
        let (tenant, space) = (unique("pool"), unique("space"));
        exec.apply_schema(&tenant, &space, &schema(), None)
            .await
            .unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..20 {
            let exec = exec.clone();
            let tenant = tenant.clone();
            let space = space.clone();
            tasks.spawn(async move {
                let response = exec.execute(&tenant, &space, &enqueue(None)).await.unwrap();
                assert_eq!(response.status, Status::Committed);
            });
        }
        while let Some(finished) = tasks.join_next().await {
            finished.unwrap();
        }
        assert_eq!(pool.high(), 2, "twenty calls used the two loans");
        fireweed::upgrade_postgres_revision_with_pool(
            &pool.shared(),
            &tenant,
            &space,
            &schema(),
            &[],
        )
        .await
        .unwrap();
        drop(exec);
        backend.close().unwrap();
        let mut loan = pool.borrow().await.unwrap();
        let one: i32 = loan
            .client()
            .query_one("SELECT 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(one, 1);
        loan.return_to_pool();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    async fn a_dropped_call_leaves_the_next_one_clean() {
        let pool = HostPool::new(config(), 1, Duration::ZERO);
        let backend = open_postgres_pool(pool.shared(), None, None);
        let exec = backend.executor();
        let (tenant, space) = (unique("drop"), unique("space"));
        exec.apply_schema(&tenant, &space, &schema(), None)
            .await
            .unwrap();
        let options = ScopeOptions::new(unique("req"), now(), "digest");
        let Opened::Fresh(mut scope) = exec.open_scope(&tenant, &space, &options).await.unwrap()
        else {
            panic!("a new number opens a fresh scope");
        };
        scope.execute(&one_row()).await.unwrap();
        drop(scope);
        let read = tokio::time::timeout(
            Duration::from_secs(15),
            exec.execute(&tenant, &space, &listed()),
        )
        .await
        .expect("the next call borrowed a connection")
        .unwrap();
        assert_eq!(read.results[0], json!([]));
        drop(exec);
        backend.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    async fn a_pool_error_is_unavailable_and_the_next_call_works() {
        let pool = HostPool::new(config(), 2, Duration::ZERO);
        pool.fail_with(
            "connect: postgres://fireweed:secret-pass@127.0.0.1:1/db password=secret-pass host=db.internal",
        );
        let backend = open_postgres_pool(pool.shared(), None, None);
        let exec = backend.executor();
        let (tenant, space) = (unique("down"), unique("space"));
        let err = exec
            .apply_schema(&tenant, &space, &schema(), None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Unavailable(_)), "{err}");
        let text = err.to_string();
        for secret in [
            "secret-pass",
            "postgres://",
            "password=",
            "host=",
            "127.0.0.1",
            "@",
        ] {
            assert!(!text.contains(secret), "{text}");
        }
        pool.stop_failing();
        exec.apply_schema(&tenant, &space, &schema(), None)
            .await
            .unwrap();
        drop(exec);
        backend.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    async fn the_lower_space_limit_is_kept() {
        let mut config = config();
        let control = connect(&config).await.unwrap();
        let db = unique("cap").replace('-', "_");
        control
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .await
            .unwrap();
        config.dbname(&db);
        let backend = open_postgres_pool(HostPool::new(config, 2, Duration::ZERO), None, Some(1));
        let exec = backend.executor();
        let tenant = unique("cap");
        exec.apply_schema(&tenant, &unique("one"), &schema(), None)
            .await
            .unwrap();
        let err = exec
            .apply_schema(&tenant, &unique("two"), &schema(), None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::SpaceLimitReached { limit: 1 }),
            "{err}"
        );
        drop(exec);
        backend.close().unwrap();
        control
            .batch_execute(&format!("DROP DATABASE {db} WITH (FORCE)"))
            .await
            .unwrap();
    }

    struct InspectPool {
        config: tokio_postgres::Config,
        limit: Arc<tokio::sync::Semaphore>,
        idle: Arc<Mutex<Vec<(Client, i32)>>>,
        active_pid: Arc<std::sync::atomic::AtomicI32>,
        returns: Arc<AtomicUsize>,
        losses: Arc<AtomicUsize>,
        return_states: Arc<Mutex<Vec<(String, bool)>>>,
        observer: Option<std::sync::mpsc::Sender<(i32, std::sync::mpsc::Sender<(String, bool)>)>>,
    }

    impl InspectPool {
        fn new(
            config: tokio_postgres::Config,
            places: usize,
            observer: Option<
                std::sync::mpsc::Sender<(i32, std::sync::mpsc::Sender<(String, bool)>)>,
            >,
        ) -> Arc<Self> {
            Arc::new(Self {
                config,
                limit: Arc::new(tokio::sync::Semaphore::new(places)),
                idle: Arc::new(Mutex::new(Vec::new())),
                active_pid: Arc::new(std::sync::atomic::AtomicI32::new(0)),
                returns: Arc::new(AtomicUsize::new(0)),
                losses: Arc::new(AtomicUsize::new(0)),
                return_states: Arc::new(Mutex::new(Vec::new())),
                observer,
            })
        }

        fn shared(self: &Arc<Self>) -> Arc<dyn fireweed::PgPool> {
            self.clone()
        }
    }

    impl fireweed::PgPool for InspectPool {
        fn borrow(&self) -> BoxFuture<'static, Result<fireweed::PgLoan, fireweed::BorrowError>> {
            let config = self.config.clone();
            let limit = Arc::clone(&self.limit);
            let idle = Arc::clone(&self.idle);
            let active_pid = Arc::clone(&self.active_pid);
            let returns = Arc::clone(&self.returns);
            let losses = Arc::clone(&self.losses);
            let return_states = Arc::clone(&self.return_states);
            let observer = self.observer.clone();
            Box::pin(async move {
                let permit = limit.acquire_owned().await.expect("the pool stays open");
                let existing = {
                    let mut clients = idle.lock().unwrap();
                    let mut found = None;
                    while let Some((client, pid)) = clients.pop() {
                        if !client.is_closed() {
                            found = Some((client, pid));
                            break;
                        }
                    }
                    found
                };
                let (client, pid) = match existing {
                    Some(pair) => pair,
                    None => match connect(&config).await {
                        Ok(client) => {
                            let pid: i32 =
                                match client.query_one("SELECT pg_backend_pid()", &[]).await {
                                    Ok(row) => row.get(0),
                                    Err(e) => {
                                        drop(permit);
                                        return Err(fireweed::BorrowError::new(e.to_string()));
                                    }
                                };
                            (client, pid)
                        }
                        Err(e) => {
                            drop(permit);
                            return Err(e);
                        }
                    },
                };
                active_pid.store(pid, Ordering::SeqCst);
                let held = Arc::new(Mutex::new(Some(permit)));
                let lost_held = Arc::clone(&held);
                Ok(fireweed::PgLoan::new(
                    client,
                    move |client| {
                        if let Some(tx) = observer {
                            let (reply_tx, reply_rx) = std::sync::mpsc::channel();
                            tx.send((pid, reply_tx)).unwrap();
                            let state = reply_rx.recv().unwrap();
                            return_states.lock().unwrap().push(state);
                        }
                        returns.fetch_add(1, Ordering::SeqCst);
                        if !client.is_closed() {
                            idle.lock().unwrap().push((client, pid));
                        }
                        drop(held.lock().unwrap().take());
                    },
                    move |client| {
                        drop(client);
                        losses.fetch_add(1, Ordering::SeqCst);
                        drop(lost_held.lock().unwrap().take());
                    },
                ))
            })
        }
    }

    async fn wait_until_lock_waiting(observer: &Client, pid: i32) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let row = observer
                .query_opt(
                    "SELECT coalesce(state, ''), wait_event_type, xact_start IS NOT NULL \
                     FROM pg_stat_activity WHERE pid = $1",
                    &[&pid],
                )
                .await
                .unwrap();
            if let Some(row) = row {
                let state: String = row.get(0);
                let wait_event_type: Option<String> = row.get(1);
                let in_xact: bool = row.get(2);
                if state == "active" && wait_event_type.as_deref() == Some("Lock") && in_xact {
                    return;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for backend {pid} to wait on a lock"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    async fn a_batch_exhausting_retries_returns_a_clean_idle_loan() {
        let cfg = config();
        let (obs_tx, obs_rx) =
            std::sync::mpsc::channel::<(i32, std::sync::mpsc::Sender<(String, bool)>)>();
        let obs_cfg = cfg.clone();
        let obs_thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let observer = connect(&obs_cfg).await.unwrap();
                while let Ok((pid, reply)) = obs_rx.recv() {
                    let row = observer
                        .query_one(
                            "SELECT coalesce(state, ''), xact_start IS NOT NULL \
                             FROM pg_stat_activity WHERE pid = $1",
                            &[&pid],
                        )
                        .await
                        .unwrap();
                    let _ = reply.send((row.get(0), row.get(1)));
                }
            });
        });

        let pool = InspectPool::new(cfg.clone(), 1, Some(obs_tx));
        let backend = open_postgres_pool(pool.shared(), None, None);
        let exec = backend.executor();
        let (tenant, space) = (unique("retry"), unique("space"));
        let counted_schema: fireweed_dsl::Schema = serde_json::from_value(json!({
            "version": 1,
            "tables": {
                "items": {
                    "key": ["key"],
                    "fields": {
                        "key": {"type": "text"}
                    }
                }
            }
        }))
        .unwrap();
        exec.apply_schema(&tenant, &space, &counted_schema, None)
            .await
            .unwrap();

        let control = connect(&cfg).await.unwrap();
        let schema_name: String = control
            .query_one(
                "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = $1 AND space = $2",
                &[&tenant, &space],
            )
            .await
            .unwrap()
            .get(0);
        control
            .batch_execute(&format!(
                "CREATE OR REPLACE FUNCTION \"{schema_name}\".force_contention() \
                 RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN RAISE EXCEPTION 'forced contention' USING ERRCODE = '40001'; END; $$; \
                 CREATE TRIGGER force_contention BEFORE UPDATE ON \"{schema_name}\".fw_revision \
                 FOR EACH ROW EXECUTE FUNCTION \"{schema_name}\".force_contention();"
            ))
            .await
            .unwrap();

        let insert_item = |key: &str| -> Program {
            serde_json::from_value(json!({
                "request_id": unique("batch-retry"),
                "issued_at": now(),
                "statements": [{"insert": {"into": "items", "rows": [{"key": key}]}}]
            }))
            .unwrap()
        };

        let items = exec
            .execute_batch(&tenant, &space, &[insert_item("a")])
            .await
            .unwrap();
        assert_eq!(items.len(), 1);
        assert!(matches!(items[0], Err(Error::Contention)), "{items:?}");
        assert_eq!(pool.losses.load(Ordering::SeqCst), 0);
        let states = pool.return_states.lock().unwrap().clone();
        assert!(states.len() >= 2, "{states:?}");
        for state in &states {
            assert_eq!(state, &("idle".to_owned(), false), "{states:?}");
        }

        control
            .batch_execute(&format!(
                "DROP TRIGGER force_contention ON \"{schema_name}\".fw_revision; \
                 DROP FUNCTION \"{schema_name}\".force_contention();"
            ))
            .await
            .unwrap();
        let after = exec
            .execute_batch(&tenant, &space, &[insert_item("b")])
            .await
            .unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].as_ref().unwrap().status, Status::Committed);
        let states = pool.return_states.lock().unwrap().clone();
        assert_eq!(states.last(), Some(&("idle".to_owned(), false)));

        drop(exec);
        backend.close().unwrap();
        drop(pool);
        obs_thread.join().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires FIREWEED_PG_TEST_URL"]
    async fn a_cancelled_in_flight_call_discards_its_loan_and_leaves_the_pool_clean() {
        let cfg = config();
        let pool = InspectPool::new(cfg.clone(), 1, None);
        let backend = open_postgres_pool(pool.shared(), None, None);
        let exec = backend.executor();
        let (tenant, space) = (unique("cancel"), unique("space"));
        let step_schema: fireweed_dsl::Schema = serde_json::from_value(json!({
            "version": 1,
            "queues": {
                "work": {
                    "fields": {
                        "step": {"type": "int"}
                    }
                }
            }
        }))
        .unwrap();
        exec.apply_schema(&tenant, &space, &step_schema, None)
            .await
            .unwrap();

        let seed: Program = serde_json::from_value(json!({
            "request_id": unique("seed"),
            "issued_at": now(),
            "statements": [{"insert": {"into": "work", "rows": [{"key": "k1", "step": 0}]}}]
        }))
        .unwrap();
        exec.execute(&tenant, &space, &seed).await.unwrap();

        let mut blocker = connect(&cfg).await.unwrap();
        let observer = connect(&cfg).await.unwrap();
        let schema_name: String = observer
            .query_one(
                "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = $1 AND space = $2",
                &[&tenant, &space],
            )
            .await
            .unwrap()
            .get(0);

        let update_step = |step: i64, with_request: bool| -> Program {
            let mut body = json!({
                "statements": [{
                    "update": {
                        "target": "work",
                        "keys": ["k1"],
                        "set": {"step": step},
                        "expect": {"min": 1, "max": 1}
                    }
                }]
            });
            if with_request {
                body["request_id"] = json!(unique("upd"));
                body["issued_at"] = json!(now());
            }
            serde_json::from_value(body).unwrap()
        };
        let select_k1: Program = serde_json::from_value(json!({
            "statements": [{
                "select": {
                    "from": "work",
                    "where": {"eq": ["key", "k1"]},
                    "fields": ["key", "step"],
                    "limit": 1
                }
            }]
        }))
        .unwrap();

        let lock_tx = blocker.transaction().await.unwrap();
        lock_tx
            .query_one(
                &format!("SELECT id FROM \"{schema_name}\".q_work WHERE key = 'k1' FOR UPDATE"),
                &[],
            )
            .await
            .unwrap();

        let returns_before = pool.returns.load(Ordering::SeqCst);
        let losses_before = pool.losses.load(Ordering::SeqCst);
        pool.active_pid.store(0, Ordering::SeqCst);
        let active_pid = Arc::clone(&pool.active_pid);
        let upd = update_step(1, true);
        let waited = tokio::select! {
            res = exec.execute(&tenant, &space, &upd) => {
                panic!("blocked execute finished early: {res:?}");
            }
            () = async {
                let pid = loop {
                    let pid = active_pid.load(Ordering::SeqCst);
                    if pid != 0 {
                        break pid;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                wait_until_lock_waiting(&observer, pid).await;
            } => true,
        };
        assert!(waited);
        assert_eq!(pool.losses.load(Ordering::SeqCst), losses_before + 1);
        assert_eq!(pool.returns.load(Ordering::SeqCst), returns_before);
        lock_tx.rollback().await.unwrap();

        let read = tokio::time::timeout(
            Duration::from_secs(15),
            exec.execute(&tenant, &space, &select_k1),
        )
        .await
        .expect("the next call borrowed a connection")
        .unwrap();
        assert_eq!(read.results[0], json!([{"key": "k1", "step": 0}]));

        let options = ScopeOptions::new(unique("scope-cancel"), now(), "digest");
        let Opened::Fresh(mut scope) = exec.open_scope(&tenant, &space, &options).await.unwrap()
        else {
            panic!("a new number opens a fresh scope");
        };
        let lock_tx = blocker.transaction().await.unwrap();
        lock_tx
            .query_one(
                &format!("SELECT id FROM \"{schema_name}\".q_work WHERE key = 'k1' FOR UPDATE"),
                &[],
            )
            .await
            .unwrap();

        let returns_before = pool.returns.load(Ordering::SeqCst);
        let losses_before = pool.losses.load(Ordering::SeqCst);
        let scope_pid = pool.active_pid.load(Ordering::SeqCst);
        assert_ne!(scope_pid, 0);
        let scope_upd = update_step(2, false);
        let waited = tokio::select! {
            res = scope.execute(&scope_upd) => {
                panic!("blocked scope execute finished early: {res:?}");
            }
            () = wait_until_lock_waiting(&observer, scope_pid) => true,
        };
        assert!(waited);
        assert_eq!(pool.losses.load(Ordering::SeqCst), losses_before + 1);
        assert_eq!(pool.returns.load(Ordering::SeqCst), returns_before);
        assert!(matches!(
            scope.execute(&select_k1).await,
            Err(Error::ScopeEnded)
        ));
        assert!(matches!(
            scope.commit(json!(null)).await,
            Err(Error::ScopeEnded)
        ));
        lock_tx.rollback().await.unwrap();

        let read = tokio::time::timeout(
            Duration::from_secs(15),
            exec.execute(&tenant, &space, &select_k1),
        )
        .await
        .expect("the next call borrowed a connection")
        .unwrap();
        assert_eq!(read.results[0], json!([{"key": "k1", "step": 0}]));

        drop(exec);
        backend.close().unwrap();
    }
}

#[cfg(feature = "turso")]
#[tokio::test(flavor = "multi_thread")]
async fn turso_with_its_log_is_there_after_close_and_open() {
    let root = tmp("reopen");
    let config = Config::from_yaml(&format!(
        "backend: turso\ndir: {}\nship:\n  dir: {}\n  epoch: 1\n",
        root.join("db").display(),
        root.join("log").display()
    ))
    .unwrap();
    let (tenant, space) = (unique("reopen"), unique("space"));
    {
        let backend = open(&config).unwrap();
        let exec = backend.executor();
        exec.apply_schema(&tenant, &space, &schema(), None)
            .await
            .unwrap();
        let wrote = exec
            .execute(
                &tenant,
                &space,
                &serde_json::from_value(json!({
                    "request_id": unique("reopen-req"),
                    "issued_at": now(),
                    "durability": "durable",
                    "statements": [{"insert": {"into": "work", "rows": [{"key": "a"}, {"key": "b"}]}}]
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(wrote.status, Status::Committed);
        drop(exec);
        backend.close().unwrap();
    }
    {
        let backend = open(&config).unwrap();
        let exec = backend.executor();
        let read = exec
            .execute(
                &tenant,
                &space,
                &serde_json::from_value(json!({
                    "statements": [
                        {"select": {"from": "work", "where": {"eq": ["key", "a"]}, "fields": ["key"], "limit": 1}},
                        {"select": {"from": "work", "where": {"eq": ["key", "b"]}, "fields": ["key"], "limit": 1}}
                    ]
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(read.results[0], json!([{"key": "a"}]));
        assert_eq!(read.results[1], json!([{"key": "b"}]));
        drop(exec);
        backend.close().unwrap();
    }
    std::fs::remove_dir_all(root).unwrap();
}
