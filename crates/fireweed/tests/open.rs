//! Opening each backend from a config and running a program through the
//! `Executor` it returns. PostgreSQL tests are `#[ignore]` and require
//! `FIREWEED_PG_TEST_URL` (or `FIREWEED_PG_TLS_TEST_URL`); S3 needs
//! `--features s3` and `FIREWEED_S3_TEST_ENDPOINT` (a MinIO/RustFS with user
//! `spike` / password `spikespike`).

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

/// Now as RFC 3339 UTC.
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

/// Grants the space, applies the schema, enqueues, and returns the
/// durability reached.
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

    // Default mode inside a `tls` block is `verify`.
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

    // Empty PEM file is rejected at open().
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

    // Valid require mode opens cleanly (connects lazily on first call).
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

/// Without `ship.epoch` the engine serves only the spaces it is granted;
/// a released space refuses requests again.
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
    // Test the standard clock on a separate space so Turso's file locks are
    // independent and both backends exercise the same test.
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
    // The injected clock refuses a request issued more than five minutes
    // ahead of itself, leaving no record behind: the same request runs
    // once the clock moves forward, below.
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
    // Sweep reads the injected clock: the lease claimed at `later` is live
    // until its due time, and expires when the clock alone passes it — no
    // real wait between the two sweeps.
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

/// API-008 §Names: `Backend::acquire` and `release` refuse an empty tenant
/// or space id on every backend with the refusal the executors give, so
/// both paths answer identically. On the PostgreSQL path this refusal is
/// all that stands between an empty id and `Ok(())`; removing it fails
/// these tests.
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
    // The URL never connects: PostgreSQL opens on first use, and the
    // refusal comes before any connection could be taken.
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
    // Opened, used and dropped inside the test's runtime.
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
