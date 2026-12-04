//! Opening each backend from a config and running a program through the
//! `Executor` it returns. PostgreSQL needs `FIREWEED_PG_TEST_URL`; S3 needs
//! `--features s3` and `FIREWEED_S3_TEST_ENDPOINT` (a MinIO with user
//! `spike` / password `spikespike`). Without them those tests skip.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use fireweed::{Config, open};
use fireweed_dsl::{Durability, Program, Schema, Status};
use serde_json::json;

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

fn tmp(tag: &str) -> PathBuf {
    std::env::temp_dir().join(unique(tag))
}

fn schema() -> Schema {
    serde_json::from_value(json!({"version": 1, "queues": {"work": {"fields": {}}}})).unwrap()
}

/// Now as RFC 3339 UTC (days to civil date: Howard Hinnant's algorithm).
fn now() -> String {
    let s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let (days, secs) = (s.div_euclid(86_400), s.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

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
    r.durability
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
    assert!(matches!(c, Config::Postgres(p) if p.url == "postgres://h/db"));

    for bad in [
        "backend: sqlite\ndir: /d\n",
        "backend: turso\ndir: /d\nurl: x\n",
        "backend: turso\n",
        "backend: postgres\nurl: x\nship: {dir: /l}\n",
        "backend: turso\ndir: /d\nship: {dir: /l, every_ms: 1}\n",
    ] {
        assert!(Config::from_yaml(bad).is_err(), "accepted: {bad}");
    }
}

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
    assert_eq!(r.durability, Durability::Durable);
    tokio::task::block_in_place(|| backend.release("t", "s")).unwrap();
    let e = exec.execute("t", "s", &enqueue(None)).await.unwrap_err();
    assert!(e.is_busy(), "{e}");
    drop(exec);
    backend.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres() {
    let Ok(url) = std::env::var("FIREWEED_PG_TEST_URL") else {
        eprintln!("FIREWEED_PG_TEST_URL is not set; skipping");
        return;
    };
    let c = Config::from_yaml(&format!("backend: postgres\nurl: {url}\nmax_idle: 2\n")).unwrap();
    assert_eq!(roundtrip(&c, &unique("t")).await, Durability::Durable);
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
