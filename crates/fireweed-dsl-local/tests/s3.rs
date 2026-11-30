//! The S3 log store against a real S3 API. Needs `--features s3` and
//! `FIREWEED_S3_TEST_ENDPOINT` (for example `http://127.0.0.1:59000`, a
//! MinIO with user `spike` / password `spikespike`); without the endpoint
//! the tests print a notice and pass vacuously.
#![cfg(feature = "s3")]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fireweed_dsl::{Durability, Error, Program, Response, Schema, from_yaml};
use fireweed_dsl_local::s3::{S3Config, S3LogStore};
use fireweed_dsl_local::ship::{LogStore, Shipping};
use fireweed_dsl_local::{Backend, Config, Local, Session, SpaceKey, is_superseded};
use serde_json::json;

const T0: &str = "2030-01-01T00:00:00Z";

fn store() -> Option<Arc<S3LogStore>> {
    let ep = std::env::var("FIREWEED_S3_TEST_ENDPOINT").ok()?;
    let s = S3LogStore::new(S3Config {
        bucket: "fireweed-local-test".into(),
        region: "us-east-1".into(),
        endpoint: Some(ep),
        credentials: Some(("spike".into(), "spikespike".into())),
        force_path_style: true,
    })
    .unwrap();
    s.ensure_bucket().unwrap();
    Some(Arc::new(s))
}

fn unique(tag: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{tag}-{t}-{}", N.fetch_add(1, Ordering::SeqCst))
}

#[test]
fn put_if_absent_is_exclusive() {
    let Some(s) = store() else {
        eprintln!("FIREWEED_S3_TEST_ENDPOINT is not set; skipping");
        return;
    };
    let k = format!("{}/x/00000000000000000000", unique("pia"));
    assert!(s.put_if_absent(&k, b"first").unwrap());
    assert!(!s.put_if_absent(&k, b"second").unwrap());
    assert_eq!(s.get(&k).unwrap().as_deref(), Some(&b"first"[..]));
    assert_eq!(s.get(&format!("{k}-missing")).unwrap(), None);
    assert_eq!(s.list(&k).unwrap(), vec![k.clone()]);
}

fn engine(store: &Arc<S3LogStore>, prefix: &str, epoch: u64) -> (Local, Session) {
    let dir = std::env::temp_dir().join(unique("fireweed-dsl-local-s3"));
    let mut cfg = Config::new(dir, Backend::TursoMvcc);
    let mut s = Shipping::new(store.clone(), prefix, epoch);
    s.interval = Duration::from_millis(5);
    s.checkpoint_bytes = 64 << 10;
    cfg.shipping = Some(s);
    let l = Local::open(cfg).unwrap();
    let mut sess = l.session();
    sess.set_now(Some(T0)).unwrap();
    (l, sess)
}

fn enqueue(
    s: &Session,
    id: &str,
    keys: &[String],
    level: Option<Durability>,
) -> Result<Response, Error> {
    let rows: Vec<_> = keys
        .iter()
        .map(|k| json!({"key": k, "body": {"pad": "x".repeat(200)}}))
        .collect();
    let mut p: Program = serde_json::from_value(json!({
        "request_id": id, "issued_at": T0,
        "statements": [{"insert": {"into": "work", "rows": rows}}],
    }))
    .unwrap();
    p.durability = level;
    s.execute("t", "s", &p)
}

fn drain(s: &Session) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for n in 0.. {
        let p: Program = serde_json::from_value(json!({
            "request_id": format!("d{n}"), "issued_at": T0,
            "statements": [{"claim": {"from": "work", "limit": 1000, "lease": "60s", "worker": "w"}}],
        }))
        .unwrap();
        let r = s.execute("t", "s", &p).unwrap();
        let items = r.results[0].as_array().unwrap().clone();
        if items.is_empty() {
            break;
        }
        out.extend(items.iter().map(|i| i["key"].as_str().unwrap().to_owned()));
    }
    out
}

/// Durable restore across checkpoints, then the fence, on S3.
#[test]
fn restore_and_fence_on_s3() {
    let Some(s) = store() else {
        eprintln!("FIREWEED_S3_TEST_ENDPOINT is not set; skipping");
        return;
    };
    let prefix = unique("fleet");
    let (_a, sa) = engine(&s, &prefix, 1);
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();
    sa.apply_schema("t", "s", &schema, None).unwrap();
    let mut expect = BTreeSet::new();
    for b in 0..20 {
        let ks: Vec<String> = (0..50).map(|i| format!("b{b:02}-{i:03}")).collect();
        let level = (b == 19).then_some(Durability::Durable);
        let r = enqueue(&sa, &format!("e{b}"), &ks, level).unwrap();
        if level.is_some() {
            assert_eq!(r.durability, Durability::Durable);
        }
        expect.extend(ks);
    }
    let (b, sb) = engine(&s, &prefix, 2);
    // The control plane hands the space to `b` at epoch 2.
    assert!(b.acquire(&SpaceKey::new("t", "s")).unwrap());
    let e = enqueue(&sa, "late", &["late".into()], Some(Durability::Durable)).unwrap_err();
    assert!(is_superseded(&e), "{e}");
    assert_eq!(drain(&sb), expect);
}
