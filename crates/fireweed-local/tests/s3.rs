//! The S3 log store against a real S3 API. Needs `--features s3` and
//! `FIREWEED_S3_TEST_ENDPOINT` (for example `http://127.0.0.1:59000`, a
//! MinIO with user `spike` / password `spikespike`); without the endpoint
//! the tests print a notice and pass vacuously.
#![cfg(feature = "s3")]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fireweed_interface::*;
use fireweed_local::s3::{S3Config, S3LogStore};
use fireweed_local::ship::{LogStore, Shipping};
use fireweed_local::{Backend, Config, LocalDataPlane};
use futures::executor::block_on;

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

fn schema() -> SpaceSchema {
    SpaceSchema {
        version: 1,
        request_id_retention_ms: 600_000,
        queues: vec![QueueDecl {
            name: ObjectName::new("work"),
            spec: QueueSpec::basic(PriorityKind::Int64),
            body: BodyKind::Json,
            fields: vec![],
        }],
        tables: vec![],
        reads: vec![],
    }
}

fn space() -> SpaceKey {
    SpaceKey::new("t", "s")
}

fn engine(
    store: &Arc<S3LogStore>,
    prefix: &str,
    epoch: u64,
    c: &Arc<ManualClock>,
) -> LocalDataPlane {
    let dir = std::env::temp_dir().join(unique("fireweed-local-s3"));
    let mut cfg = Config::new(dir, Backend::TursoMvcc);
    let mut s = Shipping::new(store.clone(), prefix, epoch);
    s.interval = Duration::from_millis(5);
    s.checkpoint_bytes = 64 << 10;
    cfg.shipping = Some(s);
    LocalDataPlane::open(cfg, c.clone()).unwrap()
}

fn enqueue(
    dp: &LocalDataPlane,
    id: &str,
    keys: &[String],
    level: Option<DurabilityLevel>,
) -> DpResult<EnqueueResponse> {
    let mut h = WriteHeader::new(space(), id);
    h.min_durability = level;
    block_on(
        dp.enqueue(EnqueueRequest {
            header: h,
            queue: ObjectName::new("work"),
            items: keys
                .iter()
                .enumerate()
                .map(|(i, k)| {
                    let mut it = NewItem::new(Some(k), PriorityValue::Int(i as i64));
                    it.body = Some(Body::Json(serde_json::json!({ "pad": "x".repeat(200) })));
                    it
                })
                .collect(),
            on_key_conflict: KeyConflict::Duplicate,
        }),
    )
}

fn drain(dp: &LocalDataPlane) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for n in 0.. {
        let r = block_on(dp.claim(ClaimRequest::new(
            WriteHeader::new(space(), format!("d{n}")),
            "work",
            "w",
            1000,
            60_000,
        )))
        .unwrap();
        if r.items.is_empty() {
            break;
        }
        out.extend(
            r.items
                .into_iter()
                .map(|i| i.client_item_key.as_str().to_owned()),
        );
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
    let c = Arc::new(ManualClock::new(1_700_000_000_000));
    let a = engine(&s, &prefix, 1, &c);
    block_on(a.apply_schema(ApplySchemaRequest {
        space: space(),
        schema: schema(),
        expected_version: None,
        min_durability: None,
    }))
    .unwrap();
    let mut expect = BTreeSet::new();
    for b in 0..20 {
        let ks: Vec<String> = (0..50).map(|i| format!("b{b:02}-{i:03}")).collect();
        let level = (b == 19).then_some(DurabilityLevel::Durable);
        enqueue(&a, &format!("e{b}"), &ks, level).unwrap();
        expect.extend(ks);
    }
    let b = engine(&s, &prefix, 2, &c);
    // The control plane hands the space to `b` at epoch 2.
    assert!(b.acquire(&space()).unwrap());
    assert_eq!(
        enqueue(&a, "late", &["late".into()], Some(DurabilityLevel::Durable)).unwrap_err(),
        DataPlaneError::InstanceSuperseded
    );
    assert_eq!(drain(&b), expect);
}
