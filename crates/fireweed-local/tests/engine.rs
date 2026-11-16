//! Local-engine checks the shared suite cannot express (its SHARE-1,
//! DUR-3, DUR-5 and DUR-6 are skipped there): a second engine on a held
//! space, `Durable` restore across checkpoints, takeover and the epoch
//! fence, `DurabilityPending`, and backpressure. The log store is a local
//! directory standing in for S3.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use fireweed_interface::*;
use fireweed_local::ship::{DirLogStore, LogStore, Shipping};
use fireweed_local::{Backend, Config, LocalDataPlane};
use futures::executor::block_on;

fn scratch(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-local-engine-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn space() -> SpaceKey {
    SpaceKey::new("t", "s")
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

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(1_700_000_000_000))
}

fn engine(
    dir: &PathBuf,
    ship: Option<Shipping>,
    clock: &Arc<ManualClock>,
) -> DpResult<LocalDataPlane> {
    let mut cfg = Config::new(dir, Backend::TursoMvcc);
    cfg.shipping = ship;
    LocalDataPlane::open(cfg, clock.clone())
}

fn shipping(store: &Arc<dyn LogStore>, epoch: u64) -> Shipping {
    let mut s = Shipping::new(store.clone(), "fleet", epoch);
    s.interval = Duration::from_millis(2);
    s.durable_wait = Duration::from_secs(5);
    s
}

fn create(dp: &LocalDataPlane) {
    block_on(dp.apply_schema(ApplySchemaRequest {
        space: space(),
        schema: schema(),
        expected_version: None,
        min_durability: None,
    }))
    .unwrap();
}

fn header(id: &str, level: Option<DurabilityLevel>) -> WriteHeader {
    let mut h = WriteHeader::new(space(), id);
    h.min_durability = level;
    h
}

fn enqueue(
    dp: &LocalDataPlane,
    id: &str,
    keys: impl IntoIterator<Item = String>,
    level: Option<DurabilityLevel>,
) -> DpResult<EnqueueResponse> {
    block_on(
        dp.enqueue(EnqueueRequest {
            header: header(id, level),
            queue: ObjectName::new("work"),
            items: keys
                .into_iter()
                .enumerate()
                .map(|(i, k)| {
                    let mut it = NewItem::new(Some(&k), PriorityValue::Int(i as i64));
                    it.body = Some(Body::Json(serde_json::json!({ "pad": "x".repeat(200) })));
                    it
                })
                .collect(),
            on_key_conflict: KeyConflict::Duplicate,
        }),
    )
}

/// Every pending item's key, by claiming them all.
fn drain_keys(dp: &LocalDataPlane, tag: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    for n in 0.. {
        let r = block_on(dp.claim(ClaimRequest::new(
            header(&format!("{tag}-{n}"), None),
            "work",
            "w",
            1000,
            60_000,
        )))
        .unwrap();
        if r.items.is_empty() {
            break;
        }
        keys.extend(
            r.items
                .into_iter()
                .map(|i| i.client_item_key.as_str().to_owned()),
        );
    }
    keys
}

fn keys(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:05}")).collect()
}

/// SHARE-1: a second engine opening a held space gets `SpaceBusy`; after
/// the holder is gone, it opens.
#[test]
fn second_engine_gets_space_busy() {
    let dir = scratch("busy");
    let c = clock();
    let a = engine(&dir, None, &c).unwrap();
    create(&a);
    enqueue(&a, "e1", keys("a", 3), None).unwrap();
    let b = engine(&dir, None, &c).unwrap();
    assert_eq!(
        enqueue(&b, "e2", keys("b", 1), None).unwrap_err(),
        DataPlaneError::SpaceBusy
    );
    drop(a);
    assert_eq!(drain_keys(&b, "d").len(), 3);
}

/// Tracked commits survive a reopen of the engine's own storage.
#[test]
fn tracked_survives_reopen() {
    let dir = scratch("reopen");
    let c = clock();
    {
        let a = engine(&dir, None, &c).unwrap();
        create(&a);
        let r = enqueue(&a, "e1", keys("k", 50), None).unwrap();
        assert_eq!(r.durability, DurabilityLevel::Tracked);
    }
    let b = engine(&dir, None, &c).unwrap();
    assert_eq!(drain_keys(&b, "d").len(), 50);
}

/// DUR-5: `Durable` commits survive loss of the local storage. The new
/// owner restores from the log across several checkpoints and bases.
#[test]
fn durable_survives_loss_of_local_storage() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let c = clock();
    let mut expect = BTreeSet::new();
    {
        let mut s = shipping(&store, 1);
        s.checkpoint_bytes = 64 << 10;
        let a = engine(&scratch("a"), Some(s), &c).unwrap();
        create(&a);
        for b in 0..40 {
            let ks = keys(&format!("b{b:02}-"), 50);
            let level = if b % 4 == 3 {
                Some(DurabilityLevel::Durable)
            } else {
                None
            };
            let r = enqueue(&a, &format!("e{b}"), ks.clone(), level).unwrap();
            if level.is_some() {
                assert_eq!(r.durability, DurabilityLevel::Durable);
            }
            expect.extend(ks);
        }
        // The last commit was Durable, so (prefix property) every commit is
        // stored. The machine is now lost: its directory is never reused.
    }
    let b = engine(&scratch("b"), Some(shipping(&store, 2)), &c).unwrap();
    let got = drain_keys(&b, "d");
    assert_eq!(got.len(), expect.len());
    assert_eq!(got, expect);
    // The restored engine checkpoints and ships page deltas against the
    // image it restored; a third owner restores through them.
    {
        let mut s = shipping(&store, 2);
        s.checkpoint_bytes = 64 << 10;
        drop(b);
        let b = engine(
            &scratch("b2"),
            Some({
                let mut s3 = s.clone();
                s3.epoch = 3;
                s3
            }),
            &c,
        )
        .unwrap();
        let mut more = BTreeSet::new();
        for n in 0..20 {
            let ks = keys(&format!("m{n:02}-"), 50);
            enqueue(&b, &format!("m{n}"), ks.clone(), None).unwrap();
            more.extend(ks);
        }
        enqueue(&b, "last", keys("z", 1), Some(DurabilityLevel::Durable)).unwrap();
        more.insert("z00000".into());
        s.epoch = 4;
        let d = engine(&scratch("d"), Some(s), &c).unwrap();
        // Everything drained by `b` at epoch 2 stays leased; the new items
        // are pending.
        assert_eq!(drain_keys(&d, "x"), more);
    }
    // Byte 4 of a log object is its kind: 2 a full base, 3 a page delta.
    let kinds: Vec<u8> = store
        .list("fleet/74/s/log/")
        .unwrap()
        .iter()
        .map(|k| store.get(k).unwrap().unwrap()[4])
        .collect();
    let (bases, deltas) = (
        kinds.iter().filter(|k| **k == 2).count(),
        kinds.iter().filter(|k| **k == 3).count(),
    );
    assert!(deltas > bases, "bases {bases}, deltas {deltas}");
}

/// A clean handover (close, then open at the next epoch elsewhere) keeps
/// every commit, including `Tracked` ones (API-006 §Local engine rule 5).
#[test]
fn clean_handover_keeps_tracked_commits() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let c = clock();
    {
        let a = engine(&scratch("a"), Some(shipping(&store, 1)), &c).unwrap();
        create(&a);
        enqueue(&a, "e1", keys("k", 30), None).unwrap();
        // A claim charges an attempt; the charge moves with the log.
        let r = block_on(a.claim(ClaimRequest::new(
            header("c1", None),
            "work",
            "w",
            10,
            60_000,
        )))
        .unwrap();
        assert_eq!(r.items.len(), 10);
        a.close().unwrap();
    }
    let b = engine(&scratch("b"), Some(shipping(&store, 2)), &c).unwrap();
    // 20 pending; the 10 leased are not claimable until their lease ends.
    assert_eq!(drain_keys(&b, "d").len(), 20);
    c.advance(61_000);
    // Then all 30 leases (10 from `a`, 20 from `b`) have ended.
    assert_eq!(drain_keys(&b, "e").len(), 30);
}

/// Rule 4: after a higher epoch takes over, the old engine's next upload
/// fails, and its requests, including one waiting for `Durable`, fail with
/// `InstanceSuperseded`. The new owner has every `Durable` commit.
#[test]
fn higher_epoch_fences_the_old_writer() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let c = clock();
    let a = engine(&scratch("a"), Some(shipping(&store, 1)), &c).unwrap();
    create(&a);
    enqueue(&a, "e1", keys("d", 10), Some(DurabilityLevel::Durable)).unwrap();
    // The control plane moves the space while `a` still runs.
    let b = engine(&scratch("b"), Some(shipping(&store, 2)), &c).unwrap();
    enqueue(&b, "e2", keys("n", 5), None).unwrap();
    // The old writer's next Durable commit cannot ship.
    assert_eq!(
        enqueue(&a, "e3", keys("x", 5), Some(DurabilityLevel::Durable)).unwrap_err(),
        DataPlaneError::InstanceSuperseded
    );
    assert!(a.is_fenced(&space()));
    assert_eq!(
        enqueue(&a, "e4", keys("y", 1), None).unwrap_err(),
        DataPlaneError::InstanceSuperseded
    );
    assert_eq!(
        block_on(a.metrics(MetricsRequest {
            space: space(),
            queue: ObjectName::new("work"),
        }))
        .unwrap_err(),
        DataPlaneError::InstanceSuperseded
    );
    let got = drain_keys(&b, "d");
    assert_eq!(got.len(), 15, "{got:?}");
    assert!(!got.iter().any(|k| k.starts_with('x')));
}

/// An engine opened at an epoch below the log's newest is refused.
#[test]
fn lower_epoch_open_is_superseded() {
    let store: Arc<dyn LogStore> = Arc::new(DirLogStore::new(scratch("store")));
    let c = clock();
    let b = engine(&scratch("b"), Some(shipping(&store, 5)), &c).unwrap();
    create(&b);
    b.close().unwrap();
    let a = engine(&scratch("a"), Some(shipping(&store, 4)), &c).unwrap();
    assert_eq!(
        enqueue(&a, "e1", keys("k", 1), None).unwrap_err(),
        DataPlaneError::InstanceSuperseded
    );
}

/// A store that can be paused, to hold shipping back.
struct Gate {
    inner: DirLogStore,
    hold: AtomicBool,
}

impl LogStore for Gate {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
        if self.hold.load(Ordering::SeqCst) {
            return Err("held".into());
        }
        self.inner.put_if_absent(key, body)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.inner.get(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
        self.inner.list(prefix)
    }
}

/// DUR-3 / DUR-6: while shipping is held, a `Durable` request fails with
/// `DurabilityPending { reached: Tracked }` (it committed); `Tracked`
/// requests go on until the unshipped bytes pass the limit, then writes are
/// refused with `RateLimited`. When shipping resumes, everything ships.
#[test]
fn held_shipping_gives_pending_then_backpressure() {
    let gate = Arc::new(Gate {
        inner: DirLogStore::new(scratch("store")),
        hold: AtomicBool::new(false),
    });
    let store: Arc<dyn LogStore> = gate.clone();
    let c = clock();
    let mut s = shipping(&store, 1);
    s.durable_wait = Duration::from_millis(100);
    s.max_unshipped_bytes = 200 << 10;
    let a = engine(&scratch("a"), Some(s), &c).unwrap();
    create(&a);
    gate.hold.store(true, Ordering::SeqCst);
    assert_eq!(
        enqueue(&a, "e1", keys("p", 5), Some(DurabilityLevel::Durable)).unwrap_err(),
        DataPlaneError::DurabilityPending {
            reached: DurabilityLevel::Tracked
        }
    );
    let mut refused = None;
    for n in 0..200 {
        match enqueue(&a, &format!("t{n}"), keys(&format!("t{n}-"), 20), None) {
            Ok(_) => {}
            Err(e) => {
                refused = Some(e);
                break;
            }
        }
    }
    assert!(
        matches!(refused, Some(DataPlaneError::RateLimited { .. })),
        "{refused:?}"
    );
    gate.hold.store(false, Ordering::SeqCst);
    let sh = a.shipper(&space()).unwrap();
    sh.flush().unwrap();
    let (captured, shipped) = sh.watermarks();
    assert_eq!(captured, shipped);
    // A replay of the pending request waits again and now succeeds.
    let r = enqueue(&a, "e1", keys("p", 5), Some(DurabilityLevel::Durable)).unwrap();
    assert_eq!(r.durability, DurabilityLevel::Durable);
}
