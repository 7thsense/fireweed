//! A consumer's view: the same programs through `Arc<dyn
//! fireweed_dsl::Executor>`, with nothing backend-specific. Each executor's
//! tests call [`through_executor`] from a multi-threaded Tokio runtime.

use std::collections::BTreeSet;
use std::sync::Arc;

use fireweed_dsl::{Executor, Program, Response, Schema, Status, from_yaml};
use serde_json::{Value, json};

use crate::{SCHEMA, TENANT, space};

fn doc(text: &str) -> Program {
    from_yaml(text).unwrap_or_else(|e| panic!("{e}\n{text}"))
}

/// The system clock as RFC 3339 UTC, the `issued_at` a consumer stamps on
/// a request when it first sends it.
fn now() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let (days, s) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        s / 3600,
        s / 60 % 60,
        s % 60
    )
}

/// A program with a fresh request id.
fn request(text: &str) -> Program {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut p = doc(text);
    p.request_id = Some(format!(
        "r{}",
        N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    p.issued_at = Some(now());
    p
}

fn rows(r: &Response, i: usize) -> Vec<Value> {
    r.results[i].as_array().cloned().unwrap_or_default()
}

async fn go(e: &dyn Executor, sp: &str, text: &str) -> Response {
    let r = e
        .execute(TENANT, sp, &request(text))
        .await
        .unwrap_or_else(|err| panic!("{err}\n{text}"));
    assert_eq!(r.status, Status::Committed, "{text}\n{r:?}");
    r
}

/// Creates a space, enqueues, claims from concurrent tasks, settles,
/// batches and sweeps, all through the trait object.
pub async fn through_executor(e: Arc<dyn Executor>) {
    let sp = space("dyn");
    let schema: Schema = from_yaml(SCHEMA).unwrap();
    assert!(e.get_schema(TENANT, &sp).await.unwrap().is_none());
    let applied = e.apply_schema(TENANT, &sp, &schema, None).await.unwrap();
    let stored = e
        .get_schema(TENANT, &sp)
        .await
        .unwrap()
        .expect("stored schema");
    assert_eq!(stored.queues.keys().collect::<Vec<_>>(), ["work"]);
    // Applying again with the stored version is accepted.
    e.apply_schema(TENANT, &sp, &schema, Some(applied.version))
        .await
        .unwrap();

    let items: Vec<String> = (0..60)
        .map(|i| format!("{{key: k{i}, priority: {}, campaign: c{}}}", i % 5, i % 2))
        .collect();
    let r = go(
        &*e,
        &sp,
        &format!(
            "statements:\n  - insert: {{into: work, rows: [{}]}}\n",
            items.join(", ")
        ),
    )
    .await;
    assert_eq!(rows(&r, 0).len(), 60);

    // Four workers claim concurrently; no item is leased twice.
    let workers: Vec<_> = (0..4)
        .map(|w| {
            let e = e.clone();
            let sp = sp.clone();
            tokio::spawn(async move {
                let mut got = vec![];
                loop {
                    let r = go(
                        &*e,
                        &sp,
                        &format!("statements:\n  - claim: {{from: work, limit: 4, lease: 60s, worker: w{w}}}\n"),
                    )
                    .await;
                    let batch = rows(&r, 0);
                    if batch.is_empty() {
                        break got;
                    }
                    got.extend(batch);
                }
            })
        })
        .collect();
    let mut claimed = vec![];
    for w in workers {
        claimed.extend(w.await.unwrap());
    }
    let ids: BTreeSet<i64> = claimed.iter().map(|i| i["id"].as_i64().unwrap()).collect();
    assert_eq!(
        (claimed.len(), ids.len()),
        (60, 60),
        "an item was leased twice"
    );

    // Settle every lease in one statement.
    let refs: Vec<String> = claimed
        .iter()
        .map(|i| {
            format!(
                "{{id: {}, token: \"{}\"}}",
                i["id"],
                i["token"].as_str().unwrap()
            )
        })
        .collect();
    let r = go(
        &*e,
        &sp,
        &format!(
            "statements:\n  - settle: {{queue: work, outcome: complete, items: [{}]}}\n",
            refs.join(", ")
        ),
    )
    .await;
    assert!(rows(&r, 0).iter().all(|s| s["status"] == "ok"), "{r:?}");

    // A batch: each program gets its own result.
    let batch = [
        doc(
            "statements:\n  - select: {from: work, where: {eq: [campaign, c0]}, aggregate: {n: count}, limit: 1}\n",
        ),
        request("statements:\n  - insert: {into: nope, rows: [{key: x}]}\n"),
    ];
    let out = e.execute_batch(TENANT, &sp, &batch).await.unwrap();
    assert_eq!(rows(out[0].as_ref().unwrap(), 0), vec![json!({"n": 30})]);
    assert!(out[1].is_err(), "a program naming no object is refused");

    // Nothing has expired yet.
    let swept = e.sweep(TENANT, &sp, 100).await.unwrap();
    assert_eq!(swept.expired_leases, 0);

    // A missing space is reported, not created.
    let missing = e
        .execute(
            TENANT,
            &space("none"),
            &doc("statements:\n  - claim: {from: work, limit: 1, lease: 1s, worker: w}\n"),
        )
        .await;
    assert!(missing.is_err());
}
