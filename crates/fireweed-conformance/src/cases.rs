//! The cases. Each takes an executor and uses its own space.

use std::collections::{BTreeMap, BTreeSet};

use fireweed_dsl::{
    Durability, Error, InsertStatus, LeaseStatus, Program, RejectReason, Response, Schema,
    StatementResult, Status, from_yaml,
};
use serde_json::{Value, json};

use crate::*;

fn keys(r: &Response, i: usize) -> Vec<String> {
    rows(r, i)
        .iter()
        .map(|x| x["key"].as_str().unwrap().to_owned())
        .collect()
}

pub fn order_by_rejects_non_columns_and_text_sets<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "sort-invalid");
    for select in [
        "fields: [awaits], order_by: [{field: awaits}]",
        "aggregate: {n: count}, group_by: [awaits], order_by: [{field: awaits}]",
        "aggregate: {step: count}, order_by: [{field: step}]",
        "fields: [body], order_by: [{field: body.rank}]",
    ] {
        let result = try_run(
            &mut c,
            &sp,
            &format!(
                "statements:\n  - select: {{from: work, where: {{eq: [campaign, x]}}, {select}, limit: 10}}\n"
            ),
        );
        assert!(
            matches!(result, Err(Error::Invalid(_))),
            "{select}: {result:?}"
        );
    }
}

pub fn order_by_places_nulls_consistently<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "sort-nulls");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: sort-nulls
statements:
  - insert:
      into: work
      rows:
        - {key: missing, campaign: x}
        - {key: high, campaign: x, step: 10}
        - {key: low, campaign: x, step: 2}
  - select: {from: work, where: {eq: [campaign, x]}, fields: [key, step], order_by: [{field: step}], limit: 10}
  - select: {from: work, where: {eq: [campaign, x]}, fields: [key, step], order_by: [{field: step, desc: true}], limit: 10}
  - select: {from: work, where: {eq: [campaign, x]}, aggregate: {n: count}, group_by: [step], order_by: [{field: step}], limit: 10}
  - select: {from: work, where: {eq: [campaign, x]}, aggregate: {n: count}, group_by: [step], order_by: [{field: step, desc: true}], limit: 10}
"#,
    );
    assert_eq!(keys(&r, 1), ["low", "high", "missing"]);
    assert_eq!(keys(&r, 2), ["missing", "high", "low"]);
    assert_eq!(
        rows(&r, 3),
        [
            json!({"step": 2, "n": 1}),
            json!({"step": 10, "n": 1}),
            json!({"step": null, "n": 1})
        ]
    );
    assert_eq!(
        rows(&r, 4),
        [
            json!({"step": null, "n": 1}),
            json!({"step": 10, "n": 1}),
            json!({"step": 2, "n": 1})
        ]
    );
}

fn fill<C: Conn>(c: &mut C, sp: &str, tag: &str, items: impl Iterator<Item = String>) {
    let items: Vec<String> = items.collect();
    for (b, chunk) in items.chunks(1000).enumerate() {
        run(
            c,
            sp,
            &format!(
                "request_id: {tag}{b}\nstatements:\n  - insert: {{into: work, rows: [{}]}}\n",
                chunk.join(", ")
            ),
        );
    }
}

fn due(c: &mut impl Conn, sp: &str) -> Option<i64> {
    let r = c
        .next_due(&[QueueAddress::new(TENANT, sp, "work")])
        .unwrap()
        .remove(0)
        .unwrap();
    r.map(|t| fireweed_dsl::time::parse(&t).expect("RFC 3339"))
}

fn w(body: &str) -> String {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!(
        "request_id: due-{}\n{body}",
        N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    )
}

fn at(t: &str) -> i64 {
    fireweed_dsl::time::parse(t).unwrap()
}

fn claim_at(c: &mut impl Conn, sp: &str, now: &str, lease: &str) -> usize {
    c.set_now(Some(now));
    let doc = w(&format!(
        "statements:\n  - claim: {{from: work, limit: 10, lease: {lease}, worker: w}}\n"
    ));
    rows(&run(c, sp, &doc), 0).len()
}

pub fn next_due_names_the_time_a_claim_succeeds<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "due-first");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    assert_eq!(due(&mut c, &sp), None, "an empty queue");
    run(
        &mut c,
        &sp,
        &w(
            "statements:\n  - insert: {into: work, rows: [{key: a, due: \"2030-01-01T10:00:00Z\"}, {key: b, due: \"2030-01-01T09:00:00Z\"}, {key: c, due: \"2030-01-01T11:00:00Z\"}]}\n",
        ),
    );
    assert_eq!(due(&mut c, &sp), Some(at("2030-01-01T09:00:00Z")));
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T08:59:59Z", "30s"), 0);
    assert_eq!(due(&mut c, &sp), Some(at("2030-01-01T09:00:00Z")));
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T09:00:00Z", "30s"), 1);
    assert_eq!(due(&mut c, &sp), Some(at("2030-01-01T09:00:30Z")));
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T09:00:29Z", "30s"), 0);
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T09:00:30Z", "30s"), 1);
}

pub fn next_due_skips_what_cannot_be_claimed<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "due-skip");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        &w(
            "statements:\n  - insert: {into: work, rows: [{key: a, due: \"2030-01-01T00:00:00Z\"}]}\n",
        ),
    );
    c.set_now(Some("2030-01-01T05:00:00Z"));
    assert_eq!(due(&mut c, &sp), Some(at("2030-01-01T00:00:00Z")));
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T05:00:00Z", "10s"), 1);
    assert_eq!(due(&mut c, &sp), Some(at("2030-01-01T05:00:10Z")));
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T05:00:10Z", "10s"), 1);
    assert_eq!(due(&mut c, &sp), None, "attempts used up");
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T05:01:00Z", "10s"), 0);
    run(
        &mut c,
        &sp,
        &w(
            "statements:\n  - insert: {into: work, rows: [{key: b, due: \"2030-01-01T07:00:00Z\"}]}\n",
        ),
    );
    assert_eq!(due(&mut c, &sp), Some(at("2030-01-01T07:00:00Z")));
    run(&mut c, &sp, &w("statements:\n  - pause: {queue: work}\n"));
    assert_eq!(due(&mut c, &sp), None);
    assert_eq!(claim_at(&mut c, &sp, "2030-01-01T08:00:00Z", "10s"), 0);
    run(&mut c, &sp, &w("statements:\n  - resume: {queue: work}\n"));
    assert_eq!(due(&mut c, &sp), Some(at("2030-01-01T07:00:00Z")));
    run(
        &mut c,
        &sp,
        &w("statements:\n  - update: {target: work, keys: [b], set: {state: complete}}\n"),
    );
    assert_eq!(due(&mut c, &sp), None);
}

pub fn next_due_answers_many_queues_and_missing_spaces<E: Harness>(e: &E) {
    let (mut c, one) = setup(e, "due-many-a");
    let two = space("due-many-b");
    let s: Schema = from_yaml(SCHEMA).unwrap();
    c.apply_schema(TENANT, &two, &s, None).unwrap();
    let gone = space("due-many-gone");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &one,
        &w(
            "statements:\n  - insert: {into: work, rows: [{key: a, due: \"2030-02-01T00:00:00Z\"}]}\n",
        ),
    );
    run(
        &mut c,
        &two,
        &w(
            "statements:\n  - insert: {into: work, rows: [{key: a, due: \"2030-03-01T00:00:00Z\"}]}\n",
        ),
    );
    let asked = [
        QueueAddress::new(TENANT, &two, "work"),
        QueueAddress::new(TENANT, &gone, "work"),
        QueueAddress::new(TENANT, &one, "work"),
        QueueAddress::new(TENANT, &one, "nope"),
        QueueAddress::new("", &one, "work"),
    ];
    let got = c.next_due(&asked).unwrap();
    assert_eq!(got.len(), 5);
    assert_eq!(
        got[0].as_ref().unwrap().as_deref().map(at),
        Some(at("2030-03-01T00:00:00Z"))
    );
    assert!(matches!(got[1], Err(Error::SpaceNotFound)));
    assert_eq!(
        got[2].as_ref().unwrap().as_deref().map(at),
        Some(at("2030-02-01T00:00:00Z"))
    );
    assert!(matches!(got[3], Err(Error::Invalid(_))));
    assert!(matches!(got[4], Err(Error::Invalid(_))));
    assert!(c.next_due(&[]).unwrap().is_empty());
}

pub fn schema_changes_only_add<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "ddl");
    let mut s: Schema = from_yaml(SCHEMA).unwrap();
    assert!(!c.apply_schema(TENANT, &sp, &s, Some(1)).unwrap().changed);
    s.version = 2;
    s.queues.get_mut("work").unwrap().fields.insert(
        "region".into(),
        from_yaml("{type: text, index: true}").unwrap(),
    );
    assert_eq!(
        c.apply_schema(TENANT, &sp, &s, Some(5)),
        Err(Error::SchemaConflict { current: Some(1) })
    );
    assert!(matches!(
        c.apply_schema(TENANT, &sp, &s, Some(1)),
        Err(Error::Invalid(_))
    ));
    s.queues
        .get_mut("work")
        .unwrap()
        .fields
        .insert("region".into(), from_yaml("{type: text}").unwrap());
    s.queues.insert(
        "later".into(),
        from_yaml("{fields: {tag: {type: text, index: true}}}").unwrap(),
    );
    assert!(c.apply_schema(TENANT, &sp, &s, Some(1)).unwrap().changed);
    assert_eq!(c.get_schema(TENANT, &sp).unwrap().unwrap().version, 2);
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: n1
statements:
  - insert: {into: work, rows: [{key: r1, region: eu}]}
  - insert: {into: later, rows: [{key: l1, tag: x}]}
  - select: {from: work, where: {eq: [key, r1]}, fields: [region], limit: 1}
  - select: {from: later, where: {eq: [tag, x]}, fields: [key], limit: 1}
"#,
    );
    assert_eq!(rows(&r, 2), vec![json!({"region": "eu"})]);
    assert_eq!(rows(&r, 3), vec![json!({"key": "l1"})]);
    s.version = 3;
    s.queues.get_mut("work").unwrap().fields.remove("step");
    assert!(matches!(
        c.apply_schema(TENANT, &sp, &s, Some(2)),
        Err(Error::Invalid(_))
    ));
    let other = space("ddl-new");
    assert_eq!(
        c.apply_schema(TENANT, &other, &s, Some(1)),
        Err(Error::SchemaConflict { current: None })
    );
    assert_eq!(c.get_schema(TENANT, &space("ddl-none")).unwrap(), None);
}

pub fn enqueue_claim_settle<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "queue");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: e1
statements:
  - insert:
      into: work
      rows:
        - {key: a, priority: 2, campaign: c1, body: {n: 1}}
        - {key: b, priority: 1, campaign: c1}
        - {key: c, priority: 3, campaign: c2, after: 1h}
  - insert: {into: work, rows: [{key: a, priority: 9}]}
"#,
    );
    let ins = rows(&r, 0);
    assert_eq!(
        ins.iter()
            .map(|e| e["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["inserted", "inserted", "inserted"]
    );
    assert_eq!(rows(&r, 1)[0]["status"], "exists");
    assert_eq!(rows(&r, 1)[0]["id"], ins[0]["id"]);

    let r = run(
        &mut c,
        &sp,
        "request_id: c1\nstatements:\n  - claim: {from: work, limit: 5, lease: 30s, worker: w1}\n",
    );
    let got = rows(&r, 0);
    assert_eq!(keys(&r, 0), ["b", "a"]);
    assert_eq!(got[1]["body"], json!({"n": 1}));
    assert_eq!(got[0]["attempts"], json!(1));
    let (b, tok_b) = (
        got[0]["id"].clone(),
        got[0]["token"].as_str().unwrap().to_owned(),
    );
    let a = got[1]["id"].clone();

    let r = run(
        &mut c,
        &sp,
        &format!(
            r#"
request_id: s1
statements:
  - settle: {{queue: work, outcome: complete, items: [{{id: {b}, token: "{tok_b}"}}, {{id: {a}, token: wrong}}], set: {{step: 5}}}}
"#
        ),
    );
    assert_eq!(
        rows(&r, 0),
        vec![
            json!({"id": b, "status": "ok"}),
            json!({"id": a, "status": "stale"})
        ]
    );

    let r = run(
        &mut c,
        &sp,
        r#"
statements:
  - select:
      from: work
      where: {in: [campaign, [c1, c2]]}
      aggregate: {n: count}
      group_by: [state]
      order_by: [{field: state}]
      limit: 10
  - select: {from: work, where: {eq: [key, b]}, fields: [state, step, version], limit: 1}
"#,
    );
    assert_eq!(
        rows(&r, 0),
        vec![
            json!({"state": "complete", "n": 1}),
            json!({"state": "leased", "n": 1}),
            json!({"state": "pending", "n": 1}),
        ]
    );
    let row = &rows(&r, 1)[0];
    assert_eq!(
        (&row["state"], &row["step"]),
        (&json!("complete"), &json!(5))
    );
    assert!(row["version"].as_i64().unwrap() >= 3, "{row}");

    run(
        &mut c,
        &sp,
        "request_id: p1\nstatements:\n  - pause: {queue: work}\n",
    );
    let r = run(
        &mut c,
        &sp,
        "request_id: c2\nstatements:\n  - claim: {from: work, limit: 5, lease: 30s, worker: w1, eligible_at: \"2100-01-01T00:00:00Z\"}\n",
    );
    assert!(rows(&r, 0).is_empty());
    run(
        &mut c,
        &sp,
        "request_id: p2\nstatements:\n  - resume: {queue: work}\n",
    );
    let r = run(
        &mut c,
        &sp,
        "request_id: c3\nstatements:\n  - claim: {from: work, limit: 5, lease: 30s, worker: w1, eligible_at: \"2100-01-01T00:00:00Z\"}\n",
    );
    assert_eq!(keys(&r, 0), ["c"]);
}

pub fn concurrent_claims_never_lease_an_item_twice<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "race");
    fill(
        &mut c,
        &sp,
        "fill",
        (0..200).map(|i| format!("{{key: k{i}, priority: {}}}", i % 7)),
    );
    let all: Vec<i64> = std::thread::scope(|s| {
        let tasks: Vec<_> = (0..4)
            .map(|w| {
                let sp = sp.clone();
                s.spawn(move || {
                    let mut c = e.connect();
                    let mut got = vec![];
                    for n in 0..40 {
                        let r = run(&mut c, &sp, &format!("request_id: w{w}-{n}\nstatements:\n  - claim: {{from: work, limit: 3, lease: 60s, worker: w{w}}}\n"));
                        got.extend(rows(&r, 0).into_iter().map(|i| i["id"].as_i64().unwrap()));
                    }
                    got
                })
            })
            .collect();
        tasks.into_iter().flat_map(|t| t.join().unwrap()).collect()
    });
    let distinct: BTreeSet<_> = all.iter().collect();
    assert_eq!(all.len(), 200, "every item claimed once");
    assert_eq!(distinct.len(), 200, "an item was leased twice");
}

pub fn lease_expiry_reclaims_then_fails_at_max_attempts<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "expiry");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        "request_id: e\nstatements:\n  - insert: {into: work, rows: [{key: x, campaign: c}]}\n",
    );
    let claim = |n: u32| {
        format!(
            "request_id: c{n}\nstatements:\n  - claim: {{from: work, limit: 1, lease: 10s, worker: w}}\n"
        )
    };
    let r = run(&mut c, &sp, &claim(1));
    let first = rows(&r, 0)[0].clone();
    assert!(rows(&run(&mut c, &sp, &claim(2)), 0).is_empty());
    c.set_now(Some("2030-01-01T00:00:11Z"));
    let r = run(
        &mut c,
        &sp,
        &format!(
            "request_id: r1\nstatements:\n  - renew: {{queue: work, items: [{{id: {}, token: \"{}\"}}], lease: 10s}}\n",
            first["id"],
            first["token"].as_str().unwrap()
        ),
    );
    assert_eq!(rows(&r, 0)[0]["status"], "stale");
    let r = run(&mut c, &sp, &claim(3));
    assert_eq!(rows(&r, 0)[0]["attempts"], json!(2));
    c.set_now(Some("2030-01-01T00:00:30Z"));
    assert!(rows(&run(&mut c, &sp, &claim(4)), 0).is_empty());
    let state =
        "statements:\n  - select: {from: work, where: {eq: [key, x]}, fields: [state], limit: 1}\n";
    assert_eq!(
        rows(&run(&mut c, &sp, state), 0),
        vec![json!({"state": "failed"})]
    );
    let swept = c.sweep(TENANT, &sp, 100).unwrap();
    assert_eq!(swept.expired_leases, 1);
    assert_eq!(
        rows(&run(&mut c, &sp, state), 0),
        vec![json!({"state": "failed"})]
    );
}

pub fn replay_conflict_and_recorded_rejection<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "replay");
    let doc = "request_id: r1\nstatements:\n  - insert: {into: work, rows: [{key: a}]}\n";
    let first = run(&mut c, &sp, doc);
    let again = run(&mut c, &sp, doc);
    assert!(again.replayed);
    assert_eq!(again.results, first.results);
    let other = "request_id: r1\nstatements:\n  - insert: {into: work, rows: [{key: b}]}\n";
    assert_eq!(try_run(&mut c, &sp, other), Err(Error::RequestIdConflict));

    let rej = r#"
request_id: r2
statements:
  - insert: {into: work, rows: [{key: new1}]}
  - insert: {into: work, rows: [{key: a}], on_conflict: reject}
"#;
    let r = run(&mut c, &sp, rej);
    assert_eq!(r.status, Status::Rejected);
    assert_eq!(
        r.rejected.as_ref().unwrap().reason,
        RejectReason::KeyConflict
    );
    assert_eq!(r.rejected.as_ref().unwrap().statement, 1);
    let replay = run(&mut c, &sp, rej);
    assert!(replay.replayed && replay.status == Status::Rejected);
    let n = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {eq: [key, new1]}, aggregate: {n: count}, limit: 1}\n",
    );
    assert_eq!(rows(&n, 0), vec![json!({"n": 0})]);
}

pub fn counters_merge_rules_and_steps<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "tables");
    let bump = |n: u32| {
        format!(
            r#"
request_id: b{n}
statements:
  - insert: {{into: slots, rows: [{{contact: c1, hour: "2030-01-01T10:00:00Z", count: 0}}]}}
  - update:
      target: slots
      keys: [{{contact: c1, hour: "2030-01-01T10:00:00Z"}}]
      where: {{lt: [count, 2]}}
      set: {{count: {{add: [{{field: count}}, 1]}}}}
      expect: {{min: 1, max: 1}}
"#
        )
    };
    assert_eq!(run(&mut c, &sp, &bump(1)).status, Status::Committed);
    assert_eq!(run(&mut c, &sp, &bump(2)).status, Status::Committed);
    let third = run(&mut c, &sp, &bump(3));
    assert_eq!(third.rejected.unwrap().reason, RejectReason::ExpectUnmet);

    let lower = |id: &str, ov: bool| {
        format!(
            r#"
request_id: {id}
statements:
  - update: {{target: slots, keys: [{{contact: c1, hour: "2030-01-01T10:00:00Z"}}], set: {{count: 0}}, override_merge: {ov}}}
"#
        )
    };
    assert_eq!(
        run(&mut c, &sp, &lower("l1", false))
            .rejected
            .unwrap()
            .reason,
        RejectReason::MergeViolation
    );
    assert_eq!(
        run(&mut c, &sp, &lower("l2", true)).status,
        Status::Committed
    );

    let r = run(
        &mut c,
        &sp,
        r#"
request_id: s1
statements:
  - insert: {into: supp, rows: [{address: x, reasons: [bounce]}]}
  - update: {target: supp, keys: [{address: x}], set: {reasons: {set_add: [stop, bounce]}}}
  - select: {from: supp, where: {eq: [address, x]}, fields: [reasons], limit: 1}
"#,
    );
    assert_eq!(rows(&r, 2), vec![json!({"reasons": ["bounce", "stop"]})]);
    let r = run(
        &mut c,
        &sp,
        "request_id: s2\nstatements:\n  - update: {target: supp, keys: [{address: x}], set: {reasons: {set_remove: [stop]}}}\n",
    );
    assert_eq!(r.rejected.unwrap().reason, RejectReason::MergeViolation);
    let r = run(
        &mut c,
        &sp,
        "request_id: s3\nstatements:\n  - insert: {into: supp, rows: [{address: x, reasons: [bounce, stop, spam]}], on_conflict: update}\n  - select: {from: supp, where: {eq: [address, x]}, fields: [reasons], limit: 1}\n",
    );
    assert_eq!(rows(&r, 0)[0]["status"], "updated");
    assert_eq!(
        rows(&r, 1),
        vec![json!({"reasons": ["bounce", "spam", "stop"]})]
    );
    let r = run(
        &mut c,
        &sp,
        "request_id: s4\nstatements:\n  - insert: {into: supp, rows: [{address: x, reasons: [spam]}], on_conflict: update}\n",
    );
    assert_eq!(r.rejected.unwrap().reason, RejectReason::MergeViolation);
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: send1
statements:
  - assert: {target: supp, keys: [{address: x}], expect: {max: 0}}
  - insert: {into: work, rows: [{key: send-x}]}
"#,
    );
    assert_eq!(r.rejected.unwrap().reason, RejectReason::ExpectUnmet);

    fill(
        &mut c,
        &sp,
        "fill",
        (0..25).map(|i| format!("{{key: s{i}, campaign: bulk}}")),
    );
    let (mut after, mut steps, mut total) = (None::<i64>, 0, 0);
    loop {
        let a = after
            .map(|a| format!(", {{gt: [id, {a}]}}"))
            .unwrap_or_default();
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: step{steps}\nstatements:\n  - update: {{target: work, where: {{and: [{{eq: [campaign, bulk]}}{a}]}}, set: {{step: 1}}, limit: 10, on_limit: step}}\n"
            ),
        );
        let out = &r.results[0];
        total += out["matched"].as_u64().unwrap();
        steps += 1;
        if out.get("more").is_none() {
            break;
        }
        after = out["last"].as_i64();
    }
    assert_eq!((steps, total), (3, 25));
    let r = run(
        &mut c,
        &sp,
        "request_id: big\nstatements:\n  - update: {target: work, where: {eq: [campaign, bulk]}, set: {step: 2}, limit: 10}\n",
    );
    assert_eq!(r.rejected.unwrap().reason, RejectReason::LimitExceeded);
    let r = run(
        &mut c,
        &sp,
        "request_id: del1\nstatements:\n  - delete: {target: work, where: {eq: [campaign, bulk]}, limit: 10}\n",
    );
    assert_eq!(r.rejected.unwrap().reason, RejectReason::LimitExceeded);
    let r = run(
        &mut c,
        &sp,
        "request_id: del2\nstatements:\n  - delete: {target: work, where: {eq: [campaign, bulk]}, limit: 100, expect: {min: 25}}\n  - select: {from: work, where: {eq: [campaign, bulk]}, aggregate: {n: count}, limit: 1}\n",
    );
    assert_eq!(r.results[0], json!({"matched": 25, "met": true}));
    assert_eq!(rows(&r, 1), vec![json!({"n": 0})]);
}

pub fn sequenced_ids_body_patches_and_reads<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "misc");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: t1
statements:
  - insert: {into: timeline, rows: [{instance: 1, event: a}, {instance: 1, event: b}]}
  - insert: {into: timeline, rows: [{instance: 2, event: c}]}
"#,
    );
    let ids: Vec<i64> = [rows(&r, 0), rows(&r, 1)]
        .concat()
        .iter()
        .map(|e| e["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [1, 2, 3]);

    let r = run(
        &mut c,
        &sp,
        r#"
request_id: i1
statements:
  - insert: {into: work, rows: [{key: inst, awaits: [evt-1, evt-2], body: {audit: []}}]}
  - claim: {from: work, limit: 1, lease: 30s, worker: w}
"#,
    );
    let it = rows(&r, 1)[0].clone();
    let patch = format!(
        r#"
request_id: i2
statements:
  - settle:
      outcome: release
      queue: work
      items: [{{id: {}, token: "{}"}}]
      set: {{awaits: {{set_remove: [evt-1]}}}}
      body:
        - {{set: /node/name, value: welcome}}
        - {{append: /audit, value: 1, keep_last: 2}}
        - {{append: /audit, value: 2, keep_last: 2}}
        - {{append: /audit, value: 3, keep_last: 2}}
      require_all: true
"#,
        it["id"],
        it["token"].as_str().unwrap()
    );
    assert_eq!(run(&mut c, &sp, &patch).status, Status::Committed);
    let r = run(
        &mut c,
        &sp,
        r#"
statements:
  - select: {from: work, where: {eq: [key, inst]}, fields: [body, attempts, state, awaits], limit: 1}
  - read: {name: awaiting, version: 1, params: {wait: evt-2}}
  - read: {name: awaiting, version: 1, params: {wait: evt-1}}
"#,
    );
    assert_eq!(
        rows(&r, 0),
        vec![
            json!({"body": {"audit": [2, 3], "node": {"name": "welcome"}}, "attempts": 0, "state": "pending", "awaits": ["evt-2"]})
        ]
    );
    assert_eq!(rows(&r, 1).len(), 1);
    assert!(rows(&r, 2).is_empty());
}

pub fn programs_that_break_the_rules_are_refused<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "refuse");
    let bad = [
        "statements:\n  - select: {from: work, where: {eq: [step, 1]}, fields: [id], limit: 1}\n",
        "statements:\n  - insert: {into: work, rows: [{key: a}]}\n",
        "request_id: x\nstatements:\n  - update: {target: work, ids: [1], set: {version: 3}}\n",
        "request_id: x\nstatements:\n  - update: {target: work, ids: [1], set: {state: done}}\n",
        "statements:\n  - select: {from: work, where: {eq: [campaign, 3]}, fields: [id], limit: 1}\n",
        "statements:\n  - select: {from: work, where: {eq: [nope, a]}, fields: [id], limit: 1}\n",
        "statements:\n  - select: {from: work, where: {lt: [due_at, {now: {}}]}, fields: [id], limit: 1}\n",
        "statements:\n  - select: {from: work, where: {ge: [id, 0]}, fields: [id], limit: 1}\n",
        "statements:\n  - select: {from: work, where: {eq: [campaign, {field: campaign}]}, fields: [id], limit: 1}\n",
        "request_id: x\nstatements:\n  - claim: {from: work, limit: 1, lease: 30s, worker: w, where: {eq: [step, 1]}}\n",
        "statements:\n  - select: {from: work, where: {and: [{eq: [campaign, c]}, {exists: {in: work, match: {email: x}}}]}, fields: [id], limit: 1}\n",
        "request_id: x\nstatements:\n  - insert: {into: work, rows: [{key: a}, {key: a}]}\n",
        "request_id: x\nstatements:\n  - insert: {into: timeline, rows: [{instance: 1, event: a}]}\n  - insert: {into: work, rows: [{key: a}]}\n",
        "request_id: y\nstatements:\n  - insert: {into: slots, rows: [{contact: c, hour: \"not a time\"}]}\n",
    ];
    for doc in bad {
        assert!(
            matches!(try_run(&mut c, &sp, doc), Err(Error::Invalid(_))),
            "{doc}"
        );
    }
    assert_eq!(
        try_run(
            &mut c,
            "no-such-space",
            "statements:\n  - pause: {queue: work}\n"
        ),
        Err(Error::SpaceNotFound)
    );
}

/// Claims, indexed selects and keyed updates never scan the queue table whole (ADR-027 D41).
pub fn statements_use_indexes_not_table_scans<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "index");
    fill(
        &mut c,
        &sp,
        "f",
        (0..5000).map(|i| {
            format!(
                "{{key: k{}-{}, campaign: c{}, priority: {}}}",
                i / 1000,
                i % 1000,
                i % 1000 % 50,
                i % 1000 % 9
            )
        }),
    );
    c.analyze(TENANT, &sp);
    let before = c.table_scans(TENANT, &sp);
    run(
        &mut c,
        &sp,
        r#"
request_id: x1
statements:
  - claim: {from: work, limit: 10, lease: 30s, worker: w}
  - claim: {from: work, limit: 5, lease: 30s, worker: w, where: {eq: [campaign, c9]}}
  - select: {from: work, where: {eq: [campaign, c7]}, aggregate: {n: count}, limit: 1}
  - select: {from: work, where: {eq: [campaign, c8]}, aggregate: {n: count}, group_by: [state], limit: 5}
  - update: {target: work, keys: [k1-5, k2-6], set: {step: 1}, leased: preserve}
  - select: {from: work, where: {eq: [key, k3-3]}, fields: [id, state], limit: 1}
"#,
    );
    c.set_now(Some("2100-01-01T00:00:00Z"));
    let swept = c.sweep(TENANT, &sp, 100).unwrap();
    assert_eq!(swept.expired_leases, 15);
    c.set_now(None);
    assert_eq!(
        c.table_scans(TENANT, &sp),
        before,
        "a statement scanned the whole queue table"
    );
}

pub fn claims_read_few_index_entries<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "sleepy");
    fill(
        &mut c,
        &sp,
        "f",
        (0..5000).map(|i| format!("{{key: s{i}, priority: {}, after: 1h}}", i % 9)),
    );
    run(
        &mut c,
        &sp,
        "request_id: due\nstatements:\n  - insert: {into: work, rows: [{key: d1}, {key: d2}, {key: d3}]}\n",
    );
    c.analyze(TENANT, &sp);
    let (reads, scans) = (c.index_reads(TENANT, &sp), c.table_scans(TENANT, &sp));
    let r = run(
        &mut c,
        &sp,
        "request_id: c1\nstatements:\n  - claim: {from: work, limit: 10, lease: 30s, worker: w}\n",
    );
    assert_eq!(rows(&r, 0).len(), 3);
    assert_eq!(
        c.table_scans(TENANT, &sp),
        scans,
        "a claim scanned the queue"
    );
    if let (Some(before), Some(after)) = (reads, c.index_reads(TENANT, &sp)) {
        let read = after - before;
        assert!(
            read < 50,
            "a claim read {read} index entries of a mostly sleeping queue"
        );
    }
}

pub fn lease_writes_read_only_their_items<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "leases");
    fill(
        &mut c,
        &sp,
        "f",
        (0..5000).map(|i| format!("{{key: k{i}}}")),
    );
    c.analyze(TENANT, &sp);
    let mut held = vec![];
    for i in 0..5 {
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: c{i}\nstatements:\n  - claim: {{from: work, limit: 1000, lease: 1h, worker: w}}\n"
            ),
        );
        held.extend(rows(&r, 0).iter().cloned());
    }
    assert_eq!(held.len(), 5000);
    for (i, st) in ["renew: {lease: 1h, ", "settle: {outcome: complete, "]
        .iter()
        .enumerate()
    {
        let (reads, scans) = (c.index_reads(TENANT, &sp), c.table_scans(TENANT, &sp));
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: w{i}\nstatements:\n  - {st}queue: work, items: [{{id: {}, token: {}}}]}}\n",
                held[2500]["id"], held[2500]["token"]
            ),
        );
        assert_eq!(rows(&r, 0)[0]["status"], "ok");
        assert_eq!(c.table_scans(TENANT, &sp), scans, "{st} scanned the queue");
        if let (Some(before), Some(after)) = (reads, c.index_reads(TENANT, &sp)) {
            let read = after - before;
            assert!(read < 50, "{st} read {read} index entries for one item");
        }
    }
}

pub fn update_reschedules_unleased_items<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "resched");
    run(
        &mut c,
        &sp,
        "request_id: f\nstatements:\n  - insert: {into: work, rows: [{key: a, campaign: x}, {key: b, campaign: x}]}\n",
    );
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: u1
statements:
  - update: {target: work, where: {eq: [campaign, x]}, set: {due_at: "2100-01-01T00:00:00Z", priority: 7}}
  - claim: {from: work, limit: 5, lease: 30s, worker: w}
  - select: {from: work, where: {eq: [campaign, x]}, fields: [key, priority, state, due_at], order_by: [{field: key}], limit: 5}
"#,
    );
    assert_eq!(r.results[0]["matched"], json!(2));
    assert!(rows(&r, 1).is_empty(), "rescheduled items are not due");
    assert_eq!(
        rows(&r, 2),
        vec![
            json!({"key": "a", "priority": 7, "state": "pending", "due_at": "2100-01-01T00:00:00+00:00"}),
            json!({"key": "b", "priority": 7, "state": "pending", "due_at": "2100-01-01T00:00:00+00:00"}),
        ]
    );
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: u2
statements:
  - update: {target: work, keys: [a], set: {state: complete, due_at: "2000-01-01T00:00:00Z"}}
  - select: {from: work, where: {eq: [key, a]}, fields: [state], limit: 1}
  - claim: {from: work, limit: 5, lease: 30s, worker: w}
"#,
    );
    assert_eq!(rows(&r, 1), vec![json!({"state": "complete"})]);
    assert!(rows(&r, 2).is_empty());
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: u3
statements:
  - update: {target: work, keys: [a], set: {state: pending}}
  - claim: {from: work, limit: 5, lease: 30s, worker: w}
"#,
    );
    assert_eq!(keys(&r, 1), ["a"]);
}

/// An update retires lapsed leases: the old token can't settle afterwards (ADR-027 D6).
pub fn update_retires_lapsed_leases<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "lapsed");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        "request_id: f\nstatements:\n  - insert: {into: work, rows: [{key: a, campaign: x}]}\n",
    );
    let r = run(
        &mut c,
        &sp,
        "request_id: c1\nstatements:\n  - claim: {from: work, limit: 1, lease: 10s, worker: w}\n",
    );
    let it = rows(&r, 0)[0].clone();
    c.set_now(Some("2030-01-01T00:01:00Z"));
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: u1
statements:
  - update: {target: work, where: {eq: [campaign, x]}, set: {due_at: "2030-01-01T01:00:00Z"}}
  - select: {from: work, where: {eq: [key, a]}, fields: [state, due_at], limit: 1}
"#,
    );
    assert_eq!(r.results[0]["matched"], json!(1));
    assert_eq!(rows(&r, 1)[0]["state"], "pending");
    let r = run(
        &mut c,
        &sp,
        &format!(
            "request_id: s1\nstatements:\n  - settle: {{queue: work, outcome: complete, items: [{{id: {}, token: \"{}\"}}]}}\n",
            it["id"],
            it["token"].as_str().unwrap()
        ),
    );
    assert_eq!(rows(&r, 0)[0]["status"], "stale");
}

pub fn replayed_claims_reread_their_items<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "replay-claim");
    run(
        &mut c,
        &sp,
        "request_id: f\nstatements:\n  - insert: {into: work, rows: [{key: a, campaign: x, body: {n: 1}}]}\n",
    );
    let doc =
        "request_id: c1\nstatements:\n  - claim: {from: work, limit: 1, lease: 30s, worker: w}\n";
    let first = run(&mut c, &sp, doc);
    let again = run(&mut c, &sp, doc);
    assert!(again.replayed);
    assert_eq!(again.results, first.results);
    let stored = c.stored_response(TENANT, &sp, "c1").unwrap();
    assert!(!stored.contains("\"body\""), "{stored}");
}

pub fn unmet_expectations_can_report_instead_of_rejecting<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "report");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: g1
statements:
  - insert: {into: slots, rows: [{contact: a, hour: "2030-01-01T10:00:00Z", count: 2}, {contact: b, hour: "2030-01-01T10:00:00Z", count: 0}]}
  - update:
      target: slots
      keys: [{contact: a, hour: "2030-01-01T10:00:00Z"}]
      where: {lt: [count, 2]}
      set: {count: {add: [{field: count}, 1]}}
      expect: {min: 1, max: 1, on_unmet: report}
  - update:
      target: slots
      keys: [{contact: b, hour: "2030-01-01T10:00:00Z"}]
      where: {lt: [count, 2]}
      set: {count: {add: [{field: count}, 1]}}
      expect: {min: 1, max: 1, on_unmet: report}
  - assert: {target: supp, keys: [{address: nobody}], expect: {min: 1, on_unmet: report}}
  - select: {from: slots, where: {in: [contact, [a, b]]}, fields: [contact, count], order_by: [{field: contact}], limit: 2}
"#,
    );
    assert_eq!(r.status, Status::Committed);
    assert_eq!(r.results[1], json!({"matched": 0, "met": false}));
    assert_eq!(r.results[2], json!({"matched": 1, "met": true}));
    assert_eq!(r.results[3], json!({"matched": 0, "met": false}));
    assert_eq!(
        rows(&r, 4),
        vec![
            json!({"contact": "a", "count": 2}),
            json!({"contact": "b", "count": 1})
        ]
    );
}

pub fn guards_look_up_other_objects_in_the_space<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "lookups");
    run(
        &mut c,
        &sp,
        r#"
request_id: f
statements:
  - insert: {into: supp, rows: [{address: b@x, reasons: [bounce]}]}
  - insert:
      into: work
      rows:
        - {key: done, email: d@x, entity: e1}
        - {key: a, email: a@x, entity: e2}
        - {key: b, email: b@x, entity: e3}
        - {key: d, email: d2@x, entity: e1}
"#,
    );
    let r = run(
        &mut c,
        &sp,
        "request_id: c0\nstatements:\n  - claim: {from: work, limit: 1, lease: 30s, worker: w}\n",
    );
    let first = rows(&r, 0)[0].clone();
    assert_eq!(first["key"], "done");
    run(
        &mut c,
        &sp,
        &format!(
            "request_id: s0\nstatements:\n  - settle: {{queue: work, outcome: complete, items: [{{id: {}, token: \"{}\"}}]}}\n",
            first["id"],
            first["token"].as_str().unwrap()
        ),
    );
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: c1
statements:
  - claim:
      from: work
      limit: 10
      lease: 30s
      worker: w
      where:
        and:
          - {not: {exists: {in: supp, match: {address: {field: email}}}}}
          - {not: {exists: {in: work, match: {entity: {field: entity}}, where: {eq: [state, complete]}}}}
  - assert: {target: supp, keys: [{address: b@x}], expect: {max: 0, on_unmet: report}}
"#,
    );
    assert_eq!(keys(&r, 0), ["a"]);
    assert_eq!(r.results[1], json!({"matched": 1, "met": false}));
}

pub fn negation_includes_null_comparisons<E: Harness>(e: &E) {
    let lookup =
        "{exists: {in: work, match: {key: {field: email}}, where: {not: {eq: [step, 1]}}}}";
    let cases = [
        (
            "eq",
            "{not: {eq: [step, 1]}}".into(),
            &["a", "c", "d", "e"][..],
        ),
        (
            "in",
            "{not: {in: [step, [1, 3]]}}".into(),
            &["a", "c", "d", "e"][..],
        ),
        ("exists", lookup.to_owned(), &["a", "c"][..]),
        (
            "not-exists",
            format!("{{not: {lookup}}}"),
            &["b", "d", "e"][..],
        ),
    ];
    let mut wrong = Vec::new();
    for (name, predicate, expected) in cases {
        let (mut c, sp) = setup(e, name);
        let filter = format!("{{and: [{{eq: [campaign, candidate]}}, {predicate}]}}");
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: negation
statements:
  - insert:
      into: work
      rows:
        - {{key: a, campaign: candidate, email: inner-null}}
        - {{key: b, campaign: candidate, email: inner-one, step: 1}}
        - {{key: c, campaign: candidate, email: inner-two, step: 2}}
        - {{key: d, campaign: candidate, email: absent}}
        - {{key: e, campaign: candidate, step: 2}}
        - {{key: inner-null}}
        - {{key: inner-one, step: 1}}
        - {{key: inner-two, step: 2}}
  - select: {{from: work, where: {filter}, fields: [key], limit: 10}}
  - update: {{target: work, where: {filter}, set: {{score: 1}}, limit: 10}}
  - select: {{from: work, where: {{and: [{{eq: [campaign, candidate]}}, {{eq: [score, 1]}}]}}, fields: [key], limit: 10}}
  - claim: {{from: work, where: {filter}, limit: 10, lease: 1m, worker: w}}
"
            ),
        );
        for (verb, index) in [("select", 1), ("update", 3), ("claim", 4)] {
            let mut actual = keys(&r, index);
            actual.sort();
            if actual != expected {
                wrong.push(format!(
                    "{name} in {verb}: got {actual:?}, expected {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

pub fn counts_read_an_index<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "counts");
    fill(
        &mut c,
        &sp,
        "f",
        (0..5000).map(|i| format!("{{key: k{i}, campaign: c{}}}", i % 1000 % 4)),
    );
    run(
        &mut c,
        &sp,
        "request_id: l1\nstatements:\n  - claim: {from: work, limit: 300, lease: 30s, worker: w}\n",
    );
    c.analyze(TENANT, &sp);
    let count = r#"
statements:
  - select: {from: work, aggregate: {n: count}, group_by: [state], order_by: [{field: state}], limit: 5}
  - select: {from: work, aggregate: {n: count}, group_by: [campaign], order_by: [{field: campaign}], limit: 10}
  - select: {from: work, where: {gt: [campaign, c1]}, aggregate: {n: count}, limit: 1}
"#;
    let before = c.table_scans(TENANT, &sp);
    let r = run(&mut c, &sp, &format!("request_id: n1{count}"));
    assert_eq!(
        Value::Array(rows(&r, 0)),
        json!([{"state": "leased", "n": 300}, {"state": "pending", "n": 4700}])
    );
    assert_eq!(rows(&r, 1).len(), 4);
    assert_eq!(rows(&r, 1)[0], json!({"campaign": "c0", "n": 1250}));
    assert_eq!(rows(&r, 2), vec![json!({"n": 2500})]);
    c.set_now(Some("2100-01-01T00:00:00Z"));
    let r = run(&mut c, &sp, &format!("request_id: n2{count}"));
    assert_eq!(rows(&r, 0), vec![json!({"state": "pending", "n": 5000})]);
    c.set_now(None);
    assert_eq!(
        c.table_scans(TENANT, &sp),
        before,
        "a count scanned the whole queue table"
    );
    let e = try_run(
        &mut c,
        &sp,
        "request_id: n3\nstatements:\n  - select: {from: work, aggregate: {n: count}, group_by: [step], limit: 5}\n",
    )
    .unwrap_err();
    assert!(matches!(e, Error::Invalid(_)), "{e}");
}

/// Requests past the horizon are refused, not rerun, even after their record is swept
/// and the clock goes back; one issued far ahead of the clock is invalid (ADR-027 D61).
pub fn expired_requests_are_refused_not_rerun<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "expiry");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    let insert = |rid: &str, at: &str| {
        format!(
            "request_id: {rid}\nissued_at: \"{at}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: {rid}}}]}}\n"
        )
    };
    let e = try_run(&mut c, &sp, &insert("old", "2029-12-30T00:00:00Z")).unwrap_err();
    assert_eq!(e, Error::RequestExpired);
    let e = try_run(&mut c, &sp, &insert("ahead", "2030-01-01T00:10:00Z")).unwrap_err();
    assert!(matches!(e, Error::Invalid(_)), "{e}");

    let doc = insert("once", "2030-01-01T00:00:00Z");
    assert!(!run(&mut c, &sp, &doc).replayed);
    assert!(run(&mut c, &sp, &doc).replayed);
    c.set_now(Some("2030-01-03T00:00:00Z"));
    assert_eq!(
        try_run(&mut c, &sp, &doc).unwrap_err(),
        Error::RequestExpired
    );
    let swept = c.sweep(TENANT, &sp, 100).unwrap();
    assert!(swept.deleted >= 1, "{swept:?}");
    c.set_now(Some("2030-01-01T00:00:01Z"));
    assert_eq!(
        try_run(&mut c, &sp, &doc).unwrap_err(),
        Error::RequestExpired
    );
    let r = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {eq: [key, once]}, aggregate: {n: count}, limit: 1}\n",
    );
    assert_eq!(rows(&r, 0), vec![json!({"n": 1})]);
}

/// A timestamp means the same instant on every backend (API-008 §Documents); a backend-local
/// word such as `now` would give a retry a new `issued_at` and slip past the horizon (ADR-027 D61).
pub fn timestamps_are_rfc3339<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "times");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    let at = "2030-01-01T00:00:00Z";
    let insert = |rid: &str, issued: &str, due: &str| -> Program {
        from_yaml(&format!(
            "request_id: {rid}\nissued_at: \"{issued}\"\nstatements:\n  - insert: {{into: work, rows: [{{key: {rid}, due: \"{due}\"}}]}}\n"
        ))
        .unwrap()
    };
    let mut wrong = vec![];
    for (i, bad) in [
        "now",
        "tomorrow",
        "infinity",
        "Jan 1 2030",
        "2030-01-01",
        "2030-01-01T00:00:00",
        "2030-01-01T00:00:00+\u{1f600}",
    ]
    .iter()
    .enumerate()
    {
        for (field, p) in [
            ("issued_at", insert(&format!("i{i}"), bad, at)),
            ("due", insert(&format!("d{i}"), at, bad)),
        ] {
            let r = c.execute(TENANT, &sp, &p);
            if !matches!(r, Err(Error::Invalid(_))) {
                wrong.push(format!("{field} {bad:?}: {r:?}"));
            }
        }
    }
    let mut p = insert("none", at, at);
    p.issued_at = None;
    let r = c.execute(TENANT, &sp, &p);
    if !matches!(r, Err(Error::Invalid(_))) {
        wrong.push(format!("no issued_at: {r:?}"));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    let batch = [
        insert("b1", at, at),
        insert("b2", "now", at),
        insert("b3", at, at),
    ];
    let out = c.execute_batch(TENANT, &sp, &batch).unwrap();
    assert!(out[0].is_ok() && out[2].is_ok(), "{out:?}");
    assert!(matches!(out[1], Err(Error::Invalid(_))), "{out:?}");

    run(
        &mut c,
        &sp,
        "request_id: s\nstatements:\n  - insert: {into: slots, rows: [{contact: c, hour: \"2030-01-01T01:00:00.1234569+01:00\"}]}\n",
    );
    let r = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: slots, where: {and: [{eq: [contact, c]}, {eq: [hour, \"2030-01-01T00:00:00.123456Z\"]}]}, fields: [hour], limit: 1}\n",
    );
    assert_eq!(
        rows(&r, 0),
        vec![json!({"hour": "2030-01-01T00:00:00.123456+00:00"})]
    );
}

/// Versions never repeat for a key, so a stale compare-and-set can't match a reinserted row (ADR-027 D61).
pub fn versions_never_repeat_after_reinsert<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "versions");
    let version = |r: &Response| rows(r, 1)[0]["version"].as_i64().unwrap();
    let get = "  - select: {from: work, where: {eq: [key, v]}, fields: [version], limit: 1}\n";
    let r = run(
        &mut c,
        &sp,
        &format!(
            "request_id: v1\nstatements:\n  - insert: {{into: work, rows: [{{key: v}}]}}\n{get}"
        ),
    );
    let first = version(&r);
    run(
        &mut c,
        &sp,
        "request_id: v2\nstatements:\n  - delete: {target: work, keys: [v]}\n",
    );
    let r = run(
        &mut c,
        &sp,
        &format!(
            "request_id: v3\nstatements:\n  - insert: {{into: work, rows: [{{key: v}}]}}\n{get}"
        ),
    );
    assert!(version(&r) > first, "{} after {first}", version(&r));
    let r = run(
        &mut c,
        &sp,
        &format!(
            "request_id: v4\nstatements:\n  - update: {{target: work, keys: [v], where: {{eq: [version, {first}]}}, set: {{step: 1}}, expect: {{min: 1, max: 1}}}}\n"
        ),
    );
    assert_eq!(r.rejected.unwrap().reason, RejectReason::ExpectUnmet);
}

/// A batch commits once; each program succeeds, rejects or fails on its own (ADR-027 D62).
pub fn batch_programs_are_independent<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "batch");
    let docs = [
        "request_id: b1\nstatements:\n  - insert: {into: work, rows: [{key: k1}]}\n",
        "request_id: b2\nstatements:\n  - insert: {into: work, rows: [{key: k1}], on_conflict: reject}\n",
        "request_id: b3\nstatements:\n  - insert: {into: nowhere, rows: [{key: k3}]}\n",
        "request_id: b4\nstatements:\n  - insert: {into: work, rows: [{key: k2}]}\n",
    ];
    let programs: Vec<_> = docs.iter().map(|d| program(&mut c, &sp, d)).collect();
    let out = c.execute_batch(TENANT, &sp, &programs).unwrap();
    assert_eq!(out[0].as_ref().unwrap().status, Status::Committed);
    assert_eq!(
        out[1].as_ref().unwrap().rejected.as_ref().unwrap().reason,
        RejectReason::KeyConflict
    );
    assert!(matches!(out[2], Err(Error::Invalid(_))), "{:?}", out[2]);
    assert_eq!(out[3].as_ref().unwrap().status, Status::Committed);
    let r = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {in: [key, [k1, k2, k3]]}, aggregate: {n: count}, limit: 1}\n",
    );
    assert_eq!(rows(&r, 0), vec![json!({"n": 2})]);
    let again = c.execute_batch(TENANT, &sp, &programs).unwrap();
    assert!(again[0].as_ref().unwrap().replayed);
    assert!(again[1].as_ref().unwrap().replayed);
    assert!(again[3].as_ref().unwrap().replayed);
}

pub fn values_round_trip_by_type<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "types");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: v1
statements:
  - insert: {into: work, rows: [{key: a, campaign: "c é", step: -3, score: 1.5, awaits: [b, a, b], body: {x: [1, {y: true}], s: "t", n: null}}]}
  - insert: {into: slots, rows: [{contact: c1, hour: "2030-01-01T10:00:00.5+01:00", count: 4}]}
  - select: {from: work, where: {eq: [key, a]}, fields: [key, campaign, step, score, awaits, body, state, attempts, priority, finished_at, lease_owner], limit: 1}
  - select: {from: slots, where: {eq: [contact, c1]}, fields: [contact, hour, count], limit: 1}
  - select: {from: slots, where: {and: [{eq: [contact, c1]}, {eq: [hour, "2030-01-01T09:00:00.5Z"]}]}, aggregate: {n: count}, limit: 1}
  - select: {from: work, where: {and: [{eq: [key, a]}, {eq: [score, 1.5]}, {lt: [step, 0]}, {contains: [awaits, a]}]}, aggregate: {n: count}, limit: 1}
"#,
    );
    assert_eq!(
        rows(&r, 2),
        vec![json!({
            "key": "a", "campaign": "c é", "step": -3, "score": 1.5, "awaits": ["a", "b"],
            "body": {"x": [1, {"y": true}], "s": "t", "n": null},
            "state": "pending", "attempts": 0, "priority": 0, "finished_at": null, "lease_owner": null
        })]
    );
    assert_eq!(
        rows(&r, 3),
        vec![json!({"contact": "c1", "hour": "2030-01-01T09:00:00.5+00:00", "count": 4})]
    );
    assert_eq!(rows(&r, 4), vec![json!({"n": 1})]);
    assert_eq!(rows(&r, 5), vec![json!({"n": 1})]);
}

pub fn aggregates_and_percentiles<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "aggs");
    run(
        &mut c,
        &sp,
        r#"
request_id: f
statements:
  - insert:
      into: work
      rows:
        - {key: p1, campaign: p, step: 4}
        - {key: p2, campaign: p, step: 1}
        - {key: p3, campaign: p, step: 5}
        - {key: p4, campaign: p, step: 2}
        - {key: p5, campaign: p, step: 3}
        - {key: p6, campaign: p}
        - {key: q1, campaign: q, step: 20}
        - {key: q2, campaign: q, step: 10}
"#,
    );
    let r = run(
        &mut c,
        &sp,
        r#"
statements:
  - select:
      from: work
      where: {in: [campaign, [p, q]]}
      aggregate: {n: count, total: {sum: step}, lo: {min: step}, hi: {max: step}, mean: {avg: step}, mid: {percentile: [step, 0.5]}, p0: {percentile: [step, 0]}, p1: {percentile: [step, 1]}}
      group_by: [campaign]
      order_by: [{field: campaign, desc: true}]
      limit: 10
"#,
    );
    let got = rows(&r, 0);
    assert_eq!(got.len(), 2);
    let pick = |v: &Value, k: &str| v[k].as_f64().unwrap();
    assert_eq!(got[0]["campaign"], "q");
    assert_eq!(got[1]["campaign"], "p");
    for (row, want) in got.iter().zip([
        [2.0, 30.0, 10.0, 20.0, 15.0, 10.0, 10.0, 20.0],
        [6.0, 15.0, 1.0, 5.0, 3.0, 3.0, 1.0, 5.0],
    ]) {
        let have: Vec<f64> = ["n", "total", "lo", "hi", "mean", "mid", "p0", "p1"]
            .iter()
            .map(|k| pick(row, k))
            .collect();
        assert_eq!(have, want, "{row}");
    }
}

pub fn body_paths_and_patches<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "paths");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: b1
statements:
  - insert: {into: work, rows: [{key: b1, body: {a: {n: 2}, tags: [x], name: bob, v: 5}}]}
  - update:
      target: work
      keys: [b1]
      body:
        - {remove: /name}
        - {set: /a/m, value: 3}
        - {append: /tags, value: y}
        - {set: /v/w, value: 1}
        - {set: /deep/er, value: {z: [1]}}
        - {append: /fresh, value: first}
  - select: {from: work, where: {eq: [key, b1]}, fields: [body], limit: 1}
  - select: {from: work, where: {and: [{eq: [key, b1]}, {eq: [{path: /a/n, type: int}, 2]}, {eq: [{path: /a/m, type: text}, "3"]}, {eq: [{path: /deep, type: json}, {value: {er: {z: [1]}}}]}]}, aggregate: {n: count}, limit: 1}
  - update: {target: work, keys: [b1], body: [{replace: {only: true}}]}
  - select: {from: work, where: {eq: [key, b1]}, fields: [body], limit: 1}
"#,
    );
    assert_eq!(
        rows(&r, 2),
        vec![json!({"body": {
            "a": {"n": 2, "m": 3}, "tags": ["x", "y"], "v": {"w": 1},
            "deep": {"er": {"z": [1]}}, "fresh": ["first"]
        }})]
    );
    assert_eq!(rows(&r, 3), vec![json!({"n": 1})]);
    assert_eq!(rows(&r, 5), vec![json!({"body": {"only": true}})]);
}

pub fn body_timestamp_paths_are_exact<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "exactpaths");
    let cases = [
        (
            "2030-01-01T00:00:05Z",
            "2030-01-01T00:00:05Z",
            "2030-01-01T00:00:05.000001Z",
        ),
        (
            "2030-01-01T00:00:05.123456Z",
            "2030-01-01T00:00:05.123456Z",
            "2030-01-01T00:00:05.123457Z",
        ),
        (
            "2030-01-01T00:00:05.999600Z",
            "2030-01-01T00:00:05.999600Z",
            "2030-01-01T00:00:05.999601Z",
        ),
        (
            "2030-01-01T00:00:05.000249Z",
            "2030-01-01T00:00:05.000249Z",
            "2030-01-01T00:00:05.000250Z",
        ),
        (
            "2030-01-01T00:00:05.5+02:00",
            "2029-12-31T22:00:05.5Z",
            "2029-12-31T22:00:05.500001Z",
        ),
        (
            "2030-01-01t00:00:05z",
            "2030-01-01T00:00:05Z",
            "2030-01-01T00:00:05.000001Z",
        ),
        (
            "1969-12-31T23:59:59.5Z",
            "1969-12-31T23:59:59.5Z",
            "1969-12-31T23:59:59.500001Z",
        ),
        (
            "2030-01-01T00:00:05-15:00",
            "2030-01-01T15:00:05Z",
            "2030-01-01T15:00:05.000001Z",
        ),
        (
            "2016-12-31T23:59:60Z",
            "2017-01-01T00:00:00Z",
            "2017-01-01T00:00:00.000001Z",
        ),
        (
            "2030-01-01T00:00:05.1234569Z",
            "2030-01-01T00:00:05.123456Z",
            "2030-01-01T00:00:05.123457Z",
        ),
        (
            "1969-12-31T23:59:59.9999999Z",
            "1969-12-31T23:59:59.999999Z",
            "1970-01-01T00:00:00Z",
        ),
    ];
    let mut wrong = vec![];
    for (i, (stored, at, later)) in cases.into_iter().enumerate() {
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: t{i}\nstatements:\n  \
                  - insert: {{into: work, rows: [{{key: p{i}, body: {{at: \"{stored}\"}}}}]}}\n  \
                  - select: {{from: work, where: {{and: [{{eq: [key, p{i}]}}, {{eq: [{{path: /at, type: timestamp}}, \"{at}\"]}}]}}, aggregate: {{n: count}}, limit: 1}}\n  \
                  - select: {{from: work, where: {{and: [{{eq: [key, p{i}]}}, {{lt: [{{path: /at, type: timestamp}}, \"{at}\"]}}]}}, aggregate: {{n: count}}, limit: 1}}\n  \
                  - select: {{from: work, where: {{and: [{{eq: [key, p{i}]}}, {{lt: [{{path: /at, type: timestamp}}, \"{later}\"]}}]}}, aggregate: {{n: count}}, limit: 1}}\n"
            ),
        );
        let n = |k: usize| rows(&r, k).first().and_then(|x| x["n"].as_i64());
        if n(1) != Some(1) {
            wrong.push(format!("{stored}: eq {at} gave {:?}", n(1)));
        }
        if n(2) != Some(0) {
            wrong.push(format!("{stored}: lt {at} gave {:?}", n(2)));
        }
        if n(3) != Some(1) {
            wrong.push(format!("{stored}: lt {later} gave {:?}", n(3)));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

pub fn body_timestamp_paths_follow_literal_grammar<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "timestampgrammar");
    let shapes = [
        "2030-01-01T00:00:00Z",
        "2030-01-01t00:00:00z",
        "2030-01-01 00:00:00-00:00",
        "2030-01-01T00:00:00-16:00",
        "2030-01-01T00:00:00+23:59",
        "2016-12-31T23:59:60.123456Z",
        "2030-01-01T00:00:60.123456789-01:30",
        "2000-02-29T23:59:59.9999999Z",
        "0000-12-31T23:59:59-00:01",
        "9999-12-31T23:59:59.999999Z",
        "tomorrow",
        "now",
        "infinity",
        "epoch",
        "2030-01-01",
        "2030-01-01T00:00:00",
        "2030-01-01T00:00:00 UTC",
        "2030-01-01T00:00:00+0100",
        "2030-01-01T00:00:00+24:00",
        "2030-01-01T00:00:00+00:60",
        "2030-01-01T00:00:00.Z",
        "2030-01-01T00:00:00,5Z",
        "2030-01-01T24:00:00Z",
        "2030-01-01T00:60:00Z",
        "2030-01-01T00:00:61Z",
        "2030-13-01T00:00:00Z",
        "2030-01-00T00:00:00Z",
        "2100-02-29T00:00:00Z",
        "2030-02-30T00:00:00Z",
        "0000-12-31T23:59:59Z",
        "0001-01-01T00:00:00+00:01",
        "9999-12-31T23:59:59-00:01",
        " 2030-01-01T00:00:00Z",
        "2030-01-01T00:00:00Z\n",
        "٢٠٣٠-01-01T00:00:00Z",
    ];
    let mut doc = String::from(
        "request_id: grammar\nstatements:\n  - insert:\n      into: work\n      rows:\n",
    );
    let cutoff = fireweed_dsl::time::parse("2031-01-01T00:00:00Z").unwrap();
    let mut claimable = BTreeSet::new();
    let mut exact = Vec::new();
    for (i, shape) in shapes.iter().enumerate() {
        doc.push_str(&format!(
            "        - {{key: t{i}, campaign: grammar, body: {{at: {}}}}}\n",
            json!(shape)
        ));
        if let Some(at) = fireweed_dsl::time::parse(shape) {
            exact.push((i, shape, fireweed_dsl::time::format(at)));
            if at < cutoff {
                claimable.insert(format!("t{i}"));
            }
        }
    }
    for (i, _, at) in &exact {
        doc.push_str(&format!(
            "  - select: {{from: work, where: {{and: [{{eq: [key, t{i}]}}, {{eq: [{{path: /at, type: timestamp}}, \"{at}\"]}}]}}, fields: [key], limit: 1}}\n"
        ));
    }
    doc.push_str(
        "  - select: {from: work, where: {and: [{eq: [campaign, grammar]}, {not_null: {path: /at, type: timestamp}}]}, fields: [key], limit: 50}\n",
    );
    doc.push_str(
        "  - claim: {from: work, limit: 50, lease: 1m, worker: w, where: {and: [{eq: [campaign, grammar]}, {lt: [{path: /at, type: timestamp}, \"2031-01-01T00:00:00Z\"]}]}}\n",
    );
    let r = run(&mut c, &sp, &doc);
    for (n, (i, shape, _)) in exact.iter().enumerate() {
        assert_eq!(keys(&r, n + 1), [format!("t{i}")], "{shape:?}");
    }
    assert_eq!(
        keys(&r, exact.len() + 1)
            .into_iter()
            .collect::<BTreeSet<_>>(),
        exact.iter().map(|(i, _, _)| format!("t{i}")).collect()
    );
    assert_eq!(
        keys(&r, exact.len() + 2)
            .into_iter()
            .collect::<BTreeSet<_>>(),
        claimable
    );
}

pub fn invalid_body_timestamps_cannot_match_claims<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "invalidpaths");
    let mut matched = vec![];
    for (i, stored) in [r#""2030-01-01T00:00:00.Z""#, "true", "42"]
        .into_iter()
        .enumerate()
    {
        run(
            &mut c,
            &sp,
            &format!(
                "request_id: insert{i}\nstatements:\n  \
                  - insert: {{into: work, rows: [{{key: bad{i}, body: {{at: {stored}}}}}]}}\n"
            ),
        );
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: claim{i}\nstatements:\n  \
                  - claim: {{from: work, limit: 1, lease: 1m, worker: w, \
                    where: {{and: [{{eq: [key, bad{i}]}}, \
                    {{lt: [{{path: /at, type: timestamp}}, \"2031-01-01T00:00:00Z\"]}}]}}}}\n"
            ),
        );
        if r.results[0] != json!([]) {
            matched.push(stored);
        }
    }
    assert!(
        matched.is_empty(),
        "claimed rows with timestamps {matched:?}"
    );
}

pub fn null_patches_keep_the_body<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "nulls");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: n1
params: {none: null}
statements:
  - insert: {into: work, rows: [{key: a, body: {keep: 1, x: 2, tags: [t]}}, {key: b}]}
  - update:
      target: work
      keys: [a]
      body:
        - {set: /x, value: null}
        - {set: /p/q, value: {param: none}}
        - {set: /copy, value: {path: /missing, type: json}}
        - {append: /tags, value: null}
  - update: {target: work, keys: [b], body: [{set: /x, value: null}]}
  - select: {from: work, where: {in: [key, [a, b]]}, fields: [key, body], order_by: [{field: key}], limit: 2}
  - update: {target: work, keys: [a], body: [{replace: null}]}
  - select: {from: work, where: {eq: [key, a]}, fields: [body], limit: 1}
"#,
    );
    assert_eq!(
        rows(&r, 3),
        vec![
            json!({"key": "a", "body": {"keep": 1, "x": null, "p": {"q": null}, "copy": null, "tags": ["t", null]}}),
            json!({"key": "b", "body": {"x": null}}),
        ]
    );
    assert_eq!(rows(&r, 5), vec![json!({"body": null})]);
    let r = run(
        &mut c,
        &sp,
        "request_id: n2\nstatements:\n  - claim: {from: work, limit: 2, lease: 1m, worker: w, where: {eq: [key, b]}}\n",
    );
    let item = &rows(&r, 0)[0];
    let r = run(
        &mut c,
        &sp,
        &format!(
            "request_id: n3\nstatements:\n  - settle: {{queue: work, outcome: complete, items: [{{id: {}, token: {}}}], body: [{{set: /y, value: null}}]}}\n  - select: {{from: work, where: {{eq: [key, b]}}, fields: [body], limit: 1}}\n",
            item["id"], item["token"]
        ),
    );
    assert_eq!(rows(&r, 1), vec![json!({"body": {"x": null, "y": null}})]);
}

pub fn pointer_keys_are_literal<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "literalkeys");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: k1
statements:
  - insert: {into: work, rows: [{key: p1, body: {'a"b': 1, ab: 2}}, {key: p2, body: {'a\b': 5, ab: 6}}]}
  - update: {target: work, keys: [p1], body: [{set: '/a"b', value: 9}]}
  - select: {from: work, where: {eq: [key, p1]}, fields: [body], limit: 1}
  - update: {target: work, keys: [p2], body: [{set: '/a\b', value: 7}]}
  - select: {from: work, where: {and: [{eq: [key, p2]}, {eq: [{path: '/a\b', type: int}, 7]}, {eq: [{path: /ab, type: int}, 6]}]}, aggregate: {n: count}, limit: 1}
  - update: {target: work, keys: [p2], body: [{remove: '/a\b'}]}
  - select: {from: work, where: {eq: [key, p2]}, fields: [body], limit: 1}
"#,
    );
    assert_eq!(rows(&r, 2), vec![json!({"body": {"a\"b": 9, "ab": 2}})]);
    assert_eq!(rows(&r, 4), vec![json!({"n": 1})]);
    assert_eq!(rows(&r, 6), vec![json!({"body": {"ab": 6}})]);
}

/// `set` reads the item as it was. Then each patch reads what `set` and the
/// patches before it left, and not its own effect.
pub fn patches_apply_in_order<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "order");
    let mut s: Schema = from_yaml(SCHEMA).unwrap();
    s.version = 2;
    let fields = &mut s.queues.get_mut("work").unwrap().fields;
    fields.insert("meta".into(), from_yaml("{type: json}").unwrap());
    c.apply_schema(TENANT, &sp, &s, Some(1)).unwrap();
    let path = |p: &str| json!({"path": p, "type": "json"});
    let cases = [
        (
            json!({"a": 1}),
            json!([{"set": "/a", "value": 2}, {"set": "/b", "value": path("/a")}]),
            json!({"a": 2, "b": 2}),
        ),
        (
            json!({"a": 1}),
            json!([{"append": "/log", "value": path("/a")}, {"set": "/a", "value": 3},
                {"append": "/log", "value": path("/a")}, {"set": "/copy", "value": path("/log")}]),
            json!({"a": 3, "log": [1, 3], "copy": [1, 3]}),
        ),
        (
            json!({"a": 1}),
            json!([{"remove": "/a"}, {"set": "/b", "value": path("/a")}]),
            json!({"b": null}),
        ),
        (
            json!({"a": 1}),
            json!([{"set": "/a", "value": 2}, {"set": "/was", "value": {"field": "body"}}]),
            json!({"a": 2, "was": {"a": 2}}),
        ),
        (
            json!({"in": {"x": 1}}),
            json!([{"set": "/in/y", "value": 2}, {"replace": path("/in")}, {"set": "/z", "value": path("/y")}]),
            json!({"x": 1, "y": 2, "z": 2}),
        ),
        (
            json!({"s": 5}),
            json!([{"set": "/s/t/u", "value": path("/s")}]),
            json!({"s": {"t": {"u": 5}}}),
        ),
        (
            json!({"s": {"t": 5}}),
            json!([{"append": "/s/t/u", "value": path("/s/t")}]),
            json!({"s": {"t": {"u": [5]}}}),
        ),
        (
            json!({}),
            json!([{"set": "/m", "value": {"field": "meta"}}]),
            json!({"m": {"new": true}}),
        ),
        (
            json!({"v0": 1}),
            (0..40)
                .map(|i| json!({"set": format!("/v{}", i + 1), "value": path(&format!("/v{i}"))}))
                .collect(),
            (0..41).map(|i| (format!("v{i}"), json!(1))).collect(),
        ),
    ];
    let execute = |c: &mut E::Conn, id: String, statements: Value| {
        run(
            c,
            &sp,
            &json!({"request_id": id, "statements": statements}).to_string(),
        )
    };
    for (i, (before, patches, after)) in cases.iter().enumerate() {
        for settle in [false, true] {
            let key = format!("k{i}{settle}");
            let set = json!({"meta": {"new": true}, "step": {"coalesce": [{"path": "/a", "type": "int"}, 0]}});
            let r = execute(
                &mut c,
                format!("i{key}"),
                json!([
                    {"insert": {"into": "work", "rows": [{"key": key, "body": before, "meta": "old"}]}},
                    {"claim": {"from": "work", "limit": 1, "lease": "1m", "worker": "w", "where": {"eq": ["key", key]}}},
                ]),
            );
            let item = &rows(&r, 1)[0];
            let write = if settle {
                json!({"settle": {"queue": "work", "outcome": "complete",
                    "items": [{"id": item["id"], "token": item["token"]}], "set": set, "body": patches}})
            } else {
                json!({"update": {"target": "work", "keys": [key], "leased": "preserve", "set": set, "body": patches}})
            };
            let r = execute(
                &mut c,
                format!("w{key}"),
                json!([write, {"select": {"from": "work", "where": {"eq": ["key", key]}, "fields": ["body", "step"], "limit": 1}}]),
            );
            let step = before.get("a").cloned().unwrap_or(json!(0));
            assert_eq!(
                rows(&r, 1),
                vec![json!({"body": after, "step": step})],
                "settle: {settle}, {patches}"
            );
        }
    }
}

pub fn patches_index_arrays<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "indexarrays");
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: ia
statements:
  - insert: {into: work, rows: [{key: a, body: {items: [alpha, beta]}}, {key: b, body: {items: [alpha, beta]}}, {key: c, body: {items: [[a], [b]]}}, {key: d, body: {items: {"0": 1}}}]}
  - update: {target: work, keys: [a], body: [{set: /items/0, value: g}]}
  - select: {from: work, where: {eq: [key, a]}, fields: [body], limit: 1}
  - update: {target: work, keys: [b], body: [{remove: /items/0}]}
  - select: {from: work, where: {eq: [key, b]}, fields: [body], limit: 1}
  - select: {from: work, where: {and: [{eq: [key, c]}, {eq: [{path: /items/0/0, type: text}, a]}]}, aggregate: {n: count}, limit: 1}
  - update: {target: work, keys: [c], body: [{append: /items/0, value: z}]}
  - select: {from: work, where: {eq: [key, c]}, fields: [body], limit: 1}
  - update: {target: work, keys: [d], body: [{set: /items/0, value: 2}]}
  - select: {from: work, where: {eq: [key, d]}, fields: [body], limit: 1}
  - insert: {into: work, rows: [{key: e, body: {items: [alpha, beta]}}]}
  - select: {from: work, where: {and: [{eq: [key, e]}, {eq: [{path: /items/0, type: text}, alpha]}]}, aggregate: {n: count}, limit: 1}
  - update: {target: work, keys: [e], body: [{set: /items/2, value: tail}]}
  - select: {from: work, where: {eq: [key, e]}, fields: [body], limit: 1}
"#,
    );
    assert_eq!(rows(&r, 2), vec![json!({"body": {"items": ["g", "beta"]}})]);
    assert_eq!(rows(&r, 4), vec![json!({"body": {"items": ["beta"]}})]);
    assert_eq!(rows(&r, 5), vec![json!({"n": 1})]);
    assert_eq!(
        rows(&r, 7),
        vec![json!({"body": {"items": [["a", "z"], ["b"]]}})]
    );
    assert_eq!(rows(&r, 9), vec![json!({"body": {"items": {"0": 2}}})]);
    assert_eq!(rows(&r, 11), vec![json!({"n": 1})]);
    assert_eq!(
        rows(&r, 13),
        vec![json!({"body": {"items": ["alpha", "beta", "tail"]}})]
    );

    for (i, patch) in [
        json!({"set": "/items/x", "value": 1}),
        json!({"set": "/items/x/y", "value": 1}),
        json!({"set": "/items/01", "value": 1}),
        json!({"set": "/items/-1/y", "value": 1}),
        json!({"set": "/items/", "value": 1}),
        json!({"remove": "/items/x"}),
        json!({"remove": "/items/01/y"}),
        json!({"append": "/items/x", "value": 1}),
        json!({"append": "/items/+1/y", "value": 1}),
    ]
    .into_iter()
    .enumerate()
    {
        let bad = try_run(
            &mut c,
            &sp,
            &json!({
                "request_id": format!("ib{i}"),
                "statements": [
                    {"update": {"target": "work", "keys": ["a"], "body": [{"set": "/items/0", "value": "rollback"}]}},
                    {"update": {"target": "work", "keys": ["a"], "body": [patch]}}
                ]
            })
            .to_string(),
        );
        assert!(matches!(bad, Err(Error::Invalid(_))), "{patch}: {bad:?}");
    }
    let r = run(
        &mut c,
        &sp,
        "request_id: ic\nstatements:\n  - select: {from: work, where: {eq: [key, a]}, fields: [body], limit: 1}\n",
    );
    assert_eq!(rows(&r, 0), vec![json!({"body": {"items": ["g", "beta"]}})]);
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: id
statements:
  - update: {target: work, keys: [e], body: [{set: /items/99, value: far}, {append: /items/99, value: appended}, {remove: /items/99999999999999999999}]}
  - select: {from: work, where: {eq: [key, e]}, fields: [body], limit: 1}
  - insert:
      into: work
      rows:
        - {key: f, body: {items: [[[[[old]]]]]}}
        - {key: g, body: {items: {"0": {"1": {"2": {"3": {"4": old}}}}}}}
        - {key: h, body: {items: [8, {other: true}]}}
  - update: {target: work, keys: [f], body: [{set: /items/0/0/0/0/0, value: deep}, {set: /items/0/0/0/1, value: four}]}
  - select: {from: work, where: {and: [{eq: [key, f]}, {eq: [{path: /items/0/0/0/0/0, type: text}, deep]}, {eq: [{path: /items/0/0/0/1, type: text}, four]}]}, fields: [body], limit: 1}
  - update: {target: work, keys: [g], body: [{set: /items/0/1/2/3/4, value: deep}, {set: /items/01/value, value: literal}]}
  - select: {from: work, where: {and: [{eq: [key, g]}, {eq: [{path: /items/0/1/2/3/4, type: text}, deep]}, {eq: [{path: /items/01/value, type: text}, literal]}]}, fields: [body], limit: 1}
  - update:
      target: work
      keys: [h]
      body:
        - {set: /items/0/child/0, value: scalar_parent}
        - {append: /items/1/new/log, value: missing_parent}
        - {set: /items/2/child, value: end_parent}
        - {set: /items/100/child, value: skipped}
        - {set: /missing/0/1, value: object_parents}
  - select: {from: work, where: {eq: [key, h]}, fields: [body], limit: 1}
  - select: {from: work, where: {and: [{eq: [key, h]}, {eq: [{path: /items/01/new/log/0, type: text}, missing_parent]}]}, aggregate: {n: count}, limit: 1}
  - select: {from: work, where: {and: [{eq: [key, h]}, {eq: [{path: /items/-1/child, type: text}, end_parent]}]}, aggregate: {n: count}, limit: 1}
  - insert: {into: work, rows: [{key: i, body: {items: []}}]}
  - update: {target: work, keys: [i], body: [{set: /items/0, value: first}]}
  - select: {from: work, where: {eq: [key, i]}, fields: [body], limit: 1}
"#,
    );
    assert_eq!(
        rows(&r, 1),
        vec![json!({"body": {"items": ["alpha", "beta", "tail", "far", ["appended"]]}})]
    );
    assert_eq!(
        rows(&r, 4),
        vec![json!({"body": {"items": [[[[["deep"], "four"]]]]}})]
    );
    assert_eq!(
        rows(&r, 6),
        vec![
            json!({"body": {"items": {"0": {"1": {"2": {"3": {"4": "deep"}}}}, "01": {"value": "literal"}}}})
        ]
    );
    assert_eq!(
        rows(&r, 8),
        vec![json!({"body": {
            "items": [{"child": {"0": "scalar_parent"}}, {"other": true, "new": {"log": ["missing_parent"]}}, {"child": "end_parent"}],
            "missing": {"0": {"1": "object_parents"}}
        }})]
    );
    assert_eq!(rows(&r, 9), vec![json!({"n": 0})]);
    assert_eq!(rows(&r, 10), vec![json!({"n": 0})]);
    assert_eq!(rows(&r, 13), vec![json!({"body": {"items": ["first"]}})]);
}

/// An insert takes over a past-retention or expired key before any sweep runs.
pub fn sweep_deletes_what_retention_expired<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "sweep");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: f
statements:
  - insert: {into: work, rows: [{key: a}, {key: b}, {key: z}]}
  - insert: {into: slots, rows: [{contact: c1, hour: "2030-01-01T10:00:00Z", count: 1}]}
  - claim: {from: work, limit: 2, lease: 30s, worker: w}
"#,
    );
    let items = rows(&r, 2);
    let old_a = items[0]["id"].clone();
    let refs: Vec<String> = items
        .iter()
        .map(|i| {
            format!(
                "{{id: {}, token: \"{}\"}}",
                i["id"],
                i["token"].as_str().unwrap()
            )
        })
        .collect();
    run(
        &mut c,
        &sp,
        &format!(
            "request_id: s\nstatements:\n  - settle: {{queue: work, outcome: complete, items: [{}]}}\n",
            refs.join(", ")
        ),
    );
    c.set_now(Some("2030-01-09T00:00:00Z"));
    let r = run(
        &mut c,
        &sp,
        r#"
request_id: g
statements:
  - insert: {into: work, rows: [{key: a}]}
  - insert: {into: slots, rows: [{contact: c1, hour: "2030-01-01T10:00:00Z", count: 0}], on_conflict: reject}
  - select: {from: slots, where: {eq: [contact, c1]}, fields: [count], limit: 5}
"#,
    );
    assert_eq!(rows(&r, 0)[0]["status"], "inserted");
    assert_ne!(rows(&r, 0)[0]["id"], old_a, "a new item takes the key");
    assert_eq!(rows(&r, 1)[0]["status"], "inserted");
    assert_eq!(rows(&r, 2), vec![json!({"count": 0})]);
    c.set_now(Some("2030-01-17T00:00:00Z"));
    let swept = c.sweep(TENANT, &sp, 100).unwrap();
    assert!(swept.deleted >= 2, "{swept:?}");
    let r = run(
        &mut c,
        &sp,
        r#"
statements:
  - select: {from: work, where: {in: [key, [a, b, z]]}, fields: [key, state], order_by: [{field: key}], limit: 5}
  - select: {from: slots, where: {eq: [contact, c1]}, aggregate: {n: count}, limit: 1}
"#,
    );
    assert_eq!(
        rows(&r, 0),
        vec![
            json!({"key": "a", "state": "pending"}),
            json!({"key": "z", "state": "pending"})
        ]
    );
    assert_eq!(rows(&r, 1), vec![json!({"n": 0})]);
}

pub fn priority_desc_and_eligible_at<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "desc");
    let mut s: Schema = from_yaml(SCHEMA).unwrap();
    s.version = 2;
    s.queues
        .insert("urgent".into(), from_yaml("{priority: desc}").unwrap());
    c.apply_schema(TENANT, &sp, &s, Some(1)).unwrap();
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        r#"
request_id: f
statements:
  - insert: {into: urgent, rows: [{key: one, priority: 1}, {key: five, priority: 5}, {key: three, priority: 3}, {key: later, priority: 9, after: 1h}]}
"#,
    );
    let r = run(
        &mut c,
        &sp,
        "request_id: c1\nstatements:\n  - claim: {from: urgent, limit: 10, lease: 30s, worker: w}\n",
    );
    assert_eq!(keys(&r, 0), ["five", "three", "one"]);
    let r = run(
        &mut c,
        &sp,
        "request_id: c2\nstatements:\n  - claim: {from: urgent, limit: 10, lease: 30s, worker: w, eligible_at: {now: \"+2h\"}}\n",
    );
    assert_eq!(keys(&r, 0), ["later"]);
    let it = rows(&r, 0)[0].clone();
    c.set_now(Some("2030-01-01T00:00:20Z"));
    let r = run(
        &mut c,
        &sp,
        &format!(
            "request_id: r1\nstatements:\n  - renew: {{queue: urgent, items: [{{id: {}, token: \"{}\"}}], lease: 60s}}\n",
            it["id"],
            it["token"].as_str().unwrap()
        ),
    );
    assert_eq!(rows(&r, 0)[0]["status"], "ok");
    c.set_now(Some("2030-01-01T00:00:40Z"));
    let r = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: urgent, where: {eq: [key, later]}, fields: [state, attempts], limit: 1}\n",
    );
    assert_eq!(rows(&r, 0), vec![json!({"state": "leased", "attempts": 1})]);
}

pub fn fenced_renew_updates_only_under_a_live_lease<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "fence");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        "request_id: i\nstatements:\n  - insert: {into: work, rows: [{key: x, step: 0, body: {n: 0}}]}\n",
    );
    let claim = |n: u32, w: &str| {
        format!(
            "request_id: c{n}\nstatements:\n  - claim: {{from: work, limit: 1, lease: 10s, worker: {w}}}\n"
        )
    };
    let it = rows(&run(&mut c, &sp, &claim(1, "w1")), 0)[0].clone();
    let id = it["id"].clone();
    let token = it["token"].as_str().unwrap().to_owned();
    let fenced = |rid: &str, step: i64, token: &str| {
        format!(
            "request_id: {rid}\nstatements:\n  - update: {{target: work, ids: [{id}], set: {{step: {step}}}, body: [{{set: /n, value: {step}}}], leased: preserve, expect: {{min: 1, max: 1}}}}\n  - renew: {{queue: work, items: [{{id: {id}, token: \"{token}\"}}], lease: 30s, require_all: true}}\n"
        )
    };
    let state = "statements:\n  - select: {from: work, where: {eq: [key, x]}, fields: [state, step, body, attempts], limit: 1}\n";
    let stale = |r: &Response| {
        assert_eq!(r.status, Status::Rejected);
        let x = r.rejected.as_ref().unwrap();
        assert_eq!((x.statement, x.reason), (1, RejectReason::StaleLease));
        assert!(r.results.is_empty());
    };

    c.set_now(Some("2030-01-01T00:00:05Z"));
    let r = run(&mut c, &sp, &fenced("u1", 1, &token));
    assert_eq!(r.status, Status::Committed);
    assert_eq!(r.results[0]["matched"], json!(1));
    assert_eq!(rows(&r, 1)[0]["status"], "ok");
    c.set_now(Some("2030-01-01T00:00:20Z"));
    assert_eq!(
        rows(&run(&mut c, &sp, state), 0),
        vec![json!({"state": "leased", "step": 1, "body": {"n": 1}, "attempts": 1})]
    );

    stale(&run(&mut c, &sp, &fenced("u2", 2, "not-the-token")));
    assert_eq!(rows(&run(&mut c, &sp, state), 0)[0]["step"], json!(1));

    c.set_now(Some("2030-01-01T00:00:40Z"));
    stale(&run(&mut c, &sp, &fenced("u3", 3, &token)));
    assert_eq!(
        rows(&run(&mut c, &sp, state), 0)[0]["body"],
        json!({"n": 1})
    );

    let it2 = rows(&run(&mut c, &sp, &claim(2, "w2")), 0)[0].clone();
    assert_eq!(it2["id"], id);
    let token2 = it2["token"].as_str().unwrap().to_owned();
    assert_ne!(token2, token);
    stale(&run(&mut c, &sp, &fenced("u4", 4, &token)));
    let r = run(&mut c, &sp, &fenced("u5", 5, &token2));
    assert_eq!(r.status, Status::Committed);
    assert_eq!(
        rows(&run(&mut c, &sp, state), 0),
        vec![json!({"state": "leased", "step": 5, "body": {"n": 5}, "attempts": 2})]
    );
}

pub fn site_examples_run_as_their_pages_describe<E: Harness>(e: &E) {
    use crate::site::*;
    use fireweed_dsl::Program;

    fn doc(text: &str) -> Program {
        from_yaml(text).unwrap()
    }
    fn go<C: Conn>(c: &mut C, sp: &str, p: &Program) -> Response {
        let at = p.issued_at.as_deref().unwrap_or("2026-11-16T09:32:00Z");
        c.set_now(Some(at));
        c.execute("site", sp, p)
            .unwrap_or_else(|e| panic!("{e}\n{p:?}"))
    }
    fn rejected(r: &Response) -> Option<(usize, RejectReason)> {
        r.rejected.as_ref().map(|x| (x.statement, x.reason))
    }
    fn again(mut p: Program, id: &str) -> Program {
        p.request_id = Some(id.into());
        p
    }

    let mut c = e.connect();
    let sp = space("examples");
    let schema: Schema = from_yaml(SCHEMA).unwrap();
    c.apply_schema("site", &sp, &schema, None).unwrap();

    let enqueue = doc(ENQUEUE);
    let r = go(&mut c, &sp, &enqueue);
    assert_eq!(r.status, Status::Committed);
    assert!(
        rows(&r, 0).iter().all(|x| x["status"] == "inserted"),
        "{r:?}"
    );
    let r = go(&mut c, &sp, &enqueue);
    assert!(r.replayed, "sending the same program again replays it");

    let r = go(&mut c, &sp, &doc(CLAIM));
    let claimed = rows(&r, 0);
    let ks: Vec<&Value> = claimed.iter().map(|x| &x["key"]).collect();
    assert_eq!(ks, [&json!("c7-ana"), &json!("c7-bo")], "{claimed:?}");
    assert!(claimed.iter().all(|x| x["attempts"] == 1));

    let mut settle = doc(SETTLE);
    for (name, item) in [("ana", &claimed[0]), ("bo", &claimed[1])] {
        settle.params.insert(name.into(), item["id"].clone());
        settle
            .params
            .insert(format!("{name}_token"), item["token"].clone());
    }
    let r = go(&mut c, &sp, &settle);
    assert_eq!(r.status, Status::Committed, "{r:?}");
    for i in 0..2 {
        assert!(rows(&r, i).iter().all(|x| x["status"] == "ok"), "{r:?}");
    }

    let create = doc(CREATE_CHUNK);
    assert_eq!(go(&mut c, &sp, &create).status, Status::Committed);
    let r = go(&mut c, &sp, &again(create, "r1-chunk-3-second-admitter"));
    assert_eq!(rejected(&r), Some((0, RejectReason::KeyConflict)));

    let r = c
        .execute(
            "site",
            &sp,
            &doc("statements:\n  - select: {from: chunks, where: {and: [{eq: [run, r1]}, {eq: [chunk, 3]}]}, fields: [version], limit: 1}\n"),
        )
        .unwrap();
    let version = rows(&r, 0)[0]["version"].clone();
    let mut advance = doc(ADVANCE_CURSOR);
    advance.params.insert("seen_version".into(), version);
    let r = go(&mut c, &sp, &advance);
    assert_eq!(r.results[0], json!({"matched": 1, "met": true}), "{r:?}");
    let r = go(&mut c, &sp, &again(advance, "r1-chunk-3-advance-stale"));
    assert_eq!(rejected(&r), Some((0, RejectReason::ExpectUnmet)));

    let send = doc(GUARDED_SEND);
    assert_eq!(go(&mut c, &sp, &send).status, Status::Committed);
    go(
        &mut c,
        &sp,
        &doc(
            "request_id: suppress-dee\nissued_at: 2026-11-16T09:31:20Z\nstatements:\n  - insert: {into: suppression, rows: [{address: dee@example.com, reasons: [complaint]}]}\n",
        ),
    );
    let r = go(&mut c, &sp, &again(send, "c7-enqueue-dee-again"));
    assert_eq!(rejected(&r), Some((0, RejectReason::ExpectUnmet)));

    let r = go(&mut c, &sp, &doc(COUNTS));
    let by_state = json!([{"state": "complete", "n": 1}, {"state": "pending", "n": 3}]);
    assert_eq!(r.results[0], by_state, "{r:?}");
    assert_eq!(r.results[1], json!([{"campaign": "c7", "n": 4}]));
    assert_eq!(r.results[2], by_state);
}

const SITE: &str = "site";

fn site_space<E: Harness>(e: &E, tag: &str) -> (E::Conn, String) {
    let mut c = e.connect();
    let sp = space(tag);
    let schema: Schema = from_yaml(crate::site::SCHEMA).unwrap();
    c.apply_schema(SITE, &sp, &schema, None).unwrap();
    (c, sp)
}

fn site_doc(text: &str) -> fireweed_dsl::Program {
    from_yaml(text).unwrap()
}

fn site_run<C: Conn>(c: &mut C, sp: &str, p: &fireweed_dsl::Program, at: &str) -> Response {
    c.set_now(Some(p.issued_at.as_deref().unwrap_or(at)));
    c.execute(SITE, sp, p)
        .unwrap_or_else(|e| panic!("{e}\n{p:?}"))
}

fn resent(mut p: fireweed_dsl::Program, id: &str, at: Option<&str>) -> fireweed_dsl::Program {
    p.request_id = Some(id.into());
    if let Some(at) = at {
        p.issued_at = Some(at.into());
    }
    p
}

fn with_items(mut p: fireweed_dsl::Program, items: &[(&str, &Value)]) -> fireweed_dsl::Program {
    for (name, item) in items {
        p.params.insert((*name).into(), item["id"].clone());
        p.params
            .insert(format!("{name}_token"), item["token"].clone());
    }
    p
}

fn statuses(r: &Response, i: usize) -> Vec<String> {
    rows(r, i)
        .iter()
        .map(|x| x["status"].as_str().unwrap().to_owned())
        .collect()
}

fn site_rejected(r: &Response) -> Option<(usize, RejectReason)> {
    r.rejected.as_ref().map(|x| (x.statement, x.reason))
}

pub fn site_create_queue<E: Harness>(e: &E) {
    use crate::site::*;
    let mut c = e.connect();
    let sp = space("site-create");
    let schema: Schema = from_yaml(SCHEMA).unwrap();
    let a = c.apply_schema(SITE, &sp, &schema, None).unwrap();
    assert_eq!((a.version, a.changed), (1, true));
    let a = c.apply_schema(SITE, &sp, &schema, Some(1)).unwrap();
    assert_eq!((a.version, a.changed), (1, false));

    let r = site_run(&mut c, &sp, &site_doc(FIRST_SEND), "");
    assert_eq!(r.status, Status::Committed, "{r:?}");
    assert_eq!(keys(&r, 0), ["c6-ana"]);
    assert_eq!(statuses(&r, 0), ["inserted"]);
    assert_eq!(
        rows(&r, 1),
        vec![json!({"key": "c6-ana", "state": "pending", "attempts": 0,
                    "campaign": "c6", "address": "ana@example.com"})]
    );
}

pub fn site_enqueue_once<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-once");

    let first = site_doc(ONCE_ENQUEUE);
    let r = site_run(&mut c, &sp, &first, "");
    assert_eq!(statuses(&r, 0), ["inserted", "inserted"]);
    let bo = rows(&r, 0)[1]["id"].clone();
    assert!(site_run(&mut c, &sp, &first, "").replayed);
    let other = site_doc(&ONCE_ENQUEUE.replace("bo@example.com", "bob@example.com"));
    c.set_now(first.issued_at.as_deref());
    assert_eq!(c.execute(SITE, &sp, &other), Err(Error::RequestIdConflict));

    let r = site_run(&mut c, &sp, &site_doc(ONCE_OVERLAP), "");
    assert_eq!(keys(&r, 0), ["c8-bo", "c8-cy"]);
    assert_eq!(statuses(&r, 0), ["exists", "inserted"]);
    assert_eq!(rows(&r, 0)[0]["id"], bo, "an existing key reports its item");

    let strict = site_doc(ONCE_STRICT);
    let r = site_run(&mut c, &sp, &strict, "");
    assert_eq!(site_rejected(&r), Some((0, RejectReason::KeyConflict)));
    assert!(r.results.is_empty());
    let again = site_run(&mut c, &sp, &strict, "");
    assert!(again.replayed);
    assert_eq!(site_rejected(&again), Some((0, RejectReason::KeyConflict)));

    let r = site_run(
        &mut c,
        &sp,
        &site_doc(
            "statements:\n  - select: {from: sends, where: {eq: [campaign, c8]}, fields: [key], order_by: [{field: key}], limit: 10}\n",
        ),
        "2026-11-16T09:33:30Z",
    );
    assert_eq!(
        keys(&r, 0),
        ["c8-ana", "c8-bo", "c8-cy"],
        "c8-dee was rolled back"
    );
}

pub fn site_schedule<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-schedule");
    let r = site_run(&mut c, &sp, &site_doc(SCHEDULE), "");
    assert_eq!(statuses(&r, 0), ["inserted"; 4]);

    let r = site_run(&mut c, &sp, &site_doc(CLAIM_NOW), "");
    assert_eq!(keys(&r, 0), ["c9-alert", "c9-digest"]);
    let r = site_run(&mut c, &sp, &site_doc(CLAIM_LATER), "");
    assert_eq!(keys(&r, 0), ["c9-followup"]);
    let noon = resent(
        site_doc(CLAIM_LATER),
        "w1-claim-c9-noon",
        Some("2026-11-16T12:00:00Z"),
    );
    let r = site_run(&mut c, &sp, &noon, "");
    assert!(keys(&r, 0).contains(&"c9-reminder".to_owned()), "{r:?}");
}

pub fn site_long_work<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-long");
    site_run(&mut c, &sp, &site_doc(LONG_ENQUEUE), "");
    let r = site_run(&mut c, &sp, &site_doc(LONG_CLAIM), "");
    let item = rows(&r, 0)[0].clone();
    assert_eq!(item["key"], "c10-export");
    let export = [("export", &item)];

    let r = site_run(&mut c, &sp, &with_items(site_doc(LONG_RENEW), &export), "");
    assert_eq!(statuses(&r, 0), ["ok"]);

    let checkpoint = with_items(site_doc(LONG_CHECKPOINT), &export);
    let r = site_run(&mut c, &sp, &checkpoint, "");
    assert_eq!(r.status, Status::Committed, "{r:?}");
    assert_eq!(statuses(&r, 0), ["ok"]);
    assert!(rows(&r, 0)[0]["version"].is_i64());

    let mut forged = resent(
        checkpoint,
        "w3-checkpoint-forged",
        Some("2026-11-16T10:00:45Z"),
    );
    forged
        .params
        .insert("export_token".into(), json!("not-the-token"));
    let r = site_run(&mut c, &sp, &forged, "");
    assert_eq!(site_rejected(&r), Some((0, RejectReason::StaleLease)));

    let r = site_run(
        &mut c,
        &sp,
        &with_items(site_doc(LONG_COMPLETE), &export),
        "",
    );
    assert_eq!(statuses(&r, 0), ["ok"]);
    let r = site_run(
        &mut c,
        &sp,
        &site_doc(
            "statements:\n  - select: {from: sends, where: {eq: [key, c10-export]}, fields: [state, step, body], limit: 1}\n",
        ),
        "2026-11-16T10:01:01Z",
    );
    assert_eq!(
        rows(&r, 0),
        vec![json!({"state": "complete", "step": 2, "body": {"rows_done": 9120}})]
    );
}

pub fn site_retries<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-retries");
    site_run(&mut c, &sp, &site_doc(RETRY_ENQUEUE), "");
    let r = site_run(&mut c, &sp, &site_doc(RETRY_CLAIM), "");
    assert_eq!(keys(&r, 0), ["c11-ana", "c11-bo", "c11-cy"]);
    let items = rows(&r, 0);
    let settle = with_items(
        site_doc(RETRY_SETTLE),
        &[("ana", &items[0]), ("bo", &items[1]), ("cy", &items[2])],
    );
    let r = site_run(&mut c, &sp, &settle, "");
    for i in 0..3 {
        assert_eq!(statuses(&r, i), ["ok"], "{r:?}");
    }

    let r = site_run(
        &mut c,
        &sp,
        &site_doc(RETRY_INSPECT),
        "2026-11-16T10:10:06Z",
    );
    assert_eq!(
        rows(&r, 0),
        vec![
            json!({"key": "c11-ana", "state": "pending", "attempts": 1}),
            json!({"key": "c11-bo", "state": "failed", "attempts": 1}),
            json!({"key": "c11-cy", "state": "pending", "attempts": 0}),
        ]
    );
    let later = resent(
        site_doc(RETRY_CLAIM),
        "w1-claim-c11-2",
        Some("2026-11-16T10:15:06Z"),
    );
    let r = site_run(&mut c, &sp, &later, "");
    assert_eq!(keys(&r, 0), ["c11-ana"]);
    assert_eq!(rows(&r, 0)[0]["attempts"], 2);
}

pub fn site_filtered_claim<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-filter");
    site_run(&mut c, &sp, &site_doc(FILTER_ENQUEUE), "");
    let r = site_run(&mut c, &sp, &site_doc(FILTER_SUPPRESS), "");
    assert_eq!(statuses(&r, 0), ["inserted"]);
    let r = site_run(&mut c, &sp, &site_doc(FILTER_CLAIM), "");
    assert_eq!(keys(&r, 0), ["c12-ana"]);
}

pub fn site_operate<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-ops");
    site_run(&mut c, &sp, &site_doc(OPS_ENQUEUE), "");
    let r = site_run(&mut c, &sp, &site_doc(OPS_PAUSE), "");
    assert_eq!(r.results[0], json!({}));
    let claim = |id: &str, at: &str| {
        site_doc(&format!(
            "request_id: {id}\nissued_at: {at}\nstatements:\n  - claim: {{from: sends, where: {{eq: [campaign, c14]}}, limit: 10, lease: 30s, worker: w1}}\n"
        ))
    };
    let r = site_run(&mut c, &sp, &claim("w1-paused", "2026-11-16T10:30:06Z"), "");
    assert!(rows(&r, 0).is_empty(), "a paused queue claims nothing");

    let r = site_run(&mut c, &sp, &site_doc(OPS_RESCHEDULE), "");
    assert_eq!(r.results[0], json!({"matched": 3}));
    assert_eq!(r.results[1], json!({}));
    let r = site_run(
        &mut c,
        &sp,
        &claim("w1-resumed", "2026-11-16T10:30:11Z"),
        "",
    );
    assert!(rows(&r, 0).is_empty(), "rescheduled two hours out");

    let r = site_run(&mut c, &sp, &site_doc(OPS_CANCEL), "");
    let out = &r.results[0];
    assert_eq!(
        (&out["matched"], &out["more"]),
        (&json!(2), &json!(true)),
        "{r:?}"
    );
    let mut rest = site_doc(OPS_CANCEL_REST);
    rest.params.insert("last".into(), out["last"].clone());
    let r = site_run(&mut c, &sp, &rest, "");
    assert_eq!(r.results[0]["matched"], 1);
    assert!(r.results[0].get("more").is_none(), "the last step: {r:?}");

    let r = site_run(
        &mut c,
        &sp,
        &site_doc(
            "statements:\n  - read: {name: campaign_depth, version: 1, params: {campaign: c14}}\n",
        ),
        "2026-11-16T10:30:22Z",
    );
    assert_eq!(rows(&r, 0), vec![json!({"state": "failed", "n": 3})]);
}

pub fn site_schema_change<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-v2");
    let v2: Schema = from_yaml(SCHEMA_V2).unwrap();
    let a = c.apply_schema(SITE, &sp, &v2, Some(1)).unwrap();
    assert_eq!((a.version, a.changed), (2, true));
    let r = site_run(&mut c, &sp, &site_doc(SCHEMA_V2_USE), "");
    assert_eq!(statuses(&r, 0), ["inserted"]);
    assert_eq!(
        rows(&r, 1),
        vec![json!({"key": "c15-gus", "campaign": "c15", "state": "pending", "channel": "sms"})]
    );
}

pub fn site_batch_dispatch<E: Harness>(e: &E) {
    use crate::site::*;
    let (mut c, sp) = site_space(e, "site-batch-dispatch");

    let r = site_run(&mut c, &sp, &site_doc(BATCH_ENQUEUE), "");
    assert_eq!(statuses(&r, 0), ["inserted"; 3]);

    let r = site_run(&mut c, &sp, &site_doc(BATCH_CLAIM), "2026-11-16T11:00:00Z");
    assert_eq!(keys(&r, 0), ["c16-ana", "c16-bo", "c16-cy"]);
    let items = rows(&r, 0);

    let mut intent = with_items(
        site_doc(BATCH_INTENT),
        &[("ana", &items[0]), ("bo", &items[1])],
    );
    intent
        .params
        .insert("ana_version".into(), items[0]["version"].clone());
    intent
        .params
        .insert("bo_version".into(), items[1]["version"].clone());
    let r = site_run(&mut c, &sp, &intent, "");
    assert!(r.committed_at_least(Durability::Tracked));
    let StatementResult::LeaseItems(res) = r.statement_result(&intent, 0).unwrap() else {
        panic!("expected LeaseItems");
    };
    assert_eq!(res.len(), 2);
    assert_eq!(res[0].status, LeaseStatus::Applied);
    assert_eq!(res[1].status, LeaseStatus::Applied);
    let ana_v2 = res[0].version.unwrap();
    let bo_v2 = res[1].version.unwrap();

    let mut settle = with_items(
        site_doc(BATCH_SETTLE),
        &[("ana", &items[0]), ("bo", &items[1])],
    );
    settle.params.insert("ana_version".into(), json!(ana_v2));
    settle.params.insert("bo_version".into(), json!(bo_v2));
    let r = site_run(&mut c, &sp, &settle, "2026-11-16T11:00:02Z");
    assert_eq!(statuses(&r, 0), ["ok", "ok"]);

    let retire = site_doc(BATCH_RETIRE);
    let r = site_run(&mut c, &sp, &retire, "");
    let StatementResult::Affected(a) = r.statement_result(&retire, 0).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!((a.matched, a.more), (1, Some(true)));
    assert!(a.last.is_some());

    let rem = site_run(
        &mut c,
        &sp,
        &site_doc(
            "statements:\n  - select: {from: sends, where: {eq: [campaign, c16]}, fields: [key, state], order_by: [{field: key}], limit: 5}\n",
        ),
        "2026-11-16T11:00:06Z",
    );
    assert_eq!(
        rows(&rem, 0),
        vec![
            json!({"key": "c16-bo", "state": "complete"}),
            json!({"key": "c16-cy", "state": "leased"}),
        ]
    );
}

/// Version-checked fenced renew and mixed Applied/Stale batches (ADR-027 D71, D73).
pub fn renew_patches_fenced_and_version_checked<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "renew-d71");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        "request_id: i1\nstatements:\n  - insert: {into: work, rows: [{key: a, step: 0, body: {n: 0}}, {key: b, step: 0}]}\n",
    );
    let claim = run(
        &mut c,
        &sp,
        "statements:\n  - claim: {from: work, limit: 2, lease: 30s, worker: w1}\n",
    );
    let items = rows(&claim, 0);
    let (a_id, a_tok, a_ver) = (
        items[0]["id"].as_i64().unwrap(),
        items[0]["token"].as_str().unwrap().to_owned(),
        items[0]["version"].as_i64().unwrap(),
    );
    let (b_id, b_tok, b_ver) = (
        items[1]["id"].as_i64().unwrap(),
        items[1]["token"].as_str().unwrap().to_owned(),
        items[1]["version"].as_i64().unwrap(),
    );
    let due_sel = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {eq: [key, a]}, fields: [due_at], limit: 1}\n",
    );
    let a_due = rows(&due_sel, 0)[0]["due_at"].clone();

    c.set_now(Some("2030-01-01T00:00:10Z"));
    let r = run(
        &mut c,
        &sp,
        &format!(
            r#"
request_id: rn1
statements:
  - renew:
      queue: work
      items: [{{id: {a_id}, token: "{a_tok}", version: {a_ver}}}]
      set: {{step: 1}}
      body: [{{set: /n, value: 1}}]
  - select:
      from: work
      where: {{eq: [key, a]}}
      fields: [state, due_at, lease_owner, attempts, version, step, body]
      limit: 1
"#
        ),
    );
    assert_eq!(r.status, Status::Committed);
    assert_eq!(rows(&r, 0)[0]["status"], "ok");
    let a_ver2 = rows(&r, 0)[0]["version"].as_i64().unwrap();
    assert!(a_ver2 > a_ver, "version advances: {a_ver} -> {a_ver2}");
    let row_a = &rows(&r, 1)[0];
    assert_eq!(row_a["state"], "leased");
    assert_eq!(
        row_a["due_at"], a_due,
        "due_at unchanged when lease omitted"
    );
    assert_eq!(row_a["lease_owner"], "w1");
    assert_eq!(row_a["attempts"], 1);
    assert_eq!(row_a["version"], a_ver2);
    assert_eq!(row_a["step"], 1);
    assert_eq!(row_a["body"], json!({"n": 1}));

    let mixed_doc = format!(
        r#"
request_id: rn2
statements:
  - renew:
      queue: work
      items:
        - {{id: {a_id}, token: "{a_tok}", version: {a_ver}}}
        - {{id: {b_id}, token: "{b_tok}", version: {b_ver}}}
      lease: 60s
      set: {{step: 2}}
"#
    );
    let mixed_prog = program(&mut c, &sp, &mixed_doc);
    let r = c.execute(TENANT, &sp, &mixed_prog).unwrap();
    assert!(r.committed_at_least(Durability::Tracked));
    let StatementResult::LeaseItems(res) = r.statement_result(&mixed_prog, 0).unwrap() else {
        panic!("expected LeaseItems result");
    };
    assert_eq!(res.len(), 2);
    assert_eq!(
        (res[0].id, res[0].status, res[0].version),
        (a_id, LeaseStatus::Stale, None)
    );
    assert_eq!((res[1].id, res[1].status), (b_id, LeaseStatus::Applied));
    let b_ver2 = res[1].version.expect("applied renew returns version");
    assert!(b_ver2 > b_ver);

    let r = run(
        &mut c,
        &sp,
        &format!(
            r#"
request_id: rn3
statements:
  - renew:
      queue: work
      items:
        - {{id: {a_id}, token: "{a_tok}", version: {a_ver}}}
        - {{id: {b_id}, token: "{b_tok}", version: {b_ver2}}}
      set: {{step: 99}}
      require_all: true
"#
        ),
    );
    assert_eq!(r.status, Status::Rejected);
    assert_eq!(
        r.rejected.as_ref().unwrap().reason,
        RejectReason::StaleLease
    );
    assert!(!r.committed_at_least(Durability::FireAndForget));
    let check_b = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {eq: [key, b]}, fields: [step, version, due_at], limit: 1}\n",
    );
    assert_eq!(rows(&check_b, 0)[0]["step"], 2, "rolled back");
    assert_eq!(rows(&check_b, 0)[0]["version"], b_ver2);
    assert_ne!(rows(&check_b, 0)[0]["due_at"], a_due);

    let r = run(
        &mut c,
        &sp,
        &format!(
            r#"
statements:
  - settle:
      queue: work
      outcome: complete
      items:
        - {{id: {a_id}, token: "{a_tok}", version: {a_ver2}}}
        - {{id: {b_id}, token: "{b_tok}", version: {b_ver}}}
"#
        ),
    );
    assert_eq!(
        rows(&r, 0),
        vec![
            json!({"id": a_id, "status": "ok"}),
            json!({"id": b_id, "status": "stale"}),
        ]
    );
}

/// Distinct per-item params across every field type, and indexed set reindexing (ADR-027 D71).
pub fn per_item_params_for_settle_and_renew<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "item-params");
    let mut s: Schema = from_yaml(SCHEMA).unwrap();
    s.version = 2;
    let fields = &mut s.queues.get_mut("work").unwrap().fields;
    fields.insert("flag".into(), from_yaml("{type: bool}").unwrap());
    fields.insert("seen".into(), from_yaml("{type: timestamp}").unwrap());
    fields.insert("meta".into(), from_yaml("{type: json}").unwrap());
    c.apply_schema(TENANT, &sp, &s, Some(1)).unwrap();
    c.set_now(Some("2030-01-01T00:00:00Z"));

    run(
        &mut c,
        &sp,
        "request_id: i1\nstatements:\n  - insert: {into: work, rows: [{key: x, body: {keep: 1}}, {key: y, body: {keep: 2}}]}\n",
    );
    let cl = run(
        &mut c,
        &sp,
        "statements:\n  - claim: {from: work, limit: 2, lease: 60s, worker: w1}\n",
    );
    let items = rows(&cl, 0);
    let (x_id, x_tok) = (
        items[0]["id"].as_i64().unwrap(),
        items[0]["token"].as_str().unwrap(),
    );
    let (y_id, y_tok) = (
        items[1]["id"].as_i64().unwrap(),
        items[1]["token"].as_str().unwrap(),
    );

    let r = run(
        &mut c,
        &sp,
        &json!({
            "request_id": "rn-params",
            "params": {"shared_campaign": "c-shared"},
            "statements": [{
                "renew": {
                    "queue": "work",
                    "lease": "120s",
                    "items": [
                        {
                            "id": x_id, "token": x_tok,
                            "params": {
                                "e": "x@example.com",
                                "s": 10,
                                "sc": 1.25,
                                "fl": true,
                                "ts": "2030-01-02T03:04:05.123456Z",
                                "mt": {"tag": "alpha"},
                                "aw": ["w2", "w1"],
                                "pv": {"ok": true}
                            }
                        },
                        {
                            "id": y_id, "token": y_tok,
                            "params": {
                                "e": "y@example.com",
                                "s": 20,
                                "sc": 2.5,
                                "fl": false,
                                "ts": "2030-01-03T04:05:06Z",
                                "mt": null,
                                "aw": ["w3"],
                                "pv": null
                            }
                        }
                    ],
                    "set": {
                        "campaign": {"param": "shared_campaign"},
                        "email": {"param": "e"},
                        "step": {"param": "s"},
                        "score": {"param": "sc"},
                        "flag": {"param": "fl"},
                        "seen": {"param": "ts"},
                        "meta": {"param": "mt"},
                        "awaits": {"param": "aw"}
                    },
                    "body": [
                        {"set": "/val", "value": {"param": "pv"}},
                        {"append": "/log", "value": {"param": "e"}}
                    ]
                }
            }]
        })
        .to_string(),
    );
    assert_eq!(r.status, Status::Committed);
    assert_eq!(rows(&r, 0).len(), 2);
    assert!(
        rows(&r, 0)
            .iter()
            .all(|x| x["status"] == "ok" && x["version"].is_i64())
    );

    let r = run(
        &mut c,
        &sp,
        r#"
statements:
  - select:
      from: work
      where: {eq: [campaign, c-shared]}
      fields: [key, email, step, score, flag, seen, meta, awaits, body]
      order_by: [{field: key}]
      limit: 5
  - select:
      from: work
      where: {contains: [awaits, w1]}
      fields: [key]
      limit: 5
"#,
    );
    let got = rows(&r, 0);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0]["key"], "x");
    assert_eq!(got[0]["email"], "x@example.com");
    assert_eq!(got[0]["step"], 10);
    assert_eq!(got[0]["score"], 1.25);
    assert_eq!(got[0]["flag"], true);
    assert_eq!(
        fireweed_dsl::time::parse(got[0]["seen"].as_str().unwrap()),
        fireweed_dsl::time::parse("2030-01-02T03:04:05.123456Z")
    );
    assert_eq!(got[0]["meta"], json!({"tag": "alpha"}));
    assert_eq!(got[0]["awaits"], json!(["w1", "w2"]));
    assert_eq!(
        got[0]["body"],
        json!({"keep": 1, "val": {"ok": true}, "log": ["x@example.com"]})
    );

    assert_eq!(got[1]["key"], "y");
    assert_eq!(got[1]["email"], "y@example.com");
    assert_eq!(got[1]["step"], 20);
    assert_eq!(got[1]["score"], 2.5);
    assert_eq!(got[1]["flag"], false);
    assert_eq!(
        fireweed_dsl::time::parse(got[1]["seen"].as_str().unwrap()),
        fireweed_dsl::time::parse("2030-01-03T04:05:06Z")
    );
    assert_eq!(got[1]["meta"], Value::Null);
    assert_eq!(got[1]["awaits"], json!(["w3"]));
    assert_eq!(
        got[1]["body"],
        json!({"keep": 2, "val": null, "log": ["y@example.com"]})
    );
    assert_eq!(rows(&r, 1), vec![json!({"key": "x"})]);

    let r = run(
        &mut c,
        &sp,
        &json!({
            "statements": [{
                "settle": {
                    "queue": "work",
                    "outcome": "complete",
                    "items": [
                        {"id": x_id, "token": x_tok, "params": {"fin": "done-x", "n": 100}},
                        {"id": y_id, "token": y_tok, "params": {"fin": null, "n": 200}}
                    ],
                    "set": {"step": {"param": "n"}},
                    "body": [{"set": "/done", "value": {"param": "fin"}}]
                }
            }]
        })
        .to_string(),
    );
    assert_eq!(r.status, Status::Committed);
    let r = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {eq: [campaign, c-shared]}, fields: [key, state, step, body], order_by: [{field: key}], limit: 5}\n",
    );
    assert_eq!(rows(&r, 0)[0]["state"], "complete");
    assert_eq!(rows(&r, 0)[0]["step"], 100);
    assert_eq!(rows(&r, 0)[0]["body"]["done"], "done-x");
    assert_eq!(rows(&r, 0)[1]["state"], "complete");
    assert_eq!(rows(&r, 0)[1]["step"], 200);
    assert_eq!(rows(&r, 0)[1]["body"]["done"], Value::Null);
}

/// Omitted request ids record nothing, and a lost-response replay applies once (ADR-027 D72).
pub fn optional_request_id_and_lost_response_replay<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "opt-rid");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        "request_id: ins1\nstatements:\n  - insert: {into: work, rows: [{key: k1, body: {events: []}}]}\n",
    );
    let cl = run(
        &mut c,
        &sp,
        "statements:\n  - claim: {from: work, limit: 1, lease: 30s, worker: w1}\n",
    );
    assert_eq!(cl.status, Status::Committed);
    assert!(cl.request_id.is_none());
    assert!(cl.committed_at_least(Durability::Tracked));
    let id = rows(&cl, 0)[0]["id"].as_i64().unwrap();
    let tok = rows(&cl, 0)[0]["token"].as_str().unwrap().to_owned();

    let rn = run(
        &mut c,
        &sp,
        &format!(
            "statements:\n  - renew: {{queue: work, items: [{{id: {id}, token: \"{tok}\"}}], lease: 60s}}\n"
        ),
    );
    assert_eq!(rn.status, Status::Committed);
    assert_eq!(rows(&rn, 0)[0]["status"], "ok");

    let bad = try_run(
        &mut c,
        &sp,
        &format!(
            "statements:\n  - renew: {{queue: work, items: [{{id: {id}, token: \"{tok}\"}}], body: [{{append: /events, value: e1}}]}}\n"
        ),
    );
    assert!(matches!(bad, Err(Error::Invalid(_))), "{bad:?}");

    let append_doc = format!(
        r#"
request_id: rn-append
issued_at: "2030-01-01T00:00:00Z"
statements:
  - renew:
      queue: work
      items: [{{id: {id}, token: "{tok}"}}]
      body: [{{append: /events, value: sent}}]
"#
    );
    let first = run(&mut c, &sp, &append_doc);
    assert!(!first.replayed);
    let second = run(&mut c, &sp, &append_doc);
    assert!(second.replayed);
    assert_eq!(second.results, first.results);
    let body = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {eq: [key, k1]}, fields: [body], limit: 1}\n",
    );
    assert_eq!(rows(&body, 0)[0]["body"], json!({"events": ["sent"]}));

    let settle_doc = format!(
        "statements:\n  - settle: {{queue: work, outcome: complete, items: [{{id: {id}, token: \"{tok}\"}}], set: {{step: 7}}}}\n"
    );
    let s1 = run(&mut c, &sp, &settle_doc);
    assert_eq!(rows(&s1, 0), vec![json!({"id": id, "status": "ok"})]);
    let s2 = run(&mut c, &sp, &settle_doc);
    assert!(!s2.replayed);
    assert_eq!(rows(&s2, 0), vec![json!({"id": id, "status": "stale"})]);
}

/// Read-only durability reporting and typed statement_result decoding (ADR-027 D73).
pub fn read_only_durability_and_statement_result<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "read-typed");
    c.set_now(Some("2030-01-01T00:00:00Z"));

    for dur in [None, Some("fire_and_forget"), Some("tracked")] {
        let mut v = json!({
            "statements": [{"select": {"from": "work", "where": {"eq": ["key", "none"]}, "fields": ["id"], "limit": 5}}]
        });
        if let Some(d) = dur {
            v["durability"] = json!(d);
        }
        let p: Program = serde_json::from_value(v).unwrap();
        let r = c.execute(TENANT, &sp, &p).unwrap();
        assert_eq!(r.status, Status::Committed);
        assert_eq!(r.durability, None, "dur={dur:?}");
        assert!(!r.committed_at_least(Durability::FireAndForget));
        assert!(!r.committed_at_least(Durability::Tracked));
        assert!(!r.committed_at_least(Durability::Durable));
    }

    let p_dur: Program = serde_json::from_value(json!({
        "durability": "durable",
        "statements": [{"select": {"from": "work", "where": {"eq": ["key", "none"]}, "fields": ["id"], "limit": 5}}]
    }))
    .unwrap();
    let r_dur = c.execute(TENANT, &sp, &p_dur).unwrap();
    assert_eq!(r_dur.durability, Some(e.expected_durable()));
    assert!(r_dur.committed_at_least(e.expected_durable()));

    let setup_prog = program(
        &mut c,
        &sp,
        r#"
request_id: s1
statements:
  - insert: {into: work, rows: [{key: a, step: 1}, {key: b, step: 2}]}
  - assert: {target: work, where: {in: [key, [a, b]]}, expect: {min: 2, max: 2}}
  - pause: {queue: work}
  - resume: {queue: work}
"#,
    );
    let r = c.execute(TENANT, &sp, &setup_prog).unwrap();
    let StatementResult::Insert(ins) = r.statement_result(&setup_prog, 0).unwrap() else {
        panic!("expected Insert");
    };
    assert_eq!(ins.len(), 2);
    assert_eq!(ins[0].status, InsertStatus::Inserted);
    assert_eq!(ins[0].key.as_deref(), Some("a"));
    let StatementResult::Affected(a) = r.statement_result(&setup_prog, 1).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!((a.matched, a.met), (2, Some(true)));
    assert!(matches!(
        r.statement_result(&setup_prog, 2).unwrap(),
        StatementResult::Empty
    ));
    assert!(matches!(
        r.statement_result(&setup_prog, 3).unwrap(),
        StatementResult::Empty
    ));

    let claim_prog = program(
        &mut c,
        &sp,
        "request_id: cl1\nstatements:\n  - claim: {from: work, limit: 2, lease: 60s, worker: w1}\n",
    );
    let fresh = c.execute(TENANT, &sp, &claim_prog).unwrap();
    assert!(!fresh.replayed);
    let StatementResult::Claim(fresh_items) = fresh.statement_result(&claim_prog, 0).unwrap()
    else {
        panic!("expected Claim");
    };
    assert_eq!(fresh_items.len(), 2);
    assert!(fresh_items[0].snapshot.is_some());
    assert!(fresh_items[1].snapshot.is_some());
    let a_id = fresh_items[0].id;
    let b_id = fresh_items[1].id;

    run(
        &mut c,
        &sp,
        &format!(
            r#"
request_id: mut1
statements:
  - update: {{target: work, ids: [{a_id}], leased: preserve, set: {{step: 42}}}}
  - delete: {{target: work, ids: [{b_id}]}}
"#
        ),
    );
    let replay = c.execute(TENANT, &sp, &claim_prog).unwrap();
    assert!(replay.replayed);
    let StatementResult::Claim(replayed_items) = replay.statement_result(&claim_prog, 0).unwrap()
    else {
        panic!("expected Claim on replay");
    };
    assert_eq!(replayed_items.len(), 2);
    let snap_a = replayed_items[0]
        .snapshot
        .as_ref()
        .expect("surviving item snapshot on replay");
    assert_eq!(snap_a.fields.get("step"), Some(&json!(42)));
    assert!(
        replayed_items[1].snapshot.is_none(),
        "deleted item on replay: {:?}",
        replayed_items[1]
    );
}

/// Stepped delete pages by cursor and skips leased items (API-008 §delete).
pub fn delete_stepped_and_skip_leased<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "del-step");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        r#"
request_id: f
statements:
  - insert:
      into: work
      rows:
        - {key: d1, campaign: c1}
        - {key: d2, campaign: c1}
        - {key: d3, campaign: c1}
        - {key: d4, campaign: c1}
        - {key: d5, campaign: c1}
  - claim: {from: work, limit: 1, lease: 60s, worker: w1, where: {eq: [key, d2]}}
"#,
    );

    let step1_prog = program(
        &mut c,
        &sp,
        r#"
request_id: del1
statements:
  - delete:
      target: work
      where: {eq: [campaign, c1]}
      leased: skip
      limit: 2
      on_limit: step
"#,
    );
    let r1 = c.execute(TENANT, &sp, &step1_prog).unwrap();
    let StatementResult::Affected(a1) = r1.statement_result(&step1_prog, 0).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!((a1.matched, a1.more), (2, Some(true)));
    let last1 = a1.last.expect("stepped delete returns last");

    let step2_prog = program(
        &mut c,
        &sp,
        &format!(
            r#"
request_id: del2
statements:
  - delete:
      target: work
      where: {{and: [{{eq: [campaign, c1]}}, {{gt: [id, {last1}]}}]}}
      leased: skip
      limit: 2
      on_limit: step
"#
        ),
    );
    let r2 = c.execute(TENANT, &sp, &step2_prog).unwrap();
    let StatementResult::Affected(a2) = r2.statement_result(&step2_prog, 0).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!((a2.matched, a2.more), (2, None));

    let rem = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {eq: [campaign, c1]}, fields: [key, state], limit: 10}\n",
    );
    assert_eq!(rows(&rem, 0), vec![json!({"key": "d2", "state": "leased"})]);
}

/// Every durability level commits and replays cleanly (API-008 §Durability).
pub fn durability_levels_and_fire_and_forget<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "durability");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    let expected = e.expected_durable();

    let r_default = run(
        &mut c,
        &sp,
        "request_id: d-default\nstatements:\n  - insert: {into: work, rows: [{key: k-default}]}\n",
    );
    assert_eq!(r_default.status, Status::Committed);
    assert_eq!(r_default.durability, Some(expected));
    assert!(r_default.committed_at_least(expected));

    let r_durable = run(
        &mut c,
        &sp,
        "request_id: d-durable\ndurability: durable\nstatements:\n  - insert: {into: work, rows: [{key: k-durable}]}\n",
    );
    assert_eq!(r_durable.durability, Some(expected));

    let r_tracked = run(
        &mut c,
        &sp,
        "request_id: d-tracked\ndurability: tracked\nstatements:\n  - insert: {into: work, rows: [{key: k-tracked}]}\n",
    );
    assert!(r_tracked.committed_at_least(Durability::Tracked));

    let faf = "request_id: d-faf\ndurability: fire_and_forget\nstatements:\n  - insert: {into: work, rows: [{key: k-faf}]}\n";
    let r_faf = run(&mut c, &sp, faf);
    assert_eq!(r_faf.status, Status::Committed);
    assert_eq!(r_faf.durability, Some(Durability::FireAndForget));
    assert!(r_faf.committed_at_least(Durability::FireAndForget));
    assert!(!r_faf.committed_at_least(Durability::Tracked));

    let r_faf_replay = run(&mut c, &sp, faf);
    assert!(r_faf_replay.replayed);
    assert_eq!(r_faf_replay.status, Status::Committed);

    let seen = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: work, where: {in: [key, [k-default, k-durable, k-tracked, k-faf]]}, fields: [key], order_by: [{field: key}], limit: 10}\n",
    );
    assert_eq!(
        rows(&seen, 0),
        vec![
            json!({"key": "k-default"}),
            json!({"key": "k-durable"}),
            json!({"key": "k-faf"}),
            json!({"key": "k-tracked"}),
        ]
    );
}

/// Every API-008 limit and schema-change refusal is enforced (§Limits, §Changing a schema).
pub fn contract_limits_and_schema_refusals<E: Harness>(e: &E) {
    use fireweed_dsl::check::{
        MAX_BATCH, MAX_CLAIM, MAX_ROWS, MAX_SELECT, MAX_STATEMENTS, MAX_UPDATE,
    };

    let (mut c, sp) = setup(e, "limits");
    c.set_now(Some("2030-01-01T00:00:00Z"));

    let too_many_stmts = Program {
        request_id: Some("lim-stmts".into()),
        issued_at: Some("2030-01-01T00:00:00Z".into()),
        durability: None,
        params: BTreeMap::new(),
        statements: (0..=MAX_STATEMENTS)
            .map(|_| {
                from_yaml("select: {from: work, where: {eq: [key, x]}, fields: [id], limit: 1}")
                    .unwrap()
            })
            .collect(),
    };
    assert!(matches!(
        c.execute(TENANT, &sp, &too_many_stmts),
        Err(Error::Invalid(_))
    ));

    let too_many_rows = Program {
        request_id: Some("lim-rows".into()),
        issued_at: Some("2030-01-01T00:00:00Z".into()),
        durability: None,
        params: BTreeMap::new(),
        statements: vec![
            serde_json::from_value(json!({
                "insert": {
                    "into": "work",
                    "rows": (0..=MAX_ROWS).map(|i| json!({"key": format!("r{i}")})).collect::<Vec<_>>()
                }
            }))
            .unwrap(),
        ],
    };
    assert!(matches!(
        c.execute(TENANT, &sp, &too_many_rows),
        Err(Error::Invalid(_))
    ));

    for (name, doc) in [
        (
            "claim",
            format!(
                "statements:\n  - claim: {{from: work, limit: {}, lease: 30s, worker: w}}\n",
                MAX_CLAIM + 1
            ),
        ),
        (
            "update",
            format!(
                "request_id: lu\nstatements:\n  - update: {{target: work, where: {{eq: [campaign, c]}}, set: {{step: 1}}, limit: {}}}\n",
                MAX_UPDATE + 1
            ),
        ),
        (
            "select",
            format!(
                "statements:\n  - select: {{from: work, where: {{eq: [campaign, c]}}, fields: [id], limit: {}}}\n",
                MAX_SELECT + 1
            ),
        ),
    ] {
        let err = try_run(&mut c, &sp, &doc).unwrap_err();
        assert!(matches!(err, Error::Invalid(_)), "{name}: {err}");
    }

    let batch: Vec<Program> = (0..=MAX_BATCH)
        .map(|_| {
            from_yaml(
                "statements:\n  - select: {from: work, where: {eq: [key, x]}, fields: [id], limit: 1}\n",
            )
            .unwrap()
        })
        .collect();
    assert!(matches!(
        c.execute_batch(TENANT, &sp, &batch),
        Err(Error::Invalid(_))
    ));

    let base = c.get_schema(TENANT, &sp).unwrap().unwrap();
    let mut bad_type = base.clone();
    bad_type.version += 1;
    bad_type
        .queues
        .get_mut("work")
        .unwrap()
        .fields
        .get_mut("step")
        .unwrap()
        .ty = fireweed_dsl::FieldType::Text;
    assert!(matches!(
        c.apply_schema(TENANT, &sp, &bad_type, Some(base.version)),
        Err(Error::Invalid(_))
    ));

    let mut bad_req_ret = base.clone();
    bad_req_ret.version += 1;
    bad_req_ret.request_retention = fireweed_dsl::Duration(base.request_retention.0 - 1);
    assert!(matches!(
        c.apply_schema(TENANT, &sp, &bad_req_ret, Some(base.version)),
        Err(Error::Invalid(_))
    ));

    let mut bad_q_ret = base.clone();
    bad_q_ret.version += 1;
    bad_q_ret.queues.get_mut("work").unwrap().retention =
        fireweed_dsl::Duration(base.queues["work"].retention.0 - 1);
    assert!(matches!(
        c.apply_schema(TENANT, &sp, &bad_q_ret, Some(base.version)),
        Err(Error::Invalid(_))
    ));
}

pub fn request_id_issued_at_conflict_future_and_concurrent_replay<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "reqid-rules");
    c.set_now(Some("2030-01-01T12:00:00Z"));

    let future_prog: Program = from_yaml(
        r#"
request_id: future-id
issued_at: "2030-01-01T12:10:00Z"
statements:
  - insert: {into: work, rows: [{key: kf}]}
"#,
    )
    .unwrap();
    assert!(matches!(
        c.execute(TENANT, &sp, &future_prog),
        Err(Error::Invalid(_))
    ));
    c.set_now(Some("2030-01-01T12:08:00Z"));
    let r_ok = c.execute(TENANT, &sp, &future_prog).unwrap();
    assert_eq!(r_ok.status, Status::Committed);
    assert!(!r_ok.replayed);

    let shifted_prog: Program = from_yaml(
        r#"
request_id: future-id
issued_at: "2030-01-01T12:09:00Z"
statements:
  - insert: {into: work, rows: [{key: kf}]}
"#,
    )
    .unwrap();
    assert_eq!(
        c.execute(TENANT, &sp, &shifted_prog),
        Err(Error::RequestIdConflict)
    );

    let same_prog: Program = from_yaml(
        r#"
request_id: conc-id
issued_at: "2030-01-01T12:08:00Z"
statements:
  - insert: {into: timeline, rows: [{instance: 7, event: once}]}
"#,
    )
    .unwrap();
    let mut c1 = e.connect();
    let mut c2 = e.connect();
    c1.set_now(Some("2030-01-01T12:08:00Z"));
    c2.set_now(Some("2030-01-01T12:08:00Z"));
    let (sp1, sp2) = (sp.clone(), sp.clone());
    let (p1, p2) = (same_prog.clone(), same_prog.clone());
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let (b1, b2) = (barrier.clone(), barrier.clone());
    let t1 = std::thread::spawn(move || {
        b1.wait();
        c1.execute(TENANT, &sp1, &p1).unwrap()
    });
    let t2 = std::thread::spawn(move || {
        b2.wait();
        c2.execute(TENANT, &sp2, &p2).unwrap()
    });
    let (r1, r2) = (t1.join().unwrap(), t2.join().unwrap());
    assert_eq!(r1.status, Status::Committed);
    assert_eq!(r2.status, Status::Committed);
    assert_eq!(r1.results, r2.results);
    assert_ne!(r1.replayed, r2.replayed, "one fresh, one replayed");
    let tl = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: timeline, where: {eq: [instance, 7]}, fields: [id], limit: 10}\n",
    );
    assert_eq!(rows(&tl, 0).len(), 1, "concurrent duplicate inserted once");

    let expired: Program = from_yaml(
        r#"
request_id: batch-old
issued_at: "2020-01-01T00:00:00Z"
statements:
  - insert: {into: work, rows: [{key: k-old}]}
"#,
    )
    .unwrap();
    let good: Program = from_yaml(
        r#"
request_id: batch-good
issued_at: "2030-01-01T12:08:00Z"
statements:
  - insert: {into: work, rows: [{key: k-good}]}
"#,
    )
    .unwrap();
    let out = c
        .execute_batch(TENANT, &sp, &[expired, shifted_prog, good])
        .unwrap();
    assert_eq!(out.len(), 3);
    assert_eq!(out[0], Err(Error::RequestExpired));
    assert_eq!(out[1], Err(Error::RequestIdConflict));
    assert_eq!(out[2].as_ref().unwrap().status, Status::Committed);
}

pub fn leased_break_unlimited_attempts_and_multi_call_sweep<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("break-unlim");
    let schema: Schema = from_yaml(
        r#"
version: 1
queues:
  unlim:
    max_attempts: unlimited
    fields:
      tag: {type: text, index: true}
"#,
    )
    .unwrap();
    c.apply_schema(TENANT, &sp, &schema, None).unwrap();
    c.set_now(Some("2030-01-01T00:00:00Z"));

    run(
        &mut c,
        &sp,
        "request_id: i1\nstatements:\n  - insert: {into: unlim, rows: [{key: k1, tag: a}]}\n",
    );
    let cl = run(
        &mut c,
        &sp,
        "request_id: c1\nstatements:\n  - claim: {from: unlim, limit: 1, lease: 1h, worker: w1}\n",
    );
    let id = rows(&cl, 0)[0]["id"].as_i64().unwrap();
    let tok = rows(&cl, 0)[0]["token"].as_str().unwrap().to_owned();
    let brk = run(
        &mut c,
        &sp,
        "request_id: b1\nstatements:\n  - update: {target: unlim, where: {eq: [tag, a]}, set: {tag: b}, leased: break}\n",
    );
    assert_eq!(brk.results[0]["matched"], 1);
    let st = run(
        &mut c,
        &sp,
        &format!(
            "request_id: s1\nstatements:\n  - settle: {{queue: unlim, outcome: complete, items: [{{id: {id}, token: \"{tok}\"}}]}}\n"
        ),
    );
    assert_eq!(st.results[0][0]["status"], "stale");
    let cl2 = run(
        &mut c,
        &sp,
        "request_id: c2\nstatements:\n  - claim: {from: unlim, limit: 1, lease: 1m, worker: w2}\n",
    );
    assert_eq!(rows(&cl2, 0).len(), 1);
    assert_eq!(rows(&cl2, 0)[0]["tag"], "b");

    for round in 1..=5 {
        c.set_now(Some(&format!("2030-01-01T00:{:02}:00Z", round * 5)));
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: r{round}\nstatements:\n  - claim: {{from: unlim, limit: 1, lease: 1m, worker: w}}\n"
            ),
        );
        assert_eq!(rows(&r, 0).len(), 1, "round {round} still claimable");
        assert!(rows(&r, 0)[0]["attempts"].as_i64().unwrap() >= round + 2);
    }

    c.set_now(Some("2030-01-02T00:00:00Z"));
    let batch_rows: Vec<Value> = (0..10)
        .map(|i| json!({"key": format!("sw-{i}"), "tag": "sw"}))
        .collect();
    let ins: Program = serde_json::from_value(json!({
        "request_id": "sw-ins",
        "issued_at": "2030-01-02T00:00:00Z",
        "statements": [{"insert": {"into": "unlim", "rows": batch_rows}}]
    }))
    .unwrap();
    c.execute(TENANT, &sp, &ins).unwrap();
    let cl_all = run(
        &mut c,
        &sp,
        "request_id: sw-cl\nstatements:\n  - claim: {from: unlim, limit: 20, lease: 1m, worker: w}\n",
    );
    let leased_total = rows(&cl_all, 0).len() as u64;
    assert_eq!(leased_total, 11);
    c.set_now(Some("2030-01-02T01:00:00Z"));

    let mut swept_total = 0u64;
    let mut calls = 0u32;
    loop {
        let s = c.sweep(TENANT, &sp, 3).unwrap();
        if s.expired_leases == 0 {
            break;
        }
        assert!(s.expired_leases <= 3, "bounded by batch=3: {s:?}");
        swept_total += s.expired_leases;
        calls += 1;
        assert!(calls <= 10, "sweep did not converge");
    }
    assert_eq!(swept_total, leased_total);
    assert!(
        calls >= 4,
        "expected multiple bounded sweep calls, got {calls}"
    );
}

/// Suppression merges converge regardless of event arrival order (ADR-027 §14).
pub fn suppression_propagation_converges_out_of_order<E: Harness>(e: &E) {
    let schema: Schema = from_yaml(
        r#"
version: 1
queues:
  sends:
    fields:
      email: {type: text, index: true}
tables:
  suppression:
    key: [address]
    fields:
      address:   {type: text}
      reasons:   {type: text_set, merge: add_only, index: true}
      lifted_at: {type: timestamp}
      seq:       {type: int, merge: non_decreasing}
  host_cursors:
    key: [source]
    fields:
      source: {type: text}
      seq:    {type: int, merge: non_decreasing}
"#,
    )
    .unwrap();

    let run_order = |tag: &str, forward: bool| -> (Value, Value, Vec<Value>) {
        let mut c = e.connect();
        let sp = space(tag);
        c.apply_schema(TENANT, &sp, &schema, None).unwrap();
        c.set_now(Some("2030-01-01T00:00:00Z"));

        let batch_a = json!({
            "request_id": "prop-a",
            "issued_at": "2030-01-01T00:00:00Z",
            "statements": [
                {
                    "insert": {
                        "into": "suppression",
                        "on_conflict": "merge",
                        "rows": [
                            {"address": "alice@x", "reasons": ["bounce"], "lifted_at": null, "seq": 10},
                            {"address": "bob@x", "reasons": ["stop"], "lifted_at": null, "seq": 11}
                        ]
                    }
                },
                {
                    "insert": {
                        "into": "host_cursors",
                        "on_conflict": "merge",
                        "rows": [{"source": "suppression", "seq": 11}]
                    }
                }
            ]
        });
        let mut rows_b = vec![json!({
            "address": "alice@x",
            "reasons": ["complaint"],
            "lifted_at": "2030-01-01T00:05:00+00:00",
            "seq": 20
        })];
        for i in 0..150 {
            rows_b.push(json!({
                "address": format!("bulk-{i:03}@x"),
                "reasons": ["bounce"],
                "lifted_at": null,
                "seq": 21 + i
            }));
        }
        let batch_b = json!({
            "request_id": "prop-b",
            "issued_at": "2030-01-01T00:00:00Z",
            "statements": [
                {
                    "insert": {
                        "into": "suppression",
                        "on_conflict": "merge",
                        "rows": rows_b
                    }
                },
                {
                    "insert": {
                        "into": "host_cursors",
                        "on_conflict": "merge",
                        "rows": [{"source": "suppression", "seq": 170}]
                    }
                }
            ]
        });

        let order = if forward {
            [batch_a, batch_b]
        } else {
            [batch_b, batch_a]
        };
        for p in order {
            let prog: Program = serde_json::from_value(p).unwrap();
            let r = c.execute(TENANT, &sp, &prog).unwrap();
            assert_eq!(r.status, Status::Committed);
        }

        let alice = run(
            &mut c,
            &sp,
            "statements:\n  - select: {from: suppression, where: {eq: [address, alice@x]}, fields: [address, reasons, lifted_at, seq], limit: 1}\n",
        );
        let cursor = run(
            &mut c,
            &sp,
            "statements:\n  - select: {from: host_cursors, where: {eq: [source, suppression]}, fields: [source, seq], limit: 1}\n",
        );
        let by_bounce = run(
            &mut c,
            &sp,
            "statements:\n  - select: {from: suppression, where: {and: [{eq: [address, alice@x]}, {contains: [reasons, bounce]}]}, fields: [address], limit: 1}\n",
        );
        assert_eq!(rows(&by_bounce, 0).len(), 1);
        let by_complaint = run(
            &mut c,
            &sp,
            "statements:\n  - select: {from: suppression, where: {and: [{eq: [address, alice@x]}, {contains: [reasons, complaint]}]}, fields: [address], limit: 1}\n",
        );
        assert_eq!(rows(&by_complaint, 0).len(), 1);

        run(
            &mut c,
            &sp,
            "request_id: enq\nstatements:\n  - insert: {into: sends, rows: [{key: s-bob, email: bob@x}, {key: s-carol, email: carol@x}]}\n",
        );
        let cl = run(
            &mut c,
            &sp,
            r#"
request_id: cl
statements:
  - claim:
      from: sends
      limit: 10
      lease: 30s
      worker: w
      where: {not: {exists: {in: suppression, match: {address: {field: email}}}}}
"#,
        );
        (
            rows(&alice, 0)[0].clone(),
            rows(&cursor, 0)[0].clone(),
            rows(&cl, 0),
        )
    };

    let (alice_fwd, cur_fwd, cl_fwd) = run_order("supp-fwd", true);
    let (alice_rev, cur_rev, cl_rev) = run_order("supp-rev", false);

    assert_eq!(
        alice_fwd, alice_rev,
        "out-of-order suppression must converge"
    );
    assert_eq!(
        alice_fwd,
        json!({
            "address": "alice@x",
            "reasons": ["bounce", "complaint"],
            "lifted_at": "2030-01-01T00:05:00+00:00",
            "seq": 20
        })
    );
    assert_eq!(cur_fwd, json!({"source": "suppression", "seq": 170}));
    assert_eq!(cur_fwd, cur_rev);
    assert_eq!(cl_fwd.len(), 1);
    assert_eq!(cl_fwd[0]["key"], "s-carol");
    assert_eq!(cl_rev.len(), 1);
    assert_eq!(cl_rev[0]["key"], "s-carol");
}

/// Key-ordered stepping and user `id` fields on keyed tables (API-008 §Tables).
pub fn keyed_table_user_id_and_key_ordered_stepping<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("key-step");
    let schema: Schema = from_yaml(
        r#"
version: 1
tables:
  entries:
    key: [id]
    fields:
      id:     {type: text}
      week:   {type: text, index: true}
      locked: {type: bool}
  pairs:
    key: [grp, seq]
    fields:
      grp:  {type: text}
      seq:  {type: int}
      done: {type: bool}
"#,
    )
    .unwrap();
    c.apply_schema(TENANT, &sp, &schema, None).unwrap();

    run(
        &mut c,
        &sp,
        r#"
request_id: seed
statements:
  - insert:
      into: entries
      rows:
        - {id: e-3, week: w1, locked: false}
        - {id: e-1, week: w1, locked: false}
        - {id: e-4, week: w1, locked: false}
        - {id: e-2, week: w1, locked: false}
  - insert:
      into: pairs
      rows:
        - {grp: g1, seq: 30, done: false}
        - {grp: g1, seq: 10, done: false}
        - {grp: g1, seq: 20, done: false}
"#,
    );

    let p1 = program(
        &mut c,
        &sp,
        r#"
request_id: step1
statements:
  - update:
      target: entries
      where: {and: [{eq: [week, w1]}, {eq: [locked, false]}]}
      set: {locked: true}
      limit: 2
      on_limit: step
      step_by: key
"#,
    );
    let r1 = c.execute(TENANT, &sp, &p1).unwrap();
    let StatementResult::Affected(a1) = r1.statement_result(&p1, 0).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!(a1.matched, 2);
    assert_eq!(a1.more, Some(true));
    assert_eq!(a1.last_key, Some(json!("e-2")));

    let locked_after_1 = run(
        &mut c,
        &sp,
        r#"
statements:
  - select:
      from: entries
      where: {and: [{eq: [week, w1]}, {eq: [locked, true]}]}
      fields: [id]
      order_by: [{field: id}]
      limit: 10
"#,
    );
    let locked_rows = rows(&locked_after_1, 0);
    let ids1: Vec<&str> = locked_rows
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids1, vec!["e-1", "e-2"]);

    let p2 = program(
        &mut c,
        &sp,
        r#"
request_id: step2
statements:
  - update:
      target: entries
      where: {and: [{eq: [week, w1]}, {eq: [locked, false]}, {gt: [id, e-2]}]}
      set: {locked: true}
      limit: 2
      on_limit: step
      step_by: key
"#,
    );
    let r2 = c.execute(TENANT, &sp, &p2).unwrap();
    let StatementResult::Affected(a2) = r2.statement_result(&p2, 0).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!(a2.matched, 2);
    assert_eq!(a2.more, None);
    assert_eq!(a2.last_key, Some(json!("e-4")));

    let d1 = program(
        &mut c,
        &sp,
        r#"
request_id: del1
statements:
  - delete:
      target: entries
      where: {eq: [week, w1]}
      limit: 2
      on_limit: step
      step_by: key
"#,
    );
    let rd1 = c.execute(TENANT, &sp, &d1).unwrap();
    let StatementResult::Affected(ad1) = rd1.statement_result(&d1, 0).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!(ad1.matched, 2);
    assert_eq!(ad1.more, Some(true));
    assert_eq!(ad1.last_key, Some(json!("e-2")));

    let rem = run(
        &mut c,
        &sp,
        r#"
statements:
  - select:
      from: entries
      where: {eq: [week, w1]}
      fields: [id]
      order_by: [{field: id}]
      limit: 10
"#,
    );
    let rem_rows = rows(&rem, 0);
    let rem_ids: Vec<&str> = rem_rows.iter().map(|r| r["id"].as_str().unwrap()).collect();
    assert_eq!(rem_ids, vec!["e-3", "e-4"]);

    let cp1 = program(
        &mut c,
        &sp,
        r#"
request_id: comp1
statements:
  - update:
      target: pairs
      where: {eq: [grp, g1]}
      set: {done: true}
      limit: 2
      on_limit: step
      step_by: key
"#,
    );
    let rcp1 = c.execute(TENANT, &sp, &cp1).unwrap();
    let StatementResult::Affected(acp1) = rcp1.statement_result(&cp1, 0).unwrap() else {
        panic!("expected Affected");
    };
    assert_eq!(acp1.matched, 2);
    assert_eq!(acp1.more, Some(true));
    assert_eq!(acp1.last_key, Some(json!({"grp": "g1", "seq": 20})));
}

pub fn table_json_column_patches<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("json-patches");
    let schema: Schema = from_yaml(
        r#"
version: 1
queues:
  work:
    fields:
      meta: {type: json}
tables:
  profiles:
    key: [user_id]
    fields:
      user_id: {type: text}
      label:   {type: text}
      prefs:   {type: json}
      meta:    {type: json}
"#,
    )
    .unwrap();
    c.apply_schema(TENANT, &sp, &schema, None).unwrap();

    run(
        &mut c,
        &sp,
        r#"
request_id: seed
statements:
  - insert:
      into: profiles
      rows:
        - {user_id: u1, label: init}
        - {user_id: u2, label: init, prefs: {theme: auto, legacy: true, tags: [v0, v1], notify: {sms: true}}}
  - insert:
      into: work
      rows:
        - {key: w1}
"#,
    );

    let r1 = run(
        &mut c,
        &sp,
        r#"
request_id: p1
statements:
  - update:
      target: profiles
      keys: [{user_id: u1}]
      set:
        label: updated
        meta: {value: {src: api}}
      patches:
        prefs:
          - {set: /theme, value: dark}
          - {set: /notify/email, value: false}
          - {set: /deep/nested/flag, value: true}
          - {append: /tags, value: v1, keep_last: 2}
          - {append: /tags, value: v2, keep_last: 2}
          - {append: /tags, value: v3, keep_last: 2}
          - {set: /nullable, value: null}
          - {set: /from_meta, value: {field: meta}}
  - select:
      from: profiles
      where: {eq: [user_id, u1]}
      fields: [label, meta, prefs]
      limit: 1
"#,
    );
    assert_eq!(
        rows(&r1, 1),
        vec![json!({
            "label": "updated",
            "meta": {"src": "api"},
            "prefs": {
                "theme": "dark",
                "notify": {"email": false},
                "deep": {"nested": {"flag": true}},
                "tags": ["v2", "v3"],
                "nullable": null,
                "from_meta": {"src": "api"}
            }
        })]
    );

    let r2 = run(
        &mut c,
        &sp,
        r#"
request_id: p2
statements:
  - update:
      target: profiles
      keys: [{user_id: u2}]
      patches:
        prefs:
          - {set: /theme, value: dark}
          - {set: /notify/email, value: false}
          - {append: /tags, value: v2, keep_last: 2}
          - {remove: /legacy}
          - {set: /snap, value: {field: prefs}}
  - select:
      from: profiles
      where: {eq: [user_id, u2]}
      fields: [prefs]
      limit: 1
"#,
    );
    assert_eq!(
        rows(&r2, 1),
        vec![json!({
            "prefs": {
                "theme": "dark",
                "notify": {"sms": true, "email": false},
                "tags": ["v1", "v2"],
                "snap": {
                    "theme": "dark",
                    "notify": {"sms": true, "email": false},
                    "tags": ["v1", "v2"]
                }
            }
        })]
    );

    let r3 = run(
        &mut c,
        &sp,
        r#"
request_id: p3
statements:
  - update:
      target: profiles
      keys: [{user_id: u2}]
      patches:
        prefs:
          - {replace: {value: {theme: light}}}
  - select:
      from: profiles
      where: {eq: [user_id, u2]}
      fields: [prefs]
      limit: 1
  - update:
      target: profiles
      keys: [{user_id: u2}]
      patches:
        prefs:
          - {replace: null}
  - select:
      from: profiles
      where: {eq: [user_id, u2]}
      fields: [prefs]
      limit: 1
  - update:
      target: profiles
      keys: [{user_id: u2}]
      patches:
        prefs:
          - {remove: /missing}
  - select:
      from: profiles
      where: {eq: [user_id, u2]}
      fields: [prefs]
      limit: 1
"#,
    );
    assert_eq!(rows(&r3, 1), vec![json!({"prefs": {"theme": "light"}})]);
    assert_eq!(rows(&r3, 3), vec![json!({"prefs": null})]);
    assert_eq!(rows(&r3, 5), vec![json!({"prefs": {}})]);

    let r4 = run(
        &mut c,
        &sp,
        r#"
request_id: p4
statements:
  - update:
      target: work
      keys: [w1]
      body:
        - {set: /step, value: 1}
      patches:
        meta:
          - {set: /owner/team, value: core}
          - {append: /events, value: started, keep_last: 2}
  - select:
      from: work
      where: {eq: [key, w1]}
      fields: [body, meta]
      limit: 1
"#,
    );
    assert_eq!(
        rows(&r4, 1),
        vec![json!({
            "body": {"step": 1},
            "meta": {"owner": {"team": "core"}, "events": ["started"]}
        })]
    );
}

pub fn empty_selections_match_no_rows<E: Harness>(e: &E) {
    let schema: Schema = from_yaml(
        r#"
version: 1
queues:
  work:
    fields:
      step: {type: int}
tables:
  slots:
    key: [contact]
    fields:
      contact: {type: text}
      count:   {type: int}
"#,
    )
    .unwrap();
    let mut c = e.connect();
    let sp = space("empty-sel");
    c.apply_schema(TENANT, &sp, &schema, None).unwrap();
    run(
        &mut c,
        &sp,
        r#"
request_id: seed
statements:
  - insert: {into: work, rows: [{key: a, step: 1}]}
  - insert: {into: slots, rows: [{contact: x, count: 0}]}
"#,
    );

    let r = run(
        &mut c,
        &sp,
        r#"
request_id: ek1
statements:
  - update: {target: slots, keys: [], set: {count: 9}}
  - delete: {target: slots, keys: []}
  - assert: {target: slots, keys: [], expect: {max: 0}}
  - select: {from: slots, where: {eq: [contact, x]}, fields: [count], limit: 1}
"#,
    );
    assert!(
        r.rejected.is_none(),
        "an empty-key selection must not reject: {:?}",
        r.rejected
    );
    assert_eq!(r.results[0]["matched"], json!(0));
    assert_eq!(r.results[1]["matched"], json!(0));
    assert_eq!(rows(&r, 3), vec![json!({"count": 0})]);

    let r = run(
        &mut c,
        &sp,
        r#"
request_id: ei1
statements:
  - update: {target: work, ids: [], set: {step: 9}}
  - delete: {target: work, ids: []}
  - assert: {target: work, ids: [], expect: {max: 0}}
  - select: {from: work, where: {eq: [key, a]}, fields: [step], limit: 1}
"#,
    );
    assert!(
        r.rejected.is_none(),
        "an empty-id selection must not reject: {:?}",
        r.rejected
    );
    assert_eq!(r.results[0]["matched"], json!(0));
    assert_eq!(r.results[1]["matched"], json!(0));
    assert_eq!(rows(&r, 3), vec![json!({"step": 1})]);
}

/// Empty space and tenant ids are refused before storage is touched (API-008 §Names).
pub fn empty_ids_are_refused<E: Harness>(e: &E) {
    let (mut c, sp) = setup(e, "empty-ids");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    let read: Program = from_yaml(
        "statements:\n  - select: {from: work, where: {eq: [key, k]}, fields: [id], limit: 1}\n",
    )
    .unwrap();
    let schema: Schema = from_yaml(SCHEMA).unwrap();

    for (tenant, space) in [("", sp.as_str()), (TENANT, ""), ("", "")] {
        let err = c.execute(tenant, space, &read).unwrap_err();
        assert!(
            matches!(err, Error::Invalid(_)),
            "execute {tenant:?}/{space:?}: {err}"
        );
        let err = c.get_schema(tenant, space).unwrap_err();
        assert!(
            matches!(err, Error::Invalid(_)),
            "get_schema {tenant:?}/{space:?}: {err}"
        );
        let err = c.apply_schema(tenant, space, &schema, None).unwrap_err();
        assert!(
            matches!(err, Error::Invalid(_)),
            "apply_schema {tenant:?}/{space:?}: {err}"
        );
        let err = c
            .execute_batch(tenant, space, std::slice::from_ref(&read))
            .unwrap_err();
        assert!(
            matches!(err, Error::Invalid(_)),
            "batch {tenant:?}/{space:?}: {err}"
        );
        let err = c.sweep(tenant, space, 1).unwrap_err();
        assert!(
            matches!(err, Error::Invalid(_)),
            "sweep {tenant:?}/{space:?}: {err}"
        );
    }

    let r = c.execute(TENANT, &sp, &read).unwrap();
    assert_eq!(r.status, Status::Committed);
}

pub fn sweep_caps_a_batch_above_the_limit<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("sweep-cap");
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 100000d\ntables:\n  bulk:\n    key: [name]\n    expire_after_write: 1h\n    fields:\n      name: {type: text}\n",
    )
    .unwrap();
    c.apply_schema(TENANT, &sp, &schema, None).unwrap();
    c.set_now(Some("2030-01-01T00:00:00Z"));

    let total = fireweed_dsl::check::MAX_SWEEP_BATCH as u64 + 1_000;
    let mut statements = Vec::new();
    let mut written = 0u64;
    while written < total {
        let rows = (written..)
            .take(fireweed_dsl::check::MAX_ROWS)
            .map(|i| json!({"name": format!("row-{i}")}))
            .collect::<Vec<_>>();
        statements.push(
            serde_json::from_value(json!({"insert": {"into": "bulk", "rows": rows}})).unwrap(),
        );
        written += rows.len() as u64;
    }
    let fill = Program {
        request_id: Some("fill-cap".into()),
        issued_at: Some("2030-01-01T00:00:00Z".into()),
        durability: None,
        params: BTreeMap::new(),
        statements,
    };
    assert_eq!(
        c.execute(TENANT, &sp, &fill).unwrap().status,
        Status::Committed
    );

    c.set_now(Some("2030-01-01T02:00:00Z"));
    let swept = c.sweep(TENANT, &sp, u32::MAX).unwrap();
    assert_eq!(swept.expired_leases, 0);
    assert_eq!(swept.deleted, fireweed_dsl::check::MAX_SWEEP_BATCH as u64);

    let rest = c.sweep(TENANT, &sp, u32::MAX).unwrap();
    assert_eq!(
        rest.deleted,
        total - fireweed_dsl::check::MAX_SWEEP_BATCH as u64
    );
}

const PAGE_SCHEMA: &str = r#"
version: 1
queues:
  jobs:
    max_attempts: 2
    fields:
      rank: {type: int, index: true}
      note: {type: text}
tables:
  members:
    key: [email]
    fields:
      email: {type: text}
      tier: {type: int, index: true}
"#;

fn page_setup<E: Harness>(e: &E, tag: &str) -> (E::Conn, String) {
    let mut c = e.connect();
    let sp = space(tag);
    let s: Schema = from_yaml(PAGE_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    (c, sp)
}

fn page_of(r: &Response, i: usize) -> (Vec<Value>, i64) {
    let page = &r.results[i];
    (
        page["rows"].as_array().cloned().unwrap(),
        page["revision"].as_i64().unwrap(),
    )
}

fn walk<C: Conn>(
    c: &mut C,
    sp: &str,
    head: &str,
    key_of: impl Fn(&Value) -> Vec<Value>,
    size: usize,
) -> (Vec<Value>, Vec<i64>) {
    walk_from(c, sp, head, None, key_of, size)
}

fn walk_from<C: Conn>(
    c: &mut C,
    sp: &str,
    head: &str,
    mut after: Option<Vec<Value>>,
    key_of: impl Fn(&Value) -> Vec<Value>,
    size: usize,
) -> (Vec<Value>, Vec<i64>) {
    let mut all = vec![];
    let mut revisions = vec![];
    loop {
        let after_yaml = after
            .as_ref()
            .map(|a| format!(", after: {}", Value::Array(a.clone())))
            .unwrap_or_default();
        let r = run(
            c,
            sp,
            &format!("statements:\n  - page: {{{head}{after_yaml}, limit: {size}}}\n"),
        );
        let (rows, revision) = page_of(&r, 0);
        revisions.push(revision);
        if let Some(last) = rows.last() {
            after = Some(key_of(last));
        }
        let done = rows.len() < size;
        all.extend(rows);
        if done {
            return (all, revisions);
        }
    }
}

pub fn page_seeks_after_a_key_in_a_total_order<E: Harness>(e: &E) {
    let (mut c, sp) = page_setup(e, "page-order");
    let ranks: Vec<Option<i64>> = (0..47)
        .map(|i| {
            if i % 7 == 3 {
                None
            } else {
                Some((i % 5) as i64)
            }
        })
        .collect();
    let rows: Vec<String> = ranks
        .iter()
        .enumerate()
        .map(|(i, r)| match r {
            Some(r) => format!("{{key: j{i}, rank: {r}, note: n{i}}}"),
            None => format!("{{key: j{i}, note: n{i}}}"),
        })
        .collect();
    run(
        &mut c,
        &sp,
        &format!(
            "request_id: page-order-seed\nstatements:\n  - insert: {{into: jobs, rows: [{}]}}\n",
            rows.join(", ")
        ),
    );
    let mut expected: Vec<(Option<i64>, i64)> = ranks
        .iter()
        .enumerate()
        .map(|(i, r)| (*r, i as i64 + 1))
        .collect();
    let rank_key = |r: &Option<i64>| (r.is_none(), r.unwrap_or(0));
    expected.sort_by_key(|(r, id)| (rank_key(r), *id));
    let key_of = |row: &Value| vec![row["rank"].clone(), row["id"].clone()];

    let head = "from: jobs, fields: [id, rank], order_by: [{field: rank}]";
    for size in [1, 4, 47, 50] {
        let (got, _) = walk(&mut c, &sp, head, key_of, size);
        let got: Vec<(Option<i64>, i64)> = got
            .iter()
            .map(|r| (r["rank"].as_i64(), r["id"].as_i64().unwrap()))
            .collect();
        assert_eq!(got, expected, "ascending, page size {size}");
    }

    let head = "from: jobs, fields: [id, rank], order_by: [{field: rank, desc: true}]";
    let mut reversed = expected.clone();
    reversed.reverse();
    for size in [1, 5, 46] {
        let (got, _) = walk(&mut c, &sp, head, key_of, size);
        let got: Vec<(Option<i64>, i64)> = got
            .iter()
            .map(|r| (r["rank"].as_i64(), r["id"].as_i64().unwrap()))
            .collect();
        assert_eq!(got, reversed, "descending, page size {size}");
    }

    let head =
        "from: jobs, where: {eq: [rank, 2]}, fields: [id], order_by: [{field: id, desc: true}]";
    let (got, _) = walk(&mut c, &sp, head, |r| vec![r["id"].clone()], 3);
    let want: Vec<i64> = expected
        .iter()
        .filter(|(r, _)| *r == Some(2))
        .map(|(_, id)| *id)
        .rev()
        .collect();
    assert_eq!(
        got.iter()
            .map(|r| r["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        want
    );

    let r = run(
        &mut c,
        &sp,
        r#"
request_id: page-members
statements:
  - insert:
      into: members
      rows: [{email: d, tier: 1}, {email: b, tier: 2}, {email: a, tier: 2}, {email: c, tier: 1}]
"#,
    );
    assert_eq!(r.status, Status::Committed);
    let (got, _) = walk(
        &mut c,
        &sp,
        "from: members, fields: [email], order_by: [{field: email}]",
        |r| vec![r["email"].clone()],
        3,
    );
    let emails: Vec<&str> = got.iter().map(|r| r["email"].as_str().unwrap()).collect();
    assert_eq!(emails, ["a", "b", "c", "d"]);
    let (got, _) = walk(
        &mut c,
        &sp,
        "from: members, fields: [id, tier], order_by: [{field: tier, desc: true}]",
        |r| vec![r["tier"].clone(), r["id"].clone()],
        3,
    );
    let tiers: Vec<(i64, i64)> = got
        .iter()
        .map(|r| (r["tier"].as_i64().unwrap(), r["id"].as_i64().unwrap()))
        .collect();
    assert_eq!(tiers, [(2, 3), (2, 2), (1, 4), (1, 1)]);
}

pub fn page_reports_the_space_revision_of_its_read<E: Harness>(e: &E) {
    let (mut c, sp) = page_setup(e, "page-revision");
    let head = "page: {from: members, fields: [id, tier], order_by: [{field: tier}], limit: 10}";
    let read = |c: &mut E::Conn| page_of(&run(c, &sp, &format!("statements:\n  - {head}\n")), 0);
    run(
        &mut c,
        &sp,
        "request_id: rev-seed\nstatements:\n  - insert: {into: members, rows: [{email: a, tier: 1}, {email: b, tier: 2}]}\n",
    );
    let (rows, r1) = read(&mut c);
    assert_eq!(rows.len(), 2);
    assert_eq!(read(&mut c).1, r1, "a read does not move the revision");
    run(
        &mut c,
        &sp,
        "request_id: rev-more\nstatements:\n  - insert: {into: members, rows: [{email: c, tier: 3}]}\n",
    );
    let (_, r2) = read(&mut c);
    assert!(r2 > r1, "an insert moves it: {r1} then {r2}");
    run(
        &mut c,
        &sp,
        "request_id: rev-edit\nstatements:\n  - update: {target: members, where: {eq: [tier, 3]}, set: {tier: 0}}\n",
    );
    let (_, r3) = read(&mut c);
    assert!(r3 > r2, "an update moves it: {r2} then {r3}");
    run(
        &mut c,
        &sp,
        "request_id: rev-drop\nstatements:\n  - delete: {target: members, where: {eq: [tier, 0]}}\n",
    );
    let (rows, r4) = read(&mut c);
    assert_eq!(rows.len(), 2);
    assert!(r4 > r3, "a delete moves it: {r3} then {r4}");
    let after = run(
        &mut c,
        &sp,
        "statements:\n  - page: {from: members, fields: [id, tier], order_by: [{field: tier}], after: [1, 1], limit: 10}\n",
    );
    assert_eq!(page_of(&after, 0).1, r4);
}

pub fn page_refuses_orders_no_index_serves<E: Harness>(e: &E) {
    let (mut c, sp) = page_setup(e, "page-refuse");
    for (what, page) in [
        (
            "unindexed field",
            "from: jobs, fields: [id, note], order_by: [{field: note}], limit: 5",
        ),
        (
            "two fields",
            "from: jobs, fields: [id, rank, note], order_by: [{field: rank}, {field: note}], limit: 5",
        ),
        (
            "mixed directions",
            "from: jobs, fields: [id, rank], order_by: [{field: rank}, {field: id, desc: true}], limit: 5",
        ),
        (
            "system column without an index",
            "from: jobs, fields: [id, priority], order_by: [{field: priority}], limit: 5",
        ),
        (
            "id before another field",
            "from: jobs, fields: [id, rank], order_by: [{field: id}, {field: rank}], limit: 5",
        ),
    ] {
        let r = try_run(&mut c, &sp, &format!("statements:\n  - page: {{{page}}}\n"));
        assert!(matches!(r, Err(Error::UnservableOrder(_))), "{what}: {r:?}");
    }
    for (what, page) in [
        (
            "key missing from fields",
            "from: jobs, fields: [rank], order_by: [{field: rank}], limit: 5",
        ),
        (
            "filter without an access term",
            "from: jobs, where: {eq: [note, x]}, fields: [id, rank], order_by: [{field: rank}], limit: 5",
        ),
        (
            "no order",
            "from: jobs, fields: [id], order_by: [], limit: 5",
        ),
        (
            "wrong length after",
            "from: jobs, fields: [id, rank], order_by: [{field: rank}], after: [1], limit: 5",
        ),
        (
            "null id in after",
            "from: jobs, fields: [id, rank], order_by: [{field: rank}], after: [1, null], limit: 5",
        ),
    ] {
        let r = try_run(&mut c, &sp, &format!("statements:\n  - page: {{{page}}}\n"));
        assert!(matches!(r, Err(Error::Invalid(_))), "{what}: {r:?}");
    }
}

pub fn page_takes_no_offset<E: Harness>(_: &E) {
    let doc = "statements:\n  - page: {from: jobs, fields: [id, rank], order_by: [{field: rank}], offset: 5, limit: 5}\n";
    assert!(matches!(from_yaml::<Program>(doc), Err(Error::Invalid(_))));
    let doc = "statements:\n  - select: {from: jobs, fields: [id, rank], where: {eq: [rank, 1]}, offset: 5, limit: 5}\n";
    assert!(matches!(from_yaml::<Program>(doc), Err(Error::Invalid(_))));
}

pub fn page_cost_does_not_grow_with_depth<E: Harness>(e: &E) {
    use std::time::Instant;
    let total: usize = std::env::var("FIREWEED_PAGE_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let size = 100;
    let (mut c, sp) = setup(e, "page-depth");
    for (n, start) in (0..total).step_by(1000).enumerate() {
        let batch: Vec<String> = (start..(start + 1000).min(total))
            .map(|i| format!("{{entity: \"e{i:08}\"}}"))
            .collect();
        run(
            &mut c,
            &sp,
            &format!(
                "request_id: depth-seed-{n}\nstatements:\n  - insert: {{into: work, rows: [{}]}}\n",
                batch.join(", ")
            ),
        );
    }
    c.analyze(TENANT, &sp);
    let head = "from: work, fields: [id, entity], order_by: [{field: entity}]";
    let depth_key = |c: &mut E::Conn, depth: usize| -> Option<Vec<Value>> {
        if depth == 0 {
            return None;
        }
        let r = run(
            c,
            &sp,
            &format!(
                "statements:\n  - select: {{from: work, where: {{eq: [entity, \"e{:08}\"]}}, fields: [id, entity], limit: 1}}\n",
                depth - 1
            ),
        );
        let row = &rows(&r, 0)[0];
        Some(vec![row["entity"].clone(), row["id"].clone()])
    };
    let timed = |c: &mut E::Conn, depth: usize| -> (f64, usize) {
        let after = depth_key(c, depth);
        let after_yaml = after
            .map(|a| format!(", after: {}", Value::Array(a)))
            .unwrap_or_default();
        let doc = format!("statements:\n  - page: {{{head}{after_yaml}, limit: {size}}}\n");
        let mut samples = vec![];
        let mut got = 0;
        for _ in 0..15 {
            let p = program(c, &sp, &doc);
            let t = Instant::now();
            let r = c.execute(TENANT, &sp, &p).unwrap();
            samples.push(t.elapsed().as_secs_f64() * 1000.0);
            let (page, _) = page_of(&r, 0);
            got = page.len();
            assert_eq!(
                page.first().unwrap()["entity"].as_str().unwrap(),
                format!("e{depth:08}")
            );
        }
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        (samples[samples.len() / 2], got)
    };
    let mut results = vec![];
    for depth in [0, total / 2, total - size] {
        let (ms, got) = timed(&mut c, depth);
        assert_eq!(got, size);
        results.push((depth, ms));
    }
    eprintln!("page cost over {total} rows, page size {size}: {results:?} (median ms of 15)");
    let (shallow, deep) = (results[0].1, results[2].1);
    assert!(
        deep < shallow * 5.0 + 5.0,
        "a page at depth {} took {deep} ms against {shallow} ms at depth 0",
        results[2].0
    );
}

pub(crate) const RETIRE_SCHEMA: &str = r#"
version: 1
queues:
  sends:
    fields:
      campaign: {type: text, index: true}
  jobs:
    fields:
      campaign: {type: text, index: true}
  mails:
    max_attempts: 1
    fields:
      campaign: {type: text, index: true}
  steps:
    fields:
      campaign: {type: text, index: true}
      run:      {type: int, index: true}
tables:
  audience:
    key: [campaign, email]
    fields:
      campaign: {type: text}
      email:    {type: text}
  notes:
    key: [name]
    fields:
      name:     {type: text}
      campaign: {type: text, index: true}
  chunks:
    key: [run, chunk]
    fields:
      run:   {type: int}
      chunk: {type: int}
retire:
  campaign: {field: campaign, objects: [sends, jobs, audience]}
  mail:     {field: campaign, objects: [mails]}
  run:      {field: run, objects: [steps, chunks]}
"#;

fn retire_setup<C: Conn>(c: &mut C, tag: &str) -> String {
    let sp = space(tag);
    let s: Schema = from_yaml(RETIRE_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    run(
        c,
        &sp,
        r#"
request_id: seed
statements:
  - insert: {into: sends, rows: [{key: a1, campaign: a}, {key: a2, campaign: a}, {key: a3, campaign: a}, {key: b1, campaign: b}]}
  - insert: {into: jobs, rows: [{key: ja, campaign: a}, {key: jb, campaign: b}]}
  - insert: {into: mails, rows: [{key: ma, campaign: a}, {key: mb, campaign: b}]}
  - insert: {into: steps, rows: [{key: r1, campaign: a, run: 1}, {key: r2, campaign: b, run: 2}]}
  - insert: {into: audience, rows: [{campaign: a, email: x}, {campaign: a, email: y}, {campaign: b, email: x}]}
  - insert: {into: notes, rows: [{name: n, campaign: a}]}
  - insert: {into: chunks, rows: [{run: 1, chunk: 1}, {run: 2, chunk: 1}]}
"#,
    );
    sp
}

fn finish<C: Conn>(c: &mut C, sp: &str, queue: &str, campaign: &str, outcome: &str) {
    let r = run(
        c,
        sp,
        &format!(
            "statements:\n  - claim: {{from: {queue}, where: {{eq: [campaign, {campaign}]}}, limit: 100, lease: 30s, worker: w}}\n"
        ),
    );
    let refs: Vec<String> = rows(&r, 0)
        .iter()
        .map(|i| {
            format!(
                "{{id: {}, token: \"{}\"}}",
                i["id"],
                i["token"].as_str().unwrap()
            )
        })
        .collect();
    assert!(!refs.is_empty(), "nothing to finish in {queue}/{campaign}");
    run(
        c,
        sp,
        &format!(
            "statements:\n  - settle: {{queue: {queue}, outcome: {outcome}, items: [{}]}}\n",
            refs.join(", ")
        ),
    );
}

fn retire_counts<C: Conn>(c: &mut C, sp: &str, campaign: &str) -> Vec<i64> {
    let mut doc = "statements:\n".to_owned();
    for o in ["sends", "jobs", "audience", "notes"] {
        doc += &format!(
            "  - select: {{from: {o}, where: {{eq: [campaign, {campaign}]}}, aggregate: {{n: count}}, limit: 1}}\n"
        );
    }
    doc +=
        "  - select: {from: chunks, where: {in: [run, [1, 2]]}, aggregate: {n: count}, limit: 1}\n";
    let r = run(c, sp, &doc);
    (0..5)
        .map(|i| rows(&r, i)[0]["n"].as_i64().unwrap())
        .collect()
}

pub fn retire_removes_a_finished_run_and_nothing_else<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = retire_setup(&mut c, "retire");
    let other = retire_setup(&mut c, "retire-other");
    for s in [&sp, &other] {
        finish(&mut c, s, "sends", "a", "complete");
        finish(&mut c, s, "jobs", "a", "fail");
    }
    let mut deleted = 0;
    let mut calls = 0;
    loop {
        let r = c.retire(TENANT, &sp, "campaign", &json!("a"), 2).unwrap();
        deleted += r.deleted;
        calls += 1;
        assert!(calls < 10, "retire does not end");
        if !r.more {
            break;
        }
        assert!(r.deleted > 0);
    }
    assert!(calls > 1, "three sends at two per call");
    assert_eq!(deleted, 6);
    assert_eq!(retire_counts(&mut c, &sp, "a"), [0, 0, 0, 1, 2]);
    assert_eq!(retire_counts(&mut c, &sp, "b"), [1, 1, 1, 0, 2]);
    assert_eq!(retire_counts(&mut c, &other, "a"), [3, 1, 2, 1, 2]);

    for value in [json!("a"), json!("never-existed")] {
        let again = c.retire(TENANT, &sp, "campaign", &value, 2).unwrap();
        assert_eq!(again, Retired::default(), "{value}");
    }

    let r = run(
        &mut c,
        &sp,
        "request_id: reuse\nstatements:\n  - insert: {into: sends, rows: [{key: a1, campaign: c}]}\n",
    );
    assert_eq!(rows(&r, 0)[0]["status"], "inserted", "the key is free");

    finish(&mut c, &other, "steps", "a", "complete");
    let r = c.retire(TENANT, &other, "run", &json!(1), 100).unwrap();
    assert_eq!((r.deleted, r.more), (2, false), "an int type");
    assert_eq!(retire_counts(&mut c, &other, "a"), [3, 1, 2, 1, 1]);
}

pub fn retire_refuses_unfinished_work_and_unknown_types<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = retire_setup(&mut c, "retire-refuse");
    let full = [3, 1, 2, 1, 2];
    let unfinished = |c: &mut E::Conn, queues: &[&str], what: &str| {
        let r = c.retire(TENANT, &sp, "campaign", &json!("a"), 100);
        let Err(Error::Unfinished { queue: got }) = &r else {
            panic!("{what}: {r:?}")
        };
        assert!(queues.contains(&got.as_str()), "{what}: {got}");
        assert_eq!(r.as_ref().unwrap_err().code(), "unfinished");
        assert_eq!(retire_counts(c, &sp, "a"), full, "{what}");
    };
    unfinished(&mut c, &["sends", "jobs"], "pending items");
    finish(&mut c, &sp, "sends", "a", "complete");
    unfinished(&mut c, &["jobs"], "one queue finished, the other not");
    c.set_now(Some("2030-01-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        "statements:\n  - claim: {from: jobs, where: {eq: [campaign, a]}, limit: 1, lease: 30s, worker: w}\n",
    );
    unfinished(&mut c, &["jobs"], "a leased item");
    c.set_now(Some("2030-01-01T01:00:00Z"));
    unfinished(
        &mut c,
        &["jobs"],
        "a lapsed lease that can be claimed again",
    );
    c.set_now(None);

    let r = c.retire(TENANT, &sp, "nosuch", &json!("a"), 100);
    assert_eq!(r, Err(Error::UnknownRetireType("nosuch".into())));
    assert_eq!(r.unwrap_err().code(), "unknown_retire_type");
    for (value, batch) in [(json!(null), 100), (json!(7), 100), (json!("a"), 0)] {
        let r = c.retire(TENANT, &sp, "campaign", &value, batch);
        assert!(
            matches!(r, Err(Error::Invalid(_))),
            "{value} {batch}: {r:?}"
        );
    }
    let r = c.retire(TENANT, "no-such-space", "campaign", &json!("a"), 100);
    assert_eq!(r, Err(Error::SpaceNotFound));
    assert_eq!(retire_counts(&mut c, &sp, "a"), full);

    c.set_now(Some("2030-02-01T00:00:00Z"));
    run(
        &mut c,
        &sp,
        "statements:\n  - claim: {from: mails, where: {eq: [campaign, b]}, limit: 1, lease: 30s, worker: w}\n",
    );
    c.set_now(Some("2030-02-01T01:00:00Z"));
    let r = c.retire(TENANT, &sp, "mail", &json!("b"), 100).unwrap();
    assert_eq!(
        r.deleted, 1,
        "a lapsed lease with no attempts left has failed"
    );
    c.set_now(None);
}

pub fn retire_never_takes_rows_another_type_still_needs<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("retire-shared");
    let declare = |version: i64, retire: &str| -> Schema {
        from_yaml(&format!(
            r#"
version: {version}
queues:
  sends:
    fields: {{campaign: {{type: text, index: true}}}}
  jobs:
    fields: {{campaign: {{type: text, index: true}}}}
tables:
  audience:
    key: [campaign, email]
    fields: {{campaign: {{type: text}}, email: {{type: text}}}}
retire: {retire}
"#
        ))
        .unwrap()
    };
    let import = "import: {field: campaign, objects: [jobs, audience]}";
    let one = declare(1, &format!("{{{import}}}"));
    c.apply_schema(TENANT, &sp, &one, None).unwrap();
    run(
        &mut c,
        &sp,
        r#"
request_id: seed
statements:
  - insert: {into: sends, rows: [{key: s, campaign: a}]}
  - insert: {into: jobs, rows: [{key: j, campaign: a}]}
  - insert: {into: audience, rows: [{campaign: a, email: x}, {campaign: a, email: y}]}
"#,
    );
    finish(&mut c, &sp, "sends", "a", "complete");

    for (i, objects) in ["[sends, audience]", "[sends, jobs]"]
        .into_iter()
        .enumerate()
    {
        let both = format!("{{{import}, mailing: {{field: campaign, objects: {objects}}}}}");
        let applied = c.apply_schema(TENANT, &sp, &declare(2, &both), Some(1));
        let retired = c.retire(TENANT, &sp, "mailing", &json!("a"), 100);
        let left = run(
            &mut c,
            &sp,
            &format!(
                "request_id: look{i}\nstatements:\n  - select: {{from: audience, where: {{eq: [campaign, a]}}, fields: [email], limit: 10}}\n"
            ),
        );
        assert_eq!(
            rows(&left, 0).len(),
            2,
            "the import of campaign a is unfinished; retiring its mailing: {retired:?}"
        );
        assert!(matches!(applied, Err(Error::Invalid(_))), "{applied:?}");
        assert_eq!(retired, Err(Error::UnknownRetireType("mailing".into())));
    }
}

pub fn retire_never_takes_the_audience_of_a_queue_that_just_joined_its_type<E: Harness>(e: &E) {
    let mut c = e.connect();
    let mut closer = e.connect();
    let (start, rounds) = std::sync::mpsc::channel::<String>();
    let (report, answers) = std::sync::mpsc::channel();
    let work = std::thread::spawn(move || {
        for sp in rounds {
            let r = closer.retire(TENANT, &sp, "campaign", &json!("a"), 10_000);
            report.send(r).unwrap();
        }
    });
    let declare = |version: i64, objects: &str| -> Schema {
        from_yaml(&format!(
            r#"
version: {version}
queues:
  sends:
    fields: {{campaign: {{type: text, index: true}}}}
  jobs:
    fields: {{campaign: {{type: text, index: true}}}}
tables:
  audience:
    key: [campaign, email]
    fields: {{campaign: {{type: text}}, email: {{type: text}}}}
retire:
  campaign: {{field: campaign, objects: {objects}}}
"#
        ))
        .unwrap()
    };
    let people: Vec<String> = (0..1000)
        .map(|n| format!("{{campaign: a, email: m{n}}}"))
        .collect();
    for i in 0..8 {
        let sp = space("retire-grow");
        c.apply_schema(TENANT, &sp, &declare(1, "[sends, audience]"), None)
            .unwrap();
        run(
            &mut c,
            &sp,
            &format!(
                "request_id: seed\nstatements:\n  - insert: {{into: audience, rows: [{}]}}\n",
                people.join(", ")
            ),
        );
        start.send(sp.clone()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(i));
        c.apply_schema(TENANT, &sp, &declare(2, "[sends, audience, jobs]"), Some(1))
            .unwrap();
        let count = "  - select: {from: audience, where: {eq: [campaign, a]}, aggregate: {n: count}, limit: 1}\n";
        let r = run(
            &mut c,
            &sp,
            &format!(
                "request_id: job\nstatements:\n{count}  - insert: {{into: jobs, rows: [{{key: j, campaign: a}}]}}\n"
            ),
        );
        let retired = answers.recv().unwrap();
        assert!(
            matches!(
                retired,
                Ok(_) | Err(Error::Unfinished { .. } | Error::Contention)
            ),
            "{retired:?}"
        );
        let now = run(&mut c, &sp, &format!("statements:\n{count}"));
        assert_eq!(
            rows(&now, 0),
            rows(&r, 0),
            "round {i}: the job is pending; the retire answered {retired:?}"
        );
    }
    drop(start);
    work.join().unwrap();
}

pub fn retire_moves_only_the_revision_of_what_it_removed<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = retire_setup(&mut c, "retire-revision");
    let audience = |c: &mut E::Conn| {
        page_of(
            &run(
                c,
                &sp,
                "statements:\n  - page: {from: audience, fields: [campaign, email], order_by: [{field: campaign}, {field: email}], limit: 10}\n",
            ),
            0,
        )
    };
    finish(&mut c, &sp, "sends", "a", "complete");
    finish(&mut c, &sp, "jobs", "a", "complete");
    finish(&mut c, &sp, "mails", "a", "complete");
    let (_, r0) = audience(&mut c);
    let r = c.retire(TENANT, &sp, "mail", &json!("a"), 100).unwrap();
    assert_eq!(r.deleted, 1);
    let (page, r1) = audience(&mut c);
    assert_eq!((page.len(), r1), (3, r0), "queue items only");
    let r = c.retire(TENANT, &sp, "campaign", &json!("a"), 100).unwrap();
    assert_eq!(r.deleted, 6);
    let (page, r2) = audience(&mut c);
    assert_eq!(page.len(), 1);
    assert!(r2 > r1, "audience rows were removed: {r1} then {r2}");
    c.retire(TENANT, &sp, "campaign", &json!("a"), 100).unwrap();
    assert_eq!(audience(&mut c).1, r2, "a repeat changes nothing");
}

pub fn retire_never_takes_the_audience_of_work_still_open<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("retire-race");
    let s: Schema = from_yaml(RETIRE_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    let mut worker = e.connect();
    let space = sp.clone();
    let work = std::thread::spawn(move || {
        let c = &mut worker;
        let claim = |c: &mut E::Conn, queue: &str| {
            let r = run(
                c,
                &space,
                &format!(
                    "durability: fire_and_forget\nstatements:\n  - claim: {{from: {queue}, where: {{eq: [campaign, a]}}, limit: 1, lease: 30s, worker: w}}\n"
                ),
            );
            let it = &rows(&r, 0)[0];
            format!(
                "{{id: {}, token: \"{}\"}}",
                it["id"],
                it["token"].as_str().unwrap()
            )
        };
        let audience_is_there = |c: &mut E::Conn, i: usize, when: &str| {
            let r = run(
                c,
                &space,
                &format!(
                    "statements:\n  - select: {{from: audience, where: {{and: [{{eq: [campaign, a]}}, {{eq: [email, m{i}]}}]}}, fields: [email], limit: 1}}\n"
                ),
            );
            assert_eq!(rows(&r, 0).len(), 1, "round {i}, {when}");
        };
        for i in 0..100 {
            run(
                c,
                &space,
                &format!(
                    "request_id: open{i}\ndurability: fire_and_forget\nstatements:\n  - insert: {{into: sends, rows: [{{key: s{i}, campaign: a}}]}}\n  - insert: {{into: audience, rows: [{{campaign: a, email: m{i}}}]}}\n"
                ),
            );
            audience_is_there(c, i, "the send is pending");
            let item = claim(c, "sends");
            run(
                c,
                &space,
                &format!(
                    "request_id: hand{i}\ndurability: fire_and_forget\nstatements:\n  - settle: {{queue: sends, outcome: complete, items: [{item}]}}\n  - insert: {{into: jobs, rows: [{{key: j{i}, campaign: a}}]}}\n"
                ),
            );
            audience_is_there(c, i, "the job is pending");
            let item = claim(c, "jobs");
            run(
                c,
                &space,
                &format!(
                    "durability: fire_and_forget\nstatements:\n  - settle: {{queue: jobs, outcome: complete, items: [{item}]}}\n"
                ),
            );
        }
    });
    while !work.is_finished() {
        match c.retire(TENANT, &sp, "campaign", &json!("a"), 100) {
            Ok(_) | Err(Error::Unfinished { .. } | Error::Contention) => {}
            Err(e) => panic!("{e:?}"),
        }
    }
    if let Err(p) = work.join() {
        std::panic::resume_unwind(p);
    }
    while c
        .retire(TENANT, &sp, "campaign", &json!("a"), 100)
        .unwrap()
        .more
    {}
    assert_eq!(retire_counts(&mut c, &sp, "a"), [0, 0, 0, 0, 0]);
}

pub fn retire_never_takes_the_audience_a_new_item_was_based_on<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("retire-reopen");
    let s: Schema = from_yaml(RETIRE_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    let mut worker = e.connect();
    let space = sp.clone();
    let work = std::thread::spawn(move || {
        let c = &mut worker;
        for i in 0..200 {
            run(
                c,
                &space,
                &format!(
                    "request_id: row{i}\ndurability: fire_and_forget\nstatements:\n  - insert: {{into: audience, rows: [{{campaign: a, email: m{i}}}]}}\n"
                ),
            );
            let look = format!(
                "  - select: {{from: audience, where: {{and: [{{eq: [campaign, a]}}, {{eq: [email, m{i}]}}]}}, fields: [email], limit: 1}}\n"
            );
            let page = "  - page: {from: audience, where: {eq: [campaign, a]}, fields: [email], order_by: [{field: email}], limit: 1000}\n";
            let paged = i % 2 == 1;
            let r = run(
                c,
                &space,
                &format!(
                    "request_id: reopen{i}\ndurability: fire_and_forget\nstatements:\n{}{}  - insert: {{into: jobs, rows: [{{key: j{i}, campaign: a}}]}}\n",
                    if paged { page } else { &look },
                    "  - select: {from: notes, where: {eq: [campaign, a]}, fields: [name], limit: 1}\n".repeat(i % 8),
                ),
            );
            let email = json!(format!("m{i}"));
            let found = if paged {
                page_of(&r, 0).0.iter().any(|r| r["email"] == email)
            } else {
                !rows(&r, 0).is_empty()
            };
            if found {
                let now = run(c, &space, &format!("statements:\n{look}"));
                assert_eq!(rows(&now, 0).len(), 1, "round {i}: the job is pending");
            }
            finish(c, &space, "jobs", "a", "complete");
        }
    });
    let mut pause = 0;
    while !work.is_finished() {
        pause = (pause + 1) % 5;
        std::thread::sleep(std::time::Duration::from_millis(pause));
        match c.retire(TENANT, &sp, "campaign", &json!("a"), 100) {
            Ok(_) | Err(Error::Unfinished { .. } | Error::Contention) => {}
            Err(e) => panic!("{e:?}"),
        }
    }
    if let Err(p) = work.join() {
        std::panic::resume_unwind(p);
    }
    while c
        .retire(TENANT, &sp, "campaign", &json!("a"), 100)
        .unwrap()
        .more
    {}
    assert_eq!(retire_counts(&mut c, &sp, "a"), [0, 0, 0, 0, 0]);
}

pub fn a_program_after_a_retire_never_reads_what_it_removed<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("retire-page");
    let s: Schema = from_yaml(RETIRE_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    let mut worker = e.connect();
    let space = sp.clone();
    let (start, rounds) = std::sync::mpsc::channel::<u64>();
    let (report, answers) = std::sync::mpsc::channel();
    let work = std::thread::spawn(move || {
        for i in rounds {
            let doc = format!(
                "request_id: note{i}\ndurability: fire_and_forget\nstatements:\n  - page: {{from: audience, where: {{eq: [campaign, a]}}, fields: [email], order_by: [{{field: email}}], limit: 10}}\n{}  - insert: {{into: notes, rows: [{{name: n{i}}}]}}\n",
                "  - select: {from: chunks, where: {eq: [run, 1]}, fields: [chunk], limit: 1}\n"
                    .repeat(6),
            );
            let r = try_run(&mut worker, &space, &doc);
            report.send(r.map(|r| page_of(&r, 0).0)).unwrap();
        }
    });
    for i in 0..200 {
        run(
            &mut c,
            &sp,
            &format!(
                "request_id: row{i}\ndurability: fire_and_forget\nstatements:\n  - insert: {{into: audience, rows: [{{campaign: a, email: m{i}}}]}}\n"
            ),
        );
        start.send(i).unwrap();
        std::thread::sleep(std::time::Duration::from_micros(i % 20 * 150));
        let retired = c.retire(TENANT, &sp, "campaign", &json!("a"), 100);
        let note = run(
            &mut c,
            &sp,
            &format!(
                "statements:\n  - select: {{from: notes, where: {{eq: [name, n{i}]}}, fields: [name], limit: 1}}\n"
            ),
        );
        let read = answers.recv().unwrap();
        match (&retired, &read) {
            (Ok(_), Ok(read)) if rows(&note, 0).is_empty() => {
                assert!(
                    read.is_empty(),
                    "round {i}: the note was committed after the retire returned, from {read:?}"
                );
            }
            (Ok(_) | Err(Error::Contention), Ok(_) | Err(Error::Contention)) => {}
            other => panic!("round {i}: {other:?}"),
        }
    }
    drop(start);
    work.join().unwrap();
}

const AUDIENCE_SCHEMA: &str = r#"
version: 1
queues:
  jobs:
    max_attempts: 2
    fields:
      rank: {type: int, index: true}
tables:
  members:
    key: [tenant, email]
    fields:
      tenant: {type: text}
      email: {type: text}
      domain: {type: text, index: true}
      name: {type: text, index: true}
      note: {type: text}
      meta: {type: json}
      tags: {type: text_set}
  contacts:
    key: [domain, subject_key]
    fields:
      domain: {type: text}
      subject_key: {type: text}
  roster:
    key: [domain, name]
    fields:
      domain: {type: text}
      name: {type: text}
  mailbox:
    key: [domain, email]
    fields:
      domain: {type: text}
      email: {type: text}
  sessions:
    key: [owner]
    expire_after_write: 1h
    fields:
      owner: {type: text}
  shadow:
    key: [email]
    fields:
      email: {type: text}
      id: {type: text}
"#;

fn audience_setup<E: Harness>(e: &E, tag: &str) -> (E::Conn, String) {
    let mut c = e.connect();
    let sp = space(tag);
    let s: Schema = from_yaml(AUDIENCE_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    (c, sp)
}

pub fn page_seeks_a_unique_key_prefix_and_an_equality_prefix<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-prefix");
    let shapes = [
        ("members", "tenant", "email"),
        ("contacts", "domain", "subject_key"),
        ("roster", "domain", "name"),
        ("mailbox", "domain", "email"),
    ];
    for (n, (table, lead, field)) in shapes.into_iter().enumerate() {
        let order = [5, 2, 8, 0, 7, 3, 9, 1, 6, 4];
        let mut rows: Vec<String> = order
            .iter()
            .map(|i| format!("{{{lead}: pref, {field}: v{i:02}}}"))
            .collect();
        rows.extend((0..4).map(|i| format!("{{{lead}: other, {field}: v{i:02}}}")));
        run(
            &mut c,
            &sp,
            &format!(
                "request_id: prefix-seed-{n}\nstatements:\n  - insert: {{into: {table}, rows: [{}]}}\n",
                rows.join(", ")
            ),
        );
        let want: Vec<String> = (0..10).map(|i| format!("v{i:02}")).collect();
        let values = |rows: &[Value]| -> Vec<String> {
            rows.iter()
                .map(|r| r[field].as_str().unwrap().to_owned())
                .collect()
        };
        for fields in [format!("[{field}]"), format!("[id, {field}]")] {
            let head = format!(
                "from: {table}, where: {{eq: [{lead}, pref]}}, fields: {fields}, order_by: [{{field: {field}}}]"
            );
            for size in [1, 3, 10, 11] {
                let (got, _) = walk(&mut c, &sp, &head, |r| vec![r[field].clone()], size);
                assert_eq!(
                    values(&got),
                    want,
                    "{table} {fields} ascending, size {size}"
                );
            }
            let head = format!(
                "from: {table}, where: {{eq: [{lead}, pref]}}, fields: {fields}, order_by: [{{field: {field}, desc: true}}]"
            );
            let (got, _) = walk(&mut c, &sp, &head, |r| vec![r[field].clone()], 4);
            let mut down = want.clone();
            down.reverse();
            assert_eq!(values(&got), down, "{table} {fields} descending");
        }
        let head = format!(
            "from: {table}, where: {{eq: [{lead}, pref]}}, fields: [{lead}, {field}], order_by: [{{field: {lead}}}, {{field: {field}}}]"
        );
        let (got, _) = walk(
            &mut c,
            &sp,
            &head,
            |r| vec![r[lead].clone(), r[field].clone()],
            3,
        );
        assert_eq!(values(&got), want, "{table} full key");
    }
}

pub fn page_unservable_orders_are_refused_before_other_errors<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-unservable");
    let try_page = |c: &mut E::Conn, page: &str| {
        try_run(c, &sp, &format!("statements:\n  - page: {{{page}}}\n"))
    };
    for (what, page) in [
        (
            "unindexed order, key not projected",
            "from: members, fields: [email], order_by: [{field: note}], limit: 5",
        ),
        (
            "unindexed json field",
            "from: members, fields: [id], order_by: [{field: meta}], limit: 5",
        ),
        (
            "text_set field",
            "from: members, fields: [id], order_by: [{field: tags}], limit: 5",
        ),
        (
            "field shadowing the row id",
            "from: shadow, fields: [email], order_by: [{field: id}], limit: 5",
        ),
        (
            "order field absent from the fields",
            "from: members, fields: [email], order_by: [{field: name, desc: true}, {field: note}], limit: 5",
        ),
        (
            "equality prefix the order's index does not hold",
            "from: members, where: {eq: [domain, x]}, fields: [id, name], order_by: [{field: name}], limit: 5",
        ),
        (
            "key prefix equality with an id order",
            "from: members, where: {eq: [tenant, a]}, fields: [id], order_by: [{field: id}], limit: 5",
        ),
        (
            "prefix equality, order past the key's next field",
            "from: contacts, where: {eq: [domain, x]}, fields: [id, domain], order_by: [{field: domain}, {field: id}], limit: 5",
        ),
        (
            "expiring table",
            "from: sessions, fields: [id], order_by: [{field: id}], limit: 5",
        ),
    ] {
        let r = try_page(&mut c, page);
        assert!(matches!(r, Err(Error::UnservableOrder(_))), "{what}: {r:?}");
    }
    for (what, page) in [
        (
            "key not projected",
            "from: members, fields: [name], order_by: [{field: name}], limit: 5",
        ),
        (
            "filter with no access term",
            "from: members, where: {eq: [note, x]}, fields: [id, name], order_by: [{field: name}], limit: 5",
        ),
    ] {
        let r = try_page(&mut c, page);
        assert!(matches!(r, Err(Error::Invalid(_))), "{what}: {r:?}");
    }
    for page in [
        "from: members, where: {eq: [domain, x]}, fields: [id, domain], order_by: [{field: domain}], limit: 5",
        "from: members, where: {eq: [tenant, a]}, fields: [email], order_by: [{field: email}], limit: 5",
        "from: members, where: {eq: [domain, x]}, fields: [id], order_by: [{field: id}], limit: 5",
    ] {
        let r = try_page(&mut c, page);
        assert!(r.is_ok(), "{page}: {r:?}");
    }
}

pub fn page_revision_changes_when_a_write_commits_between_pages<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-between");
    run(
        &mut c,
        &sp,
        "request_id: between-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}, {tenant: t, email: b}, {tenant: t, email: c}]}\n",
    );
    let first = run(
        &mut c,
        &sp,
        "statements:\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 2}\n",
    );
    let (rows, r1) = page_of(&first, 0);
    assert_eq!(rows.len(), 2);
    run(
        &mut c,
        &sp,
        "request_id: between-write\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: d}]}\n",
    );
    let last = rows.last().unwrap();
    let second = run(
        &mut c,
        &sp,
        &format!(
            "statements:\n  - page: {{from: members, fields: [tenant, email], order_by: [{{field: tenant}}, {{field: email}}], after: [{}, {}], limit: 2}}\n",
            last["tenant"], last["email"]
        ),
    );
    let (rest, r2) = page_of(&second, 0);
    assert_eq!(rest.len(), 2);
    assert_ne!(r1, r2, "a write committed between the pages");
    assert!(r2 > r1);
}

pub fn the_revision_moves_with_any_committed_write_statement<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-any-write");
    run(
        &mut c,
        &sp,
        "request_id: any-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}, {tenant: t, email: b}]}\n  - insert: {into: roster, rows: [{domain: d, name: n}]}\n",
    );
    let (_, mut last) = revision_of(&mut c, &sp);
    for (n, (what, st)) in [
        (
            "an update that matches no row (where)",
            "update: {target: members, where: {eq: [domain, nobody]}, set: {note: z}}",
        ),
        (
            "an update that matches no row (keys)",
            "update: {target: members, keys: [{tenant: t, email: nobody}], set: {note: z}}",
        ),
        (
            "an update of a field no order reads",
            "update: {target: members, keys: [{tenant: t, email: a}], set: {note: z}}",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        run(
            &mut c,
            &sp,
            &format!("request_id: any-{n}\nstatements:\n  - {st}\n"),
        );
        let (_, now) = revision_of(&mut c, &sp);
        assert_eq!(now, last + 1, "{what}");
        last = now;
    }
    for (n, st) in [
        "update: {target: roster, keys: [{domain: d, name: nobody}], set: {name: m}}",
        "update: {target: roster, keys: [{domain: d, name: n}], set: {name: n}}",
    ]
    .into_iter()
    .enumerate()
    {
        run(
            &mut c,
            &sp,
            &format!("request_id: any-other-{n}\nstatements:\n  - {st}\n"),
        );
        assert_eq!(
            revision_of(&mut c, &sp).1,
            last,
            "a write to another object: {st}"
        );
    }
    assert_eq!(revision_of(&mut c, &sp).1, last);
}

pub(crate) const NO_COUNTER_SCHEMA: &str = r#"
version: 1
tables:
  members:
    key: [tenant, email]
    fields:
      tenant: {type: text}
      email: {type: text}
  receipts:
    key: [id]
    no_revision: true
    fields:
      id: {type: text}
      state: {type: text}
"#;

pub fn a_table_without_a_counter_is_written_but_not_paged<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("no-counter");
    let s: Schema = from_yaml(NO_COUNTER_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    run(
        &mut c,
        &sp,
        "request_id: nc-seed\nstatements:\n  - insert: {into: receipts, rows: [{id: r1, state: new}, {id: r2, state: new}]}\n  - insert: {into: members, rows: [{tenant: t, email: a}]}\n",
    );
    let refused = try_run(
        &mut c,
        &sp,
        "statements:\n  - page: {from: receipts, fields: [id], order_by: [{field: id}], limit: 10}\n",
    );
    assert!(matches!(refused, Err(Error::NoRevision(_))), "{refused:?}");
    run(
        &mut c,
        &sp,
        "request_id: nc-upd\nstatements:\n  - update: {target: receipts, where: {eq: [id, r1]}, set: {state: sent}}\n  - insert: {into: receipts, rows: [{id: r3, state: new}]}\n  - delete: {target: receipts, where: {eq: [id, r2]}}\n",
    );
    let r = run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: receipts, where: {eq: [id, r1]}, fields: [state], limit: 10}\n  - select: {from: receipts, where: {eq: [id, r2]}, fields: [state], limit: 10}\n  - select: {from: receipts, where: {eq: [id, r3]}, fields: [state], limit: 10}\n",
    );
    assert_eq!(rows(&r, 0)[0]["state"], "sent");
    assert!(rows(&r, 1).is_empty(), "the deleted receipt is gone");
    assert_eq!(rows(&r, 2)[0]["state"], "new");
}

pub fn a_new_schema_version_cannot_change_whether_a_table_has_a_counter<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("no-counter-change");
    let s: Schema = from_yaml(NO_COUNTER_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    let mut next = s.clone();
    next.version = 2;
    for (table, no_revision) in [("members", true), ("receipts", false)] {
        let mut changed = next.clone();
        changed.tables.get_mut(table).unwrap().no_revision = no_revision;
        let refused = c.apply_schema(TENANT, &sp, &changed, Some(1));
        assert!(
            matches!(refused, Err(Error::Invalid(_))),
            "{table}: {refused:?}"
        );
        assert_eq!(c.get_schema(TENANT, &sp).unwrap().as_ref(), Some(&s));
    }
    assert!(
        c.apply_schema(TENANT, &sp, &next, Some(1)).unwrap().changed,
        "the same version is accepted when the declarations stay"
    );
}

pub fn a_page_notices_its_table_changing_also_when_it_looks_into_an_uncounted_one<E: Harness>(
    e: &E,
) {
    let mut c = e.connect();
    let sp = space("no-counter-exists");
    let s: Schema = from_yaml(NO_COUNTER_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    let page = "statements:\n  - page: {from: members, where: {and: [{eq: [tenant, t]}, {not: {exists: {in: receipts, match: {id: {field: email}}}}}]}, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 10}\n";
    run(
        &mut c,
        &sp,
        "request_id: ne-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}]}\n",
    );
    let (_, r0) = page_of(&run(&mut c, &sp, page), 0);
    run(
        &mut c,
        &sp,
        "request_id: ne-receipt\nstatements:\n  - insert: {into: receipts, rows: [{id: a, state: new}]}\n",
    );
    let (seen, r1) = page_of(&run(&mut c, &sp, page), 0);
    assert!(seen.is_empty(), "the receipt hides the member: {seen:?}");
    assert_eq!(
        r1, r0,
        "a write to the table without a counter moves no revision"
    );
    run(
        &mut c,
        &sp,
        "request_id: ne-member\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: b}]}\n",
    );
    let (_, r2) = page_of(&run(&mut c, &sp, page), 0);
    assert!(
        r2 > r1,
        "a change of the paged table is noticed: {r1} then {r2}"
    );
}

pub fn a_tables_revision_ignores_queue_and_other_table_writes<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-table-rev");
    let members = |c: &mut E::Conn| {
        page_of(
            &run(
                c,
                &sp,
                "statements:\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 100}\n",
            ),
            0,
        )
    };
    run(
        &mut c,
        &sp,
        "request_id: tr-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}, {tenant: t, email: b}]}\n  - insert: {into: contacts, rows: [{domain: d, subject_key: s}]}\n  - insert: {into: jobs, rows: [{key: j1, rank: 1}, {key: j2, rank: 2}, {key: j3, rank: 3}]}\n",
    );
    let (seen, r0) = members(&mut c);
    assert_eq!(seen.len(), 2);

    run(
        &mut c,
        &sp,
        "request_id: tr-enq\nstatements:\n  - insert: {into: jobs, rows: [{key: j4, rank: 4}]}\n",
    );
    let claimed = run(
        &mut c,
        &sp,
        "request_id: tr-claim\nstatements:\n  - claim: {from: jobs, limit: 3, lease: 30s, worker: w}\n",
    );
    let items = rows(&claimed, 0);
    assert_eq!(items.len(), 3);
    let refs: Vec<String> = items
        .iter()
        .map(|i| {
            format!(
                "{{id: {}, token: \"{}\"}}",
                i["id"],
                i["token"].as_str().unwrap()
            )
        })
        .collect();
    assert_eq!(members(&mut c).1, r0, "a claim");
    run(
        &mut c,
        &sp,
        &format!(
            "request_id: tr-renew\nstatements:\n  - renew: {{queue: jobs, lease: 60s, items: [{}]}}\n",
            refs.join(", ")
        ),
    );
    assert_eq!(members(&mut c).1, r0, "a lease write-back");
    run(
        &mut c,
        &sp,
        &format!(
            "request_id: tr-settle\nstatements:\n  - settle: {{queue: jobs, outcome: complete, items: [{}]}}\n",
            refs[..2].join(", ")
        ),
    );
    assert_eq!(members(&mut c).1, r0, "a delivery-state transition");
    run(
        &mut c,
        &sp,
        "request_id: tr-pause\nstatements:\n  - pause: {queue: jobs}\n  - resume: {queue: jobs}\n  - update: {target: jobs, where: {eq: [rank, 4]}, set: {rank: 5}}\n",
    );
    assert_eq!(members(&mut c).1, r0, "a pause, a resume, a queue update");
    run(
        &mut c,
        &sp,
        "request_id: tr-claim\nstatements:\n  - claim: {from: jobs, limit: 3, lease: 30s, worker: w}\n",
    );
    assert_eq!(members(&mut c).1, r0, "a replayed claim");

    run(
        &mut c,
        &sp,
        "request_id: tr-other\nstatements:\n  - delete: {target: contacts, keys: [{domain: d, subject_key: s}]}\n  - insert: {into: roster, rows: [{domain: d, name: n}]}\n",
    );
    assert_eq!(members(&mut c).1, r0, "a write to another table");
    let rejected = run(
        &mut c,
        &sp,
        "request_id: tr-rb\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: z}]}\n  - insert: {into: members, rows: [{tenant: t, email: a}], on_conflict: reject}\n",
    );
    assert_eq!(rejected.status, Status::Rejected);
    assert_eq!(members(&mut c).1, r0, "a rolled-back write");

    let mut last = r0;
    for (n, st) in [
        "update: {target: members, where: {eq: [domain, nobody]}, set: {note: z}}",
        "insert: {into: members, rows: [{tenant: t, email: c}]}",
        "update: {target: members, keys: [{tenant: t, email: a}], set: {note: z}}",
        "delete: {target: members, keys: [{tenant: t, email: c}]}",
    ]
    .into_iter()
    .enumerate()
    {
        run(
            &mut c,
            &sp,
            &format!("request_id: tr-edit-{n}\nstatements:\n  - {st}\n"),
        );
        let now = members(&mut c).1;
        assert_eq!(now, last + 1, "an edit of the table: {st}");
        last = now;
    }
    run(
        &mut c,
        &sp,
        "request_id: tr-both\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: d}]}\n  - insert: {into: jobs, rows: [{key: j9, rank: 9}]}\n  - update: {target: members, keys: [{tenant: t, email: d}], set: {note: y}}\n",
    );
    let r_end = members(&mut c).1;
    assert_eq!(r_end, last + 1);

    c.set_now(Some("2030-01-01T00:00:00Z"));
    let swept = c.sweep(TENANT, &sp, 100).unwrap();
    assert!(swept.expired_leases > 0, "{swept:?}");
    assert_eq!(members(&mut c).1, r_end, "a sweep of the queue");
    c.set_now(None);
}

pub fn queue_work_on_another_connection_does_not_stale_a_table_walk<E: Harness>(e: &E) {
    let (mut reader, sp) = audience_setup(e, "page-queue-walk");
    let mut worker = e.connect();
    let page = |c: &mut E::Conn, after: Option<(Value, Value)>| {
        let after = after
            .map(|(t, m)| format!(", after: [{t}, {m}]"))
            .unwrap_or_default();
        page_of(
            &run(
                c,
                &sp,
                &format!(
                    "statements:\n  - page: {{from: members, fields: [tenant, email], order_by: [{{field: tenant}}, {{field: email}}]{after}, limit: 2}}\n"
                ),
            ),
            0,
        )
    };
    run(
        &mut worker,
        &sp,
        "request_id: qw-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}, {tenant: t, email: b}, {tenant: t, email: c}, {tenant: t, email: d}]}\n  - insert: {into: jobs, rows: [{key: j1, rank: 1}, {key: j2, rank: 2}]}\n",
    );
    let (one, r1) = page(&mut reader, None);
    assert_eq!(one.len(), 2);
    let last = one.last().unwrap();
    let after = Some((last["tenant"].clone(), last["email"].clone()));
    let claimed = run(
        &mut worker,
        &sp,
        "request_id: qw-claim\nstatements:\n  - claim: {from: jobs, limit: 2, lease: 5m, worker: w}\n",
    );
    let items = rows(&claimed, 0);
    assert_eq!(items.len(), 2);
    let refs: Vec<String> = items
        .iter()
        .map(|i| {
            format!(
                "{{id: {}, token: \"{}\"}}",
                i["id"],
                i["token"].as_str().unwrap()
            )
        })
        .collect();
    run(
        &mut worker,
        &sp,
        &format!(
            "request_id: qw-settle\nstatements:\n  - settle: {{queue: jobs, outcome: complete, items: [{}]}}\n",
            refs.join(", ")
        ),
    );
    let (two, r2) = page(&mut reader, after.clone());
    assert_eq!(r2, r1, "queue claims and settles do not stale the walk");
    assert_eq!(two.len(), 2);
    run(
        &mut worker,
        &sp,
        "request_id: qw-edit\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: bb}]}\n",
    );
    let (_, r3) = page(&mut reader, after);
    assert!(r3 > r1, "an edit of the table is detected: {r1} then {r3}");
}

pub fn two_connection_paging_detects_commits_and_removals_not_rollbacks<E: Harness>(e: &E) {
    let (mut reader, sp) = audience_setup(e, "page-two-conn");
    let mut writer = e.connect();
    let page = |c: &mut E::Conn, after: Option<(Value, Value)>| {
        let after = after
            .map(|(t, m)| format!(", after: [{t}, {m}]"))
            .unwrap_or_default();
        page_of(
            &run(
                c,
                &sp,
                &format!(
                    "statements:\n  - page: {{from: members, fields: [tenant, email], order_by: [{{field: tenant}}, {{field: email}}]{after}, limit: 2}}\n"
                ),
            ),
            0,
        )
    };
    run(
        &mut writer,
        &sp,
        "request_id: tc-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}, {tenant: t, email: b}, {tenant: t, email: c}, {tenant: t, email: d}]}\n",
    );
    let (one, r1) = page(&mut reader, None);
    assert_eq!(one.len(), 2);
    let last = one.last().unwrap();
    let next = Some((last["tenant"].clone(), last["email"].clone()));

    let rej = run(
        &mut writer,
        &sp,
        "request_id: tc-rollback\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: bb}]}\n  - insert: {into: members, rows: [{tenant: t, email: a}], on_conflict: reject}\n",
    );
    assert_eq!(rej.status, Status::Rejected);
    let (two, r2) = page(&mut reader, next.clone());
    assert_eq!(r2, r1, "a rolled-back write leaves the revision");
    let emails: Vec<_> = two.iter().map(|r| r["email"].as_str().unwrap()).collect();
    assert_eq!(emails, ["c", "d"], "and loses no rows");
    let (again, r1b) = page(&mut reader, None);
    assert_eq!(
        (again, r1b),
        (one.clone(), r1),
        "the rolled-back row never shows"
    );

    run(
        &mut writer,
        &sp,
        "request_id: tc-commit\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: ca}]}\n",
    );
    let (three, r3) = page(&mut reader, next.clone());
    assert!(
        r3 > r1,
        "a commit is detectable on the next page: {r1} then {r3}"
    );
    assert_eq!(three.len(), 2);
    assert_eq!(three[0], two[0], "the earlier row is where it was");
    assert_eq!(three[1]["email"].as_str(), Some("ca"), "the new row shows");

    let (_, r4) = page(&mut reader, None);
    run(
        &mut writer,
        &sp,
        "request_id: tc-remove\nstatements:\n  - delete: {target: members, keys: [{tenant: t, email: c}, {tenant: t, email: ca}, {tenant: t, email: d}]}\n",
    );
    let (left, r5) = page(&mut reader, next);
    assert!(r5 > r4, "a removal invalidates the paging: {r4} then {r5}");
    assert!(left.is_empty());
}

fn revision_of<C: Conn>(c: &mut C, sp: &str) -> (Vec<Value>, i64) {
    page_of(
        &run(
            c,
            sp,
            "statements:\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 100}\n",
        ),
        0,
    )
}

pub fn page_in_a_writing_program_reports_the_pending_revision<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-pending-rev");
    run(
        &mut c,
        &sp,
        "request_id: pr-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}, {tenant: t, email: b}]}\n",
    );
    let (_, r0) = revision_of(&mut c, &sp);

    let r = run(
        &mut c,
        &sp,
        "request_id: pr-wp\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: c}]}\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 100}\n",
    );
    let (inside, rev) = page_of(&r, 1);
    assert_eq!(inside.len(), 3, "the page reads the program's own row");
    assert_eq!(rev, r0 + 1, "and reports the revision it will publish");
    let (after, r1) = revision_of(&mut c, &sp);
    assert_eq!(r1, r0 + 1, "which is the committed one");
    assert_eq!(after, inside, "over the same rows");

    let r = run(
        &mut c,
        &sp,
        "request_id: pr-pw\nstatements:\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 100}\n  - insert: {into: members, rows: [{tenant: t, email: d}]}\n",
    );
    let (inside, rev) = page_of(&r, 0);
    assert_eq!((inside.len(), rev), (3, r1));
    let (_, r2) = revision_of(&mut c, &sp);
    assert_eq!(r2, r1 + 1, "the program moved it once");

    run(
        &mut c,
        &sp,
        "request_id: pr-many\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: e}]}\n  - insert: {into: members, rows: [{tenant: t, email: f}]}\n  - delete: {target: members, keys: [{tenant: t, email: e}]}\n",
    );
    let (_, r3) = revision_of(&mut c, &sp);
    assert_eq!(r3, r2 + 1);

    let refused = try_run(
        &mut c,
        &sp,
        "request_id: pr-wpw\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: g}]}\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 100}\n  - insert: {into: members, rows: [{tenant: t, email: h}]}\n",
    );
    assert!(
        matches!(&refused, Err(Error::Invalid(m)) if m.contains("pending revision")),
        "{refused:?}"
    );
    let (rows_now, r4) = revision_of(&mut c, &sp);
    assert_eq!(r4, r3, "a refused program changes nothing");
    assert!(
        rows_now
            .iter()
            .all(|r| r["email"] != "g" && r["email"] != "h")
    );

    let rej = run(
        &mut c,
        &sp,
        "request_id: pr-rej\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: i}]}\n  - insert: {into: members, rows: [{tenant: t, email: a}], on_conflict: reject}\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 100}\n",
    );
    assert_eq!(rej.status, Status::Rejected);
    assert_eq!(revision_of(&mut c, &sp).1, r3);
}

pub fn a_batch_moves_the_revision_once_and_last<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-batch-rev");
    run(
        &mut c,
        &sp,
        "request_id: br-seed\nstatements:\n  - insert: {into: members, rows: [{tenant: t, email: a}]}\n",
    );
    let (_, r0) = revision_of(&mut c, &sp);
    let prog = |doc: &str, c: &mut E::Conn| program(c, &sp, doc);
    let write = |key: &str| {
        format!(
            "request_id: br-{key}\nstatements:\n  - insert: {{into: members, rows: [{{tenant: t, email: {key}}}]}}\n"
        )
    };
    let page = "statements:\n  - page: {from: members, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 100}\n";

    let batch = vec![
        prog(&write("b"), &mut c),
        prog(&write("c"), &mut c),
        prog(page, &mut c),
    ];
    let out = c.execute_batch(TENANT, &sp, &batch).unwrap();
    let seen = out[2].as_ref().unwrap();
    let (rows, rev) = page_of(seen, 0);
    assert_eq!(rows.len(), 3, "the page reads the batch's writes");
    assert_eq!(rev, r0 + 1, "and the revision the batch publishes");
    let (_, r1) = revision_of(&mut c, &sp);
    assert_eq!(r1, r0 + 1, "two writing programs moved it once");

    let batch = vec![
        prog(page, &mut c),
        prog(&write("d"), &mut c),
        prog(&write("e"), &mut c),
    ];
    let out = c.execute_batch(TENANT, &sp, &batch).unwrap();
    let (rows, rev) = page_of(out[0].as_ref().unwrap(), 0);
    assert_eq!((rows.len(), rev), (3, r1));
    let (_, r2) = revision_of(&mut c, &sp);
    assert_eq!(r2, r1 + 1);

    let batch = vec![
        prog(&write("f"), &mut c),
        prog(page, &mut c),
        prog(&write("g"), &mut c),
    ];
    let out = c.execute_batch(TENANT, &sp, &batch).unwrap();
    assert!(out[0].is_ok() && out[1].is_ok());
    assert!(
        matches!(&out[2], Err(Error::Invalid(m)) if m.contains("pending revision")),
        "{:?}",
        out[2]
    );
    let (rows, r3) = revision_of(&mut c, &sp);
    assert_eq!(r3, r2 + 1);
    assert!(rows.iter().any(|r| r["email"] == "f") && rows.iter().all(|r| r["email"] != "g"));

    let rejects = |key: &str| {
        format!(
            "request_id: br-rej-{key}\nstatements:\n  - insert: {{into: members, rows: [{{tenant: t, email: {key}}}]}}\n  - insert: {{into: members, rows: [{{tenant: t, email: a}}], on_conflict: reject}}\n"
        )
    };
    let batch = vec![prog(&rejects("x"), &mut c), prog(&rejects("y"), &mut c)];
    let out = c.execute_batch(TENANT, &sp, &batch).unwrap();
    assert!(
        out.iter()
            .all(|r| r.as_ref().unwrap().status == Status::Rejected)
    );
    assert_eq!(revision_of(&mut c, &sp).1, r3);

    let batch = vec![prog(&rejects("z"), &mut c), prog(&write("h"), &mut c)];
    c.execute_batch(TENANT, &sp, &batch).unwrap();
    let (rows, r4) = revision_of(&mut c, &sp);
    assert_eq!(r4, r3 + 1);
    for key in ["x", "y", "z"] {
        assert!(
            rows.iter().all(|r| r["email"] != key),
            "the rejected program of {key} left a row"
        );
    }
}

pub fn page_refuses_a_where_that_turns_on_the_clock<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-clock");
    let page = |c: &mut E::Conn, page: &str| {
        try_run(c, &sp, &format!("statements:\n  - page: {{{page}}}\n"))
    };
    for (what, page_doc) in [
        (
            "queue state",
            "from: jobs, where: {and: [{eq: [rank, 1]}, {ne: [state, leased]}]}, fields: [id, rank], order_by: [{field: rank}], limit: 5",
        ),
        (
            "queue state, negated",
            "from: jobs, where: {and: [{eq: [rank, 1]}, {not: {eq: [state, leased]}}]}, fields: [id, rank], order_by: [{field: rank}], limit: 5",
        ),
        (
            "now",
            "from: jobs, where: {and: [{eq: [rank, 1]}, {lt: [due_at, {now: {}}]}]}, fields: [id, rank], order_by: [{field: rank}], limit: 5",
        ),
        (
            "now with an offset",
            "from: members, where: {and: [{eq: [domain, x]}, {gt: [created_at, {now: -1h}]}]}, fields: [id, domain], order_by: [{field: domain}], limit: 5",
        ),
        (
            "a lookup into an expiring table",
            "from: members, where: {and: [{eq: [domain, x]}, {exists: {in: sessions, match: {owner: {field: email}}}}]}, fields: [id, domain], order_by: [{field: domain}], limit: 5",
        ),
        (
            "a negated lookup into an expiring table",
            "from: members, where: {and: [{eq: [domain, x]}, {not: {exists: {in: sessions, match: {owner: {field: email}}}}}]}, fields: [id, domain], order_by: [{field: domain}], limit: 5",
        ),
        (
            "a lookup that reads a queue's state",
            "from: members, where: {and: [{eq: [domain, x]}, {exists: {in: jobs, match: {key: {field: email}}, where: {eq: [state, pending]}}}]}, fields: [id, domain], order_by: [{field: domain}], limit: 5",
        ),
    ] {
        let r = page(&mut c, page_doc);
        assert!(
            matches!(&r, Err(Error::Invalid(m)) if m.contains("clock")),
            "{what}: {r:?}"
        );
    }
    for page_doc in [
        "from: members, where: {and: [{eq: [domain, x]}, {exists: {in: mailbox, match: {domain: {field: domain}}}}]}, fields: [id, domain], order_by: [{field: domain}], limit: 5",
        "from: jobs, where: {and: [{eq: [rank, 1]}, {gt: [attempts, 0]}]}, fields: [id, rank], order_by: [{field: rank}], limit: 5",
    ] {
        let r = page(&mut c, page_doc);
        assert!(r.is_ok(), "{page_doc}: {r:?}");
    }
    let lookup = "statements:\n  - page: {from: members, where: {and: [{eq: [domain, x]}, {exists: {in: mailbox, match: {domain: {field: domain}}}}]}, fields: [id, domain], order_by: [{field: domain}], limit: 5}\n";
    let sum = |c: &mut E::Conn| page_of(&run(c, &sp, lookup), 0).1;
    assert_eq!(sum(&mut c), 0);
    run(
        &mut c,
        &sp,
        "request_id: lk-m\nstatements:\n  - insert: {into: members, rows: [{tenant: a, email: a, domain: x}]}\n",
    );
    run(
        &mut c,
        &sp,
        "request_id: lk-b1\nstatements:\n  - insert: {into: mailbox, rows: [{domain: x, email: a}]}\n",
    );
    run(
        &mut c,
        &sp,
        "request_id: lk-b2\nstatements:\n  - insert: {into: mailbox, rows: [{domain: x, email: b}]}\n",
    );
    assert_eq!(sum(&mut c), 3, "one move for members, two for mailbox");
    let pending = run(
        &mut c,
        &sp,
        &format!(
            "request_id: lk-both\nstatements:\n  - insert: {{into: members, rows: [{{tenant: a, email: b, domain: x}}]}}\n  - insert: {{into: mailbox, rows: [{{domain: x, email: c}}]}}\n{}",
            lookup.split_once('\n').unwrap().1
        ),
    );
    assert_eq!(
        page_of(&pending, 2).1,
        5,
        "committed 3 plus one for each object written"
    );
    assert_eq!(sum(&mut c), 5);
    for select in [
        "from: jobs, where: {and: [{eq: [rank, 1]}, {eq: [state, pending]}]}, fields: [id], limit: 5",
        "from: members, where: {and: [{eq: [domain, x]}, {exists: {in: sessions, match: {owner: {field: email}}}}]}, fields: [id], limit: 5",
    ] {
        let r = try_run(
            &mut c,
            &sp,
            &format!("statements:\n  - select: {{{select}}}\n"),
        );
        assert!(r.is_ok(), "{select}: {r:?}");
    }
}

pub fn page_order_is_judged_before_every_other_fault<E: Harness>(e: &E) {
    let (mut c, sp) = audience_setup(e, "page-first");
    let page = |c: &mut E::Conn, page: &str| {
        try_run(c, &sp, &format!("statements:\n  - page: {{{page}}}\n"))
    };
    let faults = [
        ("empty fields", "fields: []"),
        ("unknown projected field", "fields: [id, nosuch]"),
        ("unknown field after the key", "fields: [email, nosuch]"),
        ("limit zero", "fields: [id], limit: 0"),
        (
            "position of the wrong length",
            "fields: [id], after: [1, 2, 3, 4]",
        ),
        (
            "position of the wrong type",
            "fields: [id], after: [{x: 1}]",
        ),
    ];
    for (what, fault) in faults {
        let limit = if fault.contains("limit") {
            ""
        } else {
            ", limit: 5"
        };
        let unservable = format!("from: members, {fault}, order_by: [{{field: note}}]{limit}");
        let r = page(&mut c, &unservable);
        assert!(matches!(r, Err(Error::UnservableOrder(_))), "{what}: {r:?}");
        let unservable = format!("from: sessions, {fault}, order_by: [{{field: id}}]{limit}");
        let r = page(&mut c, &unservable);
        assert!(
            matches!(r, Err(Error::UnservableOrder(_))),
            "{what}, expiring: {r:?}"
        );
        let servable = format!("from: members, {fault}, order_by: [{{field: name}}]{limit}");
        let r = page(&mut c, &servable);
        assert!(
            matches!(r, Err(Error::Invalid(_))),
            "{what}, servable: {r:?}"
        );
    }
    for (what, filter) in [
        ("unknown field", "{eq: [nosuch, 1]}"),
        ("no access term", "{eq: [note, x]}"),
        ("an unknown operand", "{eq: [domain, {field: nosuch}]}"),
    ] {
        let r = page(
            &mut c,
            &format!(
                "from: members, where: {filter}, fields: [id], order_by: [{{field: note}}], limit: 5"
            ),
        );
        assert!(matches!(r, Err(Error::UnservableOrder(_))), "{what}: {r:?}");
        let r = page(
            &mut c,
            &format!(
                "from: members, where: {filter}, fields: [id, name], order_by: [{{field: name}}], limit: 5"
            ),
        );
        assert!(
            matches!(r, Err(Error::Invalid(_))),
            "{what}, servable: {r:?}"
        );
    }
    let r = page(
        &mut c,
        "from: members, where: {and: [{eq: [domain, x]}, {eq: [nosuch, 1]}]}, fields: [id, name], order_by: [{field: name}], limit: 5",
    );
    assert!(matches!(r, Err(Error::UnservableOrder(_))), "{r:?}");
    for null in ["{value: null}", "null"] {
        let r = page(
            &mut c,
            &format!(
                "from: members, where: {{and: [{{eq: [domain, {null}]}}, {{eq: [nosuch, 1]}}]}}, fields: [id, name], order_by: [{{field: name}}], limit: 5"
            ),
        );
        assert!(matches!(r, Err(Error::Invalid(_))), "null {null}: {r:?}");
    }
}

pub fn spaces_are_listed_once_with_any_tenant_and_id<E: Harness>(e: &E) {
    let mut c = e.connect();
    let s: Schema = from_yaml(PAGE_SCHEMA).unwrap();
    let tag = space("listed");
    let mut made = vec![];
    for (tenant, space) in [
        ("acme corp", format!("{tag} east")),
        ("acme corp", format!("{tag}/west")),
        ("acme corp", format!("{tag}-ünï-東京")),
        ("beta/co", format!("{tag} east")),
        ("beta/co", format!("{tag}-ünï-東京")),
        ("Ünï", tag.clone()),
    ] {
        c.apply_schema(tenant, &space, &s, None).unwrap();
        made.push((tenant.to_owned(), space));
    }
    c.apply_schema("acme corp", &made[0].1, &s, None).unwrap();
    let mut want = made.clone();
    want.sort();
    let got: Vec<(String, String)> = c
        .list_spaces()
        .unwrap()
        .into_iter()
        .map(|a| (a.tenant, a.space))
        .filter(|(_, sp)| sp.starts_with(&tag))
        .collect();
    assert_eq!(got, want);
}

pub fn a_refused_schema_makes_no_space<E: Harness>(e: &E) {
    let mut c = e.connect();
    let s: Schema = from_yaml(PAGE_SCHEMA).unwrap();
    let sp = space("refused");
    assert!(c.apply_schema(TENANT, &sp, &s, Some(1)).is_err());
    assert!(c.get_schema(TENANT, &sp).unwrap().is_none());
    assert!(c.list_spaces().unwrap().iter().all(|a| a.space != sp));
}

const RANGE_TIERS: i64 = 6;

fn range_rows(n: usize) -> Vec<(i64, i64, String)> {
    (0..n)
        .map(|i| {
            let j = (i * 37 + 11) % n;
            (i as i64 + 1, j as i64 % RANGE_TIERS, format!("m{j:03}"))
        })
        .collect()
}

fn seed_members<C: Conn>(c: &mut C, sp: &str, rows: &[(i64, i64, String)], tag: &str) {
    for (i, chunk) in rows.chunks(25).enumerate() {
        let list: Vec<String> = chunk
            .iter()
            .map(|(_, t, e)| format!("{{email: {e}, tier: {t}}}"))
            .collect();
        run(
            c,
            sp,
            &format!(
                "request_id: {tag}-{i}\nstatements:\n  - insert: {{into: members, rows: [{}]}}\n",
                list.join(", ")
            ),
        );
    }
}

fn range_order(row: &(i64, i64, String)) -> (i64, i64) {
    (row.1, row.0)
}

fn range_walk<C: Conn>(
    c: &mut C,
    sp: &str,
    bound: &str,
    desc: bool,
    size: usize,
) -> Vec<(i64, i64, String)> {
    let d = if desc { ", desc: true" } else { "" };
    let head = format!(
        "from: members, where: {bound}, fields: [email, tier, id], order_by: [{{field: tier{d}}}, {{field: id{d}}}]"
    );
    let (rows, _) = walk(
        c,
        sp,
        &head,
        |r| vec![r["tier"].clone(), r["id"].clone()],
        size,
    );
    rows.iter()
        .map(|r| {
            (
                r["id"].as_i64().unwrap(),
                r["tier"].as_i64().unwrap(),
                r["email"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

pub fn range_pages_read_exactly_the_rows_inside_in_id_order<E: Harness>(e: &E) {
    let (mut c, sp) = page_setup(e, "range-pages");
    let rows = range_rows(90);
    seed_members(&mut c, &sp, &rows, "rp");
    type Case = (&'static str, fn(i64) -> bool);
    let cases: [Case; 6] = [
        ("{ge: [tier, 2]}", |t| t >= 2),
        ("{gt: [tier, 2]}", |t| t > 2),
        ("{le: [tier, 3]}", |t| t <= 3),
        ("{lt: [tier, 3]}", |t| t < 3),
        ("{and: [{ge: [tier, 1]}, {lt: [tier, 4]}]}", |t| {
            (1..4).contains(&t)
        }),
        ("{gt: [tier, 40]}", |t| t > 40),
    ];
    for (bound, inside) in &cases {
        for desc in [false, true] {
            let mut want: Vec<(i64, i64, String)> = rows
                .iter()
                .filter(|(_, t, _)| inside(*t))
                .cloned()
                .collect();
            want.sort_by_key(range_order);
            if desc {
                want.reverse();
            }
            for size in [1, 4, 7, 100] {
                let got = range_walk(&mut c, &sp, bound, desc, size);
                assert_eq!(got, want, "{bound} desc={desc} size={size}");
            }
        }
    }
}

pub fn a_range_field_update_advances_the_next_pages_revision<E: Harness>(e: &E) {
    let (mut c, sp) = page_setup(e, "range-writes");
    seed_members(
        &mut c,
        &sp,
        &[(1, 1, "first".into()), (2, 2, "second".into())],
        "rw",
    );
    let head = "from: members, where: {and: [{ge: [tier, 1]}, {le: [tier, 4]}]}, fields: [email, tier, id], order_by: [{field: tier}, {field: id}], limit: 1";
    let first = run(&mut c, &sp, &format!("statements:\n  - page: {{{head}}}\n"));
    let (rows, revision) = page_of(&first, 0);
    assert_eq!(rows[0]["email"], "first");
    let after = json!([rows[0]["tier"], rows[0]["id"]]);
    run(
        &mut c,
        &sp,
        "request_id: rw-mutate\nstatements:\n  - update: {target: members, keys: [{email: first}], set: {tier: 3}}\n",
    );
    let next = run(
        &mut c,
        &sp,
        &format!("statements:\n  - page: {{{head}, after: {after}}}\n"),
    );
    assert!(page_of(&next, 0).1 > revision);
}

pub fn range_pages_refuse_other_columns_and_unindexed_filters<E: Harness>(e: &E) {
    let (mut c, sp) = page_setup(e, "range-refused");
    for (what, page) in [
        (
            "a range on a column that does not order the page",
            "from: members, where: {gt: [email, a]}, fields: [email, tier, id], order_by: [{field: tier}, {field: id}], limit: 5",
        ),
        (
            "a range on the column and another one",
            "from: members, where: {and: [{ge: [tier, 1]}, {gt: [email, a]}]}, fields: [email, tier, id], order_by: [{field: tier}, {field: id}], limit: 5",
        ),
        (
            "a filter on a column without an index",
            "from: jobs, where: {gt: [note, a]}, fields: [id, note], order_by: [{field: note}, {field: id}], limit: 5",
        ),
        (
            "a key field after the range field",
            "from: members, where: {ge: [tier, 1]}, fields: [email, tier, id], order_by: [{field: tier}, {field: email}], limit: 5",
        ),
        (
            "the row id after a key field",
            "from: members, where: {ge: [tier, 1]}, fields: [email, tier, id], order_by: [{field: tier}, {field: email}, {field: id}], limit: 5",
        ),
        (
            "an empty conjunction",
            "from: members, where: {and: []}, fields: [email, tier, id], order_by: [{field: tier}, {field: id}], limit: 5",
        ),
        (
            "an empty conjunction beside a range",
            "from: members, where: {and: [{ge: [tier, 1]}, {and: []}]}, fields: [email, tier, id], order_by: [{field: tier}, {field: id}], limit: 5",
        ),
        (
            "an order no index serves, with no range",
            "from: members, fields: [email, tier], order_by: [{field: tier}, {field: email}], limit: 5",
        ),
        (
            "a range on an unindexed column under an order of an indexed one",
            "from: jobs, where: {gt: [note, a]}, fields: [id, rank], order_by: [{field: rank}], limit: 5",
        ),
    ] {
        let r = try_run(&mut c, &sp, &format!("statements:\n  - page: {{{page}}}\n"));
        assert!(
            matches!(r, Err(Error::Invalid(_)) | Err(Error::UnservableOrder(_))),
            "{what}: {r:?}"
        );
    }
    let r = try_run(
        &mut c,
        &sp,
        "statements:\n  - select: {from: members, where: {gt: [tier, 1]}, fields: [email], limit: 5}\n",
    );
    assert!(
        matches!(r, Err(Error::Invalid(_))),
        "a select keeps the index rule: {r:?}"
    );
}

const VISITS_SCHEMA: &str = r#"
version: 1
tables:
  visits:
    key: [region, person]
    fields:
      region: {type: text}
      person: {type: int}
      score: {type: int, index: true}
"#;

type Visit = (i64, i64);

fn visit_page<C: Conn>(c: &mut C, sp: &str, page: &str, after: &Option<Vec<Value>>) -> Vec<Visit> {
    let after = after
        .as_ref()
        .map(|a| format!(", after: {}", Value::Array(a.clone())))
        .unwrap_or_default();
    let r = run(
        c,
        sp,
        &format!(
            "statements:\n  - page: {{from: visits, fields: [score, id], {page}{after}, limit: 7}}\n"
        ),
    );
    page_of(&r, 0)
        .0
        .iter()
        .map(|r| (r["score"].as_i64().unwrap(), r["id"].as_i64().unwrap()))
        .collect()
}

pub fn range_pages_of_a_composite_key_restart_after_writes<E: Harness>(e: &E) {
    let schema: Schema = from_yaml(VISITS_SCHEMA).unwrap();
    let mut refused = e.connect();
    let refused_sp = space("range-composite-refused");
    refused
        .apply_schema(TENANT, &refused_sp, &schema, None)
        .unwrap();
    for (bound, order) in [
        ("{ge: [score, 0]}", "[{field: score}, {field: region}]"),
        (
            "{ge: [score, 0]}",
            "[{field: score}, {field: region}, {field: person}]",
        ),
        ("{ge: [region, r]}", "[{field: region}]"),
    ] {
        let r = try_run(
            &mut refused,
            &refused_sp,
            &format!(
                "statements:\n  - page: {{from: visits, where: {bound}, fields: [score, id, region, person], order_by: {order}, limit: 7}}\n"
            ),
        );
        assert!(
            matches!(r, Err(Error::UnservableOrder(_))),
            "{order}: {r:?}"
        );
    }
    let orders = [
        "[{field: score, desc: D}]",
        "[{field: score, desc: D}, {field: id, desc: D}]",
    ];
    for (n, (desc, order)) in [false, true]
        .into_iter()
        .flat_map(|d| orders.map(|o| (d, o)))
        .enumerate()
    {
        let mut c = e.connect();
        let sp = space(&format!("range-composite-{n}"));
        c.apply_schema(TENANT, &sp, &schema, None).unwrap();
        let rows: Vec<(i64, Option<i64>, String, i64)> = (0..60)
            .map(|i| {
                let j = (i * 37 + 11) % 60;
                let score = (j % 5 != 0).then_some(j % 3);
                (i + 1, score, format!("r{}", j % 4), j)
            })
            .collect();
        let insert = |rows: &[(Option<i64>, String, i64)]| {
            let rows: Vec<String> = rows
                .iter()
                .map(|(s, r, p)| {
                    let s = s.map_or("null".into(), |s| s.to_string());
                    format!("{{region: {r}, person: {p}, score: {s}}}")
                })
                .collect();
            format!(
                "  - insert: {{into: visits, rows: [{}]}}\n",
                rows.join(", ")
            )
        };
        let seeded: Vec<(Option<i64>, String, i64)> = rows
            .iter()
            .map(|(_, s, r, p)| (*s, r.clone(), *p))
            .collect();
        run(
            &mut c,
            &sp,
            &format!("request_id: seed\nstatements:\n{}", insert(&seeded)),
        );
        let page = format!(
            "where: {{and: [{{ge: [score, 0]}}, {{le: [score, 1]}}]}}, order_by: {}",
            order.replace('D', &desc.to_string())
        );
        let mut inside: Vec<Visit> = rows
            .iter()
            .filter_map(|(id, s, _, _)| Some(((*s)?, *id)))
            .filter(|r| r.0 <= 1)
            .collect();
        inside.sort();
        if desc {
            inside.reverse();
        }
        let first = visit_page(&mut c, &sp, &page, &None);
        assert_eq!(first, inside[..7], "{page}");
        let (gone, emptied, moved) = (inside[6], inside[9], inside[12]);
        let mut doc = String::from("request_id: between\nstatements:\n");
        doc.push_str(&insert(&[
            (Some(0), "r1a".into(), 100),
            (Some(1), "r1a".into(), 101),
            (None, "r1a".into(), 102),
        ]));
        let key = |id: i64| {
            let (_, _, region, person) = rows.iter().find(|row| row.0 == id).unwrap();
            format!("keys: [{{region: {region}, person: {person}}}]")
        };
        doc.push_str(&format!(
            "  - delete: {{target: visits, {}}}\n  - update: {{target: visits, {}, set: {{score: null}}}}\n  - update: {{target: visits, {}, set: {{score: 2}}}}\n",
            key(gone.1),
            key(emptied.1),
            key(moved.1)
        ));
        let inserted = run(&mut c, &sp, &doc);
        let inserted = inserted.results[0].as_array().unwrap();

        let (restarted, _) = walk(
            &mut c,
            &sp,
            &format!("from: visits, fields: [score, id], {page}"),
            |r| vec![r["score"].clone(), r["id"].clone()],
            7,
        );
        let mut expected: Vec<Visit> = inside
            .into_iter()
            .filter(|r| ![gone, emptied, moved].contains(r))
            .chain(
                [0, 1]
                    .into_iter()
                    .zip(inserted.iter().map(|row| row["id"].as_i64().unwrap())),
            )
            .collect();
        expected.sort();
        if desc {
            expected.reverse();
        }
        let actual: Vec<Visit> = restarted
            .iter()
            .map(|r| (r["score"].as_i64().unwrap(), r["id"].as_i64().unwrap()))
            .collect();
        assert_eq!(actual, expected, "{page}");
        let r = try_run(
            &mut c,
            &sp,
            &format!(
                "statements:\n  - page: {{from: visits, fields: [score, id], {page}, after: [null, 1], limit: 7}}\n"
            ),
        );
        assert!(matches!(r, Err(Error::Invalid(_))), "{page}: {r:?}");
    }
}

pub fn a_long_key_and_a_long_indexed_field_fit_one_row<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("long-texts");
    let schema: Schema = from_yaml(
        "version: 1\ntables:\n  notes:\n    key: [name]\n    fields:\n      name: {type: text}\n      label: {type: text, index: true}\n",
    )
    .unwrap();
    c.apply_schema(TENANT, &sp, &schema, None).unwrap();
    let mut seed = 7u64;
    let mut long = |lead: &str| -> String {
        let noise = (0..2400).map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            char::from(b'0' + (seed % 75) as u8)
        });
        lead.chars()
            .chain(noise.map(|c| if c == '\\' { '_' } else { c }))
            .collect()
    };
    let label = long("b");
    let names = [long("n1"), long("n2"), long("n3")];
    for (i, name) in names.iter().enumerate() {
        let row = json!([{"name": name, "label": label}]);
        run(
            &mut c,
            &sp,
            &format!(
                "request_id: long-{i}\nstatements:\n  - insert: {{into: notes, rows: {row}}}\n"
            ),
        );
    }
    let (rows, _) = walk(
        &mut c,
        &sp,
        "from: notes, where: {ge: [label, b]}, fields: [name, label, id], order_by: [{field: label}]",
        |r| vec![r["label"].clone(), r["id"].clone()],
        2,
    );
    let got: Vec<&str> = rows.iter().map(|r| r["name"].as_str().unwrap()).collect();
    assert_eq!(got, names);
}

pub fn a_range_on_the_first_key_field_pages_in_key_order<E: Harness>(e: &E) {
    let mut c = e.connect();
    let sp = space("range-first-key-field");
    let schema: Schema = from_yaml(VISITS_SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &schema, None).unwrap();
    let rows: Vec<String> = (0..40)
        .map(|i| (i * 17 + 5) % 40)
        .map(|p| format!("{{region: r{}, person: {p}, score: 1}}", p % 4))
        .collect();
    run(
        &mut c,
        &sp,
        &format!(
            "request_id: seed\nstatements:\n  - insert: {{into: visits, rows: [{}]}}\n",
            rows.join(", ")
        ),
    );
    let mut want: Vec<(String, i64)> = (0..40)
        .filter(|p| p % 4 >= 2)
        .map(|p| (format!("r{}", p % 4), p))
        .collect();
    want.sort();
    for desc in [false, true] {
        let (rows, _) = walk(
            &mut c,
            &sp,
            &format!(
                "from: visits, where: {{ge: [region, r2]}}, fields: [region, person], order_by: [{{field: region, desc: {desc}}}, {{field: person, desc: {desc}}}]"
            ),
            |r| vec![r["region"].clone(), r["person"].clone()],
            3,
        );
        let got: Vec<(String, i64)> = rows
            .iter()
            .map(|r| {
                (
                    r["region"].as_str().unwrap().to_owned(),
                    r["person"].as_i64().unwrap(),
                )
            })
            .collect();
        assert_eq!(got, want, "desc={desc}");
        want.reverse();
    }
    let r = try_run(
        &mut c,
        &sp,
        "statements:\n  - page: {from: visits, where: {ge: [region, r2]}, fields: [region, person, id], order_by: [{field: region}], limit: 3}\n",
    );
    assert!(
        matches!(r, Err(Error::UnservableOrder(_))),
        "the first key field alone: {r:?}"
    );
}

pub fn a_range_on_the_row_id_pages_in_id_order<E: Harness>(e: &E) {
    let (mut c, sp) = page_setup(e, "range-id");
    let emails = ["d", "b", "a", "c"];
    let rows: Vec<String> = emails
        .iter()
        .map(|email| format!("{{email: {email}, tier: 1}}"))
        .collect();
    run(
        &mut c,
        &sp,
        &format!(
            "request_id: seed\nstatements:\n  - insert: {{into: members, rows: [{}]}}\n",
            rows.join(", ")
        ),
    );
    let (public, _) = walk(
        &mut c,
        &sp,
        "from: members, fields: [email, id], order_by: [{field: id}]",
        |r| vec![r["id"].clone()],
        10,
    );
    assert_eq!(public.len(), emails.len());
    let start = &public[1]["id"];
    for desc in [false, true] {
        let (got, _) = walk(
            &mut c,
            &sp,
            &format!(
                "from: members, where: {{ge: [id, {start}]}}, fields: [email, id], order_by: [{{field: id, desc: {desc}}}]"
            ),
            |r| vec![r["id"].clone()],
            2,
        );
        let mut want = public[1..].to_vec();
        if desc {
            want.reverse();
        }
        assert_eq!(got, want, "desc={desc}");
    }
    let r = run(
        &mut c,
        &sp,
        "statements:\n  - page: {from: members, where: {and: [{eq: [email, a]}, {gt: [tier, 0]}]}, fields: [email], order_by: [{field: email}], limit: 10}\n",
    );
    let (rows, _) = page_of(&r, 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["email"], "a");
    let refused = try_run(
        &mut c,
        &sp,
        "statements:\n  - page: {from: members, where: {ge: [id, 0]}, fields: [email, tier, id], order_by: [{field: tier}], limit: 5}\n",
    );
    assert!(
        matches!(refused, Err(Error::Invalid(_))),
        "a range on id does not serve an order by tier: {refused:?}"
    );
}
