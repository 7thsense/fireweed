use std::sync::Arc;

use fireweed_dsl::{
    Error, Executor, ListItem, Program, Schema, Scope, Statement, StatementResult, from_yaml,
};
use serde_json::{Value, json};

use crate::scope::{doc, new_space, open, options};
use crate::{TENANT, space};

pub fn program(statement: Value) -> Program {
    let program = json!({"statements": [statement]});
    serde_json::from_value(program.clone()).unwrap_or_else(|e| panic!("{e}\n{program}"))
}

pub async fn run(s: &mut dyn Scope, statement: Value) -> Value {
    let p = program(statement);
    let r = s.execute(&p).await.unwrap_or_else(|e| panic!("{e}\n{p:?}"));
    assert_eq!(r.rejected, None);
    r.statement_result(&p, 0).unwrap();
    r.results[0].clone()
}

pub async fn commit(s: Box<dyn Scope>) {
    s.commit(json!(1)).await.unwrap();
}

pub async fn lock(s: &mut dyn Scope, limit: u32) -> Vec<(String, String)> {
    let taken = run(s, json!({"lock": {"from": "work", "limit": limit}})).await;
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    let taken = taken.as_array().unwrap().iter();
    taken
        .map(|it| (text(&it["key"]), text(&it["handle"])))
        .collect()
}

pub fn changed(answer: &Value) -> Vec<bool> {
    let items = answer.as_array().unwrap().iter();
    items.map(|it| it["changed"].as_bool().unwrap()).collect()
}

pub async fn add(e: &dyn Executor, sp: &str, keys: &[&str]) {
    let rows = keys.iter().enumerate().map(|(i, key)| {
        json!({
            "key": key,
            "due": format!("2020-01-01T00:{:02}:{:02}Z", i / 60, i % 60),
            "campaign": "c1", "step": 0, "body": {"n": i},
        })
    });
    let rows: Vec<Value> = rows.collect();
    let mut s = open(e, sp, &options(&format!("add/{}", keys[0]))).await;
    run(&mut *s, json!({"insert": {"into": "work", "rows": rows}})).await;
    commit(s).await;
}

pub async fn item(e: &dyn Executor, sp: &str, key: &str) -> Value {
    let p = program(json!({"select": {
        "from": "work", "where": {"eq": ["key", key]}, "limit": 1,
        "fields": ["state", "due_at", "attempts", "version", "lease_owner", "step", "email",
            "awaits", "score", "body"],
    }}));
    let r = e.execute(TENANT, sp, &p).await.unwrap();
    r.results[0].get(0).cloned().unwrap_or(Value::Null)
}

pub async fn all(e: Arc<dyn Executor>) {
    let e = &*e;
    a_lock_takes_due_items_and_stores_nothing(e).await;
    a_lock_can_look_ahead_and_filter(e).await;
    a_mark_leases_each_item_with_its_own_values(e).await;
    held_items_are_put_off_and_settled(e).await;
    items_nobody_holds_are_settled_by_key(e).await;
    rows_are_changed_by_key(e).await;
    lists_patch_array_elements_by_index(e).await;
    a_change_respects_a_lease(e).await;
    a_handle_ends_with_its_scope(e).await;
    a_list_that_makes_no_sense_is_refused(e).await;
    a_row_is_named_once_however_its_key_is_written(e).await;
    a_program_takes_a_long_list(e).await;
}

async fn a_row_is_named_once_however_its_key_is_written(e: &dyn Executor) {
    let sp = space("float-key");
    let schema: Schema = from_yaml(
        "version: 1\ntables:\n  prices:\n    key: [price]\n    fields:\n      \
         price: {type: float}\n      n: {type: int}\n",
    )
    .unwrap();
    e.apply_schema(TENANT, &sp, &schema, None).await.unwrap();
    let row = |price: &Value| json!({"price": price, "n": 0});
    let insert = |rows: Value| json!({"insert": {"into": "prices", "rows": rows}});
    let change = |items: Value| json!({"change": {"target": "prices", "set": {"n": {"param": "n"}}, "items": items}});
    let to = |price: &Value, n: i64| json!({"key": {"price": price}, "params": {"n": n}});
    let twice = [
        (json!(1), json!(1.0)),
        (json!(0.0), json!(-0.0)),
        (
            json!(9_007_199_254_740_993_i64),
            json!(9_007_199_254_740_992.0),
        ),
    ];
    let mut s = open(e, &sp, &options("m/1")).await;
    let rows: Vec<Value> = twice.iter().map(|(a, _)| row(a)).collect();
    run(&mut *s, insert(json!(rows))).await;
    commit(s).await;
    for (i, (a, b)) in twice.iter().enumerate() {
        for (what, bad) in [
            ("list", change(json!([to(a, 1), to(b, 2)]))),
            ("insert", insert(json!([row(a), row(b)]))),
        ] {
            let mut s = open(e, &sp, &options(&format!("{what}/{i}"))).await;
            let err = s.execute(&program(bad.clone())).await.unwrap_err();
            assert!(
                matches!(&err, Error::Invalid(m) if m.contains("twice")),
                "{bad}: {err}"
            );
        }
    }
    let mut s = open(e, &sp, &options("m/2")).await;
    let items: Vec<Value> = twice.iter().map(|(_, b)| to(b, 3)).collect();
    let answer = run(&mut *s, change(json!(items))).await;
    assert_eq!(changed(&answer), [true, true, true]);
    s.rollback().await.unwrap();
}

async fn a_lock_takes_due_items_and_stores_nothing(e: &dyn Executor) {
    let sp = new_space(e, "lock-none").await;
    add(e, &sp, &["a", "b", "c"]).await;
    let before = item(e, &sp, "a").await;
    for end in ["commit", "rollback", "drop"] {
        let mut s = open(e, &sp, &options(end)).await;
        let first = run(&mut *s, json!({"lock": {"from": "work", "limit": 2}})).await;
        assert_eq!(first[0]["key"], "a");
        assert_eq!(first[0]["body"], json!({"n": 0}));
        assert_eq!(first[0]["campaign"], "c1");
        assert_eq!(first[1]["key"], "b");
        let more = lock(&mut *s, 5).await;
        assert_eq!(more.len(), 1, "a scope does not get an item twice");
        assert_eq!(more[0].0, "c");
        match end {
            "commit" => commit(s).await,
            "rollback" => s.rollback().await.unwrap(),
            _ => drop(s),
        }
        assert_eq!(item(e, &sp, "a").await, before, "{end}");
    }
    let mut s = open(e, &sp, &options("next")).await;
    assert_eq!(lock(&mut *s, 5).await.len(), 3, "all of them are still due");
    s.rollback().await.unwrap();

    let mut s = open(e, &sp, &options("paused")).await;
    run(&mut *s, json!({"pause": {"queue": "work"}})).await;
    assert_eq!(lock(&mut *s, 5).await, []);
    s.rollback().await.unwrap();
}

async fn a_lock_can_look_ahead_and_filter(e: &dyn Executor) {
    let sp = new_space(e, "lock-ahead").await;
    let mut s = open(e, &sp, &options("m/1")).await;
    let rows = json!([
        {"key": "later", "due": "2090-01-01T00:00:00Z", "campaign": "c1"},
        {"key": "last", "due": "2090-01-03T00:00:00Z", "campaign": "c1"},
        {"key": "other", "due": "2020-01-01T00:00:00Z", "campaign": "c2"},
    ]);
    run(&mut *s, json!({"insert": {"into": "work", "rows": rows}})).await;
    let mine = json!({"eq": ["campaign", "c1"]});
    let now = run(
        &mut *s,
        json!({"lock": {"from": "work", "limit": 5, "where": mine}}),
    )
    .await;
    assert_eq!(now, json!([]));
    let ahead = run(
        &mut *s,
        json!({"lock": {"from": "work", "limit": 5, "where": mine,
            "eligible_at": "2090-01-02T00:00:00Z"}}),
    )
    .await;
    assert_eq!(ahead.as_array().unwrap().len(), 1);
    assert_eq!(ahead[0]["key"], "later");
    s.rollback().await.unwrap();
}

async fn a_mark_leases_each_item_with_its_own_values(e: &dyn Executor) {
    let sp = new_space(e, "mark").await;
    add(e, &sp, &["a", "b", "c"]).await;
    let mut s = open(e, &sp, &options("m/1")).await;
    let taken = lock(&mut *s, 3).await;
    let values = [(0, 1, "x"), (7, 2, "y"), (0, 3, "z")];
    let items: Vec<Value> = taken
        .iter()
        .zip(values)
        .map(|((_, handle), (at, attempt, mail))| {
            json!({"handle": handle, "params": {
                "at": at, "attempt": attempt, "mail": mail, "tags": [mail, "sent"], "share": 0.5,
            }})
        })
        .collect();
    let marked = run(
        &mut *s,
        json!({"mark": {
            "queue": "work", "items": items, "lease": "60s", "worker": "w1",
            "where": {"eq": ["step", {"param": "at"}]},
            "set": {"step": {"param": "attempt"}, "email": {"param": "mail"},
                "awaits": {"param": "tags"}, "score": {"param": "share"}},
            "body": [{"set": "/attempt", "value": {"param": "attempt"}}],
        }}),
    )
    .await;
    assert_eq!(changed(&marked), [true, false, true]);
    assert_eq!(marked[1], json!({"changed": false}));
    commit(s).await;

    let a = item(e, &sp, "a").await;
    assert_eq!(
        (&a["state"], &a["lease_owner"]),
        (&json!("leased"), &json!("w1"))
    );
    assert_eq!((&a["step"], &a["email"]), (&json!(1), &json!("x")));
    assert_eq!(
        (&a["awaits"], &a["score"]),
        (&json!(["sent", "x"]), &json!(0.5))
    );
    assert_eq!(a["body"], json!({"n": 0, "attempt": 1}));
    assert_eq!(a["version"], marked[0]["version"]);
    assert_eq!(a["attempts"], 0, "only an ordinary claim counts a try");
    assert_eq!(item(e, &sp, "c").await["step"], 3);
    assert_eq!(item(e, &sp, "b").await["state"], "pending");

    let waiting = program(json!({"select": {"from": "work",
        "where": {"contains": ["awaits", "z"]}, "fields": ["key"], "limit": 5}}));
    let found = e.execute(TENANT, &sp, &waiting).await.unwrap();
    assert_eq!(found.results[0], json!([{"key": "c"}]));

    let mut s = open(e, &sp, &options("m/2")).await;
    let left: Vec<String> = lock(&mut *s, 5).await.into_iter().map(|t| t.0).collect();
    assert_eq!(left, ["b"], "nobody else gets a marked item");
    s.rollback().await.unwrap();

    let settle = program(json!({"settle": {"queue": "work", "outcome": "complete",
        "items": [{"id": marked[0]["id"], "token": marked[0]["token"]}]}}));
    let r = e.execute(TENANT, &sp, &settle).await.unwrap();
    assert_eq!(
        r.results[0][0]["status"], "ok",
        "the lease of a mark is a lease"
    );
}

async fn held_items_are_put_off_and_settled(e: &dyn Executor) {
    let sp = new_space(e, "defer").await;
    add(e, &sp, &["a", "b", "c", "d", "e"]).await;
    let mut s = open(e, &sp, &options("m/1")).await;
    let taken = lock(&mut *s, 5).await;
    let with = |n: usize, params: Value| json!({"handle": taken[n].1, "params": params});
    let put_off = run(
        &mut *s,
        json!({"defer": {
            "queue": "work", "due": {"param": "at"}, "set": {"step": 4},
            "items": [with(1, json!({"at": "2090-01-02T00:00:00+02:00"})),
                with(0, json!({"at": "2090-01-01T00:00:00Z"})),
                with(2, json!({"at": null}))],
        }}),
    )
    .await;
    assert_eq!(
        changed(&put_off),
        [true, true, false],
        "an item without a time stays as it is"
    );
    let settled = run(
        &mut *s,
        json!({"finish": {
            "queue": "work", "outcome": {"param": "how"}, "set": {"email": {"param": "why"}},
            "items": [with(3, json!({"how": "complete", "why": "accepted"})),
                with(4, json!({"how": "fail", "why": "stopped"}))],
        }}),
    )
    .await;
    assert_eq!(changed(&settled), [true, true]);
    let again = run(
        &mut *s,
        json!({"finish": {"queue": "work", "outcome": "fail",
            "items": [with(3, json!({})), with(2, json!({}))]}}),
    )
    .await;
    assert_eq!(
        changed(&again),
        [false, true],
        "a settled item is settled once"
    );
    commit(s).await;

    let get = async |key: &str, field: &str| item(e, &sp, key).await[field].clone();
    assert!(
        get("a", "due_at")
            .await
            .as_str()
            .unwrap()
            .starts_with("2090-01-01T00:00:00")
    );
    assert!(
        get("b", "due_at")
            .await
            .as_str()
            .unwrap()
            .starts_with("2090-01-01T22:00:00")
    );
    assert_eq!(get("b", "step").await, 4);
    let mut states = vec![];
    for key in ["a", "b", "c", "d", "e"] {
        states.push(get(key, "state").await);
    }
    assert_eq!(
        states,
        ["pending", "pending", "failed", "complete", "failed"]
    );
    assert_eq!(get("e", "email").await, "stopped");
}

async fn items_nobody_holds_are_settled_by_key(e: &dyn Executor) {
    let sp = new_space(e, "finish").await;
    add(e, &sp, &["a", "b", "c"]).await;
    let mut s = open(e, &sp, &options("m/1")).await;
    let taken = lock(&mut *s, 1).await;
    run(
        &mut *s,
        json!({"mark": {"queue": "work", "lease": "1h", "worker": "w",
            "items": [{"handle": taken[0].1}], "set": {"step": 2}}}),
    )
    .await;
    commit(s).await;

    let late = |attempt: i64| {
        let one = |key: &str, attempt: i64| json!({"key": key, "params": {"attempt": attempt}});
        json!({"finish": {
            "queue": "work", "outcome": "complete",
            "where": {"eq": ["step", {"param": "attempt"}]},
            "items": [one("b", 0), one("a", attempt), one("nobody", 0)],
        }})
    };
    let mut s = open(e, &sp, &options("m/2")).await;
    let first = run(&mut *s, late(1)).await;
    assert_eq!(changed(&first), [true, false, false]);
    commit(s).await;
    assert_eq!(item(e, &sp, "a").await["state"], "leased");
    assert_eq!(item(e, &sp, "b").await["state"], "complete");

    let mut s = open(e, &sp, &options("m/3")).await;
    let second = run(&mut *s, late(2)).await;
    assert_eq!(
        changed(&second),
        [false, true, false],
        "the attempt decides, not the lease"
    );
    commit(s).await;
    let a = item(e, &sp, "a").await;
    assert_eq!(
        (&a["state"], &a["lease_owner"]),
        (&json!("complete"), &Value::Null)
    );
}

async fn rows_are_changed_by_key(e: &dyn Executor) {
    let sp = new_space(e, "change").await;
    let slot = |contact: &str, count: i64| json!({"contact": contact, "hour": "2026-12-25T10:00:00Z", "count": count});
    let mut s = open(e, &sp, &options("m/1")).await;
    let rows = json!([slot("x", 1), slot("y", 5)]);
    run(&mut *s, json!({"insert": {"into": "slots", "rows": rows}})).await;
    let supp = json!([{"address": "x@example.com", "reasons": ["bounce"]}]);
    run(&mut *s, json!({"insert": {"into": "supp", "rows": supp}})).await;
    commit(s).await;

    let at = |contact: &str, count: i64| {
        json!({"key": {"contact": contact, "hour": "2026-12-25T11:00:00+01:00"},
            "params": {"count": count}})
    };
    let mut s = open(e, &sp, &options("m/2")).await;
    let answer = run(
        &mut *s,
        json!({"change": {"target": "slots", "set": {"count": {"param": "count"}},
            "items": [at("z", 1), at("y", 4), at("x", 2)]}}),
    )
    .await;
    assert_eq!(
        changed(&answer),
        [false, false, true],
        "no such row, a count that would shrink, and one that fits"
    );
    let add_only = json!({"change": {"target": "supp", "set": {"reasons": {"param": "all"}},
        "items": [{"key": {"address": "x@example.com"}, "params": {"all": ["stop"]}}]}});
    assert_eq!(changed(&run(&mut *s, add_only).await), [false]);
    commit(s).await;

    let counts = program(
        json!({"select": {"from": "slots", "fields": ["contact", "count"],
        "where": {"in": ["contact", ["x", "y", "z"]]}, "order_by": [{"field": "contact"}],
        "limit": 5}}),
    );
    let r = e.execute(TENANT, &sp, &counts).await.unwrap();
    assert_eq!(
        r.results[0],
        json!([{"contact": "x", "count": 2}, {"contact": "y", "count": 5}])
    );
}

async fn lists_patch_array_elements_by_index(e: &dyn Executor) {
    let sp = new_space(e, "change-array").await;
    let row = |key: &str, items: Value| json!({"key": key, "body": {"items": items}});
    let rows = json!([
        row("a", json!(["x", ["y"]])),
        row("b", json!(["x"])),
        row("c", json!(["other", "z"])),
    ]);
    let mut s = open(e, &sp, &options("m/1")).await;
    run(&mut *s, json!({"insert": {"into": "work", "rows": rows}})).await;
    let one = |key: &str| json!({"key": key, "params": {"v": format!("new-{key}")}});
    let answer = run(
        &mut *s,
        json!({"change": {"target": "work",
            "where": {"eq": [{"path": "/items/0", "type": "text"}, "x"]},
            "body": [
                {"append": "/items/1", "value": {"param": "v"}},
                {"set": "/items/9", "value": {"param": "v"}},
                {"remove": "/items/0"},
            ],
            "items": [one("a"), one("b"), one("c")]}}),
    )
    .await;
    assert_eq!(changed(&answer), [true, true, false]);
    commit(s).await;
    for (key, items) in [
        ("a", json!([["y", "new-a"], "new-a"])),
        ("b", json!([["new-b"], "new-b"])),
        ("c", json!(["other", "z"])),
    ] {
        assert_eq!(item(e, &sp, key).await["body"], json!({"items": items}));
    }

    let mut s = open(e, &sp, &options("m/2")).await;
    let invalid = program(json!({"change": {"target": "work", "items": [{"key": "a"}],
        "body": [{"set": "/items/01", "value": 1}]}}));
    let err = s.execute(&invalid).await.unwrap_err();
    assert!(matches!(err, Error::Invalid(_)), "{err:?}");
}

async fn a_change_respects_a_lease(e: &dyn Executor) {
    let sp = new_space(e, "change-lease").await;
    add(e, &sp, &["a", "b"]).await;
    let mut s = open(e, &sp, &options("m/1")).await;
    let taken = lock(&mut *s, 1).await;
    let mark = json!({"mark": {"queue": "work", "lease": "1h", "worker": "w",
        "items": [{"handle": taken[0].1}]}});
    run(&mut *s, mark).await;
    commit(s).await;

    let to = |leased: &str| {
        let one = |key: &str, at: Value| json!({"key": key, "params": {"at": at}});
        json!({"change": {"target": "work", "leased": leased,
            "set": {"due_at": {"param": "at"}},
            "body": [{"set": "/moved", "value": true}],
            "items": [one("a", json!("2091-01-01T00:00:00Z")),
                one("b", json!("2091-01-01T00:00:00Z"))]}})
    };
    let mut s = open(e, &sp, &options("m/2")).await;
    assert_eq!(changed(&run(&mut *s, to("skip")).await), [false, true]);
    assert_eq!(changed(&run(&mut *s, to("break")).await), [true, true]);
    commit(s).await;
    let a = item(e, &sp, "a").await;
    assert_eq!(
        (&a["state"], &a["lease_owner"]),
        (&json!("pending"), &Value::Null)
    );
    assert!(
        a["due_at"]
            .as_str()
            .unwrap()
            .starts_with("2091-01-01T00:00:00")
    );
    assert_eq!(a["body"], json!({"n": 0, "moved": true}));

    let keep = json!({"change": {"target": "work", "leased": "preserve", "set": {"step": 9},
        "items": [{"key": "a"}]}});
    let mut s = open(e, &sp, &options("m/3")).await;
    assert_eq!(changed(&run(&mut *s, keep).await), [true]);
    commit(s).await;
    assert_eq!(item(e, &sp, "a").await["step"], 9);
}

async fn a_handle_ends_with_its_scope(e: &dyn Executor) {
    let sp = new_space(e, "handle").await;
    add(e, &sp, &["a"]).await;
    let mut s = open(e, &sp, &options("m/1")).await;
    let old = lock(&mut *s, 1).await[0].1.clone();
    s.rollback().await.unwrap();
    let mut s = open(e, &sp, &options("m/1")).await;
    let new = lock(&mut *s, 1).await[0].1.clone();
    assert_ne!(old, new);
    let mark = |handle: &str| {
        program(
            json!({"mark": {"queue": "work", "lease": "1h", "worker": "w",
            "items": [{"handle": handle}]}}),
        )
    };
    let err = s.execute(&mark(&old)).await.unwrap_err();
    assert!(matches!(err, Error::NotInScope(_)), "{err}");
    assert_eq!(
        s.execute(&mark(&new)).await.unwrap_err(),
        Error::ScopeEnded,
        "the scope that gave the handle has ended"
    );
    assert_eq!(item(e, &sp, "a").await["state"], "pending");
}

async fn a_list_that_makes_no_sense_is_refused(e: &dyn Executor) {
    let sp = new_space(e, "refuse").await;
    add(e, &sp, &["a"]).await;
    let missing = json!({"exists": {"in": "supp", "match": {"address": {"field": "email"}}}});
    for (i, bad) in [
        json!({"finish": {"queue": "work", "outcome": "complete", "items": []}}),
        json!({"finish": {"queue": "work", "outcome": "retry", "items": [{"key": "a"}]}}),
        json!({"finish": {"queue": "work", "outcome": "fail",
            "items": [{"key": "a"}, {"key": "a"}]}}),
        json!({"finish": {"queue": "work", "outcome": "fail", "items": [{}]}}),
        json!({"finish": {"queue": "work", "outcome": "fail", "items": [{"key": "a"}],
            "where": missing}}),
        json!({"mark": {"queue": "work", "lease": "1m", "worker": "w", "items": [{"key": "a"}]}}),
        json!({"defer": {"queue": "work", "due": {"now": {}}, "items": [{"key": "a"}]}}),
        json!({"change": {"target": "work", "items": [{"key": "a"}]}}),
        json!({"change": {"target": "supp", "set": {"address": "y"},
            "items": [{"key": {"address": "x"}}]}}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut s = open(e, &sp, &options(&format!("m/{i}"))).await;
        let err = s.execute(&program(bad.clone())).await.unwrap_err();
        assert!(matches!(err, Error::Invalid(_)), "{bad}: {err}");
    }
    for alone in [
        "statements:\n  - lock: {from: work, limit: 1}\n",
        "statements:\n  - finish: {queue: work, outcome: fail, items: [{key: a}]}\n",
    ] {
        let err = e.execute(TENANT, &sp, &doc(alone)).await.unwrap_err();
        assert!(
            matches!(&err, Error::Invalid(m) if m.contains("scope")),
            "{err}"
        );
    }
    assert_eq!(item(e, &sp, "a").await["state"], "pending");
}

async fn a_program_takes_a_long_list(e: &dyn Executor) {
    let sp = new_space(e, "long").await;
    let keys: Vec<String> = (0..1000).map(|n| format!("k{n:04}")).collect();
    add(e, &sp, &keys.iter().map(String::as_str).collect::<Vec<_>>()).await;
    let mut s = open(e, &sp, &options("m/1")).await;
    let taken = lock(&mut *s, 1000).await;
    assert_eq!(
        taken.iter().map(|t| &t.0).collect::<Vec<_>>(),
        keys.iter().collect::<Vec<_>>()
    );
    let items = taken.iter().enumerate();
    let items = items.map(|(n, (_, handle))| ListItem::by_handle(handle).with("n", n));
    let mark = Program {
        request_id: None,
        issued_at: None,
        durability: None,
        params: Default::default(),
        statements: vec![Statement::Mark(fireweed_dsl::Mark {
            queue: "work".into(),
            items: items.collect(),
            lease: fireweed_dsl::Duration(60_000),
            worker: "w".into(),
            filter: None,
            set: [("step".to_owned(), json!({"param": "n"}))].into(),
            body: vec![],
        })],
    };
    let r = s.execute(&mark).await.unwrap();
    let StatementResult::ListItems(marked) = r.statement_result(&mark, 0).unwrap() else {
        panic!("a list answers per item");
    };
    assert!(marked.iter().all(|it| it.changed && it.token.is_some()));
    let by_key: Vec<Value> = keys.iter().rev().map(|k| json!({"key": k})).collect();
    let done = run(
        &mut *s,
        json!({"finish": {"queue": "work", "outcome": "complete", "items": by_key}}),
    )
    .await;
    assert_eq!(changed(&done), vec![true; 1000]);
    commit(s).await;
    assert_eq!(item(e, &sp, "k0999").await["step"], 999);
}
