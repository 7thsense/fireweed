use std::sync::Arc;
use std::time::{Duration, Instant};

use fireweed_dsl::{
    Durability, Error, Executor, Opened, Program, RejectReason, Response, Retired, Schema, Scope,
    ScopeLimits, ScopeOptions, ScopeSupport, Status, from_yaml,
};
use serde_json::{Value, json};

use crate::cases::NO_COUNTER_SCHEMA;
use crate::lists::{add, changed, item, run};
use crate::{SCHEMA, TENANT, space};

type Store = Arc<dyn Executor>;

pub fn doc(text: &str) -> Program {
    from_yaml(text).unwrap_or_else(|e| panic!("{e}\n{text}"))
}

pub fn options(request_id: &str) -> ScopeOptions {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let at = fireweed_dsl::time::format(t.as_micros() as i64);
    ScopeOptions::new(request_id, at, "digest-1")
}

pub fn insert(key: &str) -> Program {
    doc(&format!(
        "statements:\n  - insert: {{into: work, rows: [{{key: {key}}}]}}\n"
    ))
}

pub async fn new_space(e: &dyn Executor, tag: &str) -> String {
    let sp = space(tag);
    let schema: Schema = from_yaml(SCHEMA).unwrap();
    e.apply_schema(TENANT, &sp, &schema, None).await.unwrap();
    sp
}

pub async fn open(e: &dyn Executor, sp: &str, o: &ScopeOptions) -> Box<dyn Scope> {
    match e.open_scope(TENANT, sp, o).await.unwrap() {
        Opened::Fresh(s) => s,
        stored => panic!("the number is new, but it answered {stored:?}"),
    }
}

pub async fn keys(e: &dyn Executor, sp: &str) -> Vec<String> {
    let p = doc(
        "statements:\n  - page: {from: work, fields: [id, key], order_by: [{field: id}], limit: 100}\n",
    );
    let r = e.execute(TENANT, sp, &p).await.unwrap();
    r.results[0]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["key"].as_str().unwrap().to_owned())
        .collect()
}

async fn suppressed(e: &dyn Executor, sp: &str) -> Value {
    let p = doc(
        "statements:\n  - page: {from: supp, fields: [address], order_by: [{field: address}], limit: 10}\n",
    );
    e.execute(TENANT, sp, &p).await.unwrap().results[0].clone()
}

fn suppress(address: &str) -> Program {
    doc(&format!(
        "statements:\n  - insert: {{into: supp, rows: [{{address: {address}}}]}}\n"
    ))
}

pub async fn all(e: Store) {
    assert_ne!(e.scope_support(), ScopeSupport::None);
    programs_are_stored_together(&e).await;
    a_scope_writes_a_table_without_a_counter(&e).await;
    a_scope_that_does_not_commit_stores_nothing(&e).await;
    the_same_number_gets_the_stored_answer(&e).await;
    the_same_number_waits_for_the_first_scope(&e).await;
    a_scope_refuses_what_it_cannot_take(&e).await;
    an_idle_scope_is_rolled_back(&e).await;
    a_commit_dropped_part_way_is_settled_by_opening_again(&e).await;
}

pub async fn a_statement_timeout_rolls_back_the_scope(e: &dyn Executor) {
    let sp = new_space(e, "scope-statement-timeout").await;
    let rows: Vec<_> = (0..1_000)
        .map(|i| {
            let awaits: Vec<_> = (0..400).map(|n| format!("job-{i}-{n}")).collect();
            json!({"key": format!("message-{i}"), "awaits": awaits})
        })
        .collect();
    let write: Program =
        serde_json::from_value(json!({"statements": [{"insert": {"into": "work", "rows": rows}}]}))
            .unwrap();
    let mut o = options("large-insert");
    o.limits.statement = Duration::from_millis(100);
    o.limits.idle = Duration::from_secs(30);
    let mut scope = open(e, &sp, &o).await;
    let err = scope.execute(&write).await.unwrap_err();
    assert_eq!(err.code(), "unavailable");
    assert!(
        err.is_retryable() && !err.to_string().contains("Database is busy"),
        "{err}"
    );
    assert!(keys(e, &sp).await.is_empty());

    let mut next = open(e, &sp, &options("next")).await;
    next.execute(&insert("next")).await.unwrap();
    next.commit(json!(1)).await.unwrap();
    assert_eq!(keys(e, &sp).await, ["next"]);
}

async fn a_commit_dropped_part_way_is_settled_by_opening_again(e: &Store) {
    let sp = new_space(e, "scope-drop").await;
    add(&**e, &sp, &["tally"]).await;
    let count = doc(
        "statements:\n  - update: {target: work, keys: [tally], set: {step: {add: [{field: step}, 1]}}, expect: {min: 1}}\n",
    );
    let mut expected = vec!["tally".to_owned()];
    for wait in [0, 0, 1, 2, 5, 10] {
        let mut o = options(&format!("m/{}", expected.len()));
        o.limits.lock_wait = Duration::from_secs(20);
        let mut s = open(e, &sp, &o).await;
        s.execute(&insert(&o.request_id)).await.unwrap();
        let counted = s.execute(&count).await.unwrap();
        assert_eq!(counted.status, Status::Committed, "{counted:?}");
        let commit = s.commit(json!("first"));
        let _ = tokio::time::timeout(Duration::from_millis(wait), commit).await;
        let answer = match e.open_scope(TENANT, &sp, &o).await.unwrap() {
            Opened::Stored { answer, .. } => {
                assert_eq!(answer, json!("first"));
                answer
            }
            Opened::Fresh(mut s) => {
                s.execute(&insert(&o.request_id)).await.unwrap();
                let counted = s.execute(&count).await.unwrap();
                assert_eq!(counted.status, Status::Committed, "{counted:?}");
                s.commit(json!("second")).await.unwrap();
                json!("second")
            }
        };
        match e.open_scope(TENANT, &sp, &o).await.unwrap() {
            Opened::Stored { answer: a, .. } => assert_eq!(a, answer),
            Opened::Fresh(_) => panic!("a stored scope would run again"),
        }
        let other = ScopeOptions {
            digest: "digest-2".into(),
            ..o.clone()
        };
        assert_eq!(
            e.open_scope(TENANT, &sp, &other).await.unwrap_err(),
            Error::RequestIdConflict
        );
        assert_eq!(
            item(&**e, &sp, "tally").await["step"],
            expected.len(),
            "the work of {} is there exactly once",
            o.request_id
        );
        expected.push(o.request_id);
    }
    assert_eq!(keys(e, &sp).await, expected);
}

async fn programs_are_stored_together(e: &Store) {
    let sp = new_space(e, "scope-all").await;
    let before = suppressed(e, &sp).await;
    let mut s = open(e, &sp, &options("m/1")).await;
    for p in [insert("a"), suppress("x@example.com"), insert("b")] {
        let r = s.execute(&p).await.unwrap();
        assert_eq!(r.status, Status::Committed, "{r:?}");
    }
    let r = s
        .execute(&doc(
            "statements:\n  - claim: {from: work, limit: 10, lease: 60s, worker: w}\n",
        ))
        .await
        .unwrap();
    assert_eq!(
        r.results[0].as_array().unwrap().len(),
        2,
        "a program sees what the scope wrote before it"
    );
    s.commit(json!({"marked": 2})).await.unwrap();
    assert_eq!(keys(e, &sp).await, ["a", "b"]);
    let after = suppressed(e, &sp).await;
    assert_eq!(after["rows"], json!([{"address": "x@example.com"}]));
    assert_ne!(
        before["revision"], after["revision"],
        "a reader of pages sees that the table has changed"
    );
}

async fn a_scope_writes_a_table_without_a_counter(e: &Store) {
    let sp = space("scope-no-counter");
    let schema: Schema = from_yaml(NO_COUNTER_SCHEMA).unwrap();
    e.apply_schema(TENANT, &sp, &schema, None).await.unwrap();
    let members = doc(
        "statements:\n  - page: {from: members, where: {eq: [tenant, t]}, fields: [tenant, email], order_by: [{field: tenant}, {field: email}], limit: 10}\n",
    );
    let receipts_page = doc(
        "statements:\n  - page: {from: receipts, fields: [id], order_by: [{field: id}], limit: 10}\n",
    );
    let receipts = doc(
        "statements:\n  - select: {from: receipts, where: {in: [id, [r1, r2, r3]]}, fields: [id, state], order_by: [{field: id}], limit: 10}\n",
    );
    let read = async |p: &Program| e.execute(TENANT, &sp, p).await.unwrap().results[0].clone();
    let revision = async || read(&members).await["revision"].as_i64().unwrap();
    let before = revision().await;

    let mut s = open(&**e, &sp, &options("m/1")).await;
    run(
        &mut *s,
        json!({"insert": {"into": "receipts", "rows": [
            {"id": "r1", "state": "new"}, {"id": "r2", "state": "new"}, {"id": "r3", "state": "new"},
        ]}}),
    )
    .await;
    run(
        &mut *s,
        json!({"insert": {"into": "members", "rows": [{"tenant": "t", "email": "a"}]}}),
    )
    .await;
    s.commit(json!(1)).await.unwrap();
    assert_eq!(
        read(&members).await["rows"],
        json!([{"tenant": "t", "email": "a"}])
    );
    let both = revision().await;
    assert_eq!(
        both,
        before + 1,
        "the change of the counted table is noticed"
    );

    let mut s = open(&**e, &sp, &options("m/2")).await;
    let r = run(
        &mut *s,
        json!({"change": {"target": "receipts", "set": {"state": "sent"}, "items": [{"key": {"id": "r1"}}]}}),
    )
    .await;
    assert_eq!(changed(&r), [true]);
    run(
        &mut *s,
        json!({"update": {"target": "receipts", "where": {"eq": ["id", "r2"]}, "set": {"state": "held"}}}),
    )
    .await;
    run(
        &mut *s,
        json!({"delete": {"target": "receipts", "where": {"eq": ["id", "r3"]}}}),
    )
    .await;
    s.commit(json!(1)).await.unwrap();
    assert_eq!(
        read(&receipts).await,
        json!([{"id": "r1", "state": "sent"}, {"id": "r2", "state": "held"}])
    );
    assert_eq!(
        revision().await,
        both,
        "readers of the other table are not told of a change"
    );
    let refused = e.execute(TENANT, &sp, &receipts_page).await;
    assert!(matches!(refused, Err(Error::NoRevision(_))), "{refused:?}");

    let mut s = open(&**e, &sp, &options("m/3")).await;
    let refused = s.execute(&receipts_page).await;
    assert!(matches!(refused, Err(Error::NotInScope(_))), "{refused:?}");
}

async fn a_scope_that_does_not_commit_stores_nothing(e: &Store) {
    let sp = new_space(e, "scope-none").await;
    let o = options("m/1");

    let mut s = open(e, &sp, &o).await;
    s.execute(&insert("a")).await.unwrap();
    let r = s
        .execute(&doc(
            "statements:\n  - insert: {into: nope, rows: [{key: x}]}\n",
        ))
        .await;
    assert!(matches!(r, Err(Error::Invalid(_))), "{r:?}");
    assert_eq!(
        s.execute(&insert("b")).await.unwrap_err(),
        Error::ScopeEnded
    );
    assert_eq!(s.commit(json!(1)).await.unwrap_err(), Error::ScopeEnded);

    let mut s = open(e, &sp, &o).await;
    s.execute(&insert("a")).await.unwrap();
    let r = s
        .execute(&doc(
            "statements:\n  - update: {target: work, keys: [none], set: {step: 1}, expect: {min: 1}}\n",
        ))
        .await
        .unwrap();
    assert_eq!(r.rejected.unwrap().reason, RejectReason::ExpectUnmet);
    assert_eq!(s.commit(json!(1)).await.unwrap_err(), Error::ScopeEnded);

    let mut s = open(e, &sp, &o).await;
    s.execute(&insert("a")).await.unwrap();
    s.rollback().await.unwrap();

    let mut s = open(e, &sp, &o).await;
    s.execute(&insert("a")).await.unwrap();
    drop(s);

    assert_eq!(keys(e, &sp).await, Vec::<String>::new());
    let mut s = open(e, &sp, &o).await;
    s.execute(&insert("a")).await.unwrap();
    s.commit(json!(1)).await.unwrap();
    assert_eq!(keys(e, &sp).await, ["a"]);
}

async fn the_same_number_gets_the_stored_answer(e: &Store) {
    let sp = new_space(e, "scope-again").await;
    for durability in [Durability::Durable, Durability::FireAndForget] {
        let mut o = options(&format!("m/{durability:?}"));
        o.durability = durability;
        let mut s = open(e, &sp, &o).await;
        s.execute(&insert(&o.request_id)).await.unwrap();
        let answer = json!({"marked": [{"id": 7, "attempt": 1}], "note": null});
        let reached = s.commit(answer.clone()).await.unwrap();
        match e.open_scope(TENANT, &sp, &o).await.unwrap() {
            Opened::Stored {
                answer: a,
                durability: d,
            } => assert_eq!((a, d), (answer, reached)),
            Opened::Fresh(_) => panic!("a stored scope would run again"),
        }
        let other = ScopeOptions {
            digest: "digest-2".into(),
            ..o.clone()
        };
        assert_eq!(
            e.open_scope(TENANT, &sp, &other).await.unwrap_err(),
            Error::RequestIdConflict
        );
        let mut program = insert("p");
        program.request_id = Some(o.request_id.clone());
        program.issued_at = Some(o.issued_at.clone());
        assert_eq!(
            e.execute(TENANT, &sp, &program).await.unwrap_err(),
            Error::RequestIdConflict
        );
    }
    assert_eq!(keys(e, &sp).await, ["m/Durable", "m/FireAndForget"]);
}

async fn the_same_number_waits_for_the_first_scope(e: &Store) {
    let sp = new_space(e, "scope-wait").await;
    for stored in [true, false] {
        let mut o = options(&format!("m/{stored}"));
        o.limits.lock_wait = Duration::from_secs(20);
        o.limits.idle = Duration::from_secs(20);
        let mut first = open(e, &sp, &o).await;
        first.execute(&insert(&o.request_id)).await.unwrap();
        let second = tokio::spawn({
            let (e, sp, o) = (e.clone(), sp.clone(), o.clone());
            async move { e.open_scope(TENANT, &sp, &o).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!second.is_finished(), "it answered before the first ended");
        if stored {
            first.commit(json!("first")).await.unwrap();
        } else {
            first.rollback().await.unwrap();
        }
        match second.await.unwrap().unwrap() {
            Opened::Stored { answer, .. } if stored => assert_eq!(answer, json!("first")),
            Opened::Fresh(mut s) if !stored => {
                s.execute(&insert(&o.request_id)).await.unwrap();
                s.commit(json!("second")).await.unwrap();
            }
            other => panic!("stored: {stored}, answer: {other:?}"),
        }
    }
    assert_eq!(keys(e, &sp).await, ["m/true", "m/false"]);
}

async fn a_scope_refuses_what_it_cannot_take(e: &Store) {
    let sp = new_space(e, "scope-refuse").await;
    let page = doc(
        "statements:\n  - page: {from: supp, fields: [address], order_by: [{field: address}], limit: 10}\n",
    );
    let range_page = doc(
        "statements:\n  - page: {from: supp, where: {ge: [address, m]}, fields: [address], order_by: [{field: address}], limit: 10}\n",
    );
    let mut numbered = insert("a");
    numbered.request_id = Some("r1".into());
    numbered.issued_at = Some(options("r1").issued_at);
    let mut durable = insert("a");
    durable.durability = Some(Durability::Durable);
    for (i, p) in [page, range_page, numbered, durable].iter().enumerate() {
        let mut s = open(e, &sp, &options(&format!("m/{i}"))).await;
        s.execute(&insert("b")).await.unwrap();
        let err = s.execute(p).await.unwrap_err();
        assert!(matches!(err, Error::NotInScope(_)), "{err}");
    }
    assert_eq!(keys(e, &sp).await, Vec::<String>::new());
    assert_eq!(
        e.open_scope(TENANT, &space("none"), &options("m/1"))
            .await
            .unwrap_err(),
        Error::SpaceNotFound
    );
}

async fn an_idle_scope_is_rolled_back(e: &Store) {
    let sp = new_space(e, "scope-idle").await;
    let mut o = options("m/1");
    o.limits.idle = Duration::from_secs(1);
    let mut s = open(e, &sp, &o).await;
    s.execute(&insert("a")).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut next = open(e, &sp, &options("m/2")).await;
    next.execute(&insert("b")).await.unwrap();
    next.commit(json!(1)).await.unwrap();
    let err = s.commit(json!(1)).await.unwrap_err();
    assert!(err.is_retryable(), "{err}");
    assert_eq!(keys(e, &sp).await, ["b"]);
}

pub async fn a_second_scope_takes_its_turn(e: Store) {
    let sp = new_space(&*e, "scope-turn").await;
    let mut first = open(&*e, &sp, &options("m/1")).await;
    first.execute(&insert("a")).await.unwrap();

    let mut hasty = options("m/2");
    hasty.limits.lock_wait = Duration::from_millis(200);
    let asked = Instant::now();
    let err = e.open_scope(TENANT, &sp, &hasty).await.unwrap_err();
    assert_eq!(err, Error::Busy);
    assert!(err.is_retryable() && !err.is_superseded());
    assert!(asked.elapsed() >= Duration::from_millis(200));

    let mut patient = options("m/3");
    patient.limits.lock_wait = Duration::from_secs(20);
    let second = tokio::spawn({
        let (e, sp) = (e.clone(), sp.clone());
        async move {
            let mut s = open(&*e, &sp, &patient).await;
            s.execute(&insert("b")).await.unwrap();
            s.commit(json!(1)).await.unwrap();
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    first.commit(json!(1)).await.unwrap();
    second.await.unwrap();
    assert_eq!(keys(&*e, &sp).await, ["a", "b"]);

    hasty.limits = ScopeLimits::default();
    let mut again = open(&*e, &sp, &hasty).await;
    again.execute(&insert("c")).await.unwrap();
    again.commit(json!(1)).await.unwrap();
    assert_eq!(keys(&*e, &sp).await, ["a", "b", "c"]);
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Retirement {
    FailsWithContention,
    WaitsForTheScope,
}

const FINISHED: [i64; 2] = [1, 1];

pub async fn finished_run(e: &dyn Executor, tag: &str) -> String {
    finished_run_with_schema(e, tag, from_yaml(crate::cases::RETIRE_SCHEMA).unwrap()).await
}

async fn finished_run_with_schema(e: &dyn Executor, tag: &str, schema: Schema) -> String {
    let sp = space(tag);
    e.apply_schema(TENANT, &sp, &schema, None).await.unwrap();
    outside(
        e,
        &sp,
        &numbered(
            "seed",
            doc(
                "statements:\n  - insert: {into: sends, rows: [{key: a0, campaign: a}]}\n  - insert: {into: audience, rows: [{campaign: a, email: x}]}\n",
            ),
        ),
    )
    .await;
    finish_sends(e, &sp).await;
    assert_eq!(run_rows(e, &sp).await, FINISHED);
    sp
}

pub async fn retire_run(e: &dyn Executor, sp: &str) -> Result<Retired, Error> {
    e.retire(TENANT, sp, "campaign", &json!("a"), 100).await
}

pub fn next_send(key: &str) -> Program {
    doc(&format!(
        "statements:\n  - insert: {{into: sends, rows: [{{key: {key}, campaign: a}}]}}\n"
    ))
}

pub fn numbered(request_id: &str, mut p: Program) -> Program {
    p.request_id = Some(request_id.into());
    p.issued_at = Some(options(request_id).issued_at);
    p
}

pub fn count_run() -> Program {
    doc(
        "statements:\n  - select: {from: sends, where: {eq: [campaign, a]}, aggregate: {n: count}, limit: 1}\n  - select: {from: audience, where: {eq: [campaign, a]}, aggregate: {n: count}, limit: 1}\n",
    )
}

pub fn counted(r: &Response) -> [i64; 2] {
    [0, 1].map(|i| r.results[i][0]["n"].as_i64().unwrap())
}

async fn run_rows(e: &dyn Executor, sp: &str) -> [i64; 2] {
    counted(&outside(e, sp, &count_run()).await)
}

async fn outside(e: &dyn Executor, sp: &str, p: &Program) -> Response {
    let r = e.execute(TENANT, sp, p).await.unwrap();
    assert_eq!(r.status, Status::Committed, "{r:?}");
    r
}

async fn finish_sends(e: &dyn Executor, sp: &str) {
    let claim = doc(
        "statements:\n  - claim: {from: sends, where: {eq: [campaign, a]}, limit: 10, lease: 30s, worker: w}\n",
    );
    let r = outside(e, sp, &claim).await;
    let items: Vec<Value> = r.results[0]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| json!({"id": it["id"], "token": it["token"]}))
        .collect();
    assert!(!items.is_empty(), "nothing to finish");
    let settle = json!({"settle": {"queue": "sends", "outcome": "complete", "items": items}});
    outside(e, sp, &crate::lists::program(settle)).await;
}

pub async fn a_scope_and_a_retirement_take_turns(e: Store, meanwhile: Retirement) {
    let retired = |deleted| {
        Ok(Retired {
            deleted,
            more: false,
        })
    };
    let new_row =
        doc("statements:\n  - insert: {into: audience, rows: [{campaign: a, email: y}]}\n");
    let gone_row =
        doc("statements:\n  - delete: {target: audience, keys: [{campaign: a, email: x}]}\n");
    let new_send = next_send("a1");
    let unfinished = Err(Error::Unfinished {
        queue: "sends".into(),
    });
    tokio::join!(
        retire_beside_a_scope(&e, meanwhile, &new_row, true, retired(3)),
        retire_beside_a_scope(&e, meanwhile, &gone_row, true, retired(1)),
        retire_beside_a_scope(&e, meanwhile, &new_send, true, unfinished),
        retire_beside_a_scope(&e, meanwhile, &new_send, false, retired(2)),
    );
    a_scope_never_builds_on_rows_a_retirement_removed(&e).await;
}

async fn retire_beside_a_scope(
    e: &Store,
    meanwhile: Retirement,
    write: &Program,
    commits: bool,
    after: Result<Retired, Error>,
) {
    let sp = finished_run(&**e, "scope-retire").await;
    let mut o = options("m/1");
    o.limits.idle = Duration::from_secs(60);
    let mut s = open(&**e, &sp, &o).await;
    let r = s.execute(write).await.unwrap();
    assert_eq!(r.status, Status::Committed, "{r:?}");
    let seen = counted(&s.execute(&count_run()).await.unwrap());

    let retirement = tokio::spawn({
        let (e, sp) = (e.clone(), sp.clone());
        async move { retire_run(&*e, &sp).await }
    });
    let waiting = match meanwhile {
        Retirement::FailsWithContention => {
            assert_eq!(retirement.await.unwrap(), Err(Error::Contention));
            assert_eq!(run_rows(&**e, &sp).await, FINISHED, "nothing is removed");
            None
        }
        Retirement::WaitsForTheScope => Some(retirement),
    };
    for _ in 0..20 {
        let now = counted(&s.execute(&count_run()).await.unwrap());
        assert_eq!(now, seen, "the scope still has its rows");
    }
    if let Some(r) = &waiting {
        assert!(!r.is_finished(), "it answered before the scope ended");
    }
    if commits {
        s.commit(json!(1)).await.unwrap();
    } else {
        s.rollback().await.unwrap();
    }
    let answer = match waiting {
        Some(r) => r.await.unwrap(),
        None => retire_run(&**e, &sp).await,
    };
    assert_eq!(answer, after);
    if after.is_ok() {
        assert_eq!(run_rows(&**e, &sp).await, [0, 0]);
    } else {
        assert_eq!(run_rows(&**e, &sp).await, seen);
    }
}

async fn a_scope_never_builds_on_rows_a_retirement_removed(e: &Store) {
    let sp = finished_run(&**e, "scope-retire-race").await;
    for i in 1..=30 {
        let row = doc(&format!(
            "statements:\n  - insert: {{into: audience, rows: [{{campaign: a, email: m{i}}}]}}\n"
        ));
        outside(&**e, &sp, &numbered(&format!("row{i}"), row)).await;
        let look = doc(&format!(
            "statements:\n  - select: {{from: audience, where: {{and: [{{eq: [campaign, a]}}, {{eq: [email, m{i}]}}]}}, fields: [email], limit: 1}}\n"
        ));
        let found = |r: &Response| !r.results[0].as_array().unwrap().is_empty();
        let mut o = options(&format!("m/{i}"));
        o.limits.lock_wait = Duration::from_secs(20);
        let scope = async {
            let mut s = open(&**e, &sp, &o).await;
            let read = found(&s.execute(&look).await.unwrap());
            s.execute(&next_send(&format!("s{i}"))).await.unwrap();
            s.commit(json!(1)).await.unwrap();
            read
        };
        let (retired, read) = tokio::join!(retire_run(&**e, &sp), scope);
        assert!(
            matches!(
                retired,
                Ok(_) | Err(Error::Unfinished { .. } | Error::Contention)
            ),
            "round {i}: {retired:?}"
        );
        let there = found(&outside(&**e, &sp, &look).await);
        assert_eq!(there, read, "round {i}: the send of the scope is pending");
        finish_sends(&**e, &sp).await;
    }
}

pub async fn retirement_after_a_scope_writes_an_uncounted_table(e: Store) {
    let mut schema: Schema = from_yaml(crate::cases::RETIRE_SCHEMA).unwrap();
    schema.tables.get_mut("audience").unwrap().no_revision = true;
    let sp = finished_run_with_schema(&*e, "scope-retire-uncounted", schema).await;
    let mut s = open(&*e, &sp, &options("m/1")).await;
    let insert =
        doc("statements:\n  - insert: {into: audience, rows: [{campaign: a, email: y}]}\n");
    assert_eq!(s.execute(&insert).await.unwrap().status, Status::Committed);
    assert_eq!(counted(&s.execute(&count_run()).await.unwrap()), [1, 2]);
    s.commit(json!(1)).await.unwrap();
    assert_eq!(
        retire_run(&*e, &sp).await.unwrap(),
        Retired {
            deleted: 3,
            more: false
        }
    );
    assert_eq!(run_rows(&*e, &sp).await, [0, 0]);
}
