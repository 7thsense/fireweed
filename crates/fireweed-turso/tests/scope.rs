use std::sync::Arc;

use fireweed_conformance::scope::{insert, keys, new_space, open, options};
use fireweed_conformance::{TENANT, lists, scope, space};
use fireweed_dsl::{Executor, Opened};
use fireweed_turso::ship::{DirLogStore, Ownership, Shipping};
use fireweed_turso::{Config, TursoExecutor};
use serde_json::json;

fn config(shipping: bool) -> Config {
    let dir = std::env::temp_dir().join(space("fw-scope"));
    let mut cfg = Config::new(dir.join("db"));
    if shipping {
        let store = Arc::new(DirLogStore::new(dir.join("log")));
        cfg.shipping = Some(Shipping::new(store, "fw", Ownership::All(1)));
    }
    cfg
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scopes_without_shipping() {
    scope::all(Arc::new(TursoExecutor::open(config(false)).unwrap())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scopes_with_shipping() {
    scope::all(Arc::new(TursoExecutor::open(config(true)).unwrap())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_timeout_rolls_back_the_scope() {
    let e = TursoExecutor::open(config(false)).unwrap();
    scope::a_statement_timeout_rolls_back_the_scope(&e).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lists_in_a_scope() {
    lists::all(Arc::new(TursoExecutor::open(config(false)).unwrap())).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_scope_takes_its_turn() {
    scope::a_second_scope_takes_its_turn(Arc::new(TursoExecutor::open(config(false)).unwrap()))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scope_and_a_retirement_take_turns() {
    for shipping in [false, true] {
        scope::a_scope_and_a_retirement_take_turns(
            Arc::new(TursoExecutor::open(config(shipping)).unwrap()),
            scope::Retirement::WaitsForTheScope,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_process_gets_the_stored_answer() {
    let cfg = config(false);
    let first = TursoExecutor::open(cfg.clone()).unwrap();
    let sp = new_space(&first, "scope-restart").await;
    let o = options("m/1");
    let mut s = open(&first, &sp, &o).await;
    s.execute(&insert("a")).await.unwrap();
    s.commit(json!({"marked": 1})).await.unwrap();
    first.crash();

    let second = TursoExecutor::open(cfg).unwrap();
    match second.open_scope(TENANT, &sp, &o).await.unwrap() {
        Opened::Stored { answer, .. } => assert_eq!(answer, json!({"marked": 1})),
        Opened::Fresh(_) => panic!("a stored scope would run again"),
    }
    assert_eq!(keys(&second, &sp).await, ["a"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retirement_after_a_scope_writes_an_uncounted_table() {
    scope::retirement_after_a_scope_writes_an_uncounted_table(Arc::new(
        TursoExecutor::open(config(false)).unwrap(),
    ))
    .await;
}
