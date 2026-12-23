//! The revision of the objects a page reads (API-008 §Seek paging): it moves once per
//! committing transaction, last, so an error after a program's statements
//! cannot leave it moved; and a space made before the counter existed starts
//! it on first use.

use std::path::{Path, PathBuf};

use fireweed_dsl::{Error, Program, Schema, Status, from_yaml};
use serde_json::{Value, json};

use crate::sql::{Db, Fault};
use crate::{Config, Session, SpaceKey, TursoExecutor, lock};

const T0: &str = "2030-01-01T00:00:00Z";

fn schema() -> Schema {
    from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
    )
    .unwrap()
}

fn open(dir: &Path) -> (TursoExecutor, Session) {
    let engine = TursoExecutor::open(Config::new(dir)).unwrap();
    let mut s = engine.session();
    s.set_now(Some(T0)).unwrap();
    (engine, s)
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fireweed-turso-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn program(doc: Value) -> Program {
    serde_json::from_value(doc).unwrap()
}

fn insert(id: &str, rank: i64) -> Program {
    program(json!({
        "request_id": id, "issued_at": T0,
        "statements": [{"insert": {"into": "jobs", "rows": [{"key": id, "rank": rank}]}}],
    }))
}

/// Rows of the page, as ranks, and its revision.
fn page(s: &Session) -> (Vec<i64>, i64) {
    let r = s
        .blocking_execute(
            "t",
            "s",
            &program(json!({"statements": [{"page": {
                "from": "jobs", "fields": ["id", "rank"],
                "order_by": [{"field": "rank"}], "limit": 100,
            }}]})),
        )
        .unwrap();
    let rows = r.results[0]["rows"].as_array().unwrap();
    (
        rows.iter().map(|r| r["rank"].as_i64().unwrap()).collect(),
        r.results[0]["revision"].as_i64().unwrap(),
    )
}

fn space_db(dir: &Path) -> PathBuf {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(d).unwrap() {
            let p = e.unwrap().path();
            if p.file_name().is_some_and(|n| n == "space.db") {
                return p;
            }
            if p.is_dir() {
                stack.push(p);
            }
        }
    }
    panic!("no space.db under {dir:?}");
}

/// A program of a batch that fails after its statements ran, here when its
/// request record cannot be written, is rolled back with its savepoint. The
/// revision, which a rolled-back program must not have moved, is moved once
/// by the programs that did commit, and not at all when none did: the
/// in-memory counter cannot carry a failed program's move into the commit.
#[test]
fn a_program_that_fails_after_its_statements_does_not_move_the_revision() {
    let dir = scratch("revision-batch");
    let (_engine, s) = open(&dir);
    s.blocking_apply_schema("t", "s", &schema(), None).unwrap();
    s.blocking_execute("t", "s", &insert("seed", 1)).unwrap();
    let (rows, r0) = page(&s);
    assert_eq!(rows, [1]);

    let key = SpaceKey::new("t", "s");
    let h = s.space(&key, false).unwrap().unwrap();
    lock(&h).db().fault = Some(Fault::FailRequestRecord);
    // The failing program sits between two that commit.
    let out = s
        .blocking_execute_batch(
            "t",
            "s",
            &[insert("a", 2), insert("boom", 3), insert("b", 4)],
        )
        .unwrap();
    assert!(out[0].is_ok() && out[2].is_ok());
    assert!(matches!(&out[1], Err(Error::Unavailable(m)) if m.contains("injected")));
    lock(&h).db().fault = None;
    let (rows, r1) = page(&s);
    assert_eq!(rows, [1, 2, 4], "the failed program left no row");
    assert_eq!(r1, r0 + 1, "two committed programs moved it once");

    // A batch whose only program fails changes nothing, the revision included.
    lock(&h).db().fault = Some(Fault::FailRequestRecord);
    let out = s
        .blocking_execute_batch("t", "s", &[insert("boom", 9)])
        .unwrap();
    assert!(out[0].is_err());
    lock(&h).db().fault = None;
    assert_eq!(page(&s), (vec![1, 2, 4], r1));

    // And it still moves once the next write commits.
    s.blocking_execute("t", "s", &insert("c", 5)).unwrap();
    assert_eq!(page(&s).1, r1 + 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A space made before the revision counter has no counter row. Opened by
/// the new build, its first read reports 0, a rejected program leaves rows
/// and revision alone, a committed write moves it by one, and the move lasts
/// across a reopen.
#[test]
fn a_pre_counter_space_starts_its_revision_on_reopen() {
    let dir = scratch("revision-reopen");
    {
        let (_engine, s) = open(&dir);
        s.blocking_apply_schema("t", "s", &schema(), None).unwrap();
        for (i, id) in ["a", "b", "c"].into_iter().enumerate() {
            s.blocking_execute("t", "s", &insert(id, i as i64 + 1))
                .unwrap();
        }
        assert_eq!(page(&s), (vec![1, 2, 3], 3));
    }
    // Make it a pre-counter space: the counters it had, without the per-object `revision:` ones.
    {
        let mut db = Db::open(
            &space_db(&dir),
            #[cfg(feature = "probe")]
            None,
        )
        .unwrap();
        db.batch("DELETE FROM fw_counters WHERE name LIKE 'revision:%'")
            .unwrap();
        let n = db
            .query(
                "SELECT name FROM fw_counters WHERE name LIKE 'revision:%'",
                &[],
            )
            .unwrap()
            .len();
        assert_eq!(n, 0);
    }
    {
        let (_engine, s) = open(&dir);
        // The first read.
        assert_eq!(page(&s), (vec![1, 2, 3], 0));
        // A rejection leaves rows and revision.
        let rej = s
            .blocking_execute(
                "t",
                "s",
                &program(json!({
                    "request_id": "rej", "issued_at": T0,
                    "statements": [
                        {"insert": {"into": "jobs", "rows": [{"key": "x", "rank": 0}]}},
                        {"insert": {"into": "jobs", "rows": [{"key": "a", "rank": 1}], "on_conflict": "reject"}},
                    ],
                })),
            )
            .unwrap();
        assert_eq!(rej.status, Status::Rejected);
        assert_eq!(page(&s), (vec![1, 2, 3], 0));
        // A committed write moves it by one.
        s.blocking_execute("t", "s", &insert("d", 4)).unwrap();
        assert_eq!(page(&s), (vec![1, 2, 3, 4], 1));
    }
    // The move persists.
    let (_engine, s) = open(&dir);
    assert_eq!(page(&s), (vec![1, 2, 3, 4], 1));
    s.blocking_execute("t", "s", &insert("e", 5)).unwrap();
    assert_eq!(page(&s), (vec![1, 2, 3, 4, 5], 2));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store made before the per-object counters holds one space-wide
/// `revision` row. Opened by the new build, each object starts from it: a
/// page of any object reports that value, not zero, so a cursor an old build
/// issued at revision 3 does not match the first changed page; a write moves
/// only its own object by one; and opening again changes no counter.
#[test]
fn an_old_shape_store_carries_its_revision_into_each_object() {
    let dir = scratch("revision-oldshape");
    let two = || -> Schema {
        from_yaml(
            "version: 1\nrequest_retention: 10m\nqueues:\n  jobs:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n  mail:\n    max_attempts: 2\n    fields:\n      rank: {type: int, index: true}\n",
        )
        .unwrap()
    };
    let page_of = |s: &Session, from: &str| -> (Vec<i64>, i64) {
        let r = s
            .blocking_execute(
                "t",
                "s",
                &program(json!({"statements": [{"page": {
                    "from": from, "fields": ["id", "rank"],
                    "order_by": [{"field": "rank"}], "limit": 100,
                }}]})),
            )
            .unwrap();
        (
            r.results[0]["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["rank"].as_i64().unwrap())
                .collect(),
            r.results[0]["revision"].as_i64().unwrap(),
        )
    };
    let put = |s: &Session, into: &str, id: &str, rank: i64| {
        s.blocking_execute(
            "t",
            "s",
            &program(json!({
                "request_id": id, "issued_at": T0,
                "statements": [{"insert": {"into": into, "rows": [{"key": id, "rank": rank}]}}],
            })),
        )
        .unwrap();
    };
    let counters = || -> Vec<(String, i64)> {
        let mut db = Db::open(
            &space_db(&dir),
            #[cfg(feature = "probe")]
            None,
        )
        .unwrap();
        let mut v: Vec<(String, i64)> = db
            .query(
                "SELECT name, last FROM fw_counters WHERE name LIKE 'revision%'",
                &[],
            )
            .unwrap()
            .iter()
            .map(|r| (r[0].text().unwrap().to_owned(), r[1].int().unwrap()))
            .collect();
        v.sort();
        v
    };
    {
        let (_engine, s) = open(&dir);
        s.blocking_apply_schema("t", "s", &two(), None).unwrap();
        put(&s, "jobs", "a", 1);
        put(&s, "mail", "m", 2);
    }
    {
        let mut db = Db::open(
            &space_db(&dir),
            #[cfg(feature = "probe")]
            None,
        )
        .unwrap();
        db.batch(
            "DELETE FROM fw_counters WHERE name LIKE 'revision:%'; \
             INSERT INTO fw_counters (name, last) VALUES ('revision', 3)",
        )
        .unwrap();
    }
    let after_first = {
        let (_engine, s) = open(&dir);
        // The old cursor's revision, 3, is each object's, not 0.
        assert_eq!(page_of(&s, "jobs"), (vec![1], 3));
        assert_eq!(page_of(&s, "mail"), (vec![2], 3));
        // A write moves its own object by one and leaves the other.
        put(&s, "jobs", "b", 3);
        assert_eq!(page_of(&s, "jobs"), (vec![1, 3], 4));
        assert_eq!(page_of(&s, "mail"), (vec![2], 3));
        counters()
    };
    // A second open carries the same values: nothing is seeded again.
    let (_engine, s) = open(&dir);
    assert_eq!(counters(), after_first);
    assert_eq!(page_of(&s, "jobs"), (vec![1, 3], 4));
    assert_eq!(page_of(&s, "mail"), (vec![2], 3));
    assert_eq!(counters(), after_first);
    let _ = std::fs::remove_dir_all(&dir);
}
