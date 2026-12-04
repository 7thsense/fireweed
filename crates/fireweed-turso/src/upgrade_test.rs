//! A space made by an earlier release (a `claim_at` column under full claim
//! and `finished_at` indexes) gets the current indexes when it is opened.

use std::path::{Path, PathBuf};

use fireweed_dsl::{Program, Schema, from_yaml};
use serde_json::json;

use crate::sql::Db;
use crate::{Config, Session, TursoExecutor};

const T0: &str = "2030-01-01T00:00:00Z";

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

fn open(dir: &Path) -> Session {
    let mut s = TursoExecutor::open(Config::new(dir)).unwrap().session();
    s.set_now(Some(T0)).unwrap();
    s
}

fn run(s: &Session, id: &str, st: serde_json::Value) -> serde_json::Value {
    let p: Program = serde_json::from_value(json!({
        "request_id": id, "issued_at": T0, "statements": [st],
    }))
    .unwrap();
    s.blocking_execute("t", "s", &p).unwrap().results[0].clone()
}

fn claim(s: &Session, id: &str, limit: u32) -> Vec<String> {
    let r = run(
        s,
        id,
        json!({"claim": {"from": "work", "limit": limit, "lease": "60s", "worker": "w"}}),
    );
    r.as_array()
        .unwrap()
        .iter()
        .map(|i| i["key"].as_str().unwrap().to_owned())
        .collect()
}

fn indexes(path: &Path) -> Vec<String> {
    let mut db = Db::open(
        path,
        #[cfg(feature = "probe")]
        None,
    )
    .unwrap();
    let mut v: Vec<String> = db
        .query(
            "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'q_work' ORDER BY name",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r[0].text().unwrap().to_owned())
        .collect();
    v.retain(|n| !n.starts_with("sqlite_"));
    v
}

#[test]
fn an_old_layout_space_is_upgraded_on_open() {
    let dir = std::env::temp_dir().join(format!("fireweed-turso-upgrade-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();
    {
        let s = open(&dir);
        s.blocking_apply_schema("t", "s", &schema, None).unwrap();
        let rows: Vec<_> = (0..5)
            .map(|i| json!({"key": format!("k{i}"), "priority": i}))
            .collect();
        run(&s, "i", json!({"insert": {"into": "work", "rows": rows}}));
        assert_eq!(claim(&s, "c1", 2), ["k0", "k1"]);
    }
    let path = space_db(&dir);
    assert_eq!(
        indexes(&path),
        ["q_work_done", "q_work_due", "q_work_key", "q_work_state"]
    );
    // Make it an old space: the old column and indexes, and no new ones.
    {
        let mut db = Db::open(
            &path,
            #[cfg(feature = "probe")]
            None,
        )
        .unwrap();
        db.begin_ddl().unwrap();
        for s in [
            "DROP INDEX q_work_due",
            "DROP INDEX q_work_done",
            "ALTER TABLE q_work ADD COLUMN claim_at INTEGER",
            "UPDATE q_work SET claim_at = due_at",
            "CREATE INDEX q_work_claim ON q_work (claim_at, priority, id)",
            "CREATE INDEX q_work_fin ON q_work (finished_at)",
            "COMMIT",
        ] {
            db.batch(s).unwrap();
        }
    }
    assert_eq!(
        indexes(&path),
        ["q_work_claim", "q_work_fin", "q_work_key", "q_work_state"]
    );
    {
        let s = open(&dir);
        // Opening upgrades; the rest of the queue is still claimable, in order.
        assert_eq!(claim(&s, "c2", 10), ["k2", "k3", "k4"]);
        run(
            &s,
            "i2",
            json!({"insert": {"into": "work", "rows": [{"key": "k9"}]}}),
        );
        assert_eq!(claim(&s, "c3", 10), ["k9"]);
    }
    assert_eq!(
        indexes(&path),
        ["q_work_done", "q_work_due", "q_work_key", "q_work_state"]
    );
    // A second open leaves the upgraded layout alone.
    let s = open(&dir);
    assert!(claim(&s, "c4", 10).is_empty());
}
