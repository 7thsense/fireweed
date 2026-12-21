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
    claim_from(s, "work", id, limit)
}

fn claim_from(s: &Session, queue: &str, id: &str, limit: u32) -> Vec<String> {
    let r = run(
        s,
        id,
        json!({"claim": {"from": queue, "limit": limit, "lease": "60s", "worker": "w"}}),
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

/// The indexes of one queue table, current layout names only.
fn indexes_of(path: &Path, table: &str) -> Vec<String> {
    let mut db = Db::open(
        path,
        #[cfg(feature = "probe")]
        None,
    )
    .unwrap();
    let mut v: Vec<String> = db
        .query(
            &format!(
                "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = '{table}' ORDER BY name"
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r[0].text().unwrap().to_owned())
        .collect();
    v.retain(|n| !n.starts_with("sqlite_"));
    v
}

/// Seeds pending rows straight into SQL — far faster than the queue DSL —
/// in small transactions, each well under the statement budget.
fn seed_pending(path: &Path, rows: u64) {
    const T0_MS: i64 = 1_893_456_000_000;
    let mut db = Db::open(
        path,
        #[cfg(feature = "probe")]
        None,
    )
    .unwrap();
    // Test-only bulk load: an fsync per commit would dominate the runtime.
    db.set_sync(false).unwrap();
    let mut i = 0;
    while i < rows {
        db.batch("BEGIN CONCURRENT").unwrap();
        let mut j = i;
        while j < std::cmp::min(i + 2_000, rows) {
            let mut values = String::new();
            for k in j..std::cmp::min(j + 500, rows) {
                if !values.is_empty() {
                    values.push(',');
                }
                values.push_str(&format!(
                    "('k{k}', 'pending', {}, {T0_MS}, 0, 0, {T0_MS}, {T0_MS})",
                    k % 7
                ));
            }
            db.batch(&format!(
                "INSERT INTO q_work (key, state, priority, due_at, attempts, version, created_at, updated_at) \
                 VALUES {values}"
            ))
            .unwrap();
            j += 500;
        }
        db.batch("COMMIT").unwrap();
        i += 2_000;
    }
}

/// Turns queue tables back into a pre-v0.40.0 layout: the old `claim_at`
/// column and `_claim`/`_fin` indexes, no current ones.
fn downgrade_to_old_layout(path: &Path, tables: &[&str]) {
    let mut db = Db::open(
        path,
        #[cfg(feature = "probe")]
        None,
    )
    .unwrap();
    db.set_sync(false).unwrap();
    db.begin_ddl().unwrap();
    for t in tables {
        for s in [
            format!("DROP INDEX {t}_done"),
            format!("DROP INDEX {t}_due"),
            format!("ALTER TABLE {t} ADD COLUMN claim_at INTEGER"),
            format!("UPDATE {t} SET claim_at = due_at"),
            format!("CREATE INDEX {t}_claim ON {t} (claim_at, priority, id)"),
            format!("CREATE INDEX {t}_fin ON {t} (finished_at)"),
        ] {
            db.batch(&s).unwrap();
        }
    }
    db.batch("COMMIT").unwrap();
}

/// Restores any injected statement timeout when the test ends, even on panic.
struct RestoreBudget;
impl Drop for RestoreBudget {
    fn drop(&mut self) {
        crate::sql::set_injected_statement_timeout(None);
    }
}

/// Reproduces the v0.40.0 defect at small scale: the layout upgrade builds
/// its indexes under the per-statement timeout, so a big backlog cuts the
/// `CREATE INDEX` off ("Database is busy") and every later operation on the
/// space fails. The timeout is injected at millisecond level here, so a
/// modest backlog reproduces what millions of rows did in production; the
/// upgrade must run outside that budget and complete.
#[test]
fn layout_upgrade_outlives_a_tiny_statement_timeout() {
    let dir = std::env::temp_dir().join(format!(
        "fireweed-turso-upgrade-budget-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
    )
    .unwrap();
    {
        let s = open(&dir);
        s.blocking_apply_schema("t", "s", &schema, None).unwrap();
    }
    let path = space_db(&dir);
    // A backlog large enough that a single index build takes longer than
    // the injected budget: without the unbounded upgrade, the per-statement
    // timeout cuts it off even if the total upgrade time is the only thing
    // that exceeds the budget.
    seed_pending(&path, 20_000);
    downgrade_to_old_layout(&path, &["q_work"]);
    // Spaces open lazily on first use; the session must be created before
    // the injection so the upgrade is what runs under the short budget.
    let s = open(&dir);
    {
        let _restore = RestoreBudget;
        crate::sql::set_injected_statement_timeout(Some(std::time::Duration::from_millis(20)));
        // First use opens the space: the layout upgrade must outlive the
        // cutoff-prone budget and the queue must serve normally afterwards.
        assert_eq!(claim(&s, "c1", 3).len(), 3);
    }
    assert_eq!(
        indexes_of(&path, "q_work"),
        ["q_work_done", "q_work_due", "q_work_key", "q_work_state"]
    );
}

/// An interrupted upgrade retries safely on the next open: a queue whose
/// indexes already landed is skipped, the remaining queue is still built,
/// and the space serves normally afterwards.
#[test]
fn an_interrupted_upgrade_resumes_on_the_next_open() {
    let dir = std::env::temp_dir().join(format!(
        "fireweed-turso-upgrade-resume-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let schema: Schema = from_yaml(
        "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n  relay: {max_attempts: unlimited}\n",
    )
    .unwrap();
    {
        let s = open(&dir);
        s.blocking_apply_schema("t", "s", &schema, None).unwrap();
        run(
            &s,
            "i1",
            json!({"insert": {"into": "work", "rows": [{"key": "w1"}]}}),
        );
        run(
            &s,
            "i2",
            json!({"insert": {"into": "relay", "rows": [{"key": "r1"}]}}),
        );
    }
    let path = space_db(&dir);
    downgrade_to_old_layout(&path, &["q_work", "q_relay"]);
    // Simulate an interruption half-way through: the first queue's
    // transaction committed before the process died, the second never ran.
    {
        let mut db = Db::open(
            &path,
            #[cfg(feature = "probe")]
            None,
        )
        .unwrap();
        let (_, stmts) = crate::ddl::layout_upgrade("work", schema.queues.get("work").unwrap());
        db.begin_ddl().unwrap();
        for st in &stmts {
            db.batch(st).unwrap();
        }
        db.batch("COMMIT").unwrap();
    }
    assert_eq!(
        indexes_of(&path, "q_work"),
        ["q_work_done", "q_work_due", "q_work_key", "q_work_state"]
    );
    assert_eq!(
        indexes_of(&path, "q_relay"),
        [
            "q_relay_claim",
            "q_relay_fin",
            "q_relay_key",
            "q_relay_state"
        ]
    );
    // The next open finishes the job on first use and leaves the completed
    // queue alone.
    let s = open(&dir);
    assert_eq!(claim_from(&s, "relay", "c1", 5), ["r1"]);
    assert_eq!(claim(&s, "c2", 5), ["w1"]);
    assert_eq!(
        indexes_of(&path, "q_relay"),
        [
            "q_relay_done",
            "q_relay_due",
            "q_relay_key",
            "q_relay_state"
        ]
    );
    assert_eq!(
        indexes_of(&path, "q_work"),
        ["q_work_done", "q_work_due", "q_work_key", "q_work_state"]
    );
}
