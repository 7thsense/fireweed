//! A panic inside a space's transaction leaves nothing of it behind, and the
//! space keeps serving: with and without shipping, and when the transaction
//! can't be rolled back, so the database has to be opened again.

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fireweed_dsl::{Durability, Error, Program, Response, Schema, check, from_yaml};
use serde_json::json;

use crate::ship::{DirLogStore, Ownership, Shipping};
use crate::sql::Fault;
use crate::{Config, Session, SpaceKey, TursoExecutor, lock, program};

const T0: &str = "2030-01-01T00:00:00Z";

struct Space {
    root: PathBuf,
    ship: bool,
    engine: TursoExecutor,
    s: Session,
}

fn open(root: &Path, dir: &str, ship: Option<u64>) -> (TursoExecutor, Session) {
    let mut cfg = Config::new(root.join(dir));
    cfg.shipping = ship.map(|epoch| {
        let store = Arc::new(DirLogStore::new(root.join("store")));
        let mut sh = Shipping::new(store, "fleet", Ownership::All(epoch));
        sh.interval = Duration::from_millis(2);
        sh.durable_wait = Duration::from_secs(5);
        sh
    });
    let engine = TursoExecutor::open(cfg).unwrap();
    let mut s = engine.session();
    s.set_now(Some(T0)).unwrap();
    (engine, s)
}

fn schema(version: i64, queues: &str) -> Schema {
    from_yaml(&format!(
        "version: {version}\nrequest_retention: 10m\nqueues:\n{queues}"
    ))
    .unwrap()
}

fn insert(id: &str) -> Program {
    serde_json::from_value(json!({
        "request_id": id,
        "issued_at": T0,
        "statements": [{"insert": {"into": "work", "rows": [{"key": id}]}}],
    }))
    .unwrap()
}

fn execute(s: &Session, id: &str) -> Response {
    s.blocking_execute("t", "s", &insert(id)).unwrap()
}

/// The stored items' keys and the recorded requests, read from the tables.
fn stored(s: &Session) -> (BTreeSet<String>, BTreeSet<String>) {
    let read = |db: &mut crate::sql::Db, sql| -> BTreeSet<String> {
        let rows = db.query(sql, &[]).unwrap();
        rows.iter()
            .map(|r| r[0].text().unwrap().to_owned())
            .collect()
    };
    s.transaction(&key(), false, false, false, false, move |db, _, _| {
        let items = read(db, "SELECT key FROM q_work");
        let requests = read(db, "SELECT request_id FROM fw_requests");
        Ok(((items, requests), false))
    })
    .unwrap()
    .0
}

fn key() -> SpaceKey {
    SpaceKey::new("t", "s")
}

fn set(ids: &[&str]) -> (BTreeSet<String>, BTreeSet<String>) {
    let ids: BTreeSet<String> = ids.iter().map(|s| s.to_string()).collect();
    (ids.clone(), ids)
}

impl Space {
    /// A space holding the item `before`.
    fn new(tag: &str, ship: bool) -> Self {
        let root = std::env::temp_dir().join(format!(
            "fireweed-turso-panic-{tag}-{ship}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let (engine, s) = open(&root, "a", ship.then_some(1));
        let v1 = schema(1, "  work: {max_attempts: unlimited}\n");
        s.blocking_apply_schema("t", "s", &v1, None).unwrap();
        execute(&s, "before");
        Self {
            root,
            ship,
            engine,
            s,
        }
    }

    fn fault(&self, f: Fault) {
        let h = self.s.space(&key(), false).unwrap().unwrap();
        lock(&h).db().fault = Some(f);
    }

    fn db_is_open(&self) -> bool {
        let h = self.s.space(&key(), false).unwrap().unwrap();
        let g = lock(&h);
        assert!(g.schema.is_none(), "no cached schema outlives a panic");
        g.db.is_some()
    }

    fn captured(&self) -> Option<u64> {
        self.engine.shipper(&key()).map(|sh| sh.watermarks().0)
    }

    /// Runs the insert of `id` and panics before it commits.
    fn panic_in_program(&self, id: &str) {
        let p = insert(id);
        let request = check::request(&p).unwrap();
        let r = catch_unwind(AssertUnwindSafe(|| {
            self.s.transaction::<()>(
                &key(),
                false,
                true,
                true,
                false,
                move |db, now, counters| {
                    program(db, now, &p, &request, Some(Durability::Durable), counters)?;
                    let n = db.query("SELECT 1 FROM q_work", &[])?.len();
                    assert_eq!(n, 2, "the program's row is written");
                    panic!("injected: in the program")
                },
            )
        }));
        let p = r.err().expect("the panic reaches the caller");
        assert_eq!(p.downcast_ref(), Some(&"injected: in the program"));
    }

    /// The space commits again, holds exactly `ids` and `after`, and so does
    /// the space restored from its local files or, with shipping, from the
    /// log alone.
    fn serves(self, ids: &[&str]) {
        let r = execute(&self.s, "after");
        let want = if self.ship {
            Durability::Durable
        } else {
            Durability::Tracked
        };
        assert_eq!(r.durability, Some(want));
        let all = set(&[ids, &["after"]].concat());
        assert_eq!(stored(&self.s), all);
        self.engine.close().unwrap();
        let Self { root, ship, .. } = self;
        let dir = if ship { "b" } else { "a" };
        let (_engine, s) = open(&root, dir, ship.then_some(2));
        assert_eq!(stored(&s), all);
        drop((_engine, s));
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[test]
fn a_panicked_program_is_rolled_back() {
    for ship in [false, true] {
        let sp = Space::new("program", ship);
        let captured = sp.captured();
        sp.panic_in_program("lost");
        assert!(sp.db_is_open(), "a rollback is enough");
        assert_eq!(sp.captured(), captured, "nothing ships");
        sp.serves(&["before"]);
    }
}

#[test]
fn a_panicked_schema_change_is_rolled_back() {
    for ship in [false, true] {
        let sp = Space::new("schema", ship);
        let v2 = schema(
            2,
            "  work: {max_attempts: unlimited}\n  more: {max_attempts: unlimited}\n",
        );
        let stmts = crate::ddl::change(&sp.s.blocking_get_schema("t", "s").unwrap().unwrap(), &v2);
        let r = catch_unwind(AssertUnwindSafe(|| {
            sp.s.transaction::<()>(&key(), true, true, true, false, move |db, _, _| {
                for s in &stmts {
                    db.batch(s)?;
                }
                panic!("injected: in the schema change")
            })
        }));
        assert!(r.is_err());
        assert!(sp.db_is_open(), "a rollback is enough");
        // The same change then applies: its tables were not left behind.
        let a = sp.s.blocking_apply_schema("t", "s", &v2, Some(1)).unwrap();
        assert!(a.changed);
        sp.serves(&["before"]);
    }
}

#[test]
fn a_failed_rollback_reopens_the_space() {
    for ship in [false, true] {
        let sp = Space::new("rollback", ship);
        sp.fault(Fault::RollbackFails);
        sp.panic_in_program("lost");
        assert!(!sp.db_is_open());
        sp.serves(&["before"]);

        // The same after an error rather than a panic.
        let sp = Space::new("rollback-err", ship);
        sp.fault(Fault::RollbackFails);
        let p = insert("lost");
        let request = check::request(&p).unwrap();
        let r = sp.s.transaction::<()>(
            &key(),
            false,
            true,
            true,
            false,
            move |db, now, counters| {
                program(db, now, &p, &request, Some(Durability::Durable), counters)?;
                Err(Error::Invalid("injected".into()))
            },
        );
        assert_eq!(r.err(), Some(Error::Invalid("injected".into())));
        assert!(!sp.db_is_open());
        // A read opens it too.
        assert!(sp.s.blocking_get_schema("t", "s").unwrap().is_some());
        assert!(sp.db_is_open());
        sp.serves(&["before"]);
    }
}

/// A panic in `COMMIT` leaves the outcome to the local files: all of the
/// program or none of it, and its retry is answered accordingly.
#[test]
fn a_panicked_commit_reopens_the_space() {
    for ship in [false, true] {
        for (fault, committed) in [
            (Fault::PanicBeforeCommit, false),
            (Fault::PanicAfterCommit, true),
        ] {
            let sp = Space::new(&format!("{fault:?}"), ship);
            sp.fault(fault);
            let r = catch_unwind(AssertUnwindSafe(|| execute(&sp.s, "unsure")));
            assert!(r.is_err());
            assert!(!sp.db_is_open());
            let ids: &[&str] = if committed {
                &["before", "unsure"]
            } else {
                &["before"]
            };
            assert_eq!(stored(&sp.s), set(ids));
            assert_eq!(execute(&sp.s, "unsure").replayed, committed);
            sp.serves(&["before", "unsure"]);
        }
    }
}
