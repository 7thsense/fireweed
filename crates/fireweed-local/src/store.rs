//! Records of one space in its own database: load the objects a request
//! references into a `fireweed_interface_engine::Space`, and write back
//! what changed. The layout follows the PostgreSQL implementation's
//! first increment, without the tenant and space columns (one database
//! per space, API-006 §Local engine rule 1).

use std::collections::{BTreeMap, BTreeSet};

use fireweed_interface::*;
use fireweed_interface_engine::handlers;
use fireweed_interface_engine::{Item, KeyVal, Queue, Record, Row, Space, St, Table};

use crate::sql::{P, Sql, corrupt};

pub const DDL: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS fw_space (id INTEGER PRIMARY KEY, schema TEXT NOT NULL, \
     next_item_id INTEGER NOT NULL, next_token INTEGER NOT NULL, last_time INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS fw_queue_meta (queue TEXT PRIMARY KEY, data TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS fw_items (queue TEXT NOT NULL, item_id INTEGER NOT NULL, \
     state TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY (queue, item_id))",
    "CREATE TABLE IF NOT EXISTS fw_rows (tbl TEXT NOT NULL, key TEXT NOT NULL, \
     data TEXT NOT NULL, PRIMARY KEY (tbl, key))",
    "CREATE TABLE IF NOT EXISTS fw_row_hwm (tbl TEXT NOT NULL, key TEXT NOT NULL, \
     version INTEGER NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (tbl, key))",
    "CREATE TABLE IF NOT EXISTS fw_requests (request_id TEXT PRIMARY KEY, \
     recorded_at INTEGER NOT NULL, data TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS fw_requests_at ON fw_requests (recorded_at)",
    "CREATE TABLE IF NOT EXISTS fw_table_seq (tbl TEXT PRIMARY KEY, last INTEGER NOT NULL)",
];

fn ser<T: serde::Serialize>(v: &T) -> String {
    serde_json::to_string(v).expect("records serialize")
}

fn de<T: serde::de::DeserializeOwned>(s: &str) -> DpResult<T> {
    serde_json::from_str(s).map_err(corrupt)
}

/// Queue state other than items, as stored in `fw_queue_meta`.
#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
struct QueueMeta {
    paused: bool,
    drain_intake: bool,
    blocked: BTreeMap<String, u64>,
    gate_epoch: u64,
}

fn meta_of(q: &Queue) -> QueueMeta {
    QueueMeta {
        paused: q.paused,
        drain_intake: q.drain_intake,
        blocked: q.blocked.clone(),
        gate_epoch: q.gate_epoch,
    }
}

fn state_name(s: St) -> &'static str {
    match s {
        St::Pending => "pending",
        St::Leased => "leased",
        St::Complete => "complete",
        St::Failed => "failed",
        St::Tombstone => "tombstone",
        St::Superseded => "superseded",
    }
}

pub fn exists(db: &mut dyn Sql) -> DpResult<bool> {
    Ok(db
        .query_opt("SELECT 1 FROM fw_space WHERE id = 0", &[])?
        .is_some())
}

/// Creates the space row for a new space.
pub fn create(db: &mut dyn Sql, space: &Space) -> DpResult<()> {
    db.exec(
        "INSERT INTO fw_space (id, schema, next_item_id, next_token, last_time) VALUES (0, ?1, ?2, ?3, ?4)",
        &[
            P::T(&ser(&space.schema)),
            P::I(space.next_item_id as i64),
            P::I(space.next_token as i64),
            P::I(space.last_time),
        ],
    )
}

/// Loads the space row, the named objects in full, and the request record.
pub fn load(
    db: &mut dyn Sql,
    objects: &BTreeSet<ObjectName>,
    request: Option<&RequestId>,
) -> DpResult<Space> {
    let row = db
        .query_opt(
            "SELECT schema, next_item_id, next_token, last_time FROM fw_space WHERE id = 0",
            &[],
        )?
        .ok_or(DataPlaneError::SpaceNotFound)?;
    let schema: SpaceSchema = de(row[0].text()?)?;
    let mut space = Space {
        schema: schema.clone(),
        queues: BTreeMap::new(),
        tables: BTreeMap::new(),
        records: BTreeMap::new(),
        next_item_id: row[1].int()? as u64,
        next_token: row[2].int()? as u64,
        last_time: row[3].int()?,
    };
    for name in objects {
        let n = name.as_str();
        if let Some(decl) = schema.queues.iter().find(|q| &q.name == name) {
            let mut q = handlers::empty_queue(decl);
            if let Some(m) = db.query_opt(
                "SELECT data FROM fw_queue_meta WHERE queue = ?1",
                &[P::T(n)],
            )? {
                let meta: QueueMeta = de(m[0].text()?)?;
                q.paused = meta.paused;
                q.drain_intake = meta.drain_intake;
                q.blocked = meta.blocked;
                q.gate_epoch = meta.gate_epoch;
            }
            for r in db.query(
                "SELECT data FROM fw_items WHERE queue = ?1 ORDER BY item_id",
                &[P::T(n)],
            )? {
                let it: Item = de(r[0].text()?)?;
                q.items.insert(it.id, it);
            }
            handlers::rebuild_keys(&mut q);
            space.queues.insert(name.clone(), q);
        } else if let Some(decl) = schema.tables.iter().find(|tb| &tb.name == name) {
            let mut tb = handlers::empty_table(decl);
            if let Some(r) =
                db.query_opt("SELECT last FROM fw_table_seq WHERE tbl = ?1", &[P::T(n)])?
            {
                tb.next_seq = r[0].int()? as u64;
            }
            for r in db.query("SELECT key, data FROM fw_rows WHERE tbl = ?1", &[P::T(n)])? {
                let k: Vec<KeyVal> = de(r[0].text()?)?;
                let row: Row = de(r[1].text()?)?;
                tb.rows.insert(k, row);
            }
            for r in db.query(
                "SELECT key, version, at FROM fw_row_hwm WHERE tbl = ?1",
                &[P::T(n)],
            )? {
                let k: Vec<KeyVal> = de(r[0].text()?)?;
                tb.hwm.insert(k, (r[1].int()? as u64, r[2].int()?));
            }
            space.tables.insert(name.clone(), tb);
        }
    }
    if let Some(rid) = request
        && let Some(r) = db.query_opt(
            "SELECT data FROM fw_requests WHERE request_id = ?1",
            &[P::T(rid.as_str())],
        )?
    {
        let rec: Record = de(r[0].text()?)?;
        space.records.insert(rid.clone(), rec);
    }
    Ok(space)
}

/// The names of every queue and table in the stored schema.
pub fn all_objects(db: &mut dyn Sql) -> DpResult<BTreeSet<ObjectName>> {
    let probe = load(db, &BTreeSet::new(), None)?;
    Ok(probe
        .schema
        .queues
        .iter()
        .map(|q| q.name.clone())
        .chain(probe.schema.tables.iter().map(|t| t.name.clone()))
        .collect())
}

/// Deletes request records recorded at or before `cutoff`.
pub fn expire_requests(db: &mut dyn Sql, cutoff: i64) -> DpResult<()> {
    db.exec(
        "DELETE FROM fw_requests WHERE recorded_at <= ?1",
        &[P::I(cutoff)],
    )
}

/// Writes back every loaded record that changed.
pub fn store(db: &mut dyn Sql, before: &Space, after: &Space, t_now: i64) -> DpResult<()> {
    db.exec(
        "UPDATE fw_space SET schema = ?1, next_item_id = ?2, next_token = ?3, last_time = ?4 WHERE id = 0",
        &[
            P::T(&ser(&after.schema)),
            P::I(after.next_item_id as i64),
            P::I(after.next_token as i64),
            P::I(after.last_time),
        ],
    )?;
    for (name, q) in &after.queues {
        let old = before.queues.get(name);
        if old.is_none_or(|o| meta_of(o) != meta_of(q)) {
            db.exec(
                "INSERT INTO fw_queue_meta (queue, data) VALUES (?1, ?2) \
                 ON CONFLICT (queue) DO UPDATE SET data = excluded.data",
                &[P::T(name.as_str()), P::T(&ser(&meta_of(q)))],
            )?;
        }
        store_items(db, name.as_str(), old, q)?;
    }
    for (name, tb) in &after.tables {
        store_rows(db, name.as_str(), before.tables.get(name), tb)?;
    }
    for (rid, rec) in &after.records {
        if before.records.get(rid) != Some(rec) {
            db.exec(
                "INSERT INTO fw_requests (request_id, recorded_at, data) VALUES (?1, ?2, ?3) \
                 ON CONFLICT (request_id) DO UPDATE SET recorded_at = excluded.recorded_at, data = excluded.data",
                &[P::T(rid.as_str()), P::I(rec.recorded_at), P::T(&ser(rec))],
            )?;
        }
    }
    // Request-record retention (time-driven).
    expire_requests(db, t_now - after.schema.request_id_retention_ms as i64)
}

fn store_items(db: &mut dyn Sql, q: &str, old: Option<&Queue>, new: &Queue) -> DpResult<()> {
    for (id, it) in &new.items {
        if old.and_then(|o| o.items.get(id)) != Some(it) {
            db.exec(
                "INSERT INTO fw_items (queue, item_id, state, data) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT (queue, item_id) DO UPDATE SET state = excluded.state, data = excluded.data",
                &[
                    P::T(q),
                    P::I(*id as i64),
                    P::T(state_name(it.state)),
                    P::T(&ser(it)),
                ],
            )?;
        }
    }
    if let Some(o) = old {
        for id in o.items.keys().filter(|id| !new.items.contains_key(id)) {
            db.exec(
                "DELETE FROM fw_items WHERE queue = ?1 AND item_id = ?2",
                &[P::T(q), P::I(*id as i64)],
            )?;
        }
    }
    Ok(())
}

fn store_rows(db: &mut dyn Sql, tbl: &str, old: Option<&Table>, new: &Table) -> DpResult<()> {
    if old.is_none_or(|o| o.next_seq != new.next_seq) {
        db.exec(
            "INSERT INTO fw_table_seq (tbl, last) VALUES (?1, ?2) \
             ON CONFLICT (tbl) DO UPDATE SET last = excluded.last",
            &[P::T(tbl), P::I(new.next_seq as i64)],
        )?;
    }
    for (k, row) in &new.rows {
        if old.and_then(|o| o.rows.get(k)) != Some(row) {
            db.exec(
                "INSERT INTO fw_rows (tbl, key, data) VALUES (?1, ?2, ?3) \
                 ON CONFLICT (tbl, key) DO UPDATE SET data = excluded.data",
                &[P::T(tbl), P::T(&ser(k)), P::T(&ser(row))],
            )?;
        }
    }
    for (k, (v, at)) in &new.hwm {
        if old.and_then(|o| o.hwm.get(k)) != Some(&(*v, *at)) {
            db.exec(
                "INSERT INTO fw_row_hwm (tbl, key, version, at) VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT (tbl, key) DO UPDATE SET version = excluded.version, at = excluded.at",
                &[P::T(tbl), P::T(&ser(k)), P::I(*v as i64), P::I(*at)],
            )?;
        }
    }
    if let Some(o) = old {
        for k in o.rows.keys().filter(|k| !new.rows.contains_key(*k)) {
            db.exec(
                "DELETE FROM fw_rows WHERE tbl = ?1 AND key = ?2",
                &[P::T(tbl), P::T(&ser(k))],
            )?;
        }
        for k in o.hwm.keys().filter(|k| !new.hwm.contains_key(*k)) {
            db.exec(
                "DELETE FROM fw_row_hwm WHERE tbl = ?1 AND key = ?2",
                &[P::T(tbl), P::T(&ser(k))],
            )?;
        }
    }
    Ok(())
}
