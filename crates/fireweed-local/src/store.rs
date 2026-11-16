//! Records of one space in its own database: load what a request needs
//! (module `need`) into a `fireweed_interface_engine::Space`, and write
//! back what changed. One database per space (API-006 §Local engine
//! rule 1), so no tenant or space columns.
//!
//! An item is stored as its full record (`data`, JSON) plus the columns
//! the indexes need: state, claim-order priority, lease expiry, attempt
//! count and client key. The claim index is partial on pending items, in
//! claim order, so a claim reads a prefix of it.

use std::collections::{BTreeMap, BTreeSet};

use fireweed_interface::*;
use fireweed_interface_engine::{Item, KeyVal, Queue, Record, Row, Space, St, Table};
use fireweed_interface_engine::{handlers, reads, state};

use crate::need::{Need, ObjNeed};
use crate::sql::{P, Sql, V, corrupt};

pub const DDL: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS fw_space (id INTEGER PRIMARY KEY, schema TEXT NOT NULL, \
     next_item_id INTEGER NOT NULL, next_token INTEGER NOT NULL, last_time INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS fw_queue_meta (queue TEXT PRIMARY KEY, data TEXT NOT NULL)",
    // Item ids are unique in the space, so the id is the rowid. (With a
    // `(queue, item_id)` key, Turso 0.8.3 prefers that index for
    // `queue = ? AND ckey = ?` and scans the queue.)
    "CREATE TABLE IF NOT EXISTS fw_items (item_id INTEGER PRIMARY KEY, queue TEXT NOT NULL, \
     state TEXT NOT NULL, prio INTEGER NOT NULL, lease_exp INTEGER, attempts INTEGER NOT NULL, \
     ckey TEXT, data TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS fw_items_pending ON fw_items (queue, prio, item_id) WHERE state = 'pending'",
    "CREATE INDEX IF NOT EXISTS fw_items_leased ON fw_items (queue, lease_exp) WHERE state = 'leased'",
    // Not partial: Turso 0.8.3 does not use a partial index for `ckey = ?`.
    "CREATE INDEX IF NOT EXISTS fw_items_key ON fw_items (queue, ckey)",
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

/// Claim order as one integer: priority, reversed for descending queues
/// (`!v` reverses order without overflow).
#[allow(unreachable_patterns)]
fn prio_sort(decl: &QueueDecl, p: PriorityValue) -> i64 {
    let v = match p {
        PriorityValue::Int(i) => i,
        PriorityValue::Timestamp(t) => t.0,
        _ => 0,
    };
    if decl.spec.priority_direction == Direction::Desc {
        !v
    } else {
        v
    }
}

fn add_items(q: &mut Queue, rows: Vec<Vec<V>>, col: usize) -> DpResult<()> {
    for r in rows {
        let it: Item = de(r[col].text()?)?;
        q.items.insert(it.id, it);
    }
    Ok(())
}

const ITEM_BY_ID: &str = "SELECT data FROM fw_items WHERE item_id = ?2 AND queue = ?1";
const ITEM_BY_KEY: &str = "SELECT data FROM fw_items WHERE queue = ?1 AND ckey = ?2";
const PENDING_PREFIX: &str = "SELECT prio, item_id, data FROM fw_items \
     WHERE queue = ?1 AND state = 'pending' ORDER BY prio, item_id LIMIT ?2";
const EXPIRED_PREFIX: &str = "SELECT prio, item_id, data FROM fw_items \
     WHERE queue = ?1 AND state = 'leased' AND lease_exp <= ?2 AND attempts < ?3 \
     ORDER BY prio, item_id LIMIT ?4";

/// The item ids a recorded claim response names (a replay checks them).
fn recorded_items(rec: &Record) -> Vec<u64> {
    match &rec.response {
        RecordedResponse::Claim(c) => c.items.iter().map(|i| i.item_id.0).collect(),
        RecordedResponse::ClaimByItemIds(c) => c
            .results
            .iter()
            .filter_map(|(_, r)| r.as_ref().ok().map(|i| i.item_id.0))
            .collect(),
        _ => vec![],
    }
}

/// Loads a prefix of claim order (pending items, and leased items whose
/// lease has expired and can return to pending) long enough to decide the
/// claim: it widens until the claim fills, the prefix holds every
/// candidate, or it reaches the scan budget. Items past the point where
/// both lists are known complete are dropped, so the prefix is exact.
fn load_claim(
    db: &mut dyn Sql,
    q: &mut Queue,
    r: &ClaimRequest,
    t: i64,
    limits: &ImplementationLimits,
    schema: &SpaceSchema,
) -> DpResult<()> {
    let name = q.decl.name.as_str().to_owned();
    // The handler reports a scan limit when it reaches candidate number
    // `budget + 1`, so the widest prefix it can need is one past the budget.
    let cap = limits.max_writer_scan_rows.clamp(1, i64::MAX as u64 - 1) as i64 + 1;
    let mut l = (r.max_items as i64 * 2).max(64).min(cap);
    loop {
        let p = db.query(PENDING_PREFIX, &[P::T(&name), P::I(l)])?;
        let e = db.query(
            EXPIRED_PREFIX,
            &[
                P::T(&name),
                P::I(t),
                P::I(q.decl.spec.max_attempts as i64),
                P::I(l),
            ],
        )?;
        let last = |rows: &Vec<Vec<V>>| -> DpResult<Option<(i64, i64)>> {
            if rows.len() as i64 == l {
                let r = rows.last().expect("non-empty");
                Ok(Some((r[0].int()?, r[1].int()?)))
            } else {
                Ok(None)
            }
        };
        let frontier = match (last(&p)?, last(&e)?) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let mut cand = q.clone();
        for row in p.into_iter().chain(e) {
            let at = (row[0].int()?, row[1].int()?);
            if frontier.is_none_or(|f| at <= f) {
                let it: Item = de(row[2].text()?)?;
                cand.items.insert(it.id, it);
            }
        }
        let done = frontier.is_none() || l >= cap || {
            // Decide on a settled copy, as the handler will.
            let mut probe = Space {
                schema: schema.clone(),
                queues: [(q.decl.name.clone(), cand.clone())].into_iter().collect(),
                tables: BTreeMap::new(),
                records: BTreeMap::new(),
                next_item_id: 0,
                next_token: 0,
                last_time: t,
            };
            state::settle(&mut probe, t);
            let elig_t = r.eligibility_time.map(|e| e.0).unwrap_or(t);
            let (ids, limited) =
                reads::claim_candidates(&probe.queues[&q.decl.name], r, t, elig_t, limits);
            ids.len() >= r.max_items as usize || limited
        };
        if done {
            q.items.append(&mut cand.items);
            return Ok(());
        }
        l = l.saturating_mul(4).min(cap);
    }
}

fn load_queue(
    db: &mut dyn Sql,
    q: &mut Queue,
    o: &ObjNeed,
    replay_ids: &[u64],
    t: i64,
    limits: &ImplementationLimits,
    schema: &SpaceSchema,
) -> DpResult<()> {
    let n = q.decl.name.as_str().to_owned();
    if o.all {
        let rows = db.query(
            "SELECT data FROM fw_items WHERE queue = ?1 ORDER BY item_id",
            &[P::T(&n)],
        )?;
        return add_items(q, rows, 0);
    }
    for id in o.ids.iter().chain(replay_ids) {
        let rows = db.query(ITEM_BY_ID, &[P::T(&n), P::I(*id as i64)])?;
        add_items(q, rows, 0)?;
    }
    for k in &o.keys {
        let rows = db.query(ITEM_BY_KEY, &[P::T(&n), P::T(k)])?;
        add_items(q, rows, 0)?;
    }
    if o.claimable {
        let rows = db.query(
            "SELECT data FROM fw_items WHERE queue = ?1 AND (state = 'pending' \
             OR (state = 'leased' AND lease_exp <= ?2))",
            &[P::T(&n), P::I(t)],
        )?;
        add_items(q, rows, 0)?;
    }
    // A replay does not claim again; it only checks the recorded items.
    if let Some(r) = &o.claim
        && replay_ids.is_empty()
        && !q.paused
    {
        load_claim(db, q, r, t, limits, schema)?;
    }
    Ok(())
}

fn load_table(db: &mut dyn Sql, tb: &mut Table, o: &ObjNeed) -> DpResult<()> {
    let n = tb.decl.name.as_str().to_owned();
    let (rows, hwm) = if o.all {
        (
            db.query("SELECT key, data FROM fw_rows WHERE tbl = ?1", &[P::T(&n)])?,
            db.query(
                "SELECT key, version, at FROM fw_row_hwm WHERE tbl = ?1",
                &[P::T(&n)],
            )?,
        )
    } else {
        let (mut rows, mut hwm) = (vec![], vec![]);
        for k in &o.rows {
            let k = ser(k);
            rows.extend(db.query(
                "SELECT key, data FROM fw_rows WHERE tbl = ?1 AND key = ?2",
                &[P::T(&n), P::T(&k)],
            )?);
            hwm.extend(db.query(
                "SELECT key, version, at FROM fw_row_hwm WHERE tbl = ?1 AND key = ?2",
                &[P::T(&n), P::T(&k)],
            )?);
        }
        (rows, hwm)
    };
    for r in rows {
        let k: Vec<KeyVal> = de(r[0].text()?)?;
        let row: Row = de(r[1].text()?)?;
        tb.rows.insert(k, row);
    }
    for r in hwm {
        let k: Vec<KeyVal> = de(r[0].text()?)?;
        tb.hwm.insert(k, (r[1].int()? as u64, r[2].int()?));
    }
    Ok(())
}

/// Loads the space row, what `need` names, and the request record. `now`
/// is the caller's clock reading; request time is `now` or the space's
/// last time, whichever is later (as `handlers::begin` fixes it).
pub fn load(
    db: &mut dyn Sql,
    need: &Need,
    request: Option<&RequestId>,
    now: i64,
    limits: &ImplementationLimits,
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
    let t = now.max(space.last_time);
    let mut replay_ids = vec![];
    if let Some(rid) = request
        && let Some(r) = db.query_opt(
            "SELECT data FROM fw_requests WHERE request_id = ?1",
            &[P::T(rid.as_str())],
        )?
    {
        let rec: Record = de(r[0].text()?)?;
        replay_ids = recorded_items(&rec);
        space.records.insert(rid.clone(), rec);
    }
    for (name, o) in need {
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
            load_queue(db, &mut q, o, &replay_ids, t, limits, &schema)?;
            handlers::rebuild_keys(&mut q);
            space.queues.insert(name.clone(), q);
        } else if let Some(decl) = schema.tables.iter().find(|tb| &tb.name == name) {
            let mut tb = handlers::empty_table(decl);
            if let Some(r) =
                db.query_opt("SELECT last FROM fw_table_seq WHERE tbl = ?1", &[P::T(n)])?
            {
                tb.next_seq = r[0].int()? as u64;
            }
            load_table(db, &mut tb, o)?;
            space.tables.insert(name.clone(), tb);
        }
    }
    Ok(space)
}

/// The space row and schema only.
pub fn load_schema(db: &mut dyn Sql) -> DpResult<Space> {
    load(db, &Need::new(), None, i64::MIN, &crate::default_limits())
}

/// The names of every queue and table in the stored schema.
pub fn all_objects(db: &mut dyn Sql) -> DpResult<BTreeSet<ObjectName>> {
    let probe = load_schema(db)?;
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

const UPSERT_ITEM: &str = "INSERT INTO fw_items (queue, item_id, state, prio, attempts, data, lease_exp, ckey) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL) ON CONFLICT (item_id) DO UPDATE SET \
     state = excluded.state, prio = excluded.prio, attempts = excluded.attempts, data = excluded.data, \
     lease_exp = excluded.lease_exp, ckey = excluded.ckey";
const UPSERT_ITEM_L: &str = "INSERT INTO fw_items (queue, item_id, state, prio, attempts, data, lease_exp, ckey) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL) ON CONFLICT (item_id) DO UPDATE SET \
     state = excluded.state, prio = excluded.prio, attempts = excluded.attempts, data = excluded.data, \
     lease_exp = excluded.lease_exp, ckey = excluded.ckey";
const UPSERT_ITEM_K: &str = "INSERT INTO fw_items (queue, item_id, state, prio, attempts, data, lease_exp, ckey) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, ?7) ON CONFLICT (item_id) DO UPDATE SET \
     state = excluded.state, prio = excluded.prio, attempts = excluded.attempts, data = excluded.data, \
     lease_exp = excluded.lease_exp, ckey = excluded.ckey";
const UPSERT_ITEM_LK: &str = "INSERT INTO fw_items (queue, item_id, state, prio, attempts, data, lease_exp, ckey) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT (item_id) DO UPDATE SET \
     state = excluded.state, prio = excluded.prio, attempts = excluded.attempts, data = excluded.data, \
     lease_exp = excluded.lease_exp, ckey = excluded.ckey";

fn store_items(db: &mut dyn Sql, q: &str, old: Option<&Queue>, new: &Queue) -> DpResult<()> {
    for (id, it) in &new.items {
        if old.and_then(|o| o.items.get(id)) != Some(it) {
            let ckey = (it.keyed && it.state != St::Superseded).then_some(it.key.as_str());
            let lease_exp = it.lease.as_ref().map(|l| l.expires_at);
            let data = ser(it);
            let mut params = vec![
                P::T(q),
                P::I(*id as i64),
                P::T(state_name(it.state)),
                P::I(prio_sort(&new.decl, it.priority)),
                P::I(it.attempts as i64),
                P::T(&data),
            ];
            match (lease_exp, ckey) {
                (Some(l), Some(k)) => {
                    params.push(P::I(l));
                    params.push(P::T(k));
                    db.exec(UPSERT_ITEM_LK, &params)?
                }
                (Some(l), None) => {
                    params.push(P::I(l));
                    db.exec(UPSERT_ITEM_L, &params)?
                }
                (None, Some(k)) => {
                    params.push(P::T(k));
                    db.exec(UPSERT_ITEM_K, &params)?
                }
                (None, None) => db.exec(UPSERT_ITEM, &params)?,
            }
        }
    }
    if let Some(o) = old {
        for id in o.items.keys().filter(|id| !new.items.contains_key(id)) {
            db.exec(
                "DELETE FROM fw_items WHERE item_id = ?2 AND queue = ?1",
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
