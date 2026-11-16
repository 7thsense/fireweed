//! What each request needs loaded, per object. The store loads exactly
//! that through indexes, so a request costs time in proportion to what it
//! touches, not to the size of its queue or table.
//!
//! The shared request logic then runs on the loaded subset. That is exact
//! because every handler looks records up by id, client key or row key,
//! except in four places, which get more:
//!
//! - a claim walks pending items in claim order: the store loads a prefix
//!   of that order, long enough to decide the claim ([`ObjNeed::claim`]);
//! - a claim with a filter: every claimable item (pending, or leased with
//!   an expired lease);
//! - a uniqueness check on a `Unique` field, a `Where` selection, a read,
//!   metrics and discovery: the whole object (`all`), until those lower to
//!   SQL (API-006 revision 8, §Compilation model).
//!
//! Time-driven transitions (lease expiry, retention, row expiry) apply to
//! the loaded records only, which is the lazy expiry of API-006 §Local
//! engine rule 6.

use std::collections::{BTreeMap, BTreeSet};

use fireweed_interface::*;
use fireweed_interface_engine::KeyVal;

#[derive(Clone, Debug, Default)]
pub struct ObjNeed {
    /// Every record of the object.
    pub all: bool,
    pub ids: BTreeSet<u64>,
    pub keys: BTreeSet<String>,
    pub rows: BTreeSet<Vec<KeyVal>>,
    /// Every claimable item: pending, or leased with an expired lease.
    pub claimable: bool,
    /// A claim: load a prefix of claim order that decides it.
    pub claim: Option<Box<ClaimRequest>>,
    /// The request writes fields, so `Unique` fields need every record.
    pub writes_fields: bool,
}

pub type Need = BTreeMap<ObjectName, ObjNeed>;

fn obj<'a>(n: &'a mut Need, name: &ObjectName) -> &'a mut ObjNeed {
    n.entry(name.clone()).or_default()
}

fn item_ref(o: &mut ObjNeed, r: &ItemRef) {
    match r {
        ItemRef::Id(id) => {
            o.ids.insert(id.0);
        }
        ItemRef::Key(k) => {
            o.keys.insert(k.as_str().to_owned());
        }
        ItemRef::IdAndKey(id, k) => {
            o.ids.insert(id.0);
            o.keys.insert(k.as_str().to_owned());
        }
        _ => o.all = true,
    }
}

fn lease_target(o: &mut ObjNeed, t: &LeaseTarget) {
    match t {
        LeaseTarget::Item(l) => {
            o.ids.insert(l.item_id.0);
        }
        // Cohort members are found through the cohort id.
        _ => o.all = true,
    }
}

fn row_key(o: &mut ObjNeed, key: &[Value]) {
    match key
        .iter()
        .map(KeyVal::from_value)
        .collect::<Option<Vec<_>>>()
    {
        Some(k) => {
            o.rows.insert(k);
        }
        None => o.all = true,
    }
}

/// Marks objects with a `Unique` field as needing every record when the
/// request writes fields.
pub fn finish(mut n: Need, schema: &SpaceSchema) -> Need {
    for (name, o) in n.iter_mut() {
        if !o.writes_fields {
            continue;
        }
        let unique = schema
            .queues
            .iter()
            .find(|q| &q.name == name)
            .map(|q| q.fields.iter().any(|f| f.index == IndexHint::Unique))
            .or_else(|| {
                schema
                    .tables
                    .iter()
                    .find(|t| &t.name == name)
                    .map(|t| t.fields.iter().any(|f| f.index == IndexHint::Unique))
            })
            .unwrap_or(false);
        if unique {
            o.all = true;
        }
    }
    n
}

pub fn enqueue(r: &EnqueueRequest) -> Need {
    let mut n = Need::new();
    let o = obj(&mut n, &r.queue);
    o.writes_fields = true;
    for it in &r.items {
        if let Some(k) = &it.client_item_key {
            o.keys.insert(k.as_str().to_owned());
        }
    }
    n
}

pub fn claim(r: &ClaimRequest) -> Need {
    let mut n = Need::new();
    let o = obj(&mut n, &r.queue);
    if r.filter.is_some() {
        o.claimable = true;
    } else {
        o.claim = Some(Box::new(r.clone()));
    }
    n
}

pub fn claim_by_item_ids(r: &ClaimByItemIdsRequest) -> Need {
    let mut n = Need::new();
    let o = obj(&mut n, &r.queue);
    o.ids.extend(r.item_ids.iter().map(|i| i.0));
    n
}

pub fn renew(r: &RenewRequest) -> Need {
    let mut n = Need::new();
    let o = obj(&mut n, &r.queue);
    for l in &r.leases {
        lease_target(o, l);
    }
    n
}

pub fn finalize(r: &FinalizeRequest) -> Need {
    let mut n = Need::new();
    let o = obj(&mut n, &r.queue);
    o.writes_fields = true;
    for e in &r.entries {
        lease_target(o, &e.target);
    }
    n
}

fn selection(o: &mut ObjNeed, s: &Selection) {
    match s {
        Selection::Keys { keys, .. } => {
            for k in keys {
                match &k.key {
                    KeyRef::Item(r) => item_ref(o, r),
                    KeyRef::Row(v) => row_key(o, v),
                    _ => o.all = true,
                }
            }
        }
        _ => o.all = true,
    }
}

pub fn commit(r: &CommitRequest) -> Need {
    let mut n = Need::new();
    for op in &r.ops {
        match op {
            WriteOp::Enqueue { queue, items, .. } => {
                let o = obj(&mut n, queue);
                o.writes_fields = true;
                for it in items {
                    if let Some(k) = &it.client_item_key {
                        o.keys.insert(k.as_str().to_owned());
                    }
                }
            }
            WriteOp::Finalize { queue, entries } => {
                let o = obj(&mut n, queue);
                o.writes_fields = true;
                for e in entries {
                    lease_target(o, &e.target);
                }
            }
            WriteOp::Renew { queue, leases, .. } => {
                let o = obj(&mut n, queue);
                for l in leases {
                    lease_target(o, l);
                }
            }
            WriteOp::Reassign { queue, leases, .. } => {
                let o = obj(&mut n, queue);
                o.ids.extend(leases.iter().map(|l| l.item_id.0));
            }
            WriteOp::SetGates { queue, .. } | WriteOp::SetQueueState { queue, .. } => {
                obj(&mut n, queue);
            }
            WriteOp::PutRows { table, .. } => {
                // Keys come from the table declaration (`resolve_rows`);
                // rows of a `Sequence` table have none and need only the
                // counter, which is always loaded.
                obj(&mut n, table).writes_fields = true;
            }
            WriteOp::Mutate(m) => {
                let o = obj(&mut n, &m.target);
                o.writes_fields = true;
                selection(o, &m.selection);
            }
            WriteOp::Assert {
                target,
                selection: s,
                ..
            } => {
                let o = obj(&mut n, target);
                selection(o, s);
            }
            _ => {
                // An operation this module does not know: be exact.
                for o in n.values_mut() {
                    o.all = true;
                }
                return n;
            }
        }
    }
    n
}

/// Fills in `PutRows` keys from the table declarations.
pub fn resolve_rows(mut n: Need, r: &CommitRequest, schema: &SpaceSchema) -> Need {
    for op in &r.ops {
        if let WriteOp::PutRows { table, rows, .. } = op {
            let Some(decl) = schema.tables.iter().find(|t| &t.name == table) else {
                continue;
            };
            let o = obj(&mut n, table);
            for row in rows {
                if let Some(k) = fireweed_interface_engine::exec::row_key(decl, row) {
                    o.rows.insert(k);
                }
            }
        }
    }
    n
}

pub fn get(r: &GetRequest) -> Need {
    let mut n = Need::new();
    for t in &r.targets {
        match t {
            GetTarget::Item { queue, item, .. } => item_ref(obj(&mut n, queue), item),
            GetTarget::Row { table, key } => row_key(obj(&mut n, table), key),
            GetTarget::QueueState { queue } => {
                obj(&mut n, queue);
            }
            _ => {}
        }
    }
    n
}

/// Every record of each named object.
pub fn all(objects: impl IntoIterator<Item = ObjectName>) -> Need {
    objects
        .into_iter()
        .map(|o| {
            (
                o,
                ObjNeed {
                    all: true,
                    ..Default::default()
                },
            )
        })
        .collect()
}
