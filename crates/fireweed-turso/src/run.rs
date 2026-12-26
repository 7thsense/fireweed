use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use fireweed_dsl::check::{
    Agg, CmpOp, Column, Expr, Keys, Kind, ListAction, Obj as DslObj, Operand, Output, QueueObj,
    RClaim, RDue, RInsertQueue, RInsertTable, RLeaseItem, RList, RListItem, RPatch, RPred, RSeek,
    RSelect, RStatement, RUpdate, Resolved, SeekIndex, Selection, TableObj,
};
use fireweed_dsl::exec::{StatementOutcome as Outcome, unmet, with_met};
use fireweed_dsl::{
    DeleteLeasedPolicy, Error, FieldType, LeasedPolicy, MergeRule, OnConflict, OnLimit,
    Outcome as Settle, PriorityOrder, RejectReason, Response, Result, Schema, StepOrder,
};
use serde_json::{Value, json};

use crate::lower;

use crate::ddl::{claim_index, queue_table};
use crate::lower::{ACTIVE, Obj, Q, canon, decode, json_path, merge_ok, timestamp, to_val};
use crate::sql::{Db, V, Val};

#[derive(Default)]
pub struct Counters {
    last: HashMap<String, i64>,
    dirty: BTreeSet<String>,
    pub schema: Option<(i64, std::sync::Arc<Schema>)>,
}

fn stored(db: &mut Db, name: &str) -> Result<i64> {
    let get = |db: &mut Db, n: &str| -> Result<Option<i64>> {
        db.query_opt(
            "SELECT last FROM fw_counters WHERE name = ?1",
            &[Val::T(n.into())],
        )?
        .map(|r| r[0].int())
        .transpose()
        .map_err(Into::into)
    };
    match get(db, name)? {
        Some(v) => Ok(v),
        None if name.starts_with("revision:") => Ok(get(db, "revision")?.unwrap_or(0)),
        None => Ok(0),
    }
}

impl Counters {
    pub fn take(&mut self, db: &mut Db, name: &str, n: i64) -> Result<i64> {
        let cur = match self.last.get(name) {
            Some(v) => *v,
            None => stored(db, name)?,
        };
        self.last.insert(name.into(), cur + n);
        self.dirty.insert(name.into());
        Ok(cur + 1)
    }

    pub fn current(&mut self, db: &mut Db, name: &str) -> Result<i64> {
        if let Some(v) = self.last.get(name) {
            return Ok(*v);
        }
        stored(db, name)
    }

    pub fn flush(&mut self, db: &mut Db) -> Result<()> {
        for name in std::mem::take(&mut self.dirty) {
            db.exec(
                "INSERT INTO fw_counters (name, last) VALUES (?1, ?2) \
                 ON CONFLICT (name) DO UPDATE SET last = excluded.last",
                &[Val::T(name.clone()), Val::I(self.last[&name])],
            )?;
        }
        Ok(())
    }
}

pub struct Run<'a> {
    pub db: &'a mut Db,
    pub schema: &'a Schema,
    pub now: i64,
    pub counters: &'a mut Counters,
}

const MAX_PARAMS: usize = 32_766;

pub const SWEEP_CHUNK: i64 = 1_000;

enum Piece {
    Row(usize),
    Sql(&'static str),
}

struct Values {
    head: String,
    tuple: Vec<Piece>,
}

fn jx_of(from: &str, i: usize) -> String {
    format!("json_extract({from}, '$[{i}]')")
}

fn rows_json<R: AsRef<[Val]>>(rows: &[R]) -> Result<Val> {
    let one = |v: &Val| match v {
        Val::Null => Ok(Value::Null),
        Val::I(i) => Ok(Value::from(*i)),
        Val::F(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            .ok_or_else(|| Error::Invalid(format!("{f} is not a number"))),
        Val::T(t) => Ok(Value::String(t.clone())),
    };
    let rows = rows
        .iter()
        .map(|r| r.as_ref().iter().map(one).collect::<Result<Vec<_>>>())
        .collect::<Result<Vec<_>>>()?;
    Ok(Val::T(Value::from(rows).to_string()))
}

fn ids_json(ids: &[i64]) -> Val {
    Val::T(Value::from(ids.to_vec()).to_string())
}

fn sqlite_cast(ty: FieldType) -> &'static str {
    match ty {
        FieldType::Float => "REAL",
        FieldType::Text | FieldType::Json | FieldType::TextSet => "TEXT",
        FieldType::Int | FieldType::Bool | FieldType::Timestamp => "INTEGER",
    }
}

type ItemParamSlot = (String, FieldType);
type ItemParamSlots = (Vec<ItemParamSlot>, HashMap<ItemParamSlot, usize>);

fn item_param_slots(set: &[(Column, Expr)], body: &[RPatch]) -> ItemParamSlots {
    let mut list = vec![];
    let mut map = HashMap::new();
    let mut add = |o: &Operand| {
        if let Operand::ItemParam(name, ty) = o {
            let key = (name.clone(), *ty);
            if !map.contains_key(&key) {
                let idx = list.len();
                map.insert(key.clone(), idx);
                list.push(key);
            }
        }
    };
    for (_, e) in set {
        match e {
            Expr::Operand(o) | Expr::SetAdd(o) | Expr::SetRemove(o) => add(o),
            Expr::Add(a, b) | Expr::Sub(a, b) | Expr::Coalesce(a, b) => {
                add(a);
                add(b);
            }
        }
    }
    for p in body {
        match p {
            RPatch::Set(_, o) | RPatch::Append(_, o, _) | RPatch::Replace(o) => add(o),
            RPatch::Remove(_) => {}
        }
    }
    (list, map)
}

fn exclusion_only(p: &RPred) -> bool {
    match p {
        RPred::Not(b) => matches!(**b, RPred::Exists { .. }),
        RPred::And(ps) => !ps.is_empty() && ps.iter().all(exclusion_only),
        _ => false,
    }
}

fn item_columns(queue: &QueueObj) -> Vec<(String, String, FieldType)> {
    let mut cols: Vec<(String, String, FieldType)> = fireweed_dsl::exec::CLAIMED_COLUMNS
        .iter()
        .map(|(c, t)| (c.to_string(), c.to_string(), *t))
        .collect();
    for (f, d) in &queue.decl.fields {
        cols.push((f.clone(), format!("\"f_{f}\""), d.ty));
    }
    cols
}

fn row_json(cols: &[(String, String, FieldType)], row: &[V]) -> Result<Value> {
    let mut m = serde_json::Map::new();
    for ((name, _, ty), v) in cols.iter().zip(row) {
        m.insert(name.clone(), decode(v, *ty)?);
    }
    Ok(Value::Object(m))
}

fn plain_sets(assigned: &[(Column, String)]) -> Vec<String> {
    let one = |(c, v): &(Column, String)| format!("{} = {v}", Obj::col_name(c));
    assigned.iter().map(one).collect()
}

fn schedule_sets(
    ob: &Obj<'_>,
    assigned: &[(Column, String)],
    leased: LeasedPolicy,
    now: &str,
) -> Vec<String> {
    let mut sets = plain_sets(assigned);
    if ob.kind != Kind::Queue {
        return sets;
    }
    let a = &ob.alias;
    let system = |name: &str| assigned.iter().find(|(c, _)| c.system && c.name == name);
    if let Some((_, state)) = system("state") {
        sets.push(format!(
            "finished_at = CASE {state} WHEN 'pending' THEN NULL ELSE {now} END"
        ));
    }
    if leased != LeasedPolicy::Preserve {
        let exh = ob.exhausted();
        let lapsed = format!("({a}.state = 'leased' AND {a}.due_at <= {now})");
        if system("state").is_none() {
            sets.push(format!(
                "state = (CASE WHEN {a}.state <> 'leased' THEN {a}.state \
                 WHEN {lapsed} AND {exh} THEN 'failed' ELSE 'pending' END)"
            ));
            sets.push(format!(
                "finished_at = CASE WHEN {lapsed} AND {exh} THEN {a}.due_at ELSE {a}.finished_at END"
            ));
        }
        if system("due_at").is_none() {
            sets.push(format!(
                "due_at = (CASE WHEN {a}.state = 'leased' AND {a}.due_at > {now} THEN {now} ELSE {a}.due_at END)"
            ));
        }
    }
    if leased != LeasedPolicy::Preserve || system("state").is_some() {
        sets.push("lease_token = NULL".into());
        sets.push("lease_owner = NULL".into());
    }
    sets
}

fn revision_counter(object: &str) -> String {
    format!("revision:{object}")
}

impl Run<'_> {
    pub fn bump_revision<'o>(
        &mut self,
        objects: impl IntoIterator<Item = &'o String>,
    ) -> Result<()> {
        for o in objects {
            self.counters.take(self.db, &revision_counter(o), 1)?;
        }
        Ok(())
    }

    fn version(&mut self) -> Result<i64> {
        self.counters.take(self.db, "version", 1)
    }

    fn query(&mut self, q: &Q) -> Result<Vec<Vec<V>>> {
        Ok(self.db.query(&q.sql, &q.params)?)
    }

    pub fn statement(&mut self, st: &RStatement) -> Result<Outcome> {
        match st {
            RStatement::InsertQueue(i) => self.insert_queue(i),
            RStatement::InsertTable(i) => self.insert_table(i),
            RStatement::Claim(c) => self.claim(c),
            RStatement::Lock(d) => self.lock(d),
            RStatement::List(l) => self.list(l),
            RStatement::Settle(st) => {
                let ob = Obj::queue(&st.queue, "").for_write();
                let mut q = Q::new(self.now);
                let now = q.now();
                let exh = ob.exhausted();
                let after = format!("({now} + {})", q.int(st.after_ms.saturating_mul(1000)));
                let mut sets: Vec<String> = match st.outcome {
                    Settle::Complete => {
                        vec!["state = 'complete'".into(), format!("finished_at = {now}")]
                    }
                    Settle::Fail => vec!["state = 'failed'".into(), format!("finished_at = {now}")],
                    Settle::Retry => vec![
                        format!("state = CASE WHEN {exh} THEN 'failed' ELSE 'pending' END"),
                        format!("finished_at = CASE WHEN {exh} THEN {now} END"),
                        format!("due_at = {after}"),
                    ],
                    Settle::Release => vec![
                        "state = 'pending'".into(),
                        format!("due_at = {after}"),
                        format!("attempts = max({}.attempts - 1, 0)", ob.alias),
                    ],
                };
                sets.push("lease_token = NULL".into());
                sets.push("lease_owner = NULL".into());
                let done = self.lease_update(&ob, q, sets, &st.set, &st.items)?;
                self.leased(
                    &ob,
                    (&st.body, &st.set, &st.items),
                    (st.require_all, false),
                    done,
                )
            }
            RStatement::Renew(r) => {
                let ob = Obj::queue(&r.queue, "").for_write();
                let mut q = Q::new(self.now);
                let mut sets = vec![];
                if let Some(lease_ms) = r.lease_ms {
                    let now = q.now();
                    let until = format!("({now} + {})", q.int(lease_ms.saturating_mul(1000)));
                    sets.push(format!("due_at = {until}"));
                }
                let done = self.lease_update(&ob, q, sets, &r.set, &r.items)?;
                self.leased(
                    &ob,
                    (&r.body, &r.set, &r.items),
                    (r.require_all, true),
                    done,
                )
            }
            RStatement::Update(u) => self.update(u),
            RStatement::Delete(d) => {
                let skip_leased = |q: &mut Q| {
                    let now = q.now();
                    format!(" AND NOT (o.state = 'leased' AND o.due_at > {now})")
                };
                let extra: Option<&dyn Fn(&mut Q) -> String> =
                    if d.obj.kind() == Kind::Queue && d.leased == DeleteLeasedPolicy::Skip {
                        Some(&skip_leased)
                    } else {
                        None
                    };
                let matched =
                    self.matching(&d.obj, &d.sel, extra, d.step_by, d.limit as i64 + 1)?;
                let total = matched.len() as i64;
                let over = total > d.limit as i64;
                if over && d.on_limit == OnLimit::Reject {
                    return Ok(Outcome::Rejected(RejectReason::LimitExceeded));
                }
                if let Some(u) = unmet(&d.expect, total) {
                    return Ok(u);
                }
                let take_rows = &matched[..matched.len().min(d.limit as usize)];
                let take: Vec<i64> = take_rows.iter().map(|(id, _)| *id).collect();
                self.delete_rows(&Obj::new(&d.obj, "o"), &take)?;
                let mut out = with_met(json!({"matched": total.min(d.limit as i64)}), &d.expect);
                if d.on_limit == OnLimit::Step {
                    out["last"] = json!(take.last());
                    if d.step_by == StepOrder::Key {
                        out["last_key"] = take_rows
                            .last()
                            .and_then(|(_, k)| k.clone())
                            .unwrap_or(Value::Null);
                    }
                    if over {
                        out["more"] = json!(true);
                    }
                }
                Ok(Outcome::Done(out))
            }
            RStatement::Assert(a) => {
                let (sel, expect) = (&a.sel, &a.expect);
                let ob = Obj::new(&a.obj, "o");
                let mut q = Q::new(self.now);
                let cond = self.selection(&ob, &mut q, sel)?;
                let cap =
                    q.int(expect.max.map_or(expect.min.unwrap_or(0), |m| m + 1).max(1) as i64);
                q.sql = format!(
                    "SELECT count(*) FROM (SELECT 1 FROM \"{}\" AS o WHERE {cond} LIMIT {cap})",
                    ob.table
                );
                let n = self.query(&q)?[0][0].int()?;
                let expect = Some(*expect);
                if let Some(u) = unmet(&expect, n) {
                    return Ok(u);
                }
                Ok(Outcome::Done(with_met(json!({"matched": n}), &expect)))
            }
            RStatement::Select(s) => self.select(s),
            RStatement::SetPaused(p) => {
                self.db.exec(
                    "INSERT INTO fw_queue_state (queue, paused) VALUES (?1, ?2) \
                     ON CONFLICT (queue) DO UPDATE SET paused = excluded.paused",
                    &[Val::T(p.queue.name.clone()), Val::I(i64::from(p.paused))],
                )?;
                Ok(Outcome::Done(json!({})))
            }
        }
    }

    fn selection(&self, ob: &Obj<'_>, q: &mut Q, sel: &Selection) -> Result<String> {
        let mut conds = vec![ob.live(q)];
        if let Some(p) = &sel.filter {
            conds.push(ob.pred(q, p)?);
        }
        if let Some(ids) = &sel.ids {
            let p = q.bind(ids_json(ids));
            conds.push(format!("o.id IN (SELECT value FROM json_each({p}))"));
        }
        if let Some(Keys::Queue(keys)) = &sel.keys {
            let p = q.list(keys.iter().map(|k| json!(k)).collect());
            conds.push(format!("o.key IN (SELECT value FROM json_each({p}))"));
        }
        if let Some(Keys::Table(keys)) = &sel.keys {
            if keys.is_empty() {
                conds.push("0".into());
            } else {
                let mut alts = vec![];
                for k in keys {
                    let mut parts = vec![];
                    for (f, v) in ob.key.iter().zip(k) {
                        parts.push(format!("o.\"f_{f}\" = {}", ob.operand(q, v)?));
                    }
                    alts.push(format!("({})", parts.join(" AND ")));
                }
                conds.push(format!("({})", alts.join(" OR ")));
            }
        }
        Ok(conds.join(" AND "))
    }

    fn matching(
        &mut self,
        o: &DslObj,
        sel: &Selection,
        extra: Option<&dyn Fn(&mut Q) -> String>,
        step_by: StepOrder,
        cap: i64,
    ) -> Result<Vec<(i64, Option<Value>)>> {
        let ob = Obj::new(o, "o");
        let mut q = Q::new(self.now);
        let mut cond = self.selection(&ob, &mut q, sel)?;
        if let Some(f) = extra {
            cond.push_str(&f(&mut q));
        }
        let n = q.int(cap);
        let hint = if sel.ids.is_some() || matches!(sel.keys, Some(Keys::Table(_))) {
            None
        } else if sel.keys.is_some() {
            Some(format!("{}_key", ob.table))
        } else {
            sel.filter.as_ref().and_then(|f| ob.access_index(f))
        };
        let hint = hint
            .map(|h| format!(" INDEXED BY \"{h}\""))
            .unwrap_or_default();
        if step_by == StepOrder::Key {
            let table = o.table().expect("step_by: key checked for keyed tables");
            let key_cols: Vec<(String, String, FieldType)> = table
                .decl
                .key
                .iter()
                .map(|k| {
                    let ty = table.decl.fields[k].ty;
                    (k.clone(), format!("o.\"f_{k}\""), ty)
                })
                .collect();
            let select_exprs: Vec<&str> = std::iter::once("o.id")
                .chain(key_cols.iter().map(|(_, e, _)| e.as_str()))
                .collect();
            let order_exprs: Vec<&str> = key_cols.iter().map(|(_, e, _)| e.as_str()).collect();
            q.sql = format!(
                "SELECT {} FROM \"{}\" AS o{hint} WHERE {cond} ORDER BY {} LIMIT {n}",
                select_exprs.join(", "),
                ob.table,
                order_exprs.join(", ")
            );
            let rows = self.query(&q)?;
            rows.iter()
                .map(|r| {
                    let id = r[0].int()?;
                    let key_val = if key_cols.len() == 1 {
                        let obj = row_json(&key_cols, &r[1..])?;
                        obj.as_object()
                            .and_then(|m| m.get(&key_cols[0].0))
                            .cloned()
                            .unwrap_or(Value::Null)
                    } else {
                        row_json(&key_cols, &r[1..])?
                    };
                    Ok((id, Some(key_val)))
                })
                .collect()
        } else {
            q.sql = format!(
                "SELECT o.id FROM \"{}\" AS o{hint} WHERE {cond} ORDER BY o.id LIMIT {n}",
                ob.table
            );
            self.query(&q)?
                .iter()
                .map(|r| Ok((r[0].int()?, None)))
                .collect()
        }
    }

    fn delete_rows(&mut self, ob: &Obj<'_>, ids: &[i64]) -> Result<u64> {
        if ids.is_empty() {
            return Ok(0);
        }
        let p = [ids_json(ids)];
        for f in ob.indexed_sets() {
            self.db.exec(
                &format!(
                    "DELETE FROM \"{}\" WHERE id IN (SELECT value FROM json_each(?1))",
                    ob.set_table(&f)
                ),
                &p,
            )?;
        }
        let n = self.db.query(
            &format!(
                "DELETE FROM \"{}\" WHERE id IN (SELECT value FROM json_each(?1)) RETURNING id",
                ob.table
            ),
            &p,
        )?;
        Ok(n.len() as u64)
    }

    fn reindex_sets(&mut self, ob: &Obj<'_>, fields: &[String], ids: &[i64]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let p = [ids_json(ids)];
        for f in fields {
            let x = ob.set_table(f);
            self.db.exec(
                &format!("DELETE FROM \"{x}\" WHERE id IN (SELECT value FROM json_each(?1))"),
                &p,
            )?;
            self.db.exec(
                &format!(
                    "INSERT INTO \"{x}\" (value, id) SELECT j.value, o.id FROM \"{t}\" AS o, json_each(o.\"f_{f}\") AS j \
                     WHERE o.id IN (SELECT value FROM json_each(?1))",
                    t = ob.table
                ),
                &p,
            )?;
        }
        Ok(())
    }

    fn set_fields(ob: &Obj<'_>, set: &[(Column, Expr)]) -> Vec<String> {
        let sets = ob.indexed_sets();
        set.iter()
            .filter(|(c, _)| !c.system && sets.contains(&c.name))
            .map(|(c, _)| c.name.clone())
            .collect()
    }

    fn patch_column(
        &mut self,
        ob: &Obj<'_>,
        col_sql: &str,
        patches: &[RPatch],
        ids: &[i64],
        item_rows: Option<(&[(String, FieldType)], &Val)>,
    ) -> Result<()> {
        if ids.is_empty() || patches.is_empty() {
            return Ok(());
        }
        let b = format!("coalesce({}.{col_sql}, '{{}}')", ob.alias);
        let with_parents = |q: &mut Q, path: &[String]| {
            let whens: String = (1..path.len())
                .map(|i| {
                    let pp = q.text(json_path(&path[..i]));
                    format!(" WHEN json_type({b}, {pp}) <> 'object' THEN json_set({b}, {pp}, json('{{}}'))")
                })
                .collect();
            if whens.is_empty() {
                b.clone()
            } else {
                format!("CASE{whens} ELSE {b} END")
            }
        };
        for p in patches {
            let mut q = Q::new(self.now);
            match p {
                RPatch::Set(path, v) => {
                    let base = with_parents(&mut q, path);
                    let pp = q.text(json_path(path));
                    let v = ob.json_operand(&mut q, v)?;
                    q.sql = format!("{col_sql} = json_set({base}, {pp}, {v})");
                }
                RPatch::Remove(path) => {
                    let pp = q.text(json_path(path));
                    q.sql = format!("{col_sql} = json_remove({b}, {pp})");
                }
                RPatch::Append(path, v, keep) => {
                    let base = with_parents(&mut q, path);
                    let pp = q.text(json_path(path));
                    let v = ob.json_operand(&mut q, v)?;
                    let arr = format!(
                        "(CASE WHEN json_type({b}, {pp}) = 'array' THEN json_extract({b}, {pp}) ELSE '[]' END)"
                    );
                    let app = format!("json_insert({arr}, '$[#]', {v})");
                    let new = match keep {
                        None => app,
                        Some(k) => {
                            let k = q.int(*k as i64);
                            format!(
                                "(SELECT json_group_array(CASE j.type WHEN 'object' THEN json(j.value) \
                                 WHEN 'array' THEN json(j.value) WHEN 'true' THEN json('true') \
                                 WHEN 'false' THEN json('false') WHEN 'null' THEN json('null') ELSE j.value END) \
                                 FROM json_each({app}) AS j WHERE j.key >= json_array_length({app}) - {k})"
                            )
                        }
                    };
                    q.sql = format!("{col_sql} = json_set({base}, {pp}, json({new}))");
                }
                RPatch::Replace(v) => {
                    let v = match v {
                        Operand::Literal(Value::Null, _) => "NULL".to_string(),
                        other => ob.operand(&mut q, other)?,
                    };
                    q.sql = format!("{col_sql} = {v}");
                }
            }
            if let Some((slots, rows_val)) = item_rows {
                let p = q.bind(rows_val.clone());
                let extra_cols: String = slots
                    .iter()
                    .enumerate()
                    .map(|(k, (_, ty))| {
                        format!(
                            ", CAST(j.value ->> {} AS {}) AS p{k}",
                            k + 1,
                            sqlite_cast(*ty)
                        )
                    })
                    .collect();
                q.sql = format!(
                    "UPDATE \"{t}\" SET {set} FROM (SELECT j.value ->> 0 AS id{extra_cols} \
                     FROM json_each({p}) AS j) AS i WHERE \"{t}\".id = i.id",
                    t = ob.table,
                    set = q.sql
                );
            } else {
                let p = q.bind(ids_json(ids));
                q.sql = format!(
                    "UPDATE \"{}\" SET {} WHERE id IN (SELECT value FROM json_each({p}))",
                    ob.table, q.sql
                );
            }
            self.query(&q)?;
        }
        Ok(())
    }

    fn due_items(&mut self, d: &RDue) -> Result<Vec<i64>> {
        let o = &d.queue;
        let paused = self
            .db
            .query_opt(
                "SELECT paused FROM fw_queue_state WHERE queue = ?1",
                &[Val::T(o.name.clone())],
            )?
            .map(|r| r[0].int())
            .transpose()?
            .unwrap_or(0);
        if paused != 0 {
            return Ok(vec![]);
        }
        let ob = Obj::queue(o, "o");
        let mut q = Q::new(self.now);
        let now = q.now();
        let (elig, bound) = match &d.eligible_at {
            Some(e) => {
                let e = ob.operand(&mut q, e)?;
                (e.clone(), format!("max({e}, {now})"))
            }
            None => (now.clone(), now.clone()),
        };
        let mut filt = match &d.filter {
            Some(p) => format!(" AND {}", ob.pred(&mut q, p)?),
            None => String::new(),
        };
        if !d.held.is_empty() {
            let held = q.bind(ids_json(&d.held));
            filt.push_str(&format!(
                " AND o.id NOT IN (SELECT value FROM json_each({held}))"
            ));
        }
        let hint = match &d.filter {
            None => Some(claim_index(&o.name)),
            Some(p) if exclusion_only(p) => Some(claim_index(&o.name)),
            Some(p) => ob.access_index(p),
        };
        let hint = hint
            .map(|h| format!(" INDEXED BY \"{h}\""))
            .unwrap_or_default();
        let desc = if o.decl.priority == PriorityOrder::Desc {
            " DESC"
        } else {
            ""
        };
        let n = q.int(d.limit as i64);
        q.sql = format!(
            "SELECT o.id FROM \"{t}\" AS o{hint} WHERE o.state IN {ACTIVE} AND o.due_at <= {bound} \
             AND (CASE WHEN o.state = 'pending' THEN o.due_at <= {elig} ELSE o.due_at <= {now} AND NOT ({exh}) END){filt} \
             ORDER BY o.due_at, o.priority{desc}, o.id LIMIT {n}",
            t = ob.table,
            exh = ob.exhausted(),
        );
        self.query(&q)?.iter().map(|r| Ok(r[0].int()?)).collect()
    }

    fn lock(&mut self, d: &RDue) -> Result<Outcome> {
        let ids = self.due_items(d)?;
        let mut by_id = self.items_by_id(&d.queue, &ids)?;
        let items = ids.iter().filter_map(|id| by_id.remove(id)).collect();
        Ok(Outcome::Done(Value::Array(items)))
    }

    fn items_by_id(&mut self, queue: &QueueObj, ids: &[i64]) -> Result<BTreeMap<i64, Value>> {
        let cols = item_columns(queue);
        let exprs: Vec<String> = cols.iter().map(|(_, s, _)| format!("o.{s}")).collect();
        let rows = self.db.query(
            &format!(
                "SELECT {} FROM \"{}\" AS o WHERE o.id IN (SELECT value FROM json_each(?1))",
                exprs.join(", "),
                queue_table(&queue.name)
            ),
            &[ids_json(ids)],
        )?;
        let mut out = BTreeMap::new();
        for row in rows {
            out.insert(row[0].int()?, row_json(&cols, &row)?);
        }
        Ok(out)
    }

    fn list(&mut self, l: &RList) -> Result<Outcome> {
        let slots = &l.params;
        let slot_map: HashMap<ItemParamSlot, usize> = slots.iter().cloned().zip(0..).collect();
        let columns = |from: usize| -> String {
            let one = |(k, (_, ty)): (usize, &ItemParamSlot)| {
                format!(
                    ", CAST(j.value ->> {} AS {}) AS p{k}",
                    from + k,
                    sqlite_cast(*ty)
                )
            };
            slots.iter().enumerate().map(one).collect()
        };
        let params = |it: &RListItem| -> Result<Vec<Val>> {
            slots
                .iter()
                .map(|(name, ty)| to_val(&it.params[name], *ty))
                .collect()
        };

        let ob = Obj::new(&l.obj, "o").with_item_params(&slot_map);
        let mut q = Q::new(self.now);
        let now = q.now();
        let mut fits = vec![ob.live(&mut q)];
        if let Some(p) = &l.filter {
            fits.push(ob.pred(&mut q, p)?);
        }
        for (c, e) in l.required() {
            fits.push(format!("{} IS NOT NULL", ob.assign(&mut q, c, e)?));
        }
        for (c, e, rule) in l.merge_rules() {
            let new = ob.assign(&mut q, c, e)?;
            fits.push(merge_ok(rule, &ob.col(&mut q, c), &new));
        }
        if let ListAction::Defer { due } = &l.action {
            fits.push(format!("{} IS NOT NULL", ob.operand(&mut q, due)?));
        }
        fits.push(match &l.action {
            ListAction::Change { leased } if *leased != LeasedPolicy::Skip => "1".into(),
            ListAction::Change { .. } if ob.kind == Kind::Table => "1".into(),
            ListAction::Change { .. } => format!("NOT (o.state = 'leased' AND o.due_at > {now})"),
            _ => format!(
                "(o.state = 'pending' OR (o.state = 'leased' AND NOT (o.due_at <= {now} AND {})))",
                ob.exhausted()
            ),
        });
        let rows = l.items.iter().enumerate().map(|(n, it)| {
            let mut row = vec![Val::I(n as i64)];
            for (v, c) in it.at.iter().zip(&l.by) {
                row.push(to_val(v, c.ty)?);
            }
            row.extend(params(it)?);
            Ok(row)
        });
        let rows = q.bind(rows_json(&rows.collect::<Result<Vec<_>>>()?)?);
        let mut at = String::new();
        let mut on = vec![];
        for (i, c) in l.by.iter().enumerate() {
            at.push_str(&format!(
                ", CAST(j.value ->> {} AS {}) AS at_{i}",
                i + 1,
                sqlite_cast(c.ty)
            ));
            on.push(format!("o.{} = i.at_{i}", Obj::col_name(c)));
        }
        let hint = match l.by.as_slice() {
            [c] if c.system && c.name == "id" => String::new(),
            _ => format!(" INDEXED BY \"{}_key\"", ob.table),
        };
        q.sql = format!(
            "SELECT i.ord, o.id FROM (SELECT j.value ->> 0 AS ord{at}{p} FROM json_each({rows}) AS j) AS i \
             CROSS JOIN \"{t}\" AS o{hint} ON {on} WHERE {fits}",
            p = columns(1 + l.by.len()),
            t = ob.table,
            on = on.join(" AND "),
            fits = fits.join(" AND "),
        );
        let mut found: Vec<(usize, i64)> = vec![];
        for r in self.query(&q)? {
            found.push((r[0].int()? as usize, r[1].int()?));
        }
        let mut out = vec![json!({"changed": false}); l.items.len()];
        if found.is_empty() {
            return Ok(Outcome::Done(Value::Array(out)));
        }

        let ob = Obj::new(&l.obj, "").for_write().with_item_params(&slot_map);
        let mut q = Q::new(self.now);
        let now = q.now();
        let mut assigned = vec![];
        for (c, e) in &l.set {
            assigned.push((c.clone(), ob.assign(&mut q, c, e)?));
        }
        let version = self.version()?;
        let mut sets = vec![
            format!("version = {}", q.int(version)),
            format!("updated_at = {now}"),
        ];
        let free = "lease_token = NULL, lease_owner = NULL";
        match &l.action {
            ListAction::Mark { lease_ms, worker } => {
                let until = q.int(self.now.saturating_add(lease_ms.saturating_mul(1000)));
                sets.push(format!(
                    "state = 'leased', lease_token = lower(hex(randomblob(16))), \
                     lease_owner = {}, due_at = {until}",
                    q.text(worker)
                ));
            }
            ListAction::Defer { due } => {
                let due = ob.operand(&mut q, due)?;
                sets.push(format!("state = 'pending', due_at = {due}, {free}"));
            }
            ListAction::Finish { outcome } => {
                let outcome = ob.operand(&mut q, outcome)?;
                sets.push(format!(
                    "state = CASE {outcome} WHEN 'fail' THEN 'failed' ELSE 'complete' END, \
                     finished_at = {now}, {free}"
                ));
            }
            ListAction::Change { .. } => {
                if let Some(ttl) = l.obj.table().and_then(|t| t.decl.expire_after_write) {
                    let ttl = q.int(ttl.0.saturating_mul(1000));
                    sets.push(format!("expires_at = ({now} + {ttl})"));
                }
            }
        }
        sets.extend(match &l.action {
            ListAction::Change { leased } => schedule_sets(&ob, &assigned, *leased, &now),
            _ => plain_sets(&assigned),
        });
        let rows = found.iter().map(|(n, id)| {
            let mut row = vec![Val::I(*id)];
            row.extend(params(&l.items[*n])?);
            Ok(row)
        });
        let rows = rows_json(&rows.collect::<Result<Vec<_>>>()?)?;
        let p = q.bind(rows.clone());
        q.sql = format!(
            "UPDATE \"{t}\" SET {sets} FROM (SELECT j.value ->> 0 AS id{cols} FROM json_each({p}) AS j) AS i \
             WHERE \"{t}\".id = i.id{returning}",
            t = ob.table,
            sets = sets.join(", "),
            cols = columns(1),
            returning = match &l.action {
                ListAction::Mark { .. } =>
                    format!(" RETURNING \"{t}\".id, \"{t}\".lease_token", t = ob.table),
                _ => String::new(),
            },
        );
        let mut tokens: HashMap<i64, String> = HashMap::new();
        for r in self.query(&q)? {
            tokens.insert(r[0].int()?, r[1].text()?.to_owned());
        }
        let ids: Vec<i64> = found.iter().map(|(_, id)| *id).collect();
        let values = (!slots.is_empty()).then_some((slots.as_slice(), &rows));
        self.patch_column(&ob, "body", &l.body, &ids, values)?;
        for (col, ps) in &l.patches {
            self.patch_column(&ob, &Obj::col_name(col), ps, &ids, values)?;
        }
        let fields = Self::set_fields(&ob, &l.set);
        self.reindex_sets(&ob, &fields, &ids)?;
        for (n, id) in found {
            out[n] = json!({"changed": true, "id": id, "version": version});
            if let Some(token) = tokens.remove(&id) {
                out[n]["token"] = json!(token);
            }
        }
        Ok(Outcome::Done(Value::Array(out)))
    }

    fn claim(&mut self, c: &RClaim) -> Result<Outcome> {
        let o = &c.due.queue;
        let ids = self.due_items(&c.due)?;
        if ids.is_empty() {
            return Ok(Outcome::Done(json!([])));
        }
        let version = self.version()?;
        let cols = item_columns(o);
        let returning: Vec<&str> = cols.iter().map(|(_, s, _)| s.as_str()).collect();
        let until = self.now + c.lease_ms.saturating_mul(1000);
        let sql = format!(
            "UPDATE \"{}\" SET state = 'leased', lease_token = lower(hex(randomblob(16))), lease_owner = ?1, \
             due_at = ?2, attempts = attempts + 1, version = ?3, updated_at = ?4 \
             WHERE id IN (SELECT value FROM json_each(?5)) RETURNING {}, lease_token",
            queue_table(&o.name),
            returning.join(", ")
        );
        let rows = self.db.query(
            &sql,
            &[
                Val::T(c.worker.clone()),
                Val::I(until),
                Val::I(version),
                Val::I(self.now),
                ids_json(&ids),
            ],
        )?;
        let mut by_id: HashMap<i64, Value> = HashMap::new();
        for row in &rows {
            let mut it = row_json(&cols, row)?;
            it["token"] = json!(row[cols.len()].text()?);
            by_id.insert(row[0].int()?, it);
        }
        let items: Vec<Value> = ids.iter().filter_map(|id| by_id.remove(id)).collect();
        Ok(Outcome::Done(Value::Array(items)))
    }

    fn lease_update(
        &mut self,
        ob: &Obj<'_>,
        mut q: Q,
        mut sets: Vec<String>,
        set: &[(Column, Expr)],
        items: &[RLeaseItem],
    ) -> Result<BTreeMap<i64, i64>> {
        let (slots, slot_map) = item_param_slots(set, &[]);
        let ob_with;
        let ob_ref = if slots.is_empty() {
            ob
        } else {
            ob_with = ob.clone().with_item_params(&slot_map);
            &ob_with
        };
        for (c, e) in set {
            let v = ob_ref.assign(&mut q, c, e)?;
            sets.push(format!("{} = {v}", Obj::col_name(c)));
        }
        let version = self.version()?;
        sets.push(format!("version = {}", q.int(version)));
        let now = q.now();
        sets.push(format!("updated_at = {now}"));
        let t = ob.table.clone();
        let mut rows: Vec<Vec<Val>> = Vec::with_capacity(items.len());
        for it in items {
            let mut row = Vec::with_capacity(3 + slots.len());
            row.push(Val::I(it.id));
            row.push(Val::T(it.token.clone()));
            row.push(it.version.map_or(Val::Null, Val::I));
            for (name, ty) in &slots {
                row.push(to_val(it.params.get(name).unwrap_or(&Value::Null), *ty)?);
            }
            rows.push(row);
        }
        let rows_p = q.bind(rows_json(&rows)?);
        let extra_cols: String = slots
            .iter()
            .enumerate()
            .map(|(k, (_, ty))| {
                format!(
                    ", CAST(j.value ->> {} AS {}) AS p{k}",
                    3 + k,
                    sqlite_cast(*ty)
                )
            })
            .collect();
        q.sql = format!(
            "UPDATE \"{t}\" SET {sets} FROM (SELECT j.value ->> 0 AS id, j.value ->> 1 AS tok, \
             j.value ->> 2 AS ver{extra_cols} FROM json_each({rows_p}) AS j) AS i \
             WHERE \"{t}\".id = i.id AND \"{t}\".lease_token = i.tok \
             AND (i.ver IS NULL OR \"{t}\".version = i.ver) \
             AND \"{t}\".state = 'leased' AND \"{t}\".due_at > {now} RETURNING \"{t}\".id, \"{t}\".version",
            sets = sets.join(", ")
        );
        self.query(&q)?
            .iter()
            .map(|r| Ok((r[0].int()?, r[1].int()?)))
            .collect()
    }

    fn leased(
        &mut self,
        ob: &Obj<'_>,
        (body, set, items): (&[RPatch], &[(Column, Expr)], &[RLeaseItem]),
        (require_all, include_version): (bool, bool),
        done: BTreeMap<i64, i64>,
    ) -> Result<Outcome> {
        if require_all && items.iter().any(|it| !done.contains_key(&it.id)) {
            return Ok(Outcome::Rejected(RejectReason::StaleLease));
        }
        let ids: Vec<i64> = done.keys().copied().collect();
        if !body.is_empty() && !ids.is_empty() {
            let (slots, slot_map) = item_param_slots(&[], body);
            if slots.is_empty() {
                self.patch_column(ob, "body", body, &ids, None)?;
            } else {
                let mut rows: Vec<Vec<Val>> = Vec::with_capacity(ids.len());
                for it in items {
                    if !done.contains_key(&it.id) {
                        continue;
                    }
                    let mut row = Vec::with_capacity(1 + slots.len());
                    row.push(Val::I(it.id));
                    for (name, ty) in &slots {
                        row.push(to_val(it.params.get(name).unwrap_or(&Value::Null), *ty)?);
                    }
                    rows.push(row);
                }
                let rows_val = rows_json(&rows)?;
                let ob_with = ob.clone().with_item_params(&slot_map);
                self.patch_column(&ob_with, "body", body, &ids, Some((&slots, &rows_val)))?;
            }
        }
        let fields = Self::set_fields(ob, set);
        self.reindex_sets(ob, &fields, &ids)?;
        Ok(Outcome::Done(Value::Array(
            items
                .iter()
                .map(|it| match done.get(&it.id) {
                    Some(&v) if include_version => {
                        json!({"id": it.id, "status": "ok", "version": v})
                    }
                    Some(_) => json!({"id": it.id, "status": "ok"}),
                    None => json!({"id": it.id, "status": "stale"}),
                })
                .collect(),
        )))
    }

    fn update(&mut self, u: &RUpdate) -> Result<Outcome> {
        let RUpdate {
            obj: o,
            sel,
            set,
            body,
            patches,
            leased,
            limit,
            on_limit,
            step_by,
            expect,
            override_merge,
        } = u;
        let (leased, limit, on_limit, step_by, override_merge) =
            (*leased, *limit, *on_limit, *step_by, *override_merge);
        let skip_leased = |q: &mut Q| {
            let now = q.now();
            format!(" AND NOT (o.state = 'leased' AND o.due_at > {now})")
        };
        let extra: Option<&dyn Fn(&mut Q) -> String> =
            if o.kind() == Kind::Queue && leased == LeasedPolicy::Skip {
                Some(&skip_leased)
            } else {
                None
            };
        let matched = self.matching(o, sel, extra, step_by, limit as i64 + 1)?;
        let total = matched.len() as i64;
        let over = total > limit as i64;
        if over && on_limit == OnLimit::Reject {
            return Ok(Outcome::Rejected(RejectReason::LimitExceeded));
        }
        if let Some(u) = unmet(expect, total) {
            return Ok(u);
        }
        let take_rows = &matched[..matched.len().min(limit as usize)];
        let take: Vec<i64> = take_rows.iter().map(|(id, _)| *id).collect();
        let ob = Obj::new(o, "").for_write();
        let a = ob.alias.clone();
        let mut q = Q::new(self.now);
        let now = q.now();
        let mut assigned: Vec<(Column, String)> = vec![];
        for (c, e) in set {
            assigned.push((c.clone(), ob.assign(&mut q, c, e)?));
        }
        if let (Some(TableObj { decl, .. }), false, false) =
            (o.table(), override_merge, take.is_empty())
        {
            let mut cq = Q::new(self.now);
            let mut rules = vec![];
            for (c, e) in set {
                if let Some(rule) = decl.fields.get(&c.name).and_then(|f| f.merge) {
                    let v = ob.assign(&mut cq, c, e)?;
                    rules.push(merge_ok(rule, &format!("{a}.{}", Obj::col_name(c)), &v));
                }
            }
            if !rules.is_empty() {
                let p = cq.bind(ids_json(&take));
                cq.sql = format!(
                    "SELECT count(*) FROM \"{t}\" AS {a} WHERE {a}.id IN (SELECT value FROM json_each({p})) AND NOT ({})",
                    rules.join(" AND "),
                    t = ob.table
                );
                if self.query(&cq)?[0][0].int()? > 0 {
                    return Ok(Outcome::Rejected(RejectReason::MergeViolation));
                }
            }
        }
        let version = self.version()?;
        let mut sets = vec![
            format!("version = {}", q.int(version)),
            format!("updated_at = {now}"),
        ];
        sets.extend(schedule_sets(&ob, &assigned, leased, &now));
        if let Some(ttl) = o.table().and_then(|t| t.decl.expire_after_write) {
            sets.push(format!(
                "expires_at = ({now} + {})",
                q.int(ttl.0.saturating_mul(1000))
            ));
        }
        if !take.is_empty() {
            let p = q.bind(ids_json(&take));
            q.sql = format!(
                "UPDATE \"{t}\" SET {sets} WHERE id IN (SELECT value FROM json_each({p}))",
                t = ob.table,
                sets = sets.join(", ")
            );
            self.query(&q)?;
            self.patch_column(&ob, "body", body, &take, None)?;
            for (col, ps) in patches {
                self.patch_column(&ob, &Obj::col_name(col), ps, &take, None)?;
            }
            let fields = Self::set_fields(&ob, set);
            self.reindex_sets(&ob, &fields, &take)?;
        }
        let mut out = with_met(json!({"matched": total.min(limit as i64)}), expect);
        if on_limit == OnLimit::Step {
            out["last"] = json!(take.last());
            if step_by == StepOrder::Key {
                out["last_key"] = take_rows
                    .last()
                    .and_then(|(_, k)| k.clone())
                    .unwrap_or(Value::Null);
            }
            if over {
                out["more"] = json!(true);
            }
        }
        Ok(Outcome::Done(out))
    }

    fn select(&mut self, s: &RSelect) -> Result<Outcome> {
        let ob = Obj::new(&s.obj, "o");
        if let Some(k) = &s.seek {
            return self.seek_select(&ob, s, k);
        }
        let mut q = Q::new(self.now);
        let mut cond = vec![ob.live(&mut q)];
        if let Some(p) = &s.filter {
            cond.push(ob.pred(&mut q, p)?);
        }
        let cond = cond.join(" AND ");
        let mut cols: Vec<(String, String, FieldType)> = vec![];
        let mut group = String::new();
        match &s.output {
            Output::Fields(cs) => {
                for c in cs {
                    cols.push((c.name.clone(), ob.col(&mut q, c), c.ty));
                }
            }
            Output::Aggregate { aggs, group_by } => {
                for c in group_by {
                    cols.push((c.name.clone(), ob.col(&mut q, c), c.ty));
                }
                for (name, a) in aggs {
                    let (e, ty) = match a {
                        Agg::Count => ("count(*)".to_string(), FieldType::Int),
                        Agg::Sum(c) => (format!("sum({})", ob.col(&mut q, c)), c.ty),
                        Agg::Min(c) => (format!("min({})", ob.col(&mut q, c)), c.ty),
                        Agg::Max(c) => (format!("max({})", ob.col(&mut q, c)), c.ty),
                        Agg::Avg(c) => (format!("avg({})", ob.col(&mut q, c)), FieldType::Float),
                        Agg::Percentile(c, p) => {
                            (self.percentile(&mut q, s, group_by, c, *p)?, c.ty)
                        }
                    };
                    cols.push((name.clone(), e, ty));
                }
                if !group_by.is_empty() {
                    let pos: Vec<String> = (1..=group_by.len()).map(|i| i.to_string()).collect();
                    group = format!(" GROUP BY {}", pos.join(", "));
                }
            }
        }
        let order = if s.order_by.is_empty() {
            String::new()
        } else {
            let keys: Vec<String> = s
                .order_by
                .iter()
                .map(|(n, desc)| {
                    let i = cols.iter().position(|(c, _, _)| c == n).expect("checked") + 1;
                    let direction = if *desc {
                        "DESC NULLS FIRST"
                    } else {
                        "ASC NULLS LAST"
                    };
                    format!("{i} {direction}")
                })
                .collect();
            format!(" ORDER BY {}", keys.join(", "))
        };
        let n = q.int(s.limit as i64);
        let exprs: Vec<&str> = cols.iter().map(|(_, e, _)| e.as_str()).collect();
        q.sql = format!(
            "SELECT {} FROM \"{}\" AS o WHERE {cond}{group}{order} LIMIT {n}",
            exprs.join(", "),
            ob.table
        );
        let rows = self.query(&q)?;
        let out = rows
            .iter()
            .map(|r| row_json(&cols, r))
            .collect::<Result<Vec<_>>>()?;
        Ok(Outcome::Done(Value::Array(out)))
    }

    fn seek_select(&mut self, ob: &Obj<'_>, s: &RSelect, k: &RSeek) -> Result<Outcome> {
        let Output::Fields(fields) = &s.output else {
            unreachable!("checked")
        };
        let mut revision = 0;
        for o in fireweed_dsl::check::read_objects(s) {
            revision += self.counters.current(self.db, &revision_counter(&o))?;
        }
        let hint = match &k.index {
            SeekIndex::Id => String::new(),
            SeekIndex::Key => format!(" INDEXED BY \"{}_key\"", ob.table),
            SeekIndex::Field(f) => {
                format!(" INDEXED BY \"{}\"", crate::ddl::field_index(&ob.table, f))
            }
        };
        let (dir, cmp) = if k.desc { ("DESC", "<") } else { ("ASC", ">") };
        let mut out = vec![];
        let ty = k.cols[0].ty;
        let edges = s
            .filter
            .as_ref()
            .filter(|_| k.segments().iter().all(|seg| seg.nulls.is_none()))
            .and_then(|p| range_edges(p, &k.cols[0], self.now));
        if let Some(edges) = edges {
            let decision = match k.after.as_ref() {
                None => Some(false),
                Some(after) => cursor_is_tighter(k.desc, &edges, &after[0], ty),
            };
            if let Some(use_cursor) = decision {
                let past = use_cursor
                    && k.after
                        .as_ref()
                        .is_some_and(|after| cursor_past_stop(k.desc, &edges, &after[0], ty));
                if range_is_empty(&edges, ty) || past {
                    return Ok(Outcome::Done(json!({"rows": out, "revision": revision})));
                }
                let after = k.after.as_ref().filter(|_| use_cursor);
                let steps: Vec<Option<usize>> = match after {
                    Some(after) => (0..after.len()).rev().map(Some).collect(),
                    None => vec![None],
                };
                for step in steps {
                    let want = s.limit as usize - out.len();
                    if want == 0 {
                        break;
                    }
                    let mut q = Q::new(self.now);
                    let mut cond = vec![ob.live(&mut q)];
                    let key: Vec<String> = k.cols.iter().map(|c| ob.col(&mut q, c)).collect();
                    if let Some(j) = step {
                        let after = after.expect("a cursor step has its tuple");
                        let skip = k.cols.len() - after.len();
                        for (i, (c, v)) in k.cols[skip..].iter().zip(after).take(j + 1).enumerate()
                        {
                            let lit = q.literal(v, c.ty)?;
                            let op = if i == j { cmp } else { "=" };
                            cond.push(format!("{} {op} {lit}", key[skip + i]));
                        }
                    }
                    if use_cursor {
                        if k.desc {
                            if let Some(edge) = &edges.low {
                                push_edge(&mut cond, &mut q, &key[0], edge, true, ty)?;
                            }
                        } else if let Some(edge) = &edges.high {
                            push_edge(&mut cond, &mut q, &key[0], edge, false, ty)?;
                        }
                    } else {
                        if let Some(edge) = &edges.low {
                            push_edge(&mut cond, &mut q, &key[0], edge, true, ty)?;
                        }
                        if let Some(edge) = &edges.high {
                            push_edge(&mut cond, &mut q, &key[0], edge, false, ty)?;
                        }
                    }
                    let cols: Vec<(String, String, FieldType)> = fields
                        .iter()
                        .map(|c| (c.name.clone(), ob.col(&mut q, c), c.ty))
                        .collect();
                    let order = key
                        .iter()
                        .map(|c| format!("{c} {dir}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let n = q.int(want as i64);
                    let exprs: Vec<&str> = cols.iter().map(|(_, e, _)| e.as_str()).collect();
                    q.sql = format!(
                        "SELECT {} FROM \"{}\" AS o{hint} WHERE {} ORDER BY {order} LIMIT {n}",
                        exprs.join(", "),
                        ob.table,
                        cond.join(" AND ")
                    );
                    for r in self.query(&q)? {
                        out.push(row_json(&cols, &r)?);
                    }
                }
                return Ok(Outcome::Done(json!({"rows": out, "revision": revision})));
            }
        }
        type Range<'a> = (Option<bool>, Option<(usize, usize)>, Option<&'a Vec<Value>>);
        let mut ranges: Vec<Range<'_>> = vec![];
        let segments = k.segments();
        for seg in &segments {
            match &seg.after {
                Some(after) => {
                    for j in (0..after.len()).rev() {
                        ranges.push((seg.nulls, Some((after.len(), j)), Some(after)));
                    }
                }
                None => ranges.push((seg.nulls, None, None)),
            }
        }
        for (nulls, step, after) in ranges {
            let want = s.limit as usize - out.len();
            if want == 0 {
                break;
            }
            let mut q = Q::new(self.now);
            let mut cond = vec![ob.live(&mut q)];
            if let Some(p) = &s.filter {
                cond.push(ob.pred(&mut q, p)?);
            }
            let key: Vec<String> = k.cols.iter().map(|c| ob.col(&mut q, c)).collect();
            match nulls {
                Some(true) => cond.push(format!("{} IS NULL", key[0])),
                Some(false) => cond.push(format!("{} IS NOT NULL", key[0])),
                None => {}
            }
            if let (Some((n, j)), Some(after)) = (step, after) {
                let skip = k.cols.len() - n;
                for (i, (c, v)) in k.cols[skip..].iter().zip(after).take(j + 1).enumerate() {
                    let lit = q.literal(v, c.ty)?;
                    let op = if i == j { cmp } else { "=" };
                    cond.push(format!("{} {op} {lit}", key[skip + i]));
                }
            }
            let cols: Vec<(String, String, FieldType)> = fields
                .iter()
                .map(|c| (c.name.clone(), ob.col(&mut q, c), c.ty))
                .collect();
            let order = key
                .iter()
                .map(|c| format!("{c} {dir}"))
                .collect::<Vec<_>>()
                .join(", ");
            let n = q.int(want as i64);
            let exprs: Vec<&str> = cols.iter().map(|(_, e, _)| e.as_str()).collect();
            q.sql = format!(
                "SELECT {} FROM \"{}\" AS o{hint} WHERE {} ORDER BY {order} LIMIT {n}",
                exprs.join(", "),
                ob.table,
                cond.join(" AND ")
            );
            for r in self.query(&q)? {
                out.push(row_json(&cols, &r)?);
            }
        }
        Ok(Outcome::Done(json!({"rows": out, "revision": revision})))
    }

    fn percentile(
        &self,
        q: &mut Q,
        s: &RSelect,
        group_by: &[Column],
        c: &Column,
        p: f64,
    ) -> Result<String> {
        let outer = Obj::new(&s.obj, "o");
        let inner = Obj::new(&s.obj, "o_p");
        let v = inner.col(q, c);
        let mut cond = vec![inner.live(q), format!("{v} IS NOT NULL")];
        if let Some(f) = &s.filter {
            cond.push(inner.pred(q, f)?);
        }
        for g in group_by {
            cond.push(format!("{} IS {}", inner.col(q, g), outer.col(q, g)));
        }
        let p = q.bind(Val::F(p));
        Ok(format!(
            "(SELECT v FROM (SELECT {v} AS v, row_number() OVER (ORDER BY {v}) AS rn, count(*) OVER () AS cnt \
             FROM \"{t}\" AS o_p WHERE {cond}) WHERE rn >= {p} * cnt AND (rn = 1 OR rn - 1 < {p} * cnt))",
            t = inner.table,
            cond = cond.join(" AND ")
        ))
    }

    fn flush_rows(
        &mut self,
        ob: &Obj<'_>,
        insert: &Values,
        consts: &[Val],
        doomed: &mut Vec<i64>,
        rows: &mut Vec<Vec<Val>>,
    ) -> Result<()> {
        self.delete_rows(ob, doomed)?;
        doomed.clear();
        let Some(width) = rows.first().map(Vec::len) else {
            return Ok(());
        };
        let per = (MAX_PARAMS.saturating_sub(consts.len()) / width).max(1);
        for chunk in rows.chunks(per) {
            let mut sql = insert.head.clone();
            let mut p = consts.to_vec();
            for (r, row) in chunk.iter().enumerate() {
                sql.push_str(if r == 0 { "(" } else { ",(" });
                for (i, piece) in insert.tuple.iter().enumerate() {
                    if i > 0 {
                        sql.push_str(", ");
                    }
                    match piece {
                        Piece::Row(c) => {
                            sql.push_str(&format!("?{}", consts.len() + 1 + r * width + c));
                        }
                        Piece::Sql(t) => sql.push_str(t),
                    }
                }
                sql.push(')');
                p.extend(row.iter().cloned());
            }
            self.db.exec(&sql, &p)?;
        }
        rows.clear();
        Ok(())
    }

    fn insert_queue(&mut self, i: &RInsertQueue) -> Result<Outcome> {
        let (o, rows, on_conflict) = (&i.queue, &i.rows, i.on_conflict);
        let decl = &o.decl;
        let ob = Obj::queue(o, "o");
        let retention_us = decl.retention.0.saturating_mul(1000);
        let version = self.version()?;
        let fields: Vec<(&String, FieldType)> =
            decl.fields.iter().map(|(f, d)| (f, d.ty)).collect();
        let cols: String = fields.iter().map(|(f, _)| format!(", \"f_{f}\"")).collect();
        let mut tuple = vec![
            Piece::Row(0),
            Piece::Row(1),
            Piece::Sql("'pending'"),
            Piece::Row(2),
            Piece::Row(3),
            Piece::Sql("0"),
            Piece::Sql("?1"),
            Piece::Sql("?2"),
            Piece::Sql("?2"),
            Piece::Row(4),
        ];
        tuple.extend((0..fields.len()).map(|i| Piece::Row(5 + i)));
        let insert = Values {
            head: format!(
                "INSERT INTO \"{t}\" (id, key, state, priority, due_at, attempts, version, created_at, updated_at, body{cols}) VALUES ",
                t = ob.table
            ),
            tuple,
        };
        let consts = [Val::I(version), Val::I(self.now)];
        let mut known: HashMap<String, (i64, Option<i64>)> = HashMap::new();
        let mut keys: Vec<&String> = rows.iter().filter_map(|r| r.key.as_ref()).collect();
        keys.sort();
        keys.dedup();
        if !keys.is_empty() {
            let found = self.db.query(
                &format!(
                    "SELECT o.key, o.id, o.finished_at FROM json_each(?1) AS j \
                     JOIN \"{}\" AS o ON o.key = CAST(j.value AS TEXT)",
                    ob.table
                ),
                &[Val::T(
                    Value::from(keys.into_iter().cloned().collect::<Vec<_>>()).to_string(),
                )],
            )?;
            for row in found {
                known.insert(
                    row[0].text()?.to_owned(),
                    (row[1].int()?, row[2].opt_int()?),
                );
            }
        }
        let mut out = vec![];
        let mut new_ids = vec![];
        let mut pending = vec![];
        let mut doomed = vec![];
        for r in rows {
            if let Some(k) = &r.key
                && let Some((id, fin)) = known.get(k).copied()
            {
                let expired = fin.is_some_and(|f| f <= self.now - retention_us);
                if !expired {
                    if on_conflict == OnConflict::Reject {
                        return Ok(Outcome::Rejected(RejectReason::KeyConflict));
                    }
                    out.push(json!({"id": id, "key": k, "status": "exists"}));
                    continue;
                }
                doomed.push(id);
            }
            let id = self
                .counters
                .take(self.db, &format!("id:{}", ob.table), 1)?;
            let due = match &r.due {
                Some(d) => timestamp(d)?,
                None => self.now + r.after_ms.saturating_mul(1000),
            };
            let mut p = vec![
                Val::I(id),
                r.key.clone().map_or(Val::Null, Val::T),
                Val::I(r.priority),
                Val::I(due),
                r.body.as_ref().map_or(Val::Null, |b| Val::T(canon(b))),
            ];
            for (f, ty) in &fields {
                p.push(match r.fields.get(*f) {
                    Some(v) => to_val(v, *ty)?,
                    None => Val::Null,
                });
            }
            pending.push(p);
            if let Some(k) = &r.key {
                known.insert(k.clone(), (id, None));
            }
            new_ids.push(id);
            out.push(json!({"id": id, "key": r.key, "status": "inserted"}));
        }
        self.flush_rows(&ob, &insert, &consts, &mut doomed, &mut pending)?;
        let sets = ob.indexed_sets();
        let wob = Obj::queue(o, "").for_write();
        self.reindex_sets(&wob, &sets, &new_ids)?;
        Ok(Outcome::Done(Value::Array(out)))
    }

    fn insert_table(&mut self, i: &RInsertTable) -> Result<Outcome> {
        let (o, rows, on_conflict) = (&i.table, &i.rows, i.on_conflict);
        let decl = &o.decl;
        let ob = Obj::table(o, "o");
        let version = self.version()?;
        let expires = decl
            .expire_after_write
            .map(|d| self.now + d.0.saturating_mul(1000));
        let fields: Vec<(&String, FieldType)> =
            decl.fields.iter().map(|(f, d)| (f, d.ty)).collect();
        let cols: String = fields.iter().map(|(f, _)| format!(", \"f_{f}\"")).collect();
        let mut tuple = vec![
            Piece::Row(0),
            Piece::Sql("?1"),
            Piece::Sql("?2"),
            Piece::Sql("?2"),
            Piece::Sql("?3"),
        ];
        tuple.extend((0..fields.len()).map(|i| Piece::Row(1 + i)));
        let insert = Values {
            head: format!(
                "INSERT INTO \"{t}\" (id, version, created_at, updated_at, expires_at{cols}) VALUES ",
                t = ob.table
            ),
            tuple,
        };
        let consts = [
            Val::I(version),
            Val::I(self.now),
            expires.map_or(Val::Null, Val::I),
        ];
        let row_params = |id: i64, r: &BTreeMap<String, Value>| -> Result<Vec<Val>> {
            let mut p = vec![Val::I(id)];
            for (f, ty) in &fields {
                p.push(match r.get(*f) {
                    Some(v) => to_val(v, *ty)?,
                    None => Val::Null,
                });
            }
            Ok(p)
        };
        let sets = ob.indexed_sets();
        let wob = Obj::table(o, "").for_write();
        if decl.sequenced {
            let last = self
                .db
                .query(
                    "UPDATE fw_sequences SET last = last + ?1 WHERE tbl = ?2 RETURNING last",
                    &[Val::I(rows.len() as i64), Val::T(o.name.clone())],
                )?
                .first()
                .ok_or_else(|| Error::Unavailable(format!("no sequence for {}", o.name)))?[0]
                .int()?;
            let first = last - rows.len() as i64 + 1;
            let mut ids = vec![];
            let mut pending = vec![];
            for (i, r) in rows.iter().enumerate() {
                let id = first + i as i64;
                pending.push(row_params(id, r)?);
                ids.push(id);
            }
            self.flush_rows(&ob, &insert, &consts, &mut vec![], &mut pending)?;
            self.reindex_sets(&wob, &sets, &ids)?;
            return Ok(Outcome::Done(Value::Array(
                ids.iter()
                    .map(|id| json!({"id": id, "status": "inserted"}))
                    .collect(),
            )));
        }
        let row_keys: Vec<Vec<Val>> = rows
            .iter()
            .map(|r| {
                decl.key
                    .iter()
                    .map(|k| to_val(&r[k], decl.fields[k].ty))
                    .collect::<Result<_>>()
            })
            .collect::<Result<_>>()?;
        let mut distinct: Vec<&Vec<Val>> = vec![];
        let mut seen = BTreeSet::new();
        for k in &row_keys {
            if seen.insert(format!("{k:?}")) {
                distinct.push(k);
            }
        }
        let on = decl
            .key
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let cast = match decl.fields[k].ty {
                    FieldType::Float => "REAL",
                    FieldType::Text | FieldType::Json | FieldType::TextSet => "TEXT",
                    FieldType::Int | FieldType::Bool | FieldType::Timestamp => "INTEGER",
                };
                format!("o.\"f_{k}\" = CAST({} AS {cast})", jx_of("j.value", i))
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let found = self.db.query(
            &format!(
                "SELECT j.key, o.id, o.expires_at FROM json_each(?1) AS j JOIN \"{}\" AS o ON {on}",
                ob.table
            ),
            &[rows_json(&distinct)?],
        )?;
        let mut known: HashMap<String, (i64, Option<i64>)> = HashMap::new();
        for row in found {
            let k = format!("{:?}", distinct[row[0].int()? as usize]);
            known.insert(k, (row[1].int()?, row[2].opt_int()?));
        }
        let mut out = vec![];
        let mut touched = vec![];
        let mut pending = vec![];
        let mut doomed = vec![];
        for (r, key) in rows.iter().zip(&row_keys) {
            let kid = format!("{key:?}");
            let Some((id, exp)) = known.get(&kid).copied() else {
                let id = self
                    .counters
                    .take(self.db, &format!("id:{}", ob.table), 1)?;
                pending.push(row_params(id, r)?);
                known.insert(kid, (id, expires));
                touched.push(id);
                out.push(json!({"id": id, "status": "inserted"}));
                continue;
            };
            let expired = exp.is_some_and(|e| e <= self.now);
            match on_conflict {
                OnConflict::Update => {
                    self.flush_rows(&ob, &insert, &consts, &mut doomed, &mut pending)?;
                    known.insert(kid, (id, expires));
                    let given: Vec<&String> = r.keys().filter(|k| !decl.key.contains(*k)).collect();
                    let mut q = Q::new(self.now);
                    let a = &wob.alias;
                    if !expired {
                        let rules: Vec<String> = given
                            .iter()
                            .filter_map(|g| {
                                let rule = decl.fields[*g].merge?;
                                Some((g, rule))
                            })
                            .map(|(g, rule)| {
                                let v = q.literal(&r[*g], decl.fields[*g].ty)?;
                                Ok(merge_ok(rule, &format!("{a}.\"f_{g}\""), &v))
                            })
                            .collect::<Result<_>>()?;
                        if !rules.is_empty() {
                            let idp = q.int(id);
                            q.sql = format!(
                                "SELECT ({}) FROM \"{t}\" AS {a} WHERE {a}.id = {idp}",
                                rules.join(" AND "),
                                t = wob.table
                            );
                            if self.query(&q)?[0][0].int()? == 0 {
                                return Ok(Outcome::Rejected(RejectReason::MergeViolation));
                            }
                            q = Q::new(self.now);
                        }
                    }
                    let mut sets = vec![];
                    for g in &given {
                        let v = q.literal(&r[*g], decl.fields[*g].ty)?;
                        sets.push(format!("\"f_{g}\" = {v}"));
                    }
                    if expired && decl.expire_after_write.is_some() {
                        for f in decl
                            .fields
                            .keys()
                            .filter(|f| !decl.key.contains(*f) && !given.contains(f))
                        {
                            sets.push(format!("\"f_{f}\" = NULL"));
                        }
                    }
                    sets.push(format!("version = {}", q.int(version)));
                    let now = q.now();
                    sets.push(format!("updated_at = {now}"));
                    sets.push(format!(
                        "expires_at = {}",
                        match expires {
                            Some(e) => q.int(e),
                            None => "NULL".into(),
                        }
                    ));
                    let idp = q.int(id);
                    q.sql = format!(
                        "UPDATE \"{}\" SET {} WHERE id = {idp}",
                        wob.table,
                        sets.join(", ")
                    );
                    self.query(&q)?;
                    touched.push(id);
                    out.push(json!({"id": id, "status": "updated"}));
                }
                OnConflict::Merge => {
                    self.flush_rows(&ob, &insert, &consts, &mut doomed, &mut pending)?;
                    known.insert(kid, (id, expires));
                    let given: Vec<&String> = r.keys().filter(|k| !decl.key.contains(*k)).collect();
                    let mut q = Q::new(self.now);
                    let mut sets = vec![];
                    if expired {
                        for g in &given {
                            let v = q.literal(&r[*g], decl.fields[*g].ty)?;
                            sets.push(format!("\"f_{g}\" = {v}"));
                        }
                        if decl.expire_after_write.is_some() {
                            for f in decl
                                .fields
                                .keys()
                                .filter(|f| !decl.key.contains(*f) && !given.contains(f))
                            {
                                sets.push(format!("\"f_{f}\" = NULL"));
                            }
                        }
                    } else if !given.is_empty() {
                        let sel_cols = given
                            .iter()
                            .map(|g| format!("\"f_{g}\""))
                            .collect::<Vec<_>>()
                            .join(", ");
                        let mut rq = Q::new(self.now);
                        let rid = rq.int(id);
                        rq.sql =
                            format!("SELECT {sel_cols} FROM \"{}\" WHERE id = {rid}", wob.table);
                        let existing = self.query(&rq)?.into_iter().next().ok_or_else(|| {
                            Error::Unavailable("conflicting row disappeared during merge".into())
                        })?;
                        let mut advances = true;
                        for (idx, g) in given.iter().enumerate() {
                            if decl.fields[*g].merge == Some(MergeRule::NonDecreasing) {
                                let inc = &r[*g];
                                if inc.is_null() {
                                    advances = false;
                                } else {
                                    let ge = match (decl.fields[*g].ty, &existing[idx]) {
                                        (_, V::Null) => true,
                                        (FieldType::Int, V::I(old)) => {
                                            inc.as_i64().is_some_and(|n| n >= *old)
                                        }
                                        (FieldType::Float, V::F(old)) => {
                                            inc.as_f64().is_some_and(|n| n >= *old)
                                        }
                                        (FieldType::Float, V::I(old)) => {
                                            inc.as_f64().is_some_and(|n| n >= *old as f64)
                                        }
                                        (FieldType::Timestamp, V::I(old)) => inc
                                            .as_str()
                                            .and_then(|s| lower::timestamp(s).ok())
                                            .is_some_and(|n| n >= *old),
                                        _ => false,
                                    };
                                    if !ge {
                                        advances = false;
                                    }
                                }
                            }
                        }
                        for (idx, g) in given.iter().enumerate() {
                            let ty = decl.fields[*g].ty;
                            let inc = &r[*g];
                            match decl.fields[*g].merge {
                                Some(MergeRule::AddOnly) => {
                                    let merged = match (&existing[idx], inc) {
                                        (V::Null, Value::Null) => Value::Null,
                                        (V::Null, v) => v.clone(),
                                        (V::T(old), Value::Null) => {
                                            serde_json::from_str::<Value>(old)
                                                .unwrap_or(Value::Null)
                                        }
                                        (V::T(old), Value::Array(arr)) => {
                                            let mut set: BTreeSet<String> =
                                                serde_json::from_str::<Vec<String>>(old)
                                                    .unwrap_or_default()
                                                    .into_iter()
                                                    .collect();
                                            for item in arr {
                                                if let Some(s) = item.as_str() {
                                                    set.insert(s.to_owned());
                                                }
                                            }
                                            Value::Array(
                                                set.into_iter().map(Value::String).collect(),
                                            )
                                        }
                                        _ => inc.clone(),
                                    };
                                    let v = q.literal(&merged, ty)?;
                                    sets.push(format!("\"f_{g}\" = {v}"));
                                }
                                Some(MergeRule::NonDecreasing) => {
                                    if !inc.is_null() {
                                        let keep_new = match (ty, &existing[idx]) {
                                            (_, V::Null) => true,
                                            (FieldType::Int, V::I(old)) => {
                                                inc.as_i64().is_some_and(|n| n > *old)
                                            }
                                            (FieldType::Float, V::F(old)) => {
                                                inc.as_f64().is_some_and(|n| n > *old)
                                            }
                                            (FieldType::Float, V::I(old)) => {
                                                inc.as_f64().is_some_and(|n| n > *old as f64)
                                            }
                                            (FieldType::Timestamp, V::I(old)) => inc
                                                .as_str()
                                                .and_then(|s| lower::timestamp(s).ok())
                                                .is_some_and(|n| n > *old),
                                            _ => false,
                                        };
                                        if keep_new {
                                            let v = q.literal(inc, ty)?;
                                            sets.push(format!("\"f_{g}\" = {v}"));
                                        }
                                    }
                                }
                                None => {
                                    if advances {
                                        let v = q.literal(inc, ty)?;
                                        sets.push(format!("\"f_{g}\" = {v}"));
                                    }
                                }
                            }
                        }
                    }
                    sets.push(format!("version = {}", q.int(version)));
                    let now = q.now();
                    sets.push(format!("updated_at = {now}"));
                    sets.push(format!(
                        "expires_at = {}",
                        match expires {
                            Some(e) => q.int(e),
                            None => "NULL".into(),
                        }
                    ));
                    let idp = q.int(id);
                    q.sql = format!(
                        "UPDATE \"{}\" SET {} WHERE id = {idp}",
                        wob.table,
                        sets.join(", ")
                    );
                    self.query(&q)?;
                    touched.push(id);
                    out.push(json!({"id": id, "status": "updated"}));
                }
                _ if expired => {
                    doomed.push(id);
                    let id = self
                        .counters
                        .take(self.db, &format!("id:{}", ob.table), 1)?;
                    pending.push(row_params(id, r)?);
                    known.insert(kid, (id, expires));
                    touched.push(id);
                    out.push(json!({"id": id, "status": "inserted"}));
                }
                OnConflict::Reject => return Ok(Outcome::Rejected(RejectReason::KeyConflict)),
                OnConflict::Skip => out.push(json!({"id": id, "status": "exists"})),
            }
        }
        self.flush_rows(&ob, &insert, &consts, &mut doomed, &mut pending)?;
        self.reindex_sets(&wob, &sets, &touched)?;
        Ok(Outcome::Done(Value::Array(out)))
    }
}

struct Edge {
    inclusive: bool,
    value: Value,
}

struct Edges {
    low: Option<Edge>,
    high: Option<Edge>,
}

enum BoundKey {
    Int(i64),
    Float(f64),
    Text(String),
    Bool(bool),
}

fn range_edges(p: &RPred, column: &Column, now: i64) -> Option<Edges> {
    let mut edges = Edges {
        low: None,
        high: None,
    };
    if !absorb_edge(&mut edges, p, column, now) {
        return None;
    }
    if edges.low.is_none() && edges.high.is_none() {
        return None;
    }
    Some(edges)
}

fn absorb_edge(edges: &mut Edges, p: &RPred, column: &Column, now: i64) -> bool {
    match p {
        RPred::And(ps) => !ps.is_empty() && ps.iter().all(|p| absorb_edge(edges, p, column, now)),
        RPred::Cmp(op, a, b) => {
            let Some((low, inclusive, value)) = orient(*op, a, b, column, now) else {
                return false;
            };
            let edge = Edge { inclusive, value };
            if low {
                tighten(&mut edges.low, edge, column.ty, true)
            } else {
                tighten(&mut edges.high, edge, column.ty, false)
            }
        }
        _ => false,
    }
}

fn orient(
    op: CmpOp,
    a: &Operand,
    b: &Operand,
    column: &Column,
    now: i64,
) -> Option<(bool, bool, Value)> {
    let on = |o: &Operand| matches!(o, Operand::Column(c) if c == column);
    let (op, lit) = if on(a) {
        (op, concrete(b, now)?)
    } else if on(b) {
        (
            match op {
                CmpOp::Lt => CmpOp::Gt,
                CmpOp::Gt => CmpOp::Lt,
                CmpOp::Le => CmpOp::Ge,
                CmpOp::Ge => CmpOp::Le,
                other => other,
            },
            concrete(a, now)?,
        )
    } else {
        return None;
    };
    match op {
        CmpOp::Gt => Some((true, false, lit)),
        CmpOp::Ge => Some((true, true, lit)),
        CmpOp::Lt => Some((false, false, lit)),
        CmpOp::Le => Some((false, true, lit)),
        _ => None,
    }
}

fn concrete(o: &Operand, now: i64) -> Option<Value> {
    match o {
        Operand::Literal(v, _) => Some(v.clone()),
        Operand::Now(off) => {
            let us = now.saturating_add(off.saturating_mul(1000));
            Some(Value::String(fireweed_dsl::time::format(us)))
        }
        _ => None,
    }
}

fn tighten(slot: &mut Option<Edge>, next: Edge, ty: FieldType, prefer_greater: bool) -> bool {
    let Some(key) = bound_key(&next.value, ty) else {
        return false;
    };
    match slot {
        None => {
            *slot = Some(next);
            true
        }
        Some(cur) => {
            let Some(have) = bound_key(&cur.value, ty) else {
                return false;
            };
            let replace = match bound_cmp(&key, &have) {
                Some(Ordering::Equal) => {
                    cur.inclusive = cur.inclusive && next.inclusive;
                    false
                }
                Some(Ordering::Greater) if prefer_greater => true,
                Some(Ordering::Less) if !prefer_greater => true,
                Some(_) => false,
                None => return false,
            };
            if replace {
                *slot = Some(next);
            }
            true
        }
    }
}

fn bound_key(v: &Value, ty: FieldType) -> Option<BoundKey> {
    Some(match ty {
        FieldType::Int => BoundKey::Int(v.as_i64()?),
        FieldType::Timestamp => BoundKey::Int(fireweed_dsl::time::parse(v.as_str()?)?),
        FieldType::Float => {
            let n = v.as_f64()?;
            if n.is_nan() {
                return None;
            }
            BoundKey::Float(n)
        }
        FieldType::Text => BoundKey::Text(v.as_str()?.to_owned()),
        FieldType::Bool => BoundKey::Bool(v.as_bool()?),
        FieldType::Json | FieldType::TextSet => return None,
    })
}

fn bound_cmp(a: &BoundKey, b: &BoundKey) -> Option<Ordering> {
    Some(match (a, b) {
        (BoundKey::Int(a), BoundKey::Int(b)) => a.cmp(b),
        (BoundKey::Float(a), BoundKey::Float(b)) => {
            if a == b {
                Ordering::Equal
            } else {
                a.total_cmp(b)
            }
        }
        (BoundKey::Text(a), BoundKey::Text(b)) => a.cmp(b),
        (BoundKey::Bool(a), BoundKey::Bool(b)) => a.cmp(b),
        _ => return None,
    })
}

fn push_edge(
    cond: &mut Vec<String>,
    q: &mut Q,
    col: &str,
    edge: &Edge,
    low: bool,
    ty: FieldType,
) -> Result<()> {
    let lit = q.literal(&edge.value, ty)?;
    let op = match (low, edge.inclusive) {
        (true, true) => ">=",
        (true, false) => ">",
        (false, true) => "<=",
        (false, false) => "<",
    };
    cond.push(format!("{col} {op} {lit}"));
    Ok(())
}

fn cursor_is_tighter(desc: bool, edges: &Edges, cursor: &Value, ty: FieldType) -> Option<bool> {
    let start = if desc { &edges.high } else { &edges.low };
    let Some(edge) = start else {
        return Some(true);
    };
    let cursor = bound_key(cursor, ty)?;
    let edge_key = bound_key(&edge.value, ty)?;
    Some(match bound_cmp(&cursor, &edge_key)? {
        Ordering::Less => desc,
        Ordering::Greater => !desc,
        Ordering::Equal => edge.inclusive,
    })
}

fn range_is_empty(edges: &Edges, ty: FieldType) -> bool {
    let (Some(low), Some(high)) = (&edges.low, &edges.high) else {
        return false;
    };
    let (Some(l), Some(h)) = (bound_key(&low.value, ty), bound_key(&high.value, ty)) else {
        return false;
    };
    match bound_cmp(&l, &h) {
        Some(Ordering::Greater) => true,
        Some(Ordering::Less) => false,
        Some(Ordering::Equal) => !(low.inclusive && high.inclusive),
        None => false,
    }
}

fn cursor_past_stop(desc: bool, edges: &Edges, cursor: &Value, ty: FieldType) -> bool {
    let stop = if desc { &edges.low } else { &edges.high };
    let Some(edge) = stop else {
        return false;
    };
    let (Some(cursor), Some(edge_key)) = (bound_key(cursor, ty), bound_key(&edge.value, ty)) else {
        return false;
    };
    match bound_cmp(&cursor, &edge_key) {
        Some(Ordering::Less) => desc,
        Some(Ordering::Greater) => !desc,
        Some(Ordering::Equal) => !edge.inclusive,
        None => false,
    }
}

impl Run<'_> {
    pub fn sweep_leases(&mut self, queue: &str, limit: i64) -> Result<u64> {
        let schema = self.schema;
        let Some(decl) = schema.queues.get(queue) else {
            return Ok(0);
        };
        let o = DslObj::Queue(QueueObj {
            name: queue.to_owned(),
            decl: decl.clone(),
        });
        let ob = Obj::new(&o, "").for_write();
        let a = &ob.alias;
        let ids: Vec<i64> = self
            .db
            .query(
                &format!(
                    "SELECT id FROM \"{}\" WHERE state = 'leased' AND due_at <= ?1 LIMIT ?2",
                    ob.table
                ),
                &[Val::I(self.now), Val::I(limit)],
            )?
            .iter()
            .map(|r| r[0].int())
            .collect::<std::result::Result<_, _>>()?;
        if ids.is_empty() {
            return Ok(0);
        }
        let version = self.version()?;
        let exh = ob.exhausted();
        self.db.exec(
            &format!(
                "UPDATE \"{t}\" SET state = CASE WHEN {exh} THEN 'failed' ELSE 'pending' END, \
                 finished_at = CASE WHEN {exh} THEN {a}.due_at END, \
                 lease_token = NULL, lease_owner = NULL, version = ?1 \
                 WHERE id IN (SELECT value FROM json_each(?2))",
                t = ob.table
            ),
            &[Val::I(version), ids_json(&ids)],
        )?;
        Ok(ids.len() as u64)
    }

    pub fn sweep_finished(&mut self, queue: &str, limit: i64) -> Result<u64> {
        let schema = self.schema;
        let Some(decl) = schema.queues.get(queue) else {
            return Ok(0);
        };
        let o = DslObj::Queue(QueueObj {
            name: queue.to_owned(),
            decl: decl.clone(),
        });
        let ob = Obj::new(&o, "").for_write();
        let bound = self.now - decl.retention.0.saturating_mul(1000);
        let ids: Vec<i64> = self
            .db
            .query(
                &format!(
                    "SELECT id FROM \"{}\" WHERE finished_at IS NOT NULL AND finished_at <= ?1 LIMIT ?2",
                    ob.table
                ),
                &[Val::I(bound), Val::I(limit)],
            )?
            .iter()
            .map(|r| r[0].int())
            .collect::<std::result::Result<_, _>>()?;
        self.delete_rows(&ob, &ids)
    }

    pub fn sweep_expired(&mut self, table: &str, limit: i64) -> Result<u64> {
        let schema = self.schema;
        let Some(decl) = schema.tables.get(table) else {
            return Ok(0);
        };
        if decl.expire_after_write.is_none() {
            return Ok(0);
        }
        let o = DslObj::Table(TableObj {
            name: table.to_owned(),
            decl: decl.clone(),
        });
        let ob = Obj::new(&o, "").for_write();
        let ids: Vec<i64> = self
            .db
            .query(
                &format!(
                    "SELECT id FROM \"{}\" WHERE expires_at <= ?1 LIMIT ?2",
                    ob.table
                ),
                &[Val::I(self.now), Val::I(limit)],
            )?
            .iter()
            .map(|r| r[0].int())
            .collect::<std::result::Result<_, _>>()?;
        self.delete_rows(&ob, &ids)
    }

    pub fn sweep_requests(&mut self, limit: i64, request_retention_ms: i64) -> Result<u64> {
        let h = self.now - request_retention_ms.saturating_mul(1000);
        self.db.exec(
            "UPDATE fw_space SET horizon = max(coalesce(horizon, ?1), ?1)",
            &[Val::I(h)],
        )?;
        let gone = self.db.query(
            "DELETE FROM fw_requests WHERE request_id IN (SELECT request_id FROM fw_requests \
             WHERE issued_at < (SELECT horizon FROM fw_space) LIMIT ?1) RETURNING 1",
            &[Val::I(limit)],
        )?;
        Ok(gone.len() as u64)
    }

    pub fn rehydrate_claims(&mut self, r: &Resolved, resp: &mut Response) -> Result<()> {
        for (i, queue, ids) in fireweed_dsl::exec::recorded_claims(r, resp) {
            let current = self.items_by_id(queue, &ids)?;
            fireweed_dsl::exec::rehydrate_claim(&mut resp.results[i], current);
        }
        Ok(())
    }
}
