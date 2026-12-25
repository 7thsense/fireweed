use std::collections::{BTreeMap, BTreeSet};

use fireweed_dsl::check::{
    Agg, Column, Expr, Keys, Kind, ListAction, Obj as DslObj, Operand, Output, QueueObj, RClaim,
    RDue, RInsertQueue, RInsertTable, RLeaseItem, RList, RPatch, RSeek, RSelect, RStatement,
    RUpdate, Selection, TableObj,
};
use fireweed_dsl::exec::{StatementOutcome as Outcome, unmet, with_met};
use fireweed_dsl::{
    DeleteLeasedPolicy, Expect, FieldType, LeasedPolicy, MergeRule, OnConflict, OnLimit,
    Outcome as Settle, RejectReason, StepOrder, Swept,
};
use serde_json::{Value, json};
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Row};

use crate::ddl::{queue_table, table_table};
use crate::lower::{NOW, Obj, Q, cast, merge_ok};
use crate::{Attempt, Space, rows};

type R = std::result::Result<Outcome, Attempt>;

fn obj(sp: &Space, o: &DslObj) -> Obj {
    Obj::new(&sp.schema_name, o, "o")
}

fn queue_obj(sp: &Space, q: &QueueObj) -> Obj {
    Obj::queue(&sp.schema_name, q, "o")
}

fn table_obj(sp: &Space, t: &TableObj) -> Obj {
    Obj::table(&sp.schema_name, t, "o")
}

async fn query(tx: &Client, q: &Q) -> std::result::Result<Vec<Row>, Attempt> {
    Ok(rows(tx, q).await?)
}

fn parse(text: &str) -> std::result::Result<Value, Attempt> {
    serde_json::from_str(text)
        .map_err(|e| Attempt::Failed(fireweed_dsl::Error::Unavailable(e.to_string())))
}

fn expect_sql(q: &mut Q, count: &str, e: &Option<Expect>) -> String {
    let Some(e) = e else { return "true".into() };
    let mut parts = vec!["true".to_string()];
    if let Some(m) = e.min {
        parts.push(format!("{count} >= {}", q.bind_i64(m as i64)));
    }
    if let Some(m) = e.max {
        parts.push(format!("{count} <= {}", q.bind_i64(m as i64)));
    }
    parts.join(" AND ")
}

pub async fn statement(tx: &Client, sp: &Space, st: &RStatement) -> R {
    match st {
        RStatement::InsertQueue(i) => insert_queue(tx, sp, i).await,
        RStatement::InsertTable(i) => insert_table(tx, sp, i).await,
        RStatement::Claim(c) => claim(tx, sp, c).await,
        RStatement::Lock(d) => lock(tx, sp, d).await,
        RStatement::List(l) => list(tx, sp, l).await,
        RStatement::Settle(st) => {
            let ob = queue_obj(sp, &st.queue);
            let mut q = Q::default();
            let exhausted = ob.exhausted("o");
            let mut sets = match st.outcome {
                Settle::Complete => {
                    vec!["state = 'complete'".into(), format!("finished_at = {NOW}")]
                }
                Settle::Fail => vec!["state = 'failed'".into(), format!("finished_at = {NOW}")],
                Settle::Retry => vec![
                    format!("state = CASE WHEN {exhausted} THEN 'failed' ELSE 'pending' END"),
                    format!("finished_at = CASE WHEN {exhausted} THEN {NOW} END"),
                    format!("due_at = {NOW} + {}", q.duration(st.after_ms)),
                ],
                Settle::Release => vec![
                    "state = 'pending'".into(),
                    format!("due_at = {NOW} + {}", q.duration(st.after_ms)),
                    "attempts = greatest(o.attempts - 1, 0)".into(),
                ],
            };
            sets.push("lease_token = NULL".into());
            sets.push("lease_owner = NULL".into());
            sets.extend(common_sets(&ob, &mut q, &st.set, &st.body));
            lease_update(
                tx,
                &ob,
                q,
                sets,
                (&st.items, &st.set, &st.body),
                (st.require_all, false),
            )
            .await
        }
        RStatement::Renew(r) => {
            let ob = queue_obj(sp, &r.queue);
            let mut q = Q::default();
            let mut sets = vec![];
            if let Some(ms) = r.lease_ms {
                sets.push(format!("due_at = {NOW} + {}", q.duration(ms)));
            }
            sets.extend(common_sets(&ob, &mut q, &r.set, &r.body));
            lease_update(
                tx,
                &ob,
                q,
                sets,
                (&r.items, &r.set, &r.body),
                (r.require_all, true),
            )
            .await
        }
        RStatement::Update(u) => update(tx, sp, u).await,
        RStatement::Delete(d) => {
            let (leased, limit, on_limit, step_by, expect) =
                (d.leased, d.limit, d.on_limit, d.step_by, &d.expect);
            let ob = obj(sp, &d.obj);
            let mut q = Q::default();
            let mut cond = selection(&ob, &mut q, &d.sel);
            if ob.kind == Kind::Queue && leased == DeleteLeasedPolicy::Skip {
                cond.push_str(&format!(
                    " AND NOT (o.state = 'leased' AND o.due_at > {NOW})"
                ));
            }
            let lim = q.bind_i64(limit as i64);
            let lim1 = q.bind_i64(limit as i64 + 1);
            let mut ok = expect_sql(&mut q, "(SELECT c FROM total)", expect);
            if on_limit == OnLimit::Reject {
                ok = format!("(SELECT c FROM total) <= {lim} AND {ok}");
            }
            let (key_cols, order_m, order_take, last_id_sql, last_key_sql) =
                step_order_sql(&ob, step_by);
            q.sql = format!(
                "WITH m AS (SELECT o.id{key_cols} FROM {t} o WHERE {cond} ORDER BY {order_m} LIMIT {lim1} FOR UPDATE),
                 total AS (SELECT count(*) AS c FROM m),
                 take AS (SELECT * FROM m ORDER BY {order_take} LIMIT {lim}),
                 d AS (DELETE FROM {t} o USING take WHERE o.id = take.id AND {ok} RETURNING o.id)
                 SELECT (SELECT c FROM total), {last_id_sql}, {last_key_sql}",
                t = ob.table
            );
            let row = &query(tx, &q).await?[0];
            let total: i64 = row.get(0);
            let last: Option<i64> = row.get(1);
            let last_key: Option<String> = row.get(2);
            let over = total > limit as i64;
            if over && on_limit == OnLimit::Reject {
                return Ok(Outcome::Rejected(RejectReason::LimitExceeded));
            }
            if let Some(unmet) = unmet(expect, total) {
                return Ok(unmet);
            }
            let mut out = with_met(json!({"matched": total.min(limit as i64)}), expect);
            if on_limit == OnLimit::Step {
                out["last"] = json!(last);
                if step_by == StepOrder::Key {
                    out["last_key"] = match last_key {
                        Some(raw) => parse(&raw)?,
                        None => Value::Null,
                    };
                }
                if over {
                    out["more"] = json!(true);
                }
            }
            Ok(Outcome::Done(out))
        }
        RStatement::Assert(a) => {
            let expect = &a.expect;
            let ob = obj(sp, &a.obj);
            let mut q = Q::default();
            let cond = selection(&ob, &mut q, &a.sel);
            let cap =
                q.bind_i64(expect.max.map_or(expect.min.unwrap_or(0), |m| m + 1).max(1) as i64);
            q.sql = format!(
                "SELECT count(*) FROM (SELECT 1 FROM {} o WHERE {cond} LIMIT {cap} FOR SHARE) x",
                ob.table
            );
            let n: i64 = query(tx, &q).await?[0].get(0);
            let expect = Some(*expect);
            if let Some(unmet) = unmet(&expect, n) {
                return Ok(unmet);
            }
            Ok(Outcome::Done(with_met(json!({"matched": n}), &expect)))
        }
        RStatement::Select(s) => select(tx, sp, s).await,
        RStatement::SetPaused(sp_) => {
            let mut q = Q::default();
            let name = q.bind(Some(sp_.queue.name.clone()));
            let p = q.bind(Some(sp_.paused.to_string()));
            q.sql = format!(
                "INSERT INTO \"{}\".fw_queue_state (queue, paused) VALUES ({name}, {p}::boolean)
                 ON CONFLICT (queue) DO UPDATE SET paused = EXCLUDED.paused",
                sp.schema_name
            );
            query(tx, &q).await?;
            Ok(Outcome::Done(json!({})))
        }
    }
}

fn due_items(sp: &Space, ob: &Obj, q: &mut Q, d: &RDue, columns: &str) -> String {
    let (elig, bound) = match &d.eligible_at {
        Some(e) => {
            let e = ob.operand(q, e);
            (e.clone(), format!("greatest({e}, {NOW})"))
        }
        None => (NOW.to_string(), NOW.to_string()),
    };
    let mut filter = d
        .filter
        .as_ref()
        .map(|p| format!(" AND {}", ob.pred(q, p)))
        .unwrap_or_default();
    if !d.held.is_empty() {
        filter.push_str(&format!(" AND o.id <> ALL({})", q.bind_ids(&d.held)));
    }
    let queue = q.bind(Some(d.queue.name.clone()));
    let n = q.bind_i64(d.limit as i64);
    format!(
        "SELECT {columns} FROM {t} o
           WHERE o.state IN ('pending', 'leased') AND o.due_at <= {bound}
             AND ((o.state = 'pending' AND o.due_at <= {elig})
                  OR (o.state = 'leased' AND o.due_at <= {NOW} AND NOT ({exhausted}))){filter}
             AND NOT EXISTS (SELECT 1 FROM \"{s}\".fw_queue_state p WHERE p.queue = {queue} AND p.paused)
           ORDER BY o.due_at, o.priority{desc}, o.id
           LIMIT {n}
           FOR UPDATE SKIP LOCKED",
        t = ob.table,
        s = sp.schema_name,
        exhausted = ob.exhausted("o"),
        desc = descending(&d.queue),
    )
}

fn descending(queue: &QueueObj) -> &'static str {
    match queue.decl.priority {
        fireweed_dsl::PriorityOrder::Desc => " DESC",
        fireweed_dsl::PriorityOrder::Asc => "",
    }
}

async fn claim(tx: &Client, sp: &Space, c: &RClaim) -> R {
    let ob = queue_obj(sp, &c.due.queue);
    let mut q = Q::default();
    let due = due_items(
        sp,
        &ob,
        &mut q,
        &c.due,
        "o.id, o.due_at AS prev_due, o.priority",
    );
    let worker = q.bind(Some(c.worker.clone()));
    let lease = q.duration(c.lease_ms);
    let item = item_json(&c.due.queue, &ob);
    q.sql = format!(
        "WITH c AS ({due}),
         u AS (
           UPDATE {t} o SET state = 'leased', lease_token = gen_random_uuid()::text, lease_owner = {worker},
             due_at = {NOW} + {lease}, attempts = o.attempts + 1, version = {ver}, updated_at = {NOW}
           FROM c WHERE o.id = c.id
           RETURNING c.prev_due, c.priority, o.id, {item} AS j)
         SELECT j::text FROM u ORDER BY prev_due, priority{desc}, id",
        t = ob.table,
        ver = ob.next_version(),
        desc = descending(&c.due.queue),
    );
    items(tx, &q).await
}

async fn lock(tx: &Client, sp: &Space, d: &RDue) -> R {
    let ob = queue_obj(sp, &d.queue);
    let mut q = Q::default();
    let item = format!("{}::text", ob.json_of(&item_columns(&d.queue)));
    q.sql = due_items(sp, &ob, &mut q, d, &item);
    items(tx, &q).await
}

async fn items(tx: &Client, q: &Q) -> R {
    let items = query(tx, q)
        .await?
        .iter()
        .map(|r| parse(r.get(0)))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Outcome::Done(Value::Array(items)))
}

async fn list(tx: &Client, sp: &Space, l: &RList) -> R {
    let ob = obj(sp, &l.obj);
    let mut q = Q::default();
    let recs = l.items.iter().enumerate().map(|(n, it)| {
        let mut m = serde_json::Map::new();
        m.insert("ord".into(), json!(n));
        m.insert("params".into(), json!(it.params));
        for (i, v) in it.at.iter().enumerate() {
            m.insert(format!("at_{i}"), v.clone());
        }
        Value::Object(m)
    });
    let recs = q.bind_json(&Value::Array(recs.collect()));
    let mut defs = vec!["ord bigint".to_string(), "params jsonb".to_string()];
    let mut on = vec![];
    for (i, c) in l.by.iter().enumerate() {
        defs.push(format!("at_{i} {}", record_type(c.ty)));
        on.push(format!("o.{} = i.at_{i}", Obj::col_name(c)));
    }

    let mut fits = vec![ob.live()];
    if let Some(p) = &l.filter {
        fits.push(ob.pred(&mut q, p));
    }
    for (c, e) in l.required() {
        fits.push(format!("{} IS NOT NULL", ob.assigned(&mut q, c, e)));
    }
    for (c, e, rule) in l.merge_rules() {
        let new = ob.assigned(&mut q, c, e);
        fits.push(merge_ok(rule, &ob.col(c), &new));
    }
    let open = "(o.state = 'pending' OR (o.state = 'leased' AND NOT";
    let unfinished = format!("{open} (o.due_at <= {NOW} AND {})))", ob.exhausted("o"));

    let mut sets = common_sets(&ob, &mut q, &l.set, &l.body);
    for (col, ps) in &l.patches {
        sets.extend(ob.column_patches(&mut q, col, ps, &l.set));
    }
    let free = "lease_token = NULL, lease_owner = NULL";
    match &l.action {
        ListAction::Mark { lease_ms, worker } => {
            fits.push(unfinished);
            sets.push("state = 'leased', lease_token = gen_random_uuid()::text".into());
            sets.push(format!("lease_owner = {}", q.bind(Some(worker.clone()))));
            sets.push(format!("due_at = {NOW} + {}", q.duration(*lease_ms)));
        }
        ListAction::Defer { due } => {
            fits.push(unfinished);
            let due = ob.operand(&mut q, due);
            fits.push(format!("{due} IS NOT NULL"));
            sets.push(format!("state = 'pending', due_at = {due}, {free}"));
        }
        ListAction::Finish { outcome } => {
            fits.push(unfinished);
            let outcome = ob.operand(&mut q, outcome);
            sets.push(format!(
                "state = CASE {outcome} WHEN 'fail' THEN 'failed' ELSE 'complete' END"
            ));
            sets.push(format!("finished_at = {NOW}, {free}"));
        }
        ListAction::Change { leased } => {
            if ob.kind == Kind::Queue && *leased == LeasedPolicy::Skip {
                fits.push(format!("NOT (o.state = 'leased' AND o.due_at > {NOW})"));
            }
            sets.extend(schedule_sets(&ob, &l.set, *leased));
            if let Some(ttl) = l.obj.table().and_then(|t| t.decl.expire_after_write) {
                sets.push(format!("expires_at = {NOW} + {}", q.duration(ttl.0)));
            }
        }
    }
    let token = match &l.action {
        ListAction::Mark { .. } => "o.lease_token",
        _ => "NULL::text",
    };
    q.sql = format!(
        "WITH held AS (
           SELECT o.*, i.ord AS item_ord, i.params AS item_params
           FROM jsonb_to_recordset({recs}) AS i({defs})
           JOIN {t} o ON {on} ORDER BY o.id FOR UPDATE OF o),
         m AS (
           SELECT o.id, i.ord, i.params FROM held o
           CROSS JOIN LATERAL (SELECT o.item_ord AS ord, o.item_params AS params) i
           WHERE {fits})
         UPDATE {t} o SET {sets} FROM m i WHERE o.id = i.id
         RETURNING i.ord, o.id, o.version, {token}",
        t = ob.table,
        defs = defs.join(", "),
        on = on.join(" AND "),
        fits = fits.join(" AND "),
        sets = sets.join(", "),
    );
    let mut out = vec![json!({"changed": false}); l.items.len()];
    for r in query(tx, &q).await? {
        let (ord, id, version): (i64, i64, i64) = (r.get(0), r.get(1), r.get(2));
        let mut it = json!({"changed": true, "id": id, "version": version});
        if let Some(token) = r.get::<_, Option<String>>(3) {
            it["token"] = json!(token);
        }
        out[ord as usize] = it;
    }
    Ok(Outcome::Done(Value::Array(out)))
}

fn schedule_sets(ob: &Obj, set: &[(Column, Expr)], leased: LeasedPolicy) -> Vec<String> {
    let mut sets = vec![];
    let system = |name: &str| set.iter().find(|(c, _)| c.system && c.name == name);
    let sets_state = system("state").is_some();
    if let Some((_, Expr::Operand(Operand::Literal(Value::String(st), _)))) = system("state") {
        let fin = if st == "pending" { "NULL" } else { NOW };
        sets.push(format!("finished_at = {fin}"));
    }
    if ob.kind == Kind::Queue && leased != LeasedPolicy::Preserve {
        let exhausted = ob.exhausted("o");
        let lapsed = format!("(o.state = 'leased' AND o.due_at <= {NOW})");
        sets.push("lease_token = NULL".into());
        sets.push("lease_owner = NULL".into());
        if !sets_state {
            sets.push(format!(
                "state = CASE WHEN o.state <> 'leased' THEN o.state \
                 WHEN {lapsed} AND {exhausted} THEN 'failed' ELSE 'pending' END"
            ));
            sets.push(format!(
                "finished_at = CASE WHEN {lapsed} AND {exhausted} THEN o.due_at ELSE o.finished_at END"
            ));
        }
        if system("due_at").is_none() {
            sets.push(format!(
                "due_at = CASE WHEN o.state = 'leased' AND o.due_at > {NOW} THEN {NOW} ELSE o.due_at END"
            ));
        }
    } else if sets_state {
        sets.push("lease_token = NULL".into());
        sets.push("lease_owner = NULL".into());
    }
    sets
}

fn common_sets(ob: &Obj, q: &mut Q, set: &[(Column, Expr)], body: &[RPatch]) -> Vec<String> {
    let mut sets: Vec<String> = set.iter().map(|(c, e)| ob.assign(q, c, e)).collect();
    sets.extend(ob.patches(q, body, set));
    sets.push(format!("version = {}", ob.next_version()));
    sets.push(format!("updated_at = {NOW}"));
    sets
}

fn timestamp_item_params(set: &[(Column, Expr)], body: &[RPatch]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut add = |o: &Operand| {
        if let Operand::ItemParam(name, FieldType::Timestamp) = o {
            out.insert(name.clone());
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
    out
}

async fn lease_update(
    tx: &Client,
    ob: &Obj,
    mut q: Q,
    sets: Vec<String>,
    (items, set, body): (&[RLeaseItem], &[(Column, Expr)], &[RPatch]),
    (require_all, include_version): (bool, bool),
) -> R {
    let ts_params = timestamp_item_params(set, body);
    let list = Value::Array(
        items
            .iter()
            .map(|it| {
                let mut params = serde_json::Map::new();
                for (k, v) in &it.params {
                    let v = if ts_params.contains(k) {
                        match v.as_str().and_then(fireweed_dsl::time::parse) {
                            Some(us) => Value::from(fireweed_dsl::time::format(us)),
                            None => v.clone(),
                        }
                    } else {
                        v.clone()
                    };
                    params.insert(k.clone(), v);
                }
                json!({
                    "id": it.id,
                    "token": it.token,
                    "version": it.version,
                    "params": Value::Object(params),
                })
            })
            .collect(),
    );
    let items_p = q.bind_json(&list);
    q.sql = format!(
        "UPDATE {t} o SET {sets}
         FROM jsonb_to_recordset({items_p}) AS i(id bigint, token text, version bigint, params jsonb)
         WHERE o.id = i.id AND o.lease_token = i.token
           AND (i.version IS NULL OR o.version = i.version)
           AND (o.state = 'leased' AND o.due_at > {NOW}) IS TRUE
         RETURNING o.id, o.version",
        t = ob.table,
        sets = sets.join(", "),
    );
    let done: BTreeMap<i64, i64> = query(tx, &q)
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    if require_all && items.iter().any(|it| !done.contains_key(&it.id)) {
        return Ok(Outcome::Rejected(RejectReason::StaleLease));
    }
    Ok(Outcome::Done(Value::Array(
        items
            .iter()
            .map(|it| match done.get(&it.id) {
                Some(&v) if include_version => json!({"id": it.id, "status": "ok", "version": v}),
                Some(_) => json!({"id": it.id, "status": "ok"}),
                None => json!({"id": it.id, "status": "stale"}),
            })
            .collect(),
    )))
}

fn selection(ob: &Obj, q: &mut Q, sel: &Selection) -> String {
    let mut conds = vec![ob.live()];
    if let Some(p) = &sel.filter {
        conds.push(ob.pred(q, p));
    }
    if let Some(ids) = &sel.ids {
        conds.push(format!("o.id = ANY({})", q.bind_ids(ids)));
    }
    if let Some(Keys::Queue(keys)) = &sel.keys {
        let p = q.bind_json(&Value::Array(keys.iter().map(|k| json!(k)).collect()));
        conds.push(format!(
            "o.key = ANY(ARRAY(SELECT jsonb_array_elements_text({p})))"
        ));
    }
    if let Some(Keys::Table(keys)) = &sel.keys {
        if keys.is_empty() {
            conds.push("false".into());
        } else {
            let tuples: Vec<String> = keys
                .iter()
                .map(|k| {
                    format!(
                        "({})",
                        k.iter()
                            .map(|v| ob.operand(q, v))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                })
                .collect();
            let cols: Vec<String> = ob.key.iter().map(|k| format!("o.\"f_{k}\"")).collect();
            conds.push(format!("({}) IN ({})", cols.join(", "), tuples.join(", ")));
        }
    }
    conds.join(" AND ")
}

fn step_order_sql(ob: &Obj, step_by: StepOrder) -> (String, String, String, String, String) {
    if step_by != StepOrder::Key {
        return (
            String::new(),
            "o.id".into(),
            "id".into(),
            "(SELECT max(id) FROM take)".into(),
            "NULL::text".into(),
        );
    }
    let key_cols: String = ob
        .key
        .iter()
        .enumerate()
        .map(|(i, k)| format!(", o.\"f_{k}\" AS __fw_k_{i}"))
        .collect();
    let order_m = ob
        .key
        .iter()
        .map(|k| format!("o.\"f_{k}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let order_take = (0..ob.key.len())
        .map(|i| format!("__fw_k_{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let order_desc = (0..ob.key.len())
        .map(|i| format!("__fw_k_{i} DESC"))
        .collect::<Vec<_>>()
        .join(", ");
    let last_id_sql = format!("(SELECT id FROM take ORDER BY {order_desc} LIMIT 1)");
    let key_json = if ob.key.len() == 1 {
        "to_jsonb(__fw_k_0)::text".to_string()
    } else {
        let pairs: Vec<(String, String)> = ob
            .key
            .iter()
            .enumerate()
            .map(|(i, k)| (k.clone(), format!("__fw_k_{i}")))
            .collect();
        format!("{}::text", ob.json_of(&pairs))
    };
    let last_key_sql = format!("(SELECT {key_json} FROM take ORDER BY {order_desc} LIMIT 1)");
    (key_cols, order_m, order_take, last_id_sql, last_key_sql)
}

async fn update(tx: &Client, sp: &Space, u: &RUpdate) -> R {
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
    let ob = obj(sp, o);
    let mut q = Q::default();
    let mut cond = selection(&ob, &mut q, sel);
    if ob.kind == Kind::Queue && leased == LeasedPolicy::Skip {
        cond.push_str(&format!(
            " AND NOT (o.state = 'leased' AND o.due_at > {NOW})"
        ));
    }
    let rules: Vec<(String, MergeRule)> = match (o.table(), override_merge) {
        (Some(TableObj { decl, .. }), false) => set
            .iter()
            .filter_map(|(c, _)| {
                decl.fields
                    .get(&c.name)
                    .and_then(|f| f.merge)
                    .map(|m| (Obj::col_name(c), m))
            })
            .collect(),
        _ => vec![],
    };
    let olds: String = rules
        .iter()
        .enumerate()
        .map(|(i, (c, _))| format!(", o.{c} AS old_{i}"))
        .collect();
    let mut checks: Vec<String> = rules
        .iter()
        .enumerate()
        .map(|(i, (c, m))| merge_ok(*m, &format!("old.old_{i}"), &format!("o.{c}")))
        .collect();
    checks.push("true".into());

    let mut sets = common_sets(&ob, &mut q, set, body);
    for (col, ps) in patches {
        sets.extend(ob.column_patches(&mut q, col, ps, set));
    }
    sets.extend(schedule_sets(&ob, set, leased));
    if let Some(ttl) = o.table().and_then(|t| t.decl.expire_after_write) {
        sets.push(format!("expires_at = {NOW} + {}", q.duration(ttl.0)));
    }
    let lim = q.bind_i64(limit as i64);
    let lim1 = q.bind_i64(limit as i64 + 1);
    let mut go = expect_sql(&mut q, "(SELECT c FROM total)", expect);
    if on_limit == OnLimit::Reject {
        go = format!("{go} AND (SELECT c FROM total) <= {lim}");
    }
    let (key_cols, order_m, order_take, last_id_sql, last_key_sql) = step_order_sql(&ob, step_by);
    q.sql = format!(
        "WITH m AS (SELECT o.id{key_cols}{olds} FROM {t} o WHERE {cond} ORDER BY {order_m} LIMIT {lim1} FOR UPDATE),
         total AS (SELECT count(*) AS c FROM m),
         take AS (SELECT * FROM m ORDER BY {order_take} LIMIT {lim}),
         u AS (UPDATE {t} o SET {sets} FROM take old WHERE o.id = old.id AND {go} RETURNING {checks} AS ok)
         SELECT (SELECT c FROM total), {last_id_sql}, coalesce((SELECT bool_and(ok) FROM u), true), {last_key_sql}",
        t = ob.table,
        sets = sets.join(", "),
        checks = checks.join(" AND "),
    );
    let r = &query(tx, &q).await?[0];
    let (total, last, ok, last_key): (i64, Option<i64>, bool, Option<String>) =
        (r.get(0), r.get(1), r.get(2), r.get(3));
    let over = total > limit as i64;
    if over && on_limit == OnLimit::Reject {
        return Ok(Outcome::Rejected(RejectReason::LimitExceeded));
    }
    if let Some(unmet) = unmet(expect, total) {
        return Ok(unmet);
    }
    if !ok {
        return Ok(Outcome::Rejected(RejectReason::MergeViolation));
    }
    let mut out = with_met(json!({"matched": total.min(limit as i64)}), expect);
    if on_limit == OnLimit::Step {
        out["last"] = json!(last);
        if step_by == StepOrder::Key {
            out["last_key"] = match last_key {
                Some(raw) => parse(&raw)?,
                None => Value::Null,
            };
        }
        if over {
            out["more"] = json!(true);
        }
    }
    Ok(Outcome::Done(out))
}

fn item_columns(queue: &QueueObj) -> Vec<(String, String)> {
    let mut cols: Vec<(String, String)> = fireweed_dsl::exec::CLAIMED_COLUMNS
        .iter()
        .map(|(c, _)| (c.to_string(), format!("o.{c}")))
        .collect();
    for f in queue.decl.fields.keys() {
        cols.push((f.clone(), format!("o.\"f_{f}\"")));
    }
    cols
}

fn item_json(queue: &QueueObj, ob: &Obj) -> String {
    let mut cols = item_columns(queue);
    cols.push(("token".into(), "o.lease_token".into()));
    ob.json_of(&cols)
}

async fn select(tx: &Client, sp: &Space, s: &RSelect) -> R {
    let ob = obj(sp, &s.obj);
    if let Some(k) = &s.seek {
        return seek_select(tx, sp, &ob, s, k).await;
    }
    let mut q = Q::default();
    let mut cond = vec![ob.live()];
    if let Some(p) = &s.filter {
        cond.push(ob.pred(&mut q, p));
    }
    let (cols, group) = match &s.output {
        Output::Fields(cs) => (
            cs.iter()
                .map(|c| (c.name.clone(), ob.col(c)))
                .collect::<Vec<_>>(),
            String::new(),
        ),
        Output::Aggregate { aggs, group_by } => {
            let mut cols: Vec<(String, String)> = group_by
                .iter()
                .map(|c| (c.name.clone(), ob.col(c)))
                .collect();
            for (name, a) in aggs {
                let e = match a {
                    Agg::Count => "count(*)".to_string(),
                    Agg::Sum(c) => format!("sum({})", ob.col(c)),
                    Agg::Min(c) => format!("min({})", ob.col(c)),
                    Agg::Max(c) => format!("max({})", ob.col(c)),
                    Agg::Avg(c) => format!("avg({})", ob.col(c)),
                    Agg::Percentile(c, p) => format!(
                        "percentile_disc({}::double precision) WITHIN GROUP (ORDER BY {})",
                        q.bind(Some(p.to_string())),
                        ob.col(c)
                    ),
                };
                cols.push((name.clone(), e));
            }
            let group = if group_by.is_empty() {
                String::new()
            } else {
                format!(
                    " GROUP BY {}",
                    group_by
                        .iter()
                        .map(|c| ob.col(c))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            (cols, group)
        }
    };
    let order = if s.order_by.is_empty() {
        String::new()
    } else {
        let keys: Vec<String> = s
            .order_by
            .iter()
            .map(|(n, desc)| {
                let (_, expr) = cols.iter().find(|(name, _)| name == n).expect("checked");
                let direction = if *desc {
                    "DESC NULLS FIRST"
                } else {
                    "ASC NULLS LAST"
                };
                format!("{expr} {direction}")
            })
            .collect();
        format!(" ORDER BY {}", keys.join(", "))
    };
    let n = q.bind_i64(s.limit as i64);
    q.sql = format!(
        "SELECT {}::text FROM {} o WHERE {}{group}{order} LIMIT {n}",
        ob.json_of(&cols),
        ob.table,
        cond.join(" AND ")
    );
    let rs = query(tx, &q).await?;
    let out = rs
        .iter()
        .map(|r| parse(r.get(0)))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Outcome::Done(Value::Array(out)))
}

pub(crate) async fn refuse_unfinished(
    tx: &Client,
    sp: &Space,
    checks: &[RStatement],
) -> std::result::Result<(), Attempt> {
    let mut q = Q::default();
    let mut looks = Vec::with_capacity(checks.len());
    for st in checks {
        let RStatement::Select(s) = st else {
            unreachable!("a retire check is a select")
        };
        let ob = obj(sp, &s.obj);
        let mut cond = vec![ob.live()];
        if let Some(p) = &s.filter {
            cond.push(ob.pred(&mut q, p));
        }
        looks.push(format!(
            "SELECT {}::text WHERE EXISTS (SELECT 1 FROM {} o WHERE {})",
            q.bind(Some(s.obj.name().to_owned())),
            ob.table,
            cond.join(" AND ")
        ));
    }
    q.sql = looks.join(" UNION ALL ");
    match query(tx, &q).await?.first() {
        Some(row) => Err(Attempt::Failed(fireweed_dsl::Error::Unfinished {
            queue: row.get(0),
        })),
        None => Ok(()),
    }
}

pub(crate) async fn hold_off_writers(
    tx: &Client,
    sp: &Space,
    lock_key: i64,
) -> std::result::Result<(), Attempt> {
    let lock = format!(
        "SET LOCAL lock_timeout = '{}ms'; SELECT pg_catalog.pg_advisory_xact_lock({lock_key}); \
         LOCK TABLE \"{}\".fw_revision IN EXCLUSIVE MODE",
        crate::RETIRE_LOCK_TIMEOUT_MS,
        sp.schema_name,
    );
    tx.batch_execute(&lock).await.map_err(|e| match e.code() {
        Some(c) if c.code() == "55P03" => Attempt::Retry {
            #[cfg(feature = "telemetry")]
            detail: None,
        },
        _ => e.into(),
    })
}

pub(crate) async fn bump_revision(
    tx: &Client,
    schema_name: &str,
    objects: &std::collections::BTreeSet<String>,
) -> std::result::Result<(), Attempt> {
    let sql = format!("UPDATE \"{schema_name}\".fw_revision SET n = n + 1 WHERE obj = $1");
    for obj in objects {
        let n = tx
            .execute_typed(sql.as_str(), &[(obj, Type::TEXT)])
            .await
            .map_err(Attempt::from)?;
        if n != 1 {
            return Err(Attempt::Failed(fireweed_dsl::Error::Unavailable(format!(
                "the revision counter of {obj} updated {n} rows, not 1: run upgrade_revision"
            ))));
        }
    }
    Ok(())
}

async fn seek_select(tx: &Client, sp: &Space, ob: &Obj, s: &RSelect, k: &RSeek) -> R {
    let Output::Fields(fields) = &s.output else {
        unreachable!("checked")
    };
    let read: Vec<String> = fireweed_dsl::check::read_objects(s).into_iter().collect();
    let mut rq = Q::default();
    let names = rq.bind_json(&json!(read));
    rq.sql = format!(
        "SELECT count(*), coalesce(sum(n), 0)::bigint FROM \"{}\".fw_revision \
         WHERE obj IN (SELECT jsonb_array_elements_text({names}))",
        sp.schema_name
    );
    let rr = query(tx, &rq).await?;
    let (found, revision): (i64, i64) = (rr[0].get(0), rr[0].get(1));
    if found != read.len() as i64 {
        return Err(Attempt::Failed(fireweed_dsl::Error::Unavailable(
            "the space has no visible revision counter for an object the page reads: run \
             upgrade_revision, and drain writers that predate the counters before serving pages"
                .into(),
        )));
    }
    let cols: Vec<(String, String)> = fields.iter().map(|c| (c.name.clone(), ob.col(c))).collect();
    let key: Vec<String> = k.cols.iter().map(|c| ob.col(c)).collect();
    let (dir, cmp) = if k.desc {
        ("DESC NULLS FIRST", "<")
    } else {
        ("ASC NULLS LAST", ">")
    };
    let order = key
        .iter()
        .map(|c| format!("{c} {dir}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut out = vec![];
    for seg in k.segments() {
        let want = s.limit as usize - out.len();
        if want == 0 {
            break;
        }
        let mut q = Q::default();
        let mut cond = vec![ob.live()];
        if let Some(p) = &s.filter {
            cond.push(ob.pred(&mut q, p));
        }
        match seg.nulls {
            Some(true) => cond.push(format!("{} IS NULL", key[0])),
            Some(false) => cond.push(format!("{} IS NOT NULL", key[0])),
            None => {}
        }
        if let Some(after) = &seg.after {
            let skip = k.cols.len() - after.len();
            let lits: Vec<String> = k.cols[skip..]
                .iter()
                .zip(after)
                .map(|(c, v)| q.literal(v, c.ty))
                .collect();
            cond.push(format!(
                "({}) {cmp} ({})",
                key[skip..].join(", "),
                lits.join(", ")
            ));
        }
        let n = q.bind_i64(want as i64);
        q.sql = format!(
            "SELECT {}::text FROM {} o WHERE {} ORDER BY {order} LIMIT {n}",
            ob.json_of(&cols),
            ob.table,
            cond.join(" AND ")
        );
        for r in query(tx, &q).await? {
            out.push(parse(r.get(0))?);
        }
    }
    Ok(Outcome::Done(json!({"rows": out, "revision": revision})))
}

fn record_type(t: FieldType) -> &'static str {
    match t {
        FieldType::TextSet => "jsonb",
        other => cast(other),
    }
}

fn record_value(e: &str, t: FieldType) -> String {
    match t {
        FieldType::TextSet => format!("fireweed.text_set({e})"),
        _ => e.to_string(),
    }
}

async fn insert_queue(tx: &Client, sp: &Space, i: &RInsertQueue) -> R {
    let (o, rows, on_conflict) = (&i.queue, &i.rows, i.on_conflict);
    let ob = queue_obj(sp, o);
    let decl = &o.decl;
    let mut q = Q::default();
    let recs: Vec<Value> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let mut m = serde_json::Map::new();
            m.insert("ord".into(), json!(i + 1));
            m.insert("key".into(), json!(r.key));
            m.insert("priority".into(), json!(r.priority));
            m.insert("due".into(), json!(r.due));
            m.insert("after_ms".into(), json!(r.after_ms));
            m.insert("body".into(), r.body.clone().unwrap_or(Value::Null));
            for (k, v) in &r.fields {
                m.insert(format!("f_{k}"), v.clone());
            }
            Value::Object(m)
        })
        .collect();
    let recs_again = Value::Array(recs);
    let p = q.bind_json(&recs_again);
    let retention = q.duration(decl.retention.0);
    let mut defs: Vec<String> = [
        "ord bigint",
        "key text",
        "priority bigint",
        "due timestamptz",
        "after_ms bigint",
        "body jsonb",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let mut cols = vec![];
    let mut vals = vec![];
    for (f, d) in &decl.fields {
        defs.push(format!("\"f_{f}\" {}", record_type(d.ty)));
        cols.push(format!("\"f_{f}\""));
        vals.push(record_value(&format!("r.\"f_{f}\""), d.ty));
    }
    let system = [
        "id",
        "state",
        "priority",
        "due_at",
        "attempts",
        "version",
        "lease_owner",
        "lease_token",
        "created_at",
        "updated_at",
        "finished_at",
        "body",
    ];
    let take_over: Vec<String> = system
        .iter()
        .map(|c| c.to_string())
        .chain(cols.iter().cloned())
        .map(|c| format!("{c} = EXCLUDED.{c}"))
        .collect();
    let cols: String = cols.iter().map(|c| format!(", {c}")).collect();
    let vals: String = vals.iter().map(|v| format!(", {v}")).collect();
    q.sql = format!(
        "WITH r AS (
           SELECT r.*, nextval(pg_get_serial_sequence('{t}', 'id')) AS new_id
           FROM jsonb_to_recordset({p}) AS r({defs})),
         ins AS (
           INSERT INTO {t} AS t (id, key, state, priority, due_at, attempts, version, lease_owner, lease_token, created_at, updated_at, finished_at, body{cols})
           SELECT r.new_id, r.key, 'pending', coalesce(r.priority, 0),
                  coalesce(r.due, {NOW} + coalesce(r.after_ms, 0) * interval '1 millisecond'),
                  0, {ver}, NULL, NULL, {NOW}, {NOW}, NULL, r.body{vals}
           FROM r ORDER BY r.ord
           ON CONFLICT (key) DO UPDATE SET {take_over}
             WHERE t.finished_at <= {NOW} - {retention}
           RETURNING t.id)
         SELECT r.key, coalesce(ins.id, e.id), ins.id IS NOT NULL
         FROM r LEFT JOIN ins ON ins.id = r.new_id LEFT JOIN {t} e ON e.key = r.key
         ORDER BY r.ord",
        t = ob.table,
        defs = defs.join(", "),
        take_over = take_over.join(", "),
        ver = ob.next_version(),
    );
    let mut out = vec![];
    for row in query(tx, &q).await? {
        let (key, id, inserted): (Option<String>, Option<i64>, bool) =
            (row.get(0), row.get(1), row.get(2));
        if !inserted && on_conflict == OnConflict::Reject {
            return Ok(Outcome::Rejected(RejectReason::KeyConflict));
        }
        out.push(
            json!({"id": id, "key": key, "status": if inserted { "inserted" } else { "exists" }}),
        );
    }
    refetch_ids(
        tx,
        &ob.table,
        &mut out,
        &recs_again,
        "ord bigint, key text",
        "e.key = r.key",
    )
    .await?;
    Ok(Outcome::Done(Value::Array(out)))
}

async fn refetch_ids(
    tx: &Client,
    table: &str,
    out: &mut [Value],
    recs: &Value,
    defs: &str,
    on: &str,
) -> std::result::Result<(), Attempt> {
    let missing: Vec<i64> = out
        .iter()
        .enumerate()
        .filter(|(_, e)| e["id"].is_null())
        .map(|(i, _)| i as i64 + 1)
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let mut q = Q::default();
    let p = q.bind_json(recs);
    let ords = q.bind_ids(&missing);
    q.sql = format!(
        "SELECT r.ord, e.id FROM jsonb_to_recordset({p}) AS r({defs}) JOIN {table} e ON {on} WHERE r.ord = ANY({ords})"
    );
    for row in query(tx, &q).await? {
        let (ord, id): (i64, i64) = (row.get(0), row.get(1));
        out[ord as usize - 1]["id"] = json!(id);
    }
    Ok(())
}

async fn insert_table(tx: &Client, sp: &Space, i: &RInsertTable) -> R {
    let (o, rows, on_conflict) = (&i.table, &i.rows, i.on_conflict);
    let ob = table_obj(sp, o);
    let decl = &o.decl;
    let mut q = Q::default();
    let recs: Vec<Value> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let mut m: serde_json::Map<String, Value> = r
                .iter()
                .map(|(k, v)| (format!("f_{k}"), v.clone()))
                .collect();
            m.insert("ord".into(), json!(i + 1));
            Value::Object(m)
        })
        .collect();
    let expires = match decl.expire_after_write {
        Some(d) => format!("{NOW} + {}", q.duration(d.0)),
        None => "NULL::timestamptz".into(),
    };
    let recs_again = Value::Array(recs);
    let p = q.bind_json(&recs_again);
    let t = &ob.table;
    let mut defs = vec!["ord bigint".to_string()];
    let mut cols = vec![];
    let mut vals = vec![];
    for (f, d) in &decl.fields {
        defs.push(format!("\"f_{f}\" {}", record_type(d.ty)));
        cols.push(format!("\"f_{f}\""));
        vals.push(record_value(&format!("r.\"f_{f}\""), d.ty));
    }
    let defs = defs.join(", ");
    if decl.sequenced {
        let name = q.bind(Some(o.name.clone()));
        let n = q.bind_i64(rows.len() as i64);
        q.sql = format!(
            "WITH s AS (UPDATE \"{s}\".fw_sequences SET last = last + {n} WHERE tbl = {name} RETURNING last),
             r AS (SELECT * FROM jsonb_to_recordset({p}) AS r({defs}))
             INSERT INTO {t} (id, version, created_at, updated_at, expires_at, {cols})
             SELECT (SELECT last FROM s) - {n} + r.ord, {ver}, {NOW}, {NOW}, {expires}, {vals} FROM r ORDER BY r.ord
             RETURNING id",
            s = sp.schema_name,
            cols = cols.join(", "),
            vals = vals.join(", "),
            ver = ob.next_version(),
        );
        let mut ids: Vec<i64> = query(tx, &q).await?.iter().map(|r| r.get(0)).collect();
        ids.sort_unstable();
        return Ok(Outcome::Done(Value::Array(
            ids.into_iter()
                .map(|id| json!({"id": id, "status": "inserted"}))
                .collect(),
        )));
    }
    let expired = format!("coalesce(t.expires_at <= {NOW}, false)");
    let conflict = match on_conflict {
        OnConflict::Update => {
            let given: Vec<&String> = rows[0].keys().filter(|k| !decl.key.contains(*k)).collect();
            let mut sets: Vec<String> = given
                .iter()
                .map(|g| format!("\"f_{g}\" = EXCLUDED.\"f_{g}\""))
                .collect();
            if decl.expire_after_write.is_some() {
                for f in decl
                    .fields
                    .keys()
                    .filter(|f| !decl.key.contains(*f) && !given.contains(f))
                {
                    sets.push(format!(
                        "\"f_{f}\" = CASE WHEN {expired} THEN NULL ELSE t.\"f_{f}\" END"
                    ));
                }
            }
            sets.push("version = EXCLUDED.version".into());
            sets.push("updated_at = EXCLUDED.updated_at".into());
            sets.push("expires_at = EXCLUDED.expires_at".into());
            let rules: Vec<String> = given
                .iter()
                .filter_map(|g| {
                    decl.fields[*g].merge.map(|m| {
                        format!(
                            "({expired} OR {})",
                            merge_ok(m, &format!("t.\"f_{g}\""), &format!("EXCLUDED.\"f_{g}\""))
                        )
                    })
                })
                .collect();
            let guard = if rules.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", rules.join(" AND "))
            };
            format!("DO UPDATE SET {}{guard}", sets.join(", "))
        }
        OnConflict::Merge => {
            let given: Vec<&String> = rows[0].keys().filter(|k| !decl.key.contains(*k)).collect();
            let nd: Vec<&String> = given
                .iter()
                .copied()
                .filter(|g| decl.fields[*g].merge == Some(MergeRule::NonDecreasing))
                .collect();
            let advances = if nd.is_empty() {
                "true".to_owned()
            } else {
                nd.iter()
                    .map(|m| {
                        format!(
                            "(EXCLUDED.\"f_{m}\" IS NOT NULL AND (t.\"f_{m}\" IS NULL OR EXCLUDED.\"f_{m}\" >= t.\"f_{m}\"))"
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ")
            };
            let mut sets: Vec<String> = given
                .iter()
                .map(|g| match decl.fields[*g].merge {
                    Some(MergeRule::AddOnly) => format!(
                        "\"f_{g}\" = CASE WHEN {expired} THEN EXCLUDED.\"f_{g}\" \
                         WHEN t.\"f_{g}\" IS NULL THEN EXCLUDED.\"f_{g}\" \
                         WHEN EXCLUDED.\"f_{g}\" IS NULL THEN t.\"f_{g}\" \
                         ELSE (SELECT coalesce(array_agg(DISTINCT v COLLATE \"C\" ORDER BY v COLLATE \"C\"), '{{}}') \
                               FROM unnest(t.\"f_{g}\" || EXCLUDED.\"f_{g}\") v) END"
                    ),
                    Some(MergeRule::NonDecreasing) => format!(
                        "\"f_{g}\" = CASE WHEN {expired} THEN EXCLUDED.\"f_{g}\" \
                         ELSE greatest(t.\"f_{g}\", EXCLUDED.\"f_{g}\") END"
                    ),
                    None => format!(
                        "\"f_{g}\" = CASE WHEN {expired} OR ({advances}) THEN EXCLUDED.\"f_{g}\" \
                         ELSE t.\"f_{g}\" END"
                    ),
                })
                .collect();
            if decl.expire_after_write.is_some() {
                for f in decl
                    .fields
                    .keys()
                    .filter(|f| !decl.key.contains(*f) && !given.contains(f))
                {
                    sets.push(format!(
                        "\"f_{f}\" = CASE WHEN {expired} THEN NULL ELSE t.\"f_{f}\" END"
                    ));
                }
            }
            sets.push("version = EXCLUDED.version".into());
            sets.push("updated_at = EXCLUDED.updated_at".into());
            sets.push("expires_at = EXCLUDED.expires_at".into());
            format!("DO UPDATE SET {}", sets.join(", "))
        }
        _ if decl.expire_after_write.is_some() => {
            let take_over: Vec<String> =
                ["id", "version", "created_at", "updated_at", "expires_at"]
                    .iter()
                    .map(|c| c.to_string())
                    .chain(cols.iter().cloned())
                    .map(|c| format!("{c} = EXCLUDED.{c}"))
                    .collect();
            format!("DO UPDATE SET {} WHERE {expired}", take_over.join(", "))
        }
        _ => "DO NOTHING".into(),
    };
    let key: Vec<String> = decl.key.iter().map(|k| format!("\"f_{k}\"")).collect();
    let on = |a: &str| {
        decl.key
            .iter()
            .map(|k| format!("{a}.\"f_{k}\" = r.\"f_{k}\""))
            .collect::<Vec<_>>()
            .join(" AND ")
    };
    q.sql = format!(
        "WITH r AS (
           SELECT r.*, nextval(pg_get_serial_sequence('{t}', 'id')) AS new_id
           FROM jsonb_to_recordset({p}) AS r({defs})),
         ins AS (
           INSERT INTO {t} AS t (id, version, created_at, updated_at, expires_at, {cols})
           SELECT r.new_id, {ver}, {NOW}, {NOW}, {expires}, {vals} FROM r ORDER BY r.ord
           ON CONFLICT ({key}) {conflict}
           RETURNING t.id, t.xmax = 0 AS fresh, {key})
         SELECT coalesce(ins.id, e.id), ins.id IS NOT NULL, coalesce(ins.fresh, false)
         FROM r LEFT JOIN ins ON {on_ins} LEFT JOIN {t} e ON {on_e}
         ORDER BY r.ord",
        cols = cols.join(", "),
        vals = vals.join(", "),
        key = key.join(", "),
        ver = ob.next_version(),
        on_ins = on("ins"),
        on_e = on("e"),
    );
    let mut out = vec![];
    for row in query(tx, &q).await? {
        let (id, returned, fresh): (Option<i64>, bool, bool) = (row.get(0), row.get(1), row.get(2));
        let status = match (returned, on_conflict) {
            (true, OnConflict::Update | OnConflict::Merge) if !fresh => "updated",
            (true, _) => "inserted",
            (false, OnConflict::Update) => {
                return Ok(Outcome::Rejected(RejectReason::MergeViolation));
            }
            (false, OnConflict::Merge) => "updated",
            (false, OnConflict::Reject) => return Ok(Outcome::Rejected(RejectReason::KeyConflict)),
            (false, OnConflict::Skip) => "exists",
        };
        out.push(json!({"id": id, "status": status}));
    }
    let key_defs: Vec<String> = std::iter::once("ord bigint".to_string())
        .chain(
            decl.key
                .iter()
                .map(|k| format!("\"f_{k}\" {}", record_type(decl.fields[k].ty))),
        )
        .collect();
    refetch_ids(tx, t, &mut out, &recs_again, &key_defs.join(", "), &on("e")).await?;
    Ok(Outcome::Done(Value::Array(out)))
}

pub async fn sweep(tx: &Client, sp: &Space, batch: i64) -> std::result::Result<Swept, Attempt> {
    let mut out = Swept::default();
    let mut work: Vec<(bool, String, String, Option<i64>)> = vec![];
    let pick = |t: &str, cond: &str, id: &str| {
        format!("SELECT {id} FROM {t} o WHERE {cond} LIMIT $1::text::bigint FOR UPDATE SKIP LOCKED")
    };
    let aged =
        |col: &str| format!("o.{col} <= {NOW} - $2::text::bigint * interval '1 millisecond'");
    for (name, decl) in &sp.schema.queues {
        let t = queue_table(&sp.schema_name, name);
        let ob = queue_obj(
            sp,
            &QueueObj {
                name: name.clone(),
                decl: decl.clone(),
            },
        );
        let exhausted = ob.exhausted("o");
        let expired = format!("o.state = 'leased' AND o.due_at <= {NOW}");
        work.push((
            true,
            pick(&t, &expired, "id"),
            format!(
                "UPDATE {t} o SET state = CASE WHEN {exhausted} THEN 'failed' ELSE 'pending' END,
                   finished_at = CASE WHEN {exhausted} THEN o.due_at END,
                   lease_token = NULL, lease_owner = NULL, version = {ver}
                 FROM s WHERE o.id = s.id AND {expired}",
                ver = ob.next_version(),
            ),
            None,
        ));
        let done = aged("finished_at");
        work.push((
            false,
            pick(&t, &done, "id"),
            format!("DELETE FROM {t} o USING s WHERE o.id = s.id AND {done}"),
            Some(decl.retention.0),
        ));
    }
    for (name, decl) in &sp.schema.tables {
        if decl.expire_after_write.is_none() {
            continue;
        }
        let t = table_table(&sp.schema_name, name);
        let gone = format!("o.expires_at <= {NOW}");
        work.push((
            false,
            pick(&t, &gone, "id"),
            format!("DELETE FROM {t} o USING s WHERE o.id = s.id AND {gone}"),
            None,
        ));
    }
    tx.execute_typed(
        "UPDATE fireweed.spaces SET horizon = greatest(horizon, fireweed.now() - $2::text::bigint * interval '1 millisecond') \
         WHERE id = $1::text::bigint",
        &[
            (&sp.id.to_string(), Type::TEXT),
            (&sp.schema.request_retention.0.to_string(), Type::TEXT),
        ],
    )
    .await?;
    let r = format!("\"{}\".fw_requests", sp.schema_name);
    let old = format!(
        "o.issued_at < (SELECT horizon FROM fireweed.spaces WHERE id = {})",
        sp.id
    );
    work.push((
        false,
        pick(&r, &old, "request_id"),
        format!("DELETE FROM {r} o USING s WHERE o.request_id = s.request_id AND {old}"),
        None,
    ));
    for (leases, sel, sql, bound) in work {
        let mut params = vec![Some(batch.to_string())];
        params.extend(bound.map(|b| Some(b.to_string())));
        let q = Q {
            sql: format!(
                "WITH s AS MATERIALIZED ({sel}), x AS ({sql} RETURNING 1) SELECT count(*) FROM x"
            ),
            params,
        };
        let n = rows(tx, &q).await?[0].get::<_, i64>(0) as u64;
        if leases {
            out.expired_leases += n;
        } else {
            out.deleted += n;
        }
    }
    Ok(out)
}

pub async fn rehydrate_claims(
    tx: &Client,
    sp: &Space,
    r: &fireweed_dsl::check::Resolved,
    resp: &mut fireweed_dsl::Response,
) -> std::result::Result<(), Attempt> {
    for (i, queue, ids) in fireweed_dsl::exec::recorded_claims(r, resp) {
        let ob = queue_obj(sp, queue);
        let mut q = Q::default();
        let p = q.bind_ids(&ids);
        q.sql = format!(
            "SELECT {}::text FROM {} o WHERE o.id = ANY({p})",
            ob.json_of(&item_columns(queue)),
            ob.table
        );
        let mut current = BTreeMap::new();
        for row in query(tx, &q).await? {
            let v = parse(row.get(0))?;
            current.insert(v["id"].as_i64().unwrap_or_default(), v);
        }
        fireweed_dsl::exec::rehydrate_claim(&mut resp.results[i], current);
    }
    Ok(())
}
