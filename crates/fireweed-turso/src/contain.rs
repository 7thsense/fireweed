use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use fireweed_dsl::Schema;

use crate::ddl;
use crate::err::{DataPlaneError, DpResult};
use crate::sql::{Db, V, Val};

const CHUNK: i64 = 10_000;

pub(crate) fn holds_everything(local: &Path, stored: &Path) -> DpResult<bool> {
    let (mut local, mut stored) = (open(local)?, open(stored)?);
    local.run_unbounded(|local| stored.run_unbounded(|stored| compare(local, stored)))
}

fn compare(local: &mut Db, stored: &mut Db) -> DpResult<bool> {
    let Some(want) = space(stored)? else {
        return Ok(true);
    };
    let Some(have) = space(local)? else {
        return Ok(false);
    };
    let objects = |s: &Schema| -> BTreeSet<(String, bool)> {
        let queues = s.queues.keys().map(|q| (ddl::queue_table(q), true));
        let tables = s.tables.keys().map(|t| (ddl::table_table(t), false));
        queues.chain(tables).collect()
    };
    let wanted = objects(&want.schema);
    if have.version < want.version || !wanted.is_subset(&objects(&have.schema)) {
        return Ok(false);
    }
    if !holds_horizon(have.horizon, want.horizon) {
        return Ok(false);
    }
    if !holds_pause(local, stored)? {
        return Ok(false);
    }
    for (table, name) in [("fw_counters", "name"), ("fw_sequences", "tbl")] {
        if !counts_as_far(local, stored, table, name)? {
            return Ok(false);
        }
    }
    if !holds_requests(local, stored, have.horizon)? {
        return Ok(false);
    }
    for (table, is_queue) in &wanted {
        if !holds_rows(local, stored, table, *is_queue)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn holds_horizon(local: Option<i64>, stored: Option<i64>) -> bool {
    match (local, stored) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(local), Some(stored)) => local >= stored,
    }
}

fn holds_pause(local: &mut Db, stored: &mut Db) -> DpResult<bool> {
    let paused = |db: &mut Db| -> DpResult<HashMap<String, i64>> {
        let mut out = HashMap::new();
        for r in db.query("SELECT queue, paused FROM fw_queue_state", &[])? {
            out.insert(r[0].text()?.to_owned(), r[1].int()?);
        }
        Ok(out)
    };
    let have = paused(local)?;
    let want = paused(stored)?;
    let queues: BTreeSet<_> = have.keys().chain(want.keys()).cloned().collect();
    for queue in queues {
        if have.get(&queue).copied().unwrap_or(0) != want.get(&queue).copied().unwrap_or(0) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn open(path: &Path) -> DpResult<Db> {
    let mut db = Db::open(
        path,
        #[cfg(feature = "probe")]
        None,
    )?;
    for s in ddl::CATALOG {
        db.batch(&ddl::if_not_exists(s))?;
    }
    Ok(db)
}

struct Space {
    version: i64,
    horizon: Option<i64>,
    schema: Schema,
}

fn space(db: &mut Db) -> DpResult<Option<Space>> {
    let Some(r) = db.query_opt("SELECT version, horizon, schema_doc FROM fw_space", &[])? else {
        return Ok(None);
    };
    Ok(Some(Space {
        version: r[0].int()?,
        horizon: r[1].opt_int()?,
        schema: serde_json::from_str(r[2].text()?)
            .map_err(|e| DataPlaneError::Unavailable(format!("stored schema: {e}")))?,
    }))
}

fn counts_as_far(local: &mut Db, stored: &mut Db, table: &str, name: &str) -> DpResult<bool> {
    let sql = format!("SELECT {name}, last FROM {table}");
    let mut have = HashMap::new();
    for r in local.query(&sql, &[])? {
        have.insert(r[0].text()?.to_owned(), r[1].int()?);
    }
    for r in stored.query(&sql, &[])? {
        if have.get(r[0].text()?).copied() < Some(r[1].int()?) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn holds_requests(local: &mut Db, stored: &mut Db, horizon: Option<i64>) -> DpResult<bool> {
    let mut after = Val::T(String::new());
    loop {
        let want = stored.query(
            "SELECT request_id, fingerprint, response, issued_at FROM fw_requests \
             WHERE request_id > ?1 ORDER BY request_id LIMIT ?2",
            &[after, Val::I(CHUNK)],
        )?;
        for r in &want {
            let have = local.query_opt(
                "SELECT request_id, fingerprint, response, issued_at FROM fw_requests \
                 WHERE request_id = ?1",
                &[Val::T(r[0].text()?.to_owned())],
            )?;
            let held = match have {
                Some(have) => have == *r,
                None => Some(r[3].int()?) < horizon,
            };
            if !held {
                return Ok(false);
            }
        }
        match want.last() {
            Some(r) => after = Val::T(r[0].text()?.to_owned()),
            None => return Ok(true),
        }
    }
}

fn holds_rows(local: &mut Db, stored: &mut Db, table: &str, is_queue: bool) -> DpResult<bool> {
    let lease = if is_queue { "lease_token" } else { "NULL" };
    let cols = format!("id, created_at, version, updated_at, {lease}");
    let mut after = i64::MIN;
    loop {
        let want = stored.query(
            &format!("SELECT {cols} FROM \"{table}\" WHERE id > ?1 ORDER BY id LIMIT ?2"),
            &[Val::I(after), Val::I(CHUNK)],
        )?;
        let Some(last) = want.last() else {
            return Ok(true);
        };
        let last = last[0].int()?;
        let mut have: HashMap<i64, Vec<V>> = HashMap::new();
        for r in local.query(
            &format!("SELECT {cols} FROM \"{table}\" WHERE id > ?1 AND id <= ?2"),
            &[Val::I(after), Val::I(last)],
        )? {
            have.insert(r[0].int()?, r);
        }
        for r in &want {
            let Some(have) = have.get(&r[0].int()?) else {
                continue;
            };
            let newer = have[1] == r[1] && have[2].int()? > r[2].int()?;
            if !newer && have != r {
                return Ok(false);
            }
        }
        after = last;
    }
}
