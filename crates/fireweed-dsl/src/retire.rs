//! The typed retire operation, defined once for every executor (API-008 §Retiring finished data).

use std::collections::BTreeSet;

use serde_json::Value;

use crate::check::{self, RStatement};
use crate::exec::StatementOutcome;
use crate::*;

/// Resolves one retire call into the statements an executor runs, in order, in one
/// transaction: a look for unfinished work in every queue of the type, then one bounded
/// delete per object.
pub fn plan(s: &Schema, kind: &str, value: &Value, batch: u32) -> Result<Vec<RStatement>> {
    let decl = s
        .retire
        .get(kind)
        .ok_or_else(|| Error::UnknownRetireType(kind.to_owned()))?;
    if value.is_null() {
        return invalid(format!("retire {kind}: the value is null"));
    }
    let mine = Pred::Eq(vec![
        Value::from(decl.field.as_str()),
        check::literal(value.clone(), decl.ty(s)?)?,
    ]);
    let in_states =
        |states: [&str; 2]| Pred::In(vec![Value::from("state"), Value::from(states.to_vec())]);
    let (queues, tables): (Vec<&String>, Vec<&String>) =
        decl.objects.iter().partition(|o| s.queues.contains_key(*o));
    let mut out = Vec::with_capacity(queues.len() * 2 + tables.len());
    for q in &queues {
        out.push(Statement::Select(Select {
            from: (*q).clone(),
            filter: Some(Pred::And(vec![
                mine.clone(),
                in_states(["pending", "leased"]),
            ])),
            fields: vec!["id".into()],
            aggregate: Default::default(),
            group_by: vec![],
            order_by: vec![],
            limit: 1,
        }));
    }
    let delete = |target: &String, filter: Pred| {
        Statement::Delete(Delete {
            target: target.clone(),
            filter: Some(filter),
            ids: None,
            keys: None,
            leased: DeleteLeasedPolicy::Any,
            limit: Some(batch),
            on_limit: OnLimit::Step,
            step_by: StepOrder::Id,
            expect: None,
        })
    };
    for q in queues {
        let finished = Pred::And(vec![mine.clone(), in_states(["complete", "failed"])]);
        out.push(delete(q, finished));
    }
    for t in tables {
        out.push(delete(t, mine.clone()));
    }
    out.iter()
        .map(|st| check::statement(s, st, &Default::default(), None))
        .collect()
}

/// What the statements of a [`plan`] have done so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    pub retired: Retired,
    /// The tables that lost rows; the commit moves each one's revision by one.
    pub written: BTreeSet<String>,
}

impl Progress {
    /// Records the next outcome. On an error the transaction must roll back.
    pub fn record(&mut self, st: &RStatement, outcome: StatementOutcome) -> Result<()> {
        let done = match outcome {
            StatementOutcome::Done(v) => v,
            StatementOutcome::Rejected(r) => {
                return Err(Error::Unavailable(format!("retire was rejected: {r:?}")));
            }
        };
        match st {
            RStatement::Select(s) if done.as_array().is_some_and(|rows| !rows.is_empty()) => {
                return Err(Error::Unfinished {
                    queue: s.obj.name().to_owned(),
                });
            }
            RStatement::Delete(d) => {
                let n = done["matched"].as_u64().unwrap_or(0);
                self.retired.deleted += n;
                self.retired.more |= done["more"] == Value::Bool(true);
                if n > 0
                    && let Some(table) = d.obj.counted_table_name()
                {
                    self.written.insert(table.to_owned());
                }
            }
            _ => {}
        }
        Ok(())
    }
}
