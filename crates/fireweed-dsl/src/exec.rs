//! What API-008 defines once for every executor.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::check::{QueueObj, RStatement, Resolved};
use crate::{Durability, Expect, FieldType, OnUnmet, RejectReason, Rejection, Response, Status};

pub const CLAIMED_COLUMNS: &[(&str, FieldType)] = &[
    ("id", FieldType::Int),
    ("key", FieldType::Text),
    ("attempts", FieldType::Int),
    ("priority", FieldType::Int),
    ("version", FieldType::Int),
    ("body", FieldType::Json),
];

#[derive(Clone, Debug, PartialEq)]
pub enum StatementOutcome {
    Done(Value),
    Rejected(RejectReason),
}

pub fn unmet(expect: &Option<Expect>, matched: i64) -> Option<StatementOutcome> {
    let e = expect.as_ref().filter(|e| !e.holds(matched as u64))?;
    Some(match e.on_unmet {
        OnUnmet::Reject => StatementOutcome::Rejected(RejectReason::ExpectUnmet),
        OnUnmet::Report => StatementOutcome::Done(json!({"matched": matched, "met": false})),
    })
}

pub fn with_met(mut out: Value, expect: &Option<Expect>) -> Value {
    if expect.is_some() {
        out["met"] = json!(true);
    }
    out
}

#[derive(Debug, Default)]
pub struct Results {
    results: Vec<Value>,
    rejected: Option<Rejection>,
}

impl Results {
    /// Records the next outcome; false once the program has rejected.
    pub fn push(&mut self, outcome: StatementOutcome) -> bool {
        match outcome {
            StatementOutcome::Done(v) => self.results.push(v),
            StatementOutcome::Rejected(reason) => {
                self.rejected = Some(Rejection {
                    statement: self.results.len(),
                    reason,
                });
            }
        }
        self.rejected.is_none()
    }

    pub fn is_rejected(&self) -> bool {
        self.rejected.is_some()
    }

    pub fn response(self, request_id: Option<String>, durability: Option<Durability>) -> Response {
        let rejected = self.rejected.is_some();
        Response {
            request_id,
            status: if rejected {
                Status::Rejected
            } else {
                Status::Committed
            },
            rejected: self.rejected,
            results: if rejected { vec![] } else { self.results },
            durability,
            replayed: false,
        }
    }
}

/// Claim results keep only ids and tokens, never item bodies (ADR-027 §5).
pub fn compact_claims(r: &Resolved, resp: &Response) -> Response {
    let mut out = resp.clone();
    for (st, res) in r.statements.iter().zip(out.results.iter_mut()) {
        if matches!(st, RStatement::Claim(_))
            && let Value::Array(items) = res
        {
            for it in items.iter_mut() {
                *it = json!({"id": it["id"], "token": it["token"]});
            }
        }
    }
    out
}

pub fn recorded_claims<'r>(
    r: &'r Resolved,
    resp: &Response,
) -> Vec<(usize, &'r QueueObj, Vec<i64>)> {
    r.statements
        .iter()
        .zip(&resp.results)
        .enumerate()
        .filter_map(|(i, (st, res))| match (st, res) {
            (RStatement::Claim(c), Value::Array(items)) if !items.is_empty() => Some((
                i,
                &c.queue,
                items.iter().filter_map(|it| it["id"].as_i64()).collect(),
            )),
            _ => None,
        })
        .collect()
}

pub fn rehydrate_claim(result: &mut Value, mut current: BTreeMap<i64, Value>) {
    let Value::Array(items) = result else { return };
    for it in items.iter_mut() {
        if let Some(mut v) = it["id"].as_i64().and_then(|id| current.remove(&id)) {
            v["token"] = it["token"].clone();
            *it = v;
        }
    }
}
