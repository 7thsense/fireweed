//! What API-008 defines once for every executor: a statement's outcome,
//! `expect` handling, the response, and how a request record keeps and
//! restores claim results. Executors lower statements to their own SQL and
//! use these to give the same results.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::check::{QueueObj, RStatement, Resolved, read_objects};
use crate::{
    Durability, Error, Expect, FieldType, OnUnmet, Program, RejectReason, Rejection, Response,
    Result, Statement, Status,
};

/// The system columns a claimed item reports (API-008 §claim), besides its
/// lease token and its declared fields.
pub const CLAIMED_COLUMNS: &[(&str, FieldType)] = &[
    ("id", FieldType::Int),
    ("key", FieldType::Text),
    ("attempts", FieldType::Int),
    ("priority", FieldType::Int),
    ("version", FieldType::Int),
    ("body", FieldType::Json),
];

/// What one statement did.
#[derive(Clone, Debug, PartialEq)]
pub enum StatementOutcome {
    /// The statement's result (API-008 gives its shape per statement).
    Done(Value),
    /// The statement rejected the program.
    Rejected(RejectReason),
}

/// The outcome of an unmet `expect`, if it is unmet: a rejection, or with
/// `on_unmet: report` a result saying so (API-008 §update). A guarded
/// write has already skipped its changes when the count missed.
pub fn unmet(expect: &Option<Expect>, matched: i64) -> Option<StatementOutcome> {
    let e = expect.as_ref().filter(|e| !e.holds(matched as u64))?;
    Some(match e.on_unmet {
        OnUnmet::Reject => StatementOutcome::Rejected(RejectReason::ExpectUnmet),
        OnUnmet::Report => StatementOutcome::Done(json!({"matched": matched, "met": false})),
    })
}

/// Adds `met: true` to a result when the statement had an `expect`.
pub fn with_met(mut out: Value, expect: &Option<Expect>) -> Value {
    if expect.is_some() {
        out["met"] = json!(true);
    }
    out
}

/// A program's statements, run in order until one rejects.
#[derive(Debug, Default)]
pub struct Results {
    results: Vec<Value>,
    rejected: Option<Rejection>,
}

impl Results {
    /// Records the next statement's outcome. False once the program has
    /// rejected: run no more statements.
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

    /// True if a statement rejected: the executor rolls the statements back
    /// and keeps the request record (API-008 §Transactions).
    pub fn is_rejected(&self) -> bool {
        self.rejected.is_some()
    }

    /// The program's response. A rejected program reports no results.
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

/// The response to record: claim results keep only ids and tokens, so a
/// record never copies item bodies (ADR-027 §5).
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

/// The claims in a recorded response that a replay re-reads: for each claim
/// statement with items, its index, its queue and the item ids.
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

/// Puts re-read items into a replayed claim's result: each item's current
/// fields, with the token the claim granted. `current` is keyed by id.
pub fn rehydrate_claim(result: &mut Value, mut current: BTreeMap<i64, Value>) {
    let Value::Array(items) = result else { return };
    for it in items.iter_mut() {
        if let Some(mut v) = it["id"].as_i64().and_then(|id| current.remove(&id)) {
            v["token"] = it["token"].clone();
            *it = v;
        }
    }
}

/// What one transaction has done so far, as far as its pages are concerned
/// (API-008 §Seek paging). A page's revision is that of the objects it reads;
/// a transaction moves the revision of each object it writes once, last, when
/// it commits. A page that runs inside the transaction reads the revisions
/// that were committed before it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TxPages {
    /// The objects written so far (a program of a batch that committed its
    /// statements, or an earlier statement of this program): the transaction's
    /// commit will move each one's revision by one, however many statements
    /// wrote it.
    pub written: BTreeSet<String>,
    /// The objects read by pages that already reported a pending revision.
    pub pending_pages: BTreeSet<String>,
}

impl TxPages {
    /// True if the transaction has written anything.
    pub fn wrote(&self) -> bool {
        !self.written.is_empty()
    }
}

/// Plans the pages of a program `p`, resolved to `r`, that runs in a
/// transaction in state `before`. The first value holds, for each statement,
/// how far a `page` must move the revision it reads to report the pending one:
/// the number of objects the page reads that the transaction has written,
/// because the page reads rows the transaction itself wrote and each such
/// object publishes one more at commit. It is 0 for every other statement.
/// The second is the transaction's state once `p` has run.
///
/// A write to an object that a pending page read is refused: the page's rows
/// would miss it while the revision it carries would already stand for it. A
/// page that comes before every write to what it reads reports the committed
/// revision, so the commit makes it stale rather than wrong. A write to an
/// object the page did not read is not affected.
pub fn plan_pages(p: &Program, r: &Resolved, before: TxPages) -> Result<(Vec<i64>, TxPages)> {
    let mut state = before;
    let mut pending = Vec::with_capacity(p.statements.len());
    for (i, (st, rs)) in p.statements.iter().zip(&r.statements).enumerate() {
        if st.writes() {
            if let Some(name) = rs.written() {
                if state.pending_pages.contains(name) {
                    return Err(Error::Invalid(format!(
                        "statement {i}: a write to {name} after a page that read its pending \
                         revision; put the writes first, or page in another program \
                         (API-008 §Seek paging)"
                    )));
                }
                state.written.insert(name.to_owned());
            }
        }
        let mut moved = 0;
        if let (Statement::Page(_), RStatement::Select(sel)) = (st, rs) {
            let read = read_objects(sel);
            moved = read.iter().filter(|o| state.written.contains(*o)).count() as i64;
            if moved > 0 {
                state.pending_pages.extend(read);
            }
        }
        pending.push(moved);
    }
    Ok((pending, state))
}

/// A page's result with its revision moved to the pending one, `by` more.
pub fn pending_revision(outcome: StatementOutcome, by: i64) -> StatementOutcome {
    if by == 0 {
        return outcome;
    }
    match outcome {
        StatementOutcome::Done(mut v) => {
            if let Some(n) = v["revision"].as_i64() {
                v["revision"] = json!(n + by);
            }
            StatementOutcome::Done(v)
        }
        other => other,
    }
}
