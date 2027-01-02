//! Checks schemas and resolves programs against them (API-008).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::*;

pub const MAX_STATEMENTS: usize = 64;
pub const MAX_ROWS: usize = 1_000;
pub const MAX_CLAIM: u32 = 1_000;
pub const MAX_UPDATE: u32 = 10_000;
pub const MAX_SELECT: u32 = 10_000;
pub const DEFAULT_UPDATE_LIMIT: u32 = 1_000;
pub const MAX_PROGRAM_BYTES: usize = 8 << 20;
pub const MAX_BATCH: usize = 64;
pub const MAX_RETIRE_OBJECTS: usize = 32;
pub const MAX_SWEEP_BATCH: u32 = 10_000;
pub const MAX_DIGEST_BYTES: usize = 1_024;

const MIN_SCOPE_LIMIT: std::time::Duration = std::time::Duration::from_millis(1);
const MAX_SCOPE_LIMIT: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

pub fn valid_name(n: &str) -> bool {
    let b = n.as_bytes();
    !b.is_empty()
        && b.len() <= 48
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
}

pub fn space_ids(tenant: &str, space: &str) -> Result<()> {
    if tenant.is_empty() {
        return Err(Error::Invalid("the tenant id is empty".into()));
    }
    if space.is_empty() {
        return Err(Error::Invalid("the space id is empty".into()));
    }
    Ok(())
}

pub const QUEUE_COLUMNS: &[(&str, FieldType)] = &[
    ("id", FieldType::Int),
    ("key", FieldType::Text),
    ("state", FieldType::Text),
    ("priority", FieldType::Int),
    ("due_at", FieldType::Timestamp),
    ("attempts", FieldType::Int),
    ("version", FieldType::Int),
    ("lease_owner", FieldType::Text),
    ("created_at", FieldType::Timestamp),
    ("updated_at", FieldType::Timestamp),
    ("finished_at", FieldType::Timestamp),
    ("body", FieldType::Json),
];

pub const TABLE_COLUMNS: &[(&str, FieldType)] = &[
    ("id", FieldType::Int),
    ("version", FieldType::Int),
    ("created_at", FieldType::Timestamp),
    ("updated_at", FieldType::Timestamp),
    ("expires_at", FieldType::Timestamp),
];

pub const KEYED_TABLE_SYSTEM_COLUMNS: &[(&str, FieldType)] = &[
    ("version", FieldType::Int),
    ("created_at", FieldType::Timestamp),
    ("updated_at", FieldType::Timestamp),
    ("expires_at", FieldType::Timestamp),
];

pub fn schema(s: &Schema) -> Result<()> {
    if s.version < 1 {
        return invalid("schema version starts at 1");
    }
    for name in s.queues.keys().chain(s.tables.keys()) {
        if !valid_name(name) {
            return invalid(format!("object name {name:?}"));
        }
    }
    if let Some(n) = s.queues.keys().find(|n| s.tables.contains_key(*n)) {
        return invalid(format!("{n:?} is both a queue and a table"));
    }
    for (qn, q) in &s.queues {
        fields(qn, &q.fields, QUEUE_COLUMNS)?;
        if q.fields.values().any(|f| f.merge.is_some()) {
            return invalid(format!("queue {qn}: merge rules are for table fields"));
        }
    }
    for (tn, t) in &s.tables {
        let reserved = if t.sequenced {
            TABLE_COLUMNS
        } else {
            KEYED_TABLE_SYSTEM_COLUMNS
        };
        fields(tn, &t.fields, reserved)?;
        if t.sequenced && !t.key.is_empty() {
            return invalid(format!("table {tn}: a sequenced table has no key"));
        }
        if !t.sequenced && t.key.is_empty() {
            return invalid(format!("table {tn}: a key is required"));
        }
        let mut seen = BTreeSet::new();
        for k in &t.key {
            let Some(f) = t.fields.get(k) else {
                return invalid(format!("table {tn}: key field {k} is not declared"));
            };
            if matches!(f.ty, FieldType::Json | FieldType::TextSet) || !seen.insert(k) {
                return invalid(format!("table {tn}: key field {k}"));
            }
        }
    }
    let mut reads = BTreeSet::new();
    for r in &s.reads {
        if !valid_name(&r.name) || !reads.insert((&r.name, r.version)) {
            return invalid(format!("read {} version {}", r.name, r.version));
        }
        let params = r
            .params
            .iter()
            .map(|(k, t)| (k.clone(), sample(*t)))
            .collect();
        resolve_select(s, &r.select, &params)
            .map_err(|e| Error::Invalid(format!("read {}: {e}", r.name)))?;
    }
    let mut owner = BTreeMap::new();
    for (n, r) in &s.retire {
        retire(s, n, r)?;
        for o in &r.objects {
            if let Some(other) = owner.insert(o, n) {
                return invalid(format!(
                    "retire {n}: {o} already belongs to {other}; an object has one retire type"
                ));
            }
        }
    }
    Ok(())
}

fn retire(s: &Schema, name: &str, r: &RetireDecl) -> Result<()> {
    if !valid_name(name) {
        return invalid(format!("retire type name {name:?}"));
    }
    if r.objects.is_empty() || r.objects.len() > MAX_RETIRE_OBJECTS {
        return invalid(format!("retire {name}: 1 to {MAX_RETIRE_OBJECTS} objects"));
    }
    let mut seen = BTreeSet::new();
    let mut ty = None;
    for o in &r.objects {
        let Some(f) = s.fields_of(o).map(|fs| fs.get(&r.field)) else {
            return invalid(format!("retire {name}: no queue or table {o:?}"));
        };
        if !seen.insert(o) {
            return invalid(format!("retire {name}: {o} is listed twice"));
        }
        let Some(f) = f else {
            return invalid(format!("retire {name}: {o} has no field {:?}", r.field));
        };
        if !matches!(f.ty, FieldType::Text | FieldType::Int) || ty.is_some_and(|t| t != f.ty) {
            return invalid(format!(
                "retire {name}: {o}.{} must be text or int, the same in every object",
                r.field
            ));
        }
        ty = Some(f.ty);
        let leads_key = s
            .tables
            .get(o)
            .is_some_and(|t| t.key.first() == Some(&r.field));
        if !f.index && !leads_key {
            return invalid(format!("retire {name}: {o}.{} is not indexed", r.field));
        }
    }
    if !r.objects.iter().any(|o| s.queues.contains_key(o)) {
        return invalid(format!(
            "retire {name}: a queue is needed to tell whether the work is finished"
        ));
    }
    Ok(())
}

fn fields(obj: &str, fs: &BTreeMap<String, FieldDecl>, system: &[(&str, FieldType)]) -> Result<()> {
    for (n, f) in fs {
        if !valid_name(n) || system.iter().any(|(s, _)| s == n) {
            return invalid(format!("{obj}: field name {n:?}"));
        }
        let ok = match f.merge {
            None => true,
            Some(MergeRule::AddOnly) => f.ty == FieldType::TextSet,
            Some(MergeRule::NonDecreasing) => {
                matches!(
                    f.ty,
                    FieldType::Int | FieldType::Float | FieldType::Timestamp
                )
            }
        };
        if !ok {
            return invalid(format!("{obj}.{n}: merge rule doesn't fit its type"));
        }
        if f.index && f.ty == FieldType::Json {
            return invalid(format!("{obj}.{n}: a json field can't be indexed"));
        }
    }
    Ok(())
}

fn sample(t: FieldType) -> Value {
    match t {
        FieldType::Text => Value::from(""),
        FieldType::Int => Value::from(0),
        FieldType::Float => Value::from(0.0),
        FieldType::Bool => Value::from(false),
        FieldType::Timestamp => Value::from("2000-01-01T00:00:00Z"),
        FieldType::Json => Value::Null,
        FieldType::TextSet => Value::Array(vec![]),
    }
}

pub fn change(old: &Schema, new: &Schema) -> Result<()> {
    if new.version <= old.version {
        return invalid("a changed schema needs a higher version");
    }
    if new.request_retention < old.request_retention {
        return invalid("request_retention can't shrink");
    }
    for (n, o) in &old.queues {
        let Some(q) = new.queues.get(n) else {
            return invalid(format!("queue {n} removed"));
        };
        if q.max_attempts != o.max_attempts || q.priority != o.priority || q.retention < o.retention
        {
            return invalid(format!(
                "queue {n}: only retention may change, and only grow"
            ));
        }
        kept_fields(n, &o.fields, &q.fields)?;
    }
    for (n, o) in &old.tables {
        let Some(t) = new.tables.get(n) else {
            return invalid(format!("table {n} removed"));
        };
        if t.key != o.key
            || t.sequenced != o.sequenced
            || t.expire_after_write != o.expire_after_write
        {
            return invalid(format!(
                "table {n}: key, sequencing and expiry can't change"
            ));
        }
        if t.no_revision != o.no_revision {
            return invalid(format!(
                "table {n}: having a revision counter can't change; \
                 upgrade_revision declares a table without one"
            ));
        }
        kept_fields(n, &o.fields, &t.fields)?;
    }
    for r in &old.reads {
        if !new.reads.contains(r) {
            return invalid(format!(
                "read {} version {} changed or removed",
                r.name, r.version
            ));
        }
    }
    for (n, o) in &old.retire {
        let kept = new
            .retire
            .get(n)
            .is_some_and(|r| r.field == o.field && o.objects.iter().all(|x| r.objects.contains(x)));
        if !kept {
            return invalid(format!("retire {n}: only objects may be added"));
        }
    }
    Ok(())
}

fn kept_fields(
    obj: &str,
    old: &BTreeMap<String, FieldDecl>,
    new: &BTreeMap<String, FieldDecl>,
) -> Result<()> {
    for (n, o) in old {
        match new.get(n) {
            Some(f) if f == o => {}
            _ => return invalid(format!("{obj}.{n}: an existing field can't change")),
        }
    }
    if let Some(n) = new.keys().find(|n| !old.contains_key(*n) && new[*n].index) {
        return invalid(format!(
            "{obj}.{n}: a new field on an existing object can't be indexed"
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Queue,
    Table,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueueObj {
    pub name: String,
    pub decl: QueueDecl,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableObj {
    pub name: String,
    pub decl: TableDecl,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Obj {
    Queue(QueueObj),
    Table(TableObj),
}

impl Obj {
    pub fn name(&self) -> &str {
        match self {
            Obj::Queue(q) => &q.name,
            Obj::Table(t) => &t.name,
        }
    }

    pub fn counted_table_name(&self) -> Option<&str> {
        match self {
            Obj::Queue(_) => None,
            Obj::Table(t) => counted(&t.name, &t.decl),
        }
    }

    pub fn table_name(&self) -> Option<&str> {
        match self {
            Obj::Queue(_) => None,
            Obj::Table(t) => Some(&t.name),
        }
    }

    pub fn kind(&self) -> Kind {
        match self {
            Obj::Queue(_) => Kind::Queue,
            Obj::Table(_) => Kind::Table,
        }
    }

    pub fn fields(&self) -> &BTreeMap<String, FieldDecl> {
        match self {
            Obj::Queue(q) => &q.decl.fields,
            Obj::Table(t) => &t.decl.fields,
        }
    }

    pub fn queue(&self) -> Option<&QueueObj> {
        match self {
            Obj::Queue(q) => Some(q),
            Obj::Table(_) => None,
        }
    }

    pub fn table(&self) -> Option<&TableObj> {
        match self {
            Obj::Table(t) => Some(t),
            Obj::Queue(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub system: bool,
    pub ty: FieldType,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Operand {
    Column(Column),
    Literal(Value, FieldType),
    Now(i64),
    Path(Vec<String>, FieldType),
    ItemParam(String, FieldType),
}

impl Operand {
    pub fn ty(&self) -> FieldType {
        match self {
            Operand::Column(c) => c.ty,
            Operand::Literal(_, t) | Operand::Path(_, t) | Operand::ItemParam(_, t) => *t,
            Operand::Now(_) => FieldType::Timestamp,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RPred {
    And(Vec<RPred>),
    Or(Vec<RPred>),
    Not(Box<RPred>),
    Cmp(CmpOp, Operand, Operand),
    In(Operand, Vec<Operand>),
    Contains(Operand, Operand),
    IsNull(Operand),
    NotNull(Operand),
    Exists {
        obj: Obj,
        matches: Vec<(Column, Operand)>,
        filter: Option<Box<RPred>>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    Operand(Operand),
    Add(Operand, Operand),
    Sub(Operand, Operand),
    Coalesce(Operand, Operand),
    SetAdd(Operand),
    SetRemove(Operand),
}

#[derive(Clone, Debug, PartialEq)]
pub enum RPatch {
    Set(Vec<String>, Operand),
    Remove(Vec<String>),
    Append(Vec<String>, Operand, Option<u32>),
    Replace(Operand),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Keys {
    Queue(Vec<String>),
    Table(Vec<Vec<Operand>>),
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct Selection {
    pub filter: Option<RPred>,
    pub ids: Option<Vec<i64>>,
    pub keys: Option<Keys>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Agg {
    Count,
    Sum(Column),
    Min(Column),
    Max(Column),
    Avg(Column),
    Percentile(Column, f64),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Output {
    Fields(Vec<Column>),
    Aggregate {
        aggs: Vec<(String, Agg)>,
        group_by: Vec<Column>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct RSelect {
    pub obj: Obj,
    pub filter: Option<RPred>,
    pub output: Output,
    pub order_by: Vec<(String, bool)>,
    pub seek: Option<RSeek>,
    pub limit: u32,
}

/// The index an ordered seek reads.
#[derive(Clone, Debug, PartialEq)]
pub enum SeekIndex {
    Id,
    Key,
    Field(String),
}

struct SeekOrder {
    cols: Vec<Column>,
    desc: bool,
    index: SeekIndex,
    tied: bool,
    ranged: bool,
}

/// A checked `seek`: the total order, the index that serves it, and the position to continue after.
#[derive(Clone, Debug, PartialEq)]
pub struct RSeek {
    /// The order's columns, ending in the unique tiebreak.
    pub cols: Vec<Column>,
    pub desc: bool,
    /// One value per column; none for the first page.
    pub after: Option<Vec<Value>>,
    /// The first column is a declared field that may be null.
    pub nullable_first: bool,
    pub index: SeekIndex,
}

/// One ordered range of a seek page, read in order until the page has `limit` rows.
#[derive(Clone, Debug, PartialEq)]
pub struct SeekSegment {
    /// `Some(true)`: only rows where the first column is null; `Some(false)`: only rows where it is not.
    pub nulls: Option<bool>,
    /// The tuple the rows must follow.
    pub after: Option<Vec<Value>>,
}

impl RSeek {
    /// The ranges to read, in order; a nullable first column splits the order into a null range and a non-null range.
    pub fn segments(&self) -> Vec<SeekSegment> {
        if !self.nullable_first {
            return vec![SeekSegment {
                nulls: None,
                after: self.after.clone(),
            }];
        }
        let null = |after: Option<&Vec<Value>>| SeekSegment {
            nulls: Some(true),
            after: after.map(|a| vec![a[a.len() - 1].clone()]),
        };
        let non_null = |after: Option<&Vec<Value>>| SeekSegment {
            nulls: Some(false),
            after: after.cloned(),
        };
        let at_null = self.after.as_ref().is_some_and(|a| a[0].is_null());
        match (self.desc, &self.after, at_null) {
            (false, None, _) => vec![non_null(None), null(None)],
            (false, Some(a), false) => vec![non_null(Some(a)), null(None)],
            (false, Some(a), true) => vec![null(Some(a))],
            (true, None, _) => vec![null(None), non_null(None)],
            (true, Some(a), true) => vec![null(Some(a)), non_null(None)],
            (true, Some(a), false) => vec![non_null(Some(a))],
        }
    }
}

/// A queue row to insert. Values are literals.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct QueueRow {
    pub key: Option<String>,
    pub priority: i64,
    pub due: Option<String>,
    pub after_ms: i64,
    pub body: Option<Value>,
    pub fields: BTreeMap<String, Value>,
}

pub use crate::Outcome;

#[derive(Clone, Debug, PartialEq)]
pub struct RInsertQueue {
    pub queue: QueueObj,
    pub rows: Vec<QueueRow>,
    pub on_conflict: OnConflict,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RInsertTable {
    pub table: TableObj,
    pub rows: Vec<BTreeMap<String, Value>>,
    pub on_conflict: OnConflict,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RClaim {
    pub due: RDue,
    pub lease_ms: i64,
    pub worker: String,
}

/// Which due items to take from a queue, in claim order.
#[derive(Clone, Debug, PartialEq)]
pub struct RDue {
    pub queue: QueueObj,
    pub limit: u32,
    pub filter: Option<RPred>,
    pub eligible_at: Option<Operand>,
    /// Items that the scope has taken already.
    pub held: Vec<i64>,
}

/// One statement for a list of rows (API-008 §Statements of a scope).
#[derive(Clone, Debug, PartialEq)]
pub struct RList {
    pub obj: Obj,
    /// The unique column or columns that address a row.
    pub by: Vec<Column>,
    pub items: Vec<RListItem>,
    /// Every param that the statement reads from its items.
    pub params: Vec<(String, FieldType)>,
    pub filter: Option<RPred>,
    pub set: Vec<(Column, Expr)>,
    pub body: Vec<RPatch>,
    pub patches: Vec<(Column, Vec<RPatch>)>,
    pub action: ListAction,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RListItem {
    /// One value for each column of [`RList::by`].
    pub at: Vec<Value>,
    pub params: BTreeMap<String, Value>,
}

/// What a list does to its rows. An `outcome` is the text `complete` or `fail`.
#[derive(Clone, Debug, PartialEq)]
pub enum ListAction {
    Mark { lease_ms: i64, worker: String },
    Defer { due: Operand },
    Finish { outcome: Operand },
    Change { leased: LeasedPolicy },
}

impl RList {
    /// The merge rules of the columns that the list sets.
    pub fn merge_rules(&self) -> impl Iterator<Item = (&Column, &Expr, MergeRule)> {
        self.set.iter().filter_map(|(c, e)| {
            let rule = self.obj.fields().get(&c.name)?.merge?;
            Some((c, e, rule))
        })
    }

    /// The assignments whose column can't hold null: an item without a value does not fit.
    pub fn required(&self) -> impl Iterator<Item = (&Column, &Expr)> {
        self.set
            .iter()
            .filter(|(c, _)| c.system)
            .map(|(c, e)| (c, e))
    }
}

/// The handles that one scope has given out (API-008 §Statements of a scope).
#[derive(Debug)]
pub struct Handles {
    scope: u64,
    items: Vec<(String, i64)>,
}

impl Default for Handles {
    fn default() -> Self {
        use std::hash::BuildHasher;
        Self {
            scope: std::hash::RandomState::new().hash_one(std::process::id()),
            items: vec![],
        }
    }
}

impl Handles {
    /// Adds a handle to every item that the program's locks returned.
    pub fn give(&mut self, r: &Resolved, results: &mut [Value]) {
        for (st, res) in r.statements.iter().zip(results) {
            let (RStatement::Lock(d), Value::Array(items)) = (st, res) else {
                continue;
            };
            for it in items {
                it["handle"] = Value::from(format!("{:016x}-{}", self.scope, self.items.len()));
                let id = it["id"].as_i64().expect("an item has an id");
                self.items.push((d.queue.name.clone(), id));
            }
        }
    }

    fn held(&self, queue: &str) -> Vec<i64> {
        let mine = self.items.iter().filter(|(q, _)| q == queue);
        mine.map(|(_, id)| *id).collect()
    }

    fn item(&self, queue: &str, handle: &str) -> Result<i64> {
        let known = handle.split_once('-').and_then(|(scope, n)| {
            let mine = scope == format!("{:016x}", self.scope);
            self.items.get(n.parse::<usize>().ok().filter(|_| mine)?)
        });
        match known {
            Some((q, id)) if q == queue => Ok(*id),
            Some((q, _)) => invalid(format!("the handle {handle:?} is for an item of {q}")),
            None => Err(Error::NotInScope(format!(
                "the handle {handle:?}; this scope did not give it out"
            ))),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RLeaseItem {
    pub id: i64,
    pub token: String,
    pub version: Option<i64>,
    pub params: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RSettle {
    pub queue: QueueObj,
    pub outcome: Outcome,
    pub items: Vec<RLeaseItem>,
    pub after_ms: i64,
    pub set: Vec<(Column, Expr)>,
    pub body: Vec<RPatch>,
    pub require_all: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RRenew {
    pub queue: QueueObj,
    pub items: Vec<RLeaseItem>,
    pub lease_ms: Option<i64>,
    pub set: Vec<(Column, Expr)>,
    pub body: Vec<RPatch>,
    pub require_all: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RUpdate {
    pub obj: Obj,
    pub sel: Selection,
    pub set: Vec<(Column, Expr)>,
    pub body: Vec<RPatch>,
    pub patches: Vec<(Column, Vec<RPatch>)>,
    pub leased: LeasedPolicy,
    pub limit: u32,
    pub on_limit: OnLimit,
    pub step_by: StepOrder,
    pub expect: Option<Expect>,
    pub override_merge: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RDelete {
    pub obj: Obj,
    pub sel: Selection,
    pub leased: DeleteLeasedPolicy,
    pub limit: u32,
    pub on_limit: OnLimit,
    pub step_by: StepOrder,
    pub expect: Option<Expect>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RAssert {
    pub obj: Obj,
    pub sel: Selection,
    pub expect: Expect,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RSetPaused {
    pub queue: QueueObj,
    pub paused: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum RStatement {
    InsertQueue(RInsertQueue),
    InsertTable(RInsertTable),
    Claim(RClaim),
    Settle(RSettle),
    Renew(RRenew),
    Update(RUpdate),
    Delete(RDelete),
    Assert(RAssert),
    Select(RSelect),
    SetPaused(RSetPaused),
    Lock(RDue),
    List(RList),
}

impl RStatement {
    pub fn written(&self) -> Option<&str> {
        match self {
            RStatement::InsertTable(s) => counted(&s.table.name, &s.table.decl),
            RStatement::Update(s) => s.obj.counted_table_name(),
            RStatement::Delete(s) => s.obj.counted_table_name(),
            RStatement::List(s) => s.obj.counted_table_name(),
            RStatement::InsertQueue(_)
            | RStatement::Claim(_)
            | RStatement::Settle(_)
            | RStatement::Renew(_)
            | RStatement::SetPaused(_)
            | RStatement::Lock(_)
            | RStatement::Assert(_)
            | RStatement::Select(_) => None,
        }
    }
}

fn counted<'a>(name: &'a str, decl: &TableDecl) -> Option<&'a str> {
    (!decl.no_revision).then_some(name)
}

/// The tables a page reads that have a revision counter.
pub fn read_objects(s: &RSelect) -> BTreeSet<String> {
    fn pred(p: &RPred, out: &mut BTreeSet<String>) {
        match p {
            RPred::And(ps) | RPred::Or(ps) => ps.iter().for_each(|p| pred(p, out)),
            RPred::Not(b) => pred(b, out),
            RPred::Exists { obj, filter, .. } => {
                if let Some(t) = obj.counted_table_name() {
                    out.insert(t.to_owned());
                }
                if let Some(f) = filter {
                    pred(f, out);
                }
            }
            _ => {}
        }
    }
    let mut out = BTreeSet::new();
    if let Some(t) = s.obj.counted_table_name() {
        out.insert(t.to_owned());
    }
    if let Some(f) = &s.filter {
        pred(f, &mut out);
    }
    out
}

/// A checked program.
#[derive(Clone, Debug, PartialEq)]
pub struct Resolved {
    pub statements: Vec<RStatement>,
    pub writes: bool,
}

/// What an executor needs from a program before it opens the space.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// SHA-256 of the program's canonical JSON, hex (ADR-027 D72).
    pub fingerprint: Option<String>,
    pub issued_at: Option<i64>,
}

pub fn request(p: &Program) -> Result<Request> {
    use sha2::Digest;
    if p.request_id.as_deref() == Some("") {
        return invalid("request_id can't be empty");
    }
    let issued_at = issued_at(p)?;
    let canonical = check_size(p)?;
    let fingerprint = p.request_id.is_some().then(|| {
        sha2::Sha256::digest(&canonical)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    });
    Ok(Request {
        fingerprint,
        issued_at,
    })
}

fn issued_at(p: &Program) -> Result<Option<i64>> {
    match &p.issued_at {
        None if p.request_id.is_some() => invalid("a request_id needs issued_at"),
        None => Ok(None),
        Some(t) => issued_time(t).map(Some),
    }
}

fn issued_time(t: &str) -> Result<i64> {
    time::parse(t).ok_or_else(|| Error::Invalid(format!("issued_at {t:?} is not an RFC 3339 time")))
}

/// What an executor stores and compares for a scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeRequest {
    /// Never equal to the fingerprint of a program.
    pub fingerprint: String,
    pub issued_at: i64,
}

pub fn scope(o: &ScopeOptions) -> Result<ScopeRequest> {
    if o.request_id.is_empty() {
        return invalid("a scope needs a request_id");
    }
    if o.digest.is_empty() || o.digest.len() > MAX_DIGEST_BYTES {
        return invalid("the digest of a scope has 1 to 1,024 bytes");
    }
    let l = &o.limits;
    for (name, d) in [
        ("lock_wait", l.lock_wait),
        ("statement", l.statement),
        ("idle", l.idle),
    ] {
        if !(MIN_SCOPE_LIMIT..=MAX_SCOPE_LIMIT).contains(&d) {
            return invalid(format!("the limit {name} is between 1 ms and 24 hours"));
        }
    }
    Ok(ScopeRequest {
        fingerprint: format!("scope:{}", o.digest),
        issued_at: issued_time(&o.issued_at)?,
    })
}

/// The answer of a scope as JSON text.
pub fn scope_answer(answer: &Value) -> Result<String> {
    let text = answer.to_string();
    if text.len() > MAX_PROGRAM_BYTES {
        return invalid("the answer of a scope is larger than 8 MiB");
    }
    Ok(text)
}

/// Checks a program that runs in a scope (API-008 §Scopes).
pub fn resolve_in_scope(s: &Schema, p: &Program, handles: &Handles) -> Result<Resolved> {
    let refuse = |what: &str| Err(Error::NotInScope(what.into()));
    if p.request_id.is_some() {
        return refuse("a program's request_id; the scope has one for all of them");
    }
    if p.durability.is_some() {
        return refuse("a program's durability; it is an option of the scope");
    }
    if p.statements
        .iter()
        .any(|st| matches!(st, Statement::Page(_)))
    {
        return refuse("a page; run it as a program of its own");
    }
    check_size(p)?;
    let mut locked = BTreeSet::new();
    if p.statements
        .iter()
        .any(|st| matches!(st, Statement::Lock(l) if !locked.insert(&l.from)))
    {
        return invalid("a program locks items of a queue once; ask for more in the next program");
    }
    resolve_statements(s, p, Some(handles))
}

fn check_size(p: &Program) -> Result<Vec<u8>> {
    let canonical = serde_json::to_vec(p).map_err(|e| Error::Invalid(e.to_string()))?;
    if canonical.len() > MAX_PROGRAM_BYTES {
        return invalid("program larger than 8 MiB");
    }
    Ok(canonical)
}

pub fn resolve(s: &Schema, p: &Program) -> Result<Resolved> {
    check_size(p)?;
    resolve_checked(s, p)
}

pub fn resolve_checked(s: &Schema, p: &Program) -> Result<Resolved> {
    if p.request_id.as_deref() == Some("") {
        return invalid("request_id can't be empty");
    }
    if let Some(i) = p.statements.iter().position(Statement::needs_scope) {
        return invalid(format!(
            "statement {i}: lock, mark, defer, finish and change run in a scope only (API-008 §Scopes)"
        ));
    }
    if p.request_id.is_none() && p.statements.iter().any(|st| !st.allows_no_request_id()) {
        return invalid("a program that writes needs a request_id");
    }
    issued_at(p)?;
    resolve_statements(s, p, None)
}

fn resolve_statements(s: &Schema, p: &Program, handles: Option<&Handles>) -> Result<Resolved> {
    if p.statements.is_empty() || p.statements.len() > MAX_STATEMENTS {
        return invalid("a program has 1 to 64 statements");
    }
    let writes = p.statements.iter().any(Statement::writes);
    let mut statements = vec![];
    let mut sequenced = false;
    for (i, st) in p.statements.iter().enumerate() {
        let r = statement(s, st, &p.params, handles).map_err(|e| match e {
            Error::Invalid(m) => Error::Invalid(format!("statement {i}: {m}")),
            other => other,
        })?;
        let is_seq = matches!(&r, RStatement::InsertTable(i) if i.table.decl.sequenced);
        if sequenced && st.writes() && !is_seq {
            return invalid(format!(
                "statement {i}: writes after an insert into a sequenced table"
            ));
        }
        sequenced |= is_seq;
        statements.push(r);
    }
    Ok(Resolved { statements, writes })
}

pub(crate) type Params = BTreeMap<String, Value>;

struct Ctx<'a> {
    schema: &'a Schema,
    obj: Obj,
    params: &'a Params,
    item_params: Option<Vec<&'a Params>>,
}

fn ctx<'a>(s: &'a Schema, name: &str, params: &'a Params) -> Result<Ctx<'a>> {
    let obj = if let Some(q) = s.queues.get(name) {
        Obj::Queue(QueueObj {
            name: name.into(),
            decl: q.clone(),
        })
    } else if let Some(t) = s.tables.get(name) {
        Obj::Table(TableObj {
            name: name.into(),
            decl: t.clone(),
        })
    } else {
        return invalid(format!("no queue or table {name:?}"));
    };
    Ok(Ctx {
        schema: s,
        obj,
        params,
        item_params: None,
    })
}

impl Ctx<'_> {
    fn declared(&self) -> &BTreeMap<String, FieldDecl> {
        self.obj.fields()
    }

    fn column(&self, name: &str) -> Result<Column> {
        if let Some(f) = self.declared().get(name) {
            return Ok(Column {
                name: name.into(),
                system: false,
                ty: f.ty,
            });
        }
        let system = match self.obj.kind() {
            Kind::Queue => QUEUE_COLUMNS,
            Kind::Table => TABLE_COLUMNS,
        };
        if let Some((n, t)) = system.iter().find(|(n, _)| *n == name) {
            return Ok(Column {
                name: (*n).into(),
                system: true,
                ty: *t,
            });
        }
        invalid(format!("{} has no field {name:?}", self.obj.name()))
    }

    fn queue(&self) -> Result<QueueObj> {
        self.obj
            .queue()
            .cloned()
            .ok_or_else(|| Error::Invalid(format!("{} is not a queue", self.obj.name())))
    }

    fn indexed(&self, c: &Column) -> bool {
        match &self.obj {
            Obj::Queue(_) => {
                (c.system && matches!(c.name.as_str(), "id" | "key"))
                    || (!c.system && self.declared().get(&c.name).is_some_and(|f| f.index))
            }
            Obj::Table(TableObj { decl: t, .. }) => {
                (c.system && c.name == "id")
                    || t.key.first() == Some(&c.name)
                    || (!c.system && t.fields.get(&c.name).is_some_and(|f| f.index))
            }
        }
    }

    fn param(&self, name: &Value) -> Result<Value> {
        let n = name
            .as_str()
            .ok_or_else(|| Error::Invalid("param names are strings".into()))?;
        self.params
            .get(n)
            .cloned()
            .ok_or_else(|| Error::Invalid(format!("no param {n:?}")))
    }

    fn typed(&self, v: &Value, first: bool) -> Result<Option<Operand>> {
        if first && let Value::String(name) = v {
            return Ok(Some(Operand::Column(self.column(name)?)));
        }
        let Value::Object(m) = v else { return Ok(None) };
        if let Some(f) = m.get("field") {
            if m.len() != 1 {
                return invalid("{field: …} takes no other keys");
            }
            let name = f
                .as_str()
                .ok_or_else(|| Error::Invalid("field names are strings".into()))?;
            return Ok(Some(Operand::Column(self.column(name)?)));
        }
        if let Some(n) = m.get("now") {
            if m.len() != 1 {
                return invalid("{now: …} takes no other keys");
            }
            let off = match n {
                Value::Object(o) if o.is_empty() => 0,
                Value::Null => 0,
                Value::String(s) => match s.strip_prefix('-') {
                    Some(rest) => {
                        -Duration::parse(rest)
                            .ok_or_else(|| Error::Invalid(format!("offset {s:?}")))?
                            .0
                    }
                    None => {
                        Duration::parse(s.trim_start_matches('+'))
                            .ok_or_else(|| Error::Invalid(format!("offset {s:?}")))?
                            .0
                    }
                },
                _ => return invalid("now takes {} or an offset like \"-5m\""),
            };
            return Ok(Some(Operand::Now(off)));
        }
        if let Some(p) = m.get("path") {
            if self.obj.kind() != Kind::Queue {
                return invalid("paths read a queue item's body");
            }
            let ty: FieldType = m
                .get("type")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| Error::Invalid(e.to_string()))?
                .ok_or_else(|| Error::Invalid("a path needs a type".into()))?;
            if m.len() != 2 {
                return invalid("{path, type} takes no other keys");
            }
            return Ok(Some(Operand::Path(path(p)?, ty)));
        }
        Ok(None)
    }

    fn operand(&self, v: &Value, ty: FieldType) -> Result<Operand> {
        if let Some(o) = self.typed(v, false)? {
            if o.ty() != ty {
                return invalid(format!("{o:?} is not a {ty:?}"));
            }
            return Ok(o);
        }
        if let Value::Object(m) = v
            && m.len() == 1
            && let Some(pname) = m.get("param")
        {
            let name = pname
                .as_str()
                .ok_or_else(|| Error::Invalid("param names are strings".into()))?;
            if let Some(items) = &self.item_params
                && items.first().is_some_and(|first| first.contains_key(name))
            {
                for it in items {
                    literal(it[name].clone(), ty)?;
                }
                return Ok(Operand::ItemParam(name.to_owned(), ty));
            }
            let lit = self.param(pname)?;
            return Ok(Operand::Literal(literal(lit, ty)?, ty));
        }
        let lit = match v {
            Value::Object(m) if m.len() == 1 && m.contains_key("value") => m["value"].clone(),
            other => other.clone(),
        };
        Ok(Operand::Literal(literal(lit, ty)?, ty))
    }

    fn pred(&self, p: &Pred) -> Result<RPred> {
        Ok(match p {
            Pred::And(ps) => RPred::And(ps.iter().map(|p| self.pred(p)).collect::<Result<_>>()?),
            Pred::Or(ps) => RPred::Or(ps.iter().map(|p| self.pred(p)).collect::<Result<_>>()?),
            Pred::Not(p) => RPred::Not(Box::new(self.pred(p)?)),
            Pred::Eq(a) => self.cmp(CmpOp::Eq, a)?,
            Pred::Ne(a) => self.cmp(CmpOp::Ne, a)?,
            Pred::Lt(a) => self.cmp(CmpOp::Lt, a)?,
            Pred::Le(a) => self.cmp(CmpOp::Le, a)?,
            Pred::Gt(a) => self.cmp(CmpOp::Gt, a)?,
            Pred::Ge(a) => self.cmp(CmpOp::Ge, a)?,
            Pred::In(a) => {
                let [x, list] = two(a)?;
                let x = self
                    .typed(x, true)?
                    .ok_or_else(|| Error::Invalid("in: the first operand is a column".into()))?;
                let values = match list {
                    Value::Array(vs) => vs.clone(),
                    Value::Object(m) if m.len() == 1 && m.contains_key("param") => {
                        match self.param(&m["param"])? {
                            Value::Array(vs) => vs,
                            _ => return invalid("in: the param must be an array"),
                        }
                    }
                    _ => return invalid("in: the second operand is a list or a {param}"),
                };
                if values.len() > 1_000 {
                    return invalid("in: at most 1000 values");
                }
                let t = x.ty();
                RPred::In(
                    x,
                    values
                        .iter()
                        .map(|v| self.operand(v, t))
                        .collect::<Result<_>>()?,
                )
            }
            Pred::Contains(a) => {
                let [x, v] = two(a)?;
                let x = self.typed(x, true)?.ok_or_else(|| {
                    Error::Invalid("contains: the first operand is a column".into())
                })?;
                if x.ty() != FieldType::TextSet {
                    return invalid("contains needs a text_set");
                }
                RPred::Contains(x, self.operand(v, FieldType::Text)?)
            }
            Pred::IsNull(v) => RPred::IsNull(
                self.typed(v, true)?
                    .ok_or_else(|| Error::Invalid("is_null takes a column".into()))?,
            ),
            Pred::NotNull(v) => RPred::NotNull(
                self.typed(v, true)?
                    .ok_or_else(|| Error::Invalid("not_null takes a column".into()))?,
            ),
            Pred::Exists(l) => {
                let inner = ctx(self.schema, &l.object, self.params)?;
                if l.matches.is_empty() {
                    return invalid("exists needs at least one match");
                }
                let mut matches = vec![];
                for (k, v) in &l.matches {
                    let col = inner.column(k)?;
                    matches.push((col.clone(), self.operand(v, col.ty)?));
                }
                if !matches.iter().any(|(c, _)| inner.indexed(c)) {
                    return invalid(format!(
                        "exists in {}: match an indexed field (API-008 §Index rule)",
                        l.object
                    ));
                }
                let filter = l
                    .filter
                    .as_ref()
                    .map(|f| inner.pred(f))
                    .transpose()?
                    .map(Box::new);
                RPred::Exists {
                    obj: inner.obj,
                    matches,
                    filter,
                }
            }
        })
    }

    fn cmp(&self, op: CmpOp, args: &[Value]) -> Result<RPred> {
        let [a, b] = two(args)?;
        let (a, b) = match (self.typed(a, true)?, self.typed(b, false)?) {
            (Some(a), Some(b)) => (a, b),
            (Some(a), None) => {
                let t = a.ty();
                (a, self.operand(b, t)?)
            }
            (None, Some(b)) => (self.operand(a, b.ty())?, b),
            (None, None) => return invalid("a comparison needs a column, path or now"),
        };
        if a.ty() != b.ty() {
            return invalid(format!("comparing {:?} with {:?}", a.ty(), b.ty()));
        }
        if !matches!(op, CmpOp::Eq | CmpOp::Ne)
            && matches!(
                a.ty(),
                FieldType::Bool | FieldType::Json | FieldType::TextSet
            )
        {
            return invalid(format!("{:?} values have no order", a.ty()));
        }
        Ok(RPred::Cmp(op, a, b))
    }

    fn assignments(
        &self,
        set: &BTreeMap<String, Value>,
        schedule: bool,
    ) -> Result<Vec<(Column, Expr)>> {
        let mut out = vec![];
        for (name, v) in set {
            let c = self.column(name)?;
            if c.system {
                let ok = schedule && matches!(name.as_str(), "priority" | "due_at" | "state");
                if !ok {
                    return invalid(format!("{name} is a system column"));
                }
                if name == "state" {
                    let st = match self.operand(v, FieldType::Text)? {
                        Operand::Literal(Value::String(st), _) => st,
                        _ => return invalid("state is set to a literal"),
                    };
                    if !matches!(st.as_str(), "pending" | "complete" | "failed") {
                        return invalid("state is set to pending, complete or failed");
                    }
                    out.push((
                        c,
                        Expr::Operand(Operand::Literal(Value::String(st), FieldType::Text)),
                    ));
                    continue;
                }
            }
            let t = c.ty;
            let e = match v {
                Value::Object(m) if m.len() == 1 => {
                    let (k, arg) = m.iter().next().expect("one key");
                    match k.as_str() {
                        "add" | "sub" | "coalesce" => {
                            let [x, y] = two(arg.as_array().map(Vec::as_slice).unwrap_or(&[]))?;
                            let (x, y) = (self.operand(x, t)?, self.operand(y, t)?);
                            if k != "coalesce" && !matches!(t, FieldType::Int | FieldType::Float) {
                                return invalid(format!("{k} needs a number"));
                            }
                            match k.as_str() {
                                "add" => Expr::Add(x, y),
                                "sub" => Expr::Sub(x, y),
                                _ => Expr::Coalesce(x, y),
                            }
                        }
                        "set_add" | "set_remove" => {
                            if t != FieldType::TextSet {
                                return invalid(format!("{k} needs a text_set field"));
                            }
                            let vals = self.operand(arg, FieldType::TextSet)?;
                            if k == "set_add" {
                                Expr::SetAdd(vals)
                            } else {
                                Expr::SetRemove(vals)
                            }
                        }
                        _ => Expr::Operand(self.operand(v, t)?),
                    }
                }
                _ => Expr::Operand(self.operand(v, t)?),
            };
            out.push((c, e));
        }
        Ok(out)
    }

    fn body_patches(&self, ps: &[Patch]) -> Result<Vec<RPatch>> {
        if !ps.is_empty() {
            self.queue()?;
        }
        self.json_patches(ps)
    }

    fn column_patches(
        &self,
        fields: &BTreeMap<String, Vec<Patch>>,
        set: &BTreeMap<String, Value>,
        body: &[Patch],
    ) -> Result<Vec<(Column, Vec<RPatch>)>> {
        let mut patches = Vec::with_capacity(fields.len());
        for (field_name, ops) in fields {
            let col = self.column(field_name)?;
            if col.system && col.name != "body" {
                return invalid(format!("{field_name} is a system column"));
            }
            if col.ty != FieldType::Json {
                return invalid(format!("{field_name} is not a json field"));
            }
            if self
                .obj
                .table()
                .is_some_and(|t| t.decl.key.contains(field_name))
            {
                return invalid(format!("{field_name} is a key field"));
            }
            if set.contains_key(field_name) {
                return invalid(format!("{field_name} cannot be both set and patched"));
            }
            if col.system && col.name == "body" && !body.is_empty() {
                return invalid("body cannot be patched in both body and patches");
            }
            if ops.is_empty() {
                return invalid("patch list cannot be empty");
            }
            patches.push((col, self.json_patches(ops)?));
        }
        Ok(patches)
    }

    fn json_patches(&self, ps: &[Patch]) -> Result<Vec<RPatch>> {
        ps.iter()
            .map(|p| {
                Ok(match p {
                    Patch::Set(s) => RPatch::Set(
                        path(&Value::from(s.set.clone()))?,
                        self.operand(&s.value, FieldType::Json)?,
                    ),
                    Patch::Remove(r) => RPatch::Remove(path(&Value::from(r.remove.clone()))?),
                    Patch::Append(a) => RPatch::Append(
                        path(&Value::from(a.append.clone()))?,
                        self.operand(&a.value, FieldType::Json)?,
                        a.keep_last,
                    ),
                    Patch::Replace(r) => {
                        RPatch::Replace(self.operand(&r.replace, FieldType::Json)?)
                    }
                })
            })
            .collect()
    }

    fn item_param_names<'p>(&self, items: impl IntoIterator<Item = &'p Params>) -> Result<()> {
        let mut items = items.into_iter();
        let Some(first) = items.next() else {
            return Ok(());
        };
        for k in first.keys() {
            if !valid_name(k) {
                return invalid(format!("item param name {k:?}"));
            }
            if self.params.contains_key(k) {
                return invalid(format!("item param {k:?} is also a program param"));
            }
        }
        if items.any(|it| !it.keys().eq(first.keys())) {
            return invalid("every item must carry the same param names");
        }
        Ok(())
    }

    fn items(&self, items: &[ItemRef]) -> Result<Vec<RLeaseItem>> {
        if items.is_empty() || items.len() > MAX_ROWS {
            return invalid("1 to 1000 items");
        }
        let mut seen_ids = BTreeSet::new();
        self.item_param_names(items.iter().map(|it| &it.params))?;
        items
            .iter()
            .map(|i| {
                let id = match self.operand(&i.id, FieldType::Int)? {
                    Operand::Literal(Value::Number(n), _) => n.as_i64().expect("checked int"),
                    _ => return invalid("an item id is a literal or a param"),
                };
                if !seen_ids.insert(id) {
                    return invalid(format!("duplicate item id {id}"));
                }
                let token = match self.operand(&i.token, FieldType::Text)? {
                    Operand::Literal(Value::String(s), _) => s,
                    _ => return invalid("a token is a literal or a param"),
                };
                let version = match &i.version {
                    None => None,
                    Some(v) => match self.operand(v, FieldType::Int)? {
                        Operand::Literal(Value::Number(n), _) => {
                            Some(n.as_i64().expect("checked int"))
                        }
                        _ => return invalid("a version is an integer literal or a param"),
                    },
                };
                Ok(RLeaseItem {
                    id,
                    token,
                    version,
                    params: i.params.clone(),
                })
            })
            .collect()
    }

    fn selection(
        &self,
        filter: &Option<Pred>,
        ids: &Option<Vec<Value>>,
        keys: &Option<Vec<Value>>,
    ) -> Result<Selection> {
        let mut sel = Selection {
            filter: filter.as_ref().map(|p| self.pred(p)).transpose()?,
            ..Default::default()
        };
        if let Some(ids) = ids {
            sel.ids = Some(
                ids.iter()
                    .map(|v| match self.operand(v, FieldType::Int)? {
                        Operand::Literal(Value::Number(n), _) => {
                            Ok(n.as_i64().expect("checked int"))
                        }
                        _ => invalid("ids are literals or params"),
                    })
                    .collect::<Result<_>>()?,
            );
        }
        if let Some(keys) = keys {
            sel.keys = Some(match &self.obj {
                Obj::Queue(_) => Keys::Queue(
                    keys.iter()
                        .map(|v| match self.operand(v, FieldType::Text)? {
                            Operand::Literal(Value::String(s), _) => Ok(s),
                            _ => invalid("queue keys are strings"),
                        })
                        .collect::<Result<_>>()?,
                ),
                Obj::Table(TableObj { decl: t, .. }) => Keys::Table(
                    keys.iter()
                        .map(|k| {
                            let Value::Object(m) = k else {
                                return invalid("a table key is an object of key fields");
                            };
                            if m.len() != t.key.len() {
                                return invalid("a table key names every key field");
                            }
                            t.key
                                .iter()
                                .map(|f| {
                                    let v = m.get(f).ok_or_else(|| {
                                        Error::Invalid(format!("key field {f} missing"))
                                    })?;
                                    self.operand(v, t.fields[f].ty)
                                })
                                .collect()
                        })
                        .collect::<Result<_>>()?,
                ),
            });
        }
        let addressed = sel.ids.is_some() || sel.keys.is_some();
        if !addressed {
            match &sel.filter {
                None => return invalid("select rows with where, ids or keys"),
                Some(p) if !self.has_access(p) => {
                    return invalid(
                        "where needs a condition on an indexed column (API-008 §Index rule)",
                    );
                }
                _ => {}
            }
        }
        Ok(sel)
    }

    fn has_access(&self, p: &RPred) -> bool {
        let on_index = |o: &Operand| matches!(o, Operand::Column(c) if self.indexed(c));
        let value = |o: &Operand| !matches!(o, Operand::Column(_) | Operand::Path(..));
        match p {
            RPred::And(ps) => ps.iter().any(|p| self.has_access(p)),
            RPred::Cmp(CmpOp::Eq, a, b) => (on_index(a) && value(b)) || (on_index(b) && value(a)),
            RPred::In(a, vs) => on_index(a) && vs.iter().all(value),
            RPred::Contains(a, v) => on_index(a) && value(v),
            _ => false,
        }
    }
}

impl Ctx<'_> {
    fn covered(&self, cols: &[&Column]) -> bool {
        let mut need = BTreeSet::new();
        for c in cols {
            match (self.obj.kind(), c.system) {
                (Kind::Queue, true) if c.name == "state" => {
                    need.extend(["state", "due_at", "attempts"].map(String::from))
                }
                (_, true) => {
                    need.insert(c.name.clone());
                }
                (_, false) => {
                    need.insert(format!("f_{}", c.name));
                }
            }
        }
        self.btree_indexes()
            .iter()
            .any(|ix| need.iter().all(|c| ix.contains(c)))
    }

    fn btree_indexes(&self) -> Vec<Vec<String>> {
        let mut out = vec![vec!["id".to_string()]];
        let skip = match &self.obj {
            Obj::Queue(_) => {
                out.push(vec!["key".into()]);
                out.push(["state", "due_at", "attempts"].map(String::from).to_vec());
                None
            }
            Obj::Table(TableObj { decl: t, .. }) => {
                if t.expire_after_write.is_some() {
                    return vec![];
                }
                if !t.key.is_empty() {
                    out.push(t.key.iter().map(|k| format!("f_{k}")).collect());
                }
                t.key.first()
            }
        };
        for (f, d) in self.declared() {
            if d.index && d.ty != FieldType::TextSet && Some(f) != skip {
                out.push(vec![format!("f_{f}"), "id".into()]);
            }
        }
        out
    }
}

impl Ctx<'_> {
    fn seek_indexes(&self) -> Vec<(Vec<String>, bool, SeekIndex)> {
        let mut out = vec![(vec!["id".to_string()], true, SeekIndex::Id)];
        let (declared_skip, key) = match &self.obj {
            Obj::Queue(_) => (None, None),
            Obj::Table(TableObj { decl: t, .. }) => {
                if t.expire_after_write.is_some() {
                    return vec![];
                }
                let key = (!t.key.is_empty())
                    .then(|| t.key.iter().map(|k| format!("f_{k}")).collect::<Vec<_>>());
                (t.key.first(), key)
            }
        };
        if let Some(k) = key {
            out.push((k, true, SeekIndex::Key));
        }
        for (f, d) in self.declared() {
            if d.index && d.ty != FieldType::TextSet && Some(f) != declared_skip {
                out.push((
                    vec![format!("f_{f}"), "id".into()],
                    true,
                    SeekIndex::Field(f.clone()),
                ));
            }
        }
        out
    }

    fn seek_order(
        &self,
        order_by: &[(String, bool)],
        bound: &BTreeSet<String>,
        filter: Option<&RPred>,
    ) -> Result<SeekOrder> {
        let Some((_, desc)) = order_by.first() else {
            return invalid("seek needs order_by");
        };
        let desc = *desc;
        if order_by.iter().any(|(_, d)| *d != desc) {
            return Err(Error::UnservableOrder(
                "a seek order runs in one direction: every order_by field ascending or every one descending"
                    .into(),
            ));
        }
        let mut cols = order_by
            .iter()
            .map(|(n, _)| self.column(n))
            .collect::<Result<Vec<_>>>()?;
        let lead = &cols[0];
        let ranged = (lead.name == "id" || !lead.system)
            && self.indexed(lead)
            && filter.is_some_and(|p| range_only(p, lead));
        let physical = |c: &Column| {
            if c.system {
                c.name.clone()
            } else {
                format!("f_{}", c.name)
            }
        };
        let tie = Column {
            name: "id".into(),
            system: true,
            ty: FieldType::Int,
        };
        let names = |cols: &[Column]| cols.iter().map(&physical).collect::<Vec<_>>();
        let indexes = self.seek_indexes();
        let tail_of = |ix: &[String], want: &[String]| {
            ix.len() >= want.len()
                && ix[ix.len() - want.len()..] == *want
                && ix[..ix.len() - want.len()]
                    .iter()
                    .all(|b| bound.contains(b))
        };
        let ends_unique = |cols: &[Column]| {
            let p = names(cols);
            indexes
                .iter()
                .any(|(ix, unique, _)| *unique && tail_of(ix, &p))
        };
        let tied = !ends_unique(&cols);
        if tied {
            if cols.iter().any(|c| c.system && c.name == "id") {
                return Err(Error::UnservableOrder(
                    "id must be the last order_by field".into(),
                ));
            }
            cols.push(tie);
        }
        let want = names(&cols);
        let leading: BTreeSet<String> = self
            .btree_indexes()
            .into_iter()
            .filter_map(|ix| ix.into_iter().next())
            .filter(|c| bound.contains(c))
            .collect();
        let served = indexes
            .into_iter()
            .filter(|(ix, _, _)| tail_of(ix, &want) && leading.iter().all(|c| ix.contains(c)))
            .max_by_key(|(ix, _, _)| ix.len());
        let Some((_, _, index)) = served else {
            return Err(Error::UnservableOrder(format!(
                "no index serves order_by {}{} as an ordered seek (API-008 §Seek paging)",
                order_by
                    .iter()
                    .map(|(n, _)| n.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
                if leading.is_empty() {
                    String::new()
                } else {
                    format!(
                        " under where {}",
                        leading.iter().cloned().collect::<Vec<_>>().join(", ")
                    )
                }
            )));
        };
        Ok(SeekOrder {
            cols,
            desc,
            index,
            tied,
            ranged,
        })
    }

    fn seek(
        &self,
        judged: SeekOrder,
        after: &Option<Vec<Value>>,
        output: &Output,
    ) -> Result<RSeek> {
        let SeekOrder {
            cols,
            desc,
            index,
            tied,
            ranged,
        } = judged;
        let Output::Fields(fields) = output else {
            return invalid("page takes fields, not aggregate");
        };
        if tied && self.declared().contains_key("id") {
            return invalid("seek orders by the row id as a tiebreak: rename the field id");
        }
        for c in &cols {
            if matches!(c.ty, FieldType::Json | FieldType::TextSet) {
                return invalid(format!(
                    "order_by {} cannot sort a {:?} field",
                    c.name, c.ty
                ));
            }
            if !fields
                .iter()
                .any(|f| f.name == c.name && f.system == c.system)
            {
                return invalid(format!(
                    "seek returns the key of each row: {} must be in fields",
                    c.name
                ));
            }
        }
        let nullable_first = !ranged && !cols[0].system && !matches!(index, SeekIndex::Key);
        let after = after
            .as_ref()
            .map(|a| {
                if a.len() != cols.len() {
                    return invalid(format!(
                        "seek after has {} values; the order has {}",
                        a.len(),
                        cols.len()
                    ));
                }
                a.iter()
                    .zip(&cols)
                    .enumerate()
                    .map(|(i, (v, c))| match self.operand(v, c.ty)? {
                        Operand::Literal(Value::Null, _) if i > 0 || !nullable_first => {
                            invalid(format!("seek after: {} is never null", c.name))
                        }
                        Operand::Literal(v, _) => Ok(v),
                        _ => invalid("seek after values are literals or params"),
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        Ok(RSeek {
            cols,
            desc,
            after,
            nullable_first,
            index,
        })
    }
}

fn range_only(p: &RPred, column: &Column) -> bool {
    let value = |o: &Operand| !matches!(o, Operand::Column(_) | Operand::Path(..));
    match p {
        RPred::And(ps) => !ps.is_empty() && ps.iter().all(|p| range_only(p, column)),
        RPred::Cmp(CmpOp::Gt | CmpOp::Ge | CmpOp::Lt | CmpOp::Le, a, b) => {
            let on = |o: &Operand| matches!(o, Operand::Column(c) if c == column);
            (on(a) && value(b)) || (on(b) && value(a))
        }
        _ => false,
    }
}

fn eq_bound(p: &RPred, out: &mut BTreeSet<String>) {
    let value = |o: &Operand| {
        !matches!(
            o,
            Operand::Column(_) | Operand::Path(..) | Operand::Literal(Value::Null, _)
        )
    };
    match p {
        RPred::And(ps) => ps.iter().for_each(|p| eq_bound(p, out)),
        RPred::Cmp(CmpOp::Eq, Operand::Column(c), b) if value(b) => {
            out.insert(if c.system {
                c.name.clone()
            } else {
                format!("f_{}", c.name)
            });
        }
        _ => {}
    }
}

fn raw_eq_bound(c: &Ctx<'_>, p: &Pred, out: &mut BTreeSet<String>) {
    match p {
        Pred::And(ps) => ps.iter().for_each(|p| raw_eq_bound(c, p, out)),
        Pred::Eq(args) => {
            let [a, b] = args.as_slice() else { return };
            let name = match a {
                Value::String(n) => n.as_str(),
                Value::Object(m) if m.len() == 1 => match m.get("field").and_then(Value::as_str) {
                    Some(n) => n,
                    None => return,
                },
                _ => return,
            };
            let Ok(col) = c.column(name) else { return };
            let other_is_value = match c.operand(b, col.ty) {
                Ok(o) => !matches!(
                    o,
                    Operand::Column(_) | Operand::Path(..) | Operand::Literal(Value::Null, _)
                ),
                Err(_) => false,
            };
            if other_is_value {
                out.insert(if col.system {
                    col.name
                } else {
                    format!("f_{}", col.name)
                });
            }
        }
        _ => {}
    }
}

fn time_driven(p: &RPred, obj: &Obj) -> Option<&'static str> {
    fn operand(o: &Operand, obj: &Obj) -> Option<&'static str> {
        match o {
            Operand::Now(_) => Some("now"),
            Operand::Column(c) if c.system && c.name == "state" && obj.kind() == Kind::Queue => {
                Some("a queue's state")
            }
            _ => None,
        }
    }
    match p {
        RPred::And(ps) | RPred::Or(ps) => ps.iter().find_map(|p| time_driven(p, obj)),
        RPred::Not(b) => time_driven(b, obj),
        RPred::Cmp(_, a, b) | RPred::Contains(a, b) => operand(a, obj).or_else(|| operand(b, obj)),
        RPred::In(a, vs) => operand(a, obj).or_else(|| vs.iter().find_map(|v| operand(v, obj))),
        RPred::IsNull(a) | RPred::NotNull(a) => operand(a, obj),
        RPred::Exists {
            obj: inner,
            matches,
            filter,
        } => {
            if matches!(inner, Obj::Table(t) if t.decl.expire_after_write.is_some()) {
                return Some("a lookup into a table with expire_after_write");
            }
            matches
                .iter()
                .find_map(|(c, v)| {
                    operand(&Operand::Column(c.clone()), inner).or_else(|| operand(v, obj))
                })
                .or_else(|| filter.as_ref().and_then(|f| time_driven(f, inner)))
        }
    }
}

fn pred_columns<'p>(p: &'p RPred, out: &mut Vec<&'p Column>) -> bool {
    fn op<'p>(o: &'p Operand, out: &mut Vec<&'p Column>) -> bool {
        match o {
            Operand::Column(c) => {
                out.push(c);
                true
            }
            Operand::Path(..) => false,
            Operand::Literal(..) | Operand::Now(_) | Operand::ItemParam(..) => true,
        }
    }
    match p {
        RPred::And(ps) | RPred::Or(ps) => ps.iter().all(|p| pred_columns(p, out)),
        RPred::Not(b) => pred_columns(b, out),
        RPred::Cmp(_, a, b) | RPred::Contains(a, b) => op(a, out) && op(b, out),
        RPred::In(a, vs) => op(a, out) && vs.iter().all(|v| op(v, out)),
        RPred::IsNull(a) | RPred::NotNull(a) => op(a, out),
        RPred::Exists { .. } => false,
    }
}

fn exclusion_only(p: &RPred) -> bool {
    match p {
        RPred::Not(b) => matches!(**b, RPred::Exists { .. }),
        RPred::And(ps) => !ps.is_empty() && ps.iter().all(exclusion_only),
        _ => false,
    }
}

fn two(a: &[Value]) -> Result<[&Value; 2]> {
    match a {
        [x, y] => Ok([x, y]),
        _ => invalid("expected two operands"),
    }
}

fn path(v: &Value) -> Result<Vec<String>> {
    let s = v
        .as_str()
        .ok_or_else(|| Error::Invalid("a path is a string like /a/b".into()))?;
    let Some(rest) = s.strip_prefix('/') else {
        return invalid(format!("path {s:?} starts with /"));
    };
    let parts: Vec<String> = rest
        .split('/')
        .map(|p| p.replace("~1", "/").replace("~0", "~"))
        .collect();
    if parts.iter().any(String::is_empty) {
        return invalid(format!("path {s:?}"));
    }
    Ok(parts)
}

pub(crate) fn literal(v: Value, ty: FieldType) -> Result<Value> {
    let ok = match (ty, &v) {
        (_, Value::Null) | (FieldType::Json, _) => true,
        (FieldType::Text, Value::String(s)) => !s.contains('\0'),
        (FieldType::Timestamp, Value::String(s)) => {
            return match time::parse(s) {
                Some(us) => Ok(Value::from(time::format(us))),
                None => invalid(format!("{v} is not an RFC 3339 time")),
            };
        }
        (FieldType::Int, Value::Number(n)) => n.is_i64(),
        (FieldType::Float, Value::Number(n)) => n.as_f64().is_some_and(f64::is_finite),
        (FieldType::Bool, Value::Bool(_)) => true,
        (FieldType::TextSet, Value::Array(a)) => a
            .iter()
            .all(|x| x.as_str().is_some_and(|s| !s.contains('\0'))),
        _ => false,
    };
    if ok {
        Ok(v)
    } else {
        invalid(format!("{v} is not a {ty:?}"))
    }
}

fn key_value(v: &Value, ty: FieldType) -> String {
    match v.as_f64() {
        Some(f) if ty == FieldType::Float => (f + 0.0).to_string(),
        _ => v.to_string(),
    }
}

fn limit(n: Option<u32>, default: u32, max: u32) -> Result<u32> {
    let n = n.unwrap_or(default);
    if n == 0 || n > max {
        return invalid(format!("limit is 1 to {max}"));
    }
    Ok(n)
}

fn due(
    c: &Ctx<'_>,
    n: u32,
    filter: &Option<Pred>,
    eligible_at: &Option<Value>,
    held: Vec<i64>,
) -> Result<RDue> {
    let filter = filter.as_ref().map(|p| c.pred(p)).transpose()?;
    if let Some(p) = &filter
        && !c.has_access(p)
        && !exclusion_only(p)
    {
        return invalid("a claim's where needs an access term (API-008 §Index rule)");
    }
    Ok(RDue {
        queue: c.queue()?,
        limit: limit(Some(n), 1, MAX_CLAIM)?,
        filter,
        eligible_at: eligible_at
            .as_ref()
            .map(|v| c.operand(v, FieldType::Timestamp))
            .transpose()?,
        held,
    })
}

struct List<'a> {
    items: &'a [ListItem],
    filter: &'a Option<Pred>,
    set: &'a BTreeMap<String, Value>,
    body: &'a [Patch],
    patches: &'a BTreeMap<String, Vec<Patch>>,
}

fn addressed(c: &Ctx<'_>, items: &[ListItem]) -> Result<Vec<Column>> {
    let by_handle = items[0].handle.is_some();
    if items
        .iter()
        .any(|it| it.handle.is_some() != by_handle || it.key.is_some() == by_handle)
    {
        return invalid("a list names every item by its handle, or every one by its key");
    }
    match &c.obj {
        Obj::Queue(_) => Ok(vec![c.column(if by_handle { "id" } else { "key" })?]),
        Obj::Table(_) if by_handle => invalid("handles are for queues"),
        Obj::Table(t) if t.decl.sequenced => invalid("rows of a sequenced table have no key"),
        Obj::Table(t) => t.decl.key.iter().map(|k| c.column(k)).collect(),
    }
}

fn address(c: &Ctx<'_>, it: &ListItem, by: &[Column], handles: &Handles) -> Result<Vec<Value>> {
    if let Some(h) = &it.handle {
        return Ok(vec![Value::from(handles.item(c.obj.name(), h)?)]);
    }
    let key = it.key.as_ref().expect("a handle or a key");
    let one = |v: &Value, col: &Column| match c.operand(v, col.ty)? {
        Operand::Literal(Value::Null, _) => invalid(format!("{} is null in a key", col.name)),
        Operand::Literal(v, _) => Ok(v),
        _ => invalid("a key is a literal or a param"),
    };
    if c.obj.kind() == Kind::Queue {
        return Ok(vec![one(key, &by[0])?]);
    }
    let m = key
        .as_object()
        .filter(|m| m.len() == by.len())
        .ok_or_else(|| Error::Invalid("a table key is an object of its key fields".into()))?;
    by.iter()
        .map(|col| match m.get(&col.name) {
            Some(v) => one(v, col),
            None => invalid(format!("key field {} missing", col.name)),
        })
        .collect()
}

fn list<'a>(
    mut c: Ctx<'a>,
    l: List<'a>,
    handles: &Handles,
    action: impl FnOnce(&Ctx<'_>) -> Result<ListAction>,
) -> Result<RStatement> {
    if l.items.is_empty() || l.items.len() > MAX_ROWS {
        return invalid("1 to 1000 items");
    }
    c.item_param_names(l.items.iter().map(|it| &it.params))?;
    let by = addressed(&c, l.items)?;
    let by_handle = l.items[0].handle.is_some();
    let mut seen = BTreeSet::new();
    let mut items = l
        .items
        .iter()
        .map(|it| {
            let at = address(&c, it, &by, handles)?;
            let key = at.iter().zip(&by).map(|(v, col)| key_value(v, col.ty));
            if !seen.insert(key.collect::<Vec<_>>()) {
                return invalid(format!("an item appears twice in the list: {at:?}"));
            }
            let params = it.params.clone();
            Ok(RListItem { at, params })
        })
        .collect::<Result<Vec<_>>>()?;
    c.item_params = Some(l.items.iter().map(|it| &it.params).collect());
    let action = action(&c)?;
    match &action {
        ListAction::Mark { .. } | ListAction::Defer { .. } if !by_handle => {
            return invalid("mark and defer take the handles of a lock");
        }
        ListAction::Change { .. } if by_handle => return invalid("change takes keys"),
        _ => {}
    }
    let schedule = c.obj.kind() == Kind::Queue
        && matches!(&action, ListAction::Change { leased } if *leased != LeasedPolicy::Preserve);
    if let Obj::Table(t) = &c.obj
        && let Some(k) = l.set.keys().find(|k| t.decl.key.contains(k))
    {
        return invalid(format!("{k} is a key field"));
    }
    let mut r = RList {
        filter: l.filter.as_ref().map(|p| c.pred(p)).transpose()?,
        set: c.assignments(l.set, schedule)?,
        body: c.body_patches(l.body)?,
        patches: c.column_patches(l.patches, l.set, l.body)?,
        obj: c.obj.clone(),
        params: vec![],
        items: vec![],
        by,
        action,
    };
    if r.filter.as_ref().is_some_and(looks_elsewhere) {
        return invalid("the where of a list reads the row itself, so it takes no exists");
    }
    r.params = item_params(&r);
    for (name, _) in r.params.iter().filter(|(_, t)| *t == FieldType::Timestamp) {
        for it in &mut items {
            let v = it.params.get_mut(name).expect("checked");
            *v = literal(v.take(), FieldType::Timestamp)?;
        }
    }
    r.items = items;
    Ok(RStatement::List(r))
}

fn looks_elsewhere(p: &RPred) -> bool {
    match p {
        RPred::And(ps) | RPred::Or(ps) => ps.iter().any(looks_elsewhere),
        RPred::Not(p) => looks_elsewhere(p),
        RPred::Exists { .. } => true,
        _ => false,
    }
}

fn item_params(l: &RList) -> Vec<(String, FieldType)> {
    fn pred<'p>(p: &'p RPred, out: &mut Vec<&'p Operand>) {
        match p {
            RPred::And(ps) | RPred::Or(ps) => ps.iter().for_each(|p| pred(p, out)),
            RPred::Not(p) => pred(p, out),
            RPred::Cmp(_, a, b) | RPred::Contains(a, b) => out.extend([a, b]),
            RPred::In(a, vs) => {
                out.push(a);
                out.extend(vs);
            }
            RPred::IsNull(a) | RPred::NotNull(a) => out.push(a),
            RPred::Exists { .. } => {}
        }
    }
    let mut used = vec![];
    if let Some(p) = &l.filter {
        pred(p, &mut used);
    }
    for (_, e) in &l.set {
        match e {
            Expr::Operand(o) | Expr::SetAdd(o) | Expr::SetRemove(o) => used.push(o),
            Expr::Add(a, b) | Expr::Sub(a, b) | Expr::Coalesce(a, b) => used.extend([a, b]),
        }
    }
    for p in l.body.iter().chain(l.patches.iter().flat_map(|(_, ps)| ps)) {
        match p {
            RPatch::Set(_, o) | RPatch::Append(_, o, _) | RPatch::Replace(o) => used.push(o),
            RPatch::Remove(_) => {}
        }
    }
    match &l.action {
        ListAction::Defer { due: o } | ListAction::Finish { outcome: o } => used.push(o),
        ListAction::Mark { .. } | ListAction::Change { .. } => {}
    }
    let mut out = vec![];
    for o in used {
        if let Operand::ItemParam(name, t) = o
            && !out.contains(&(name.clone(), *t))
        {
            out.push((name.clone(), *t));
        }
    }
    out
}

fn list_outcome(c: &Ctx<'_>, v: &Value) -> Result<Operand> {
    let o = c.operand(v, FieldType::Text)?;
    let known = |v: &Value| matches!(v.as_str(), Some("complete" | "fail"));
    let ok = match &o {
        Operand::Literal(v, _) => known(v),
        Operand::ItemParam(name, _) => {
            let mut items = c.item_params.iter().flatten();
            items.all(|it| known(&it[name]))
        }
        _ => false,
    };
    if !ok {
        return invalid("outcome is complete or fail");
    }
    Ok(o)
}

fn positive_lease(d: Duration) -> Result<i64> {
    if d.0 <= 0 {
        return invalid("a lease is longer than 0");
    }
    Ok(d.0)
}

pub(crate) fn statement(
    s: &Schema,
    st: &Statement,
    params: &Params,
    handles: Option<&Handles>,
) -> Result<RStatement> {
    let none = BTreeMap::new();
    let scope = || handles.ok_or_else(|| Error::Invalid("runs in a scope only".into()));
    Ok(match st {
        Statement::Insert(i) => {
            let c = ctx(s, &i.into, params)?;
            if i.rows.is_empty() || i.rows.len() > MAX_ROWS {
                return invalid("1 to 1000 rows");
            }
            match &c.obj {
                Obj::Queue(queue) => {
                    if i.on_conflict == OnConflict::Update {
                        return invalid("on_conflict: update is for tables");
                    }
                    if i.on_conflict == OnConflict::Merge {
                        return invalid("on_conflict: merge is for tables");
                    }
                    let rows: Vec<QueueRow> = i
                        .rows
                        .iter()
                        .map(|r| queue_row(&c, r))
                        .collect::<Result<_>>()?;
                    let mut seen = BTreeSet::new();
                    if rows
                        .iter()
                        .filter_map(|r| r.key.as_ref())
                        .any(|k| !seen.insert(k))
                    {
                        return invalid("a key appears twice in one insert");
                    }
                    RStatement::InsertQueue(RInsertQueue {
                        queue: queue.clone(),
                        rows,
                        on_conflict: i.on_conflict,
                    })
                }
                Obj::Table(table) => {
                    let t = &table.decl;
                    let rows = i
                        .rows
                        .iter()
                        .map(|r| {
                            let mut out = BTreeMap::new();
                            for (k, v) in r {
                                let col = c.column(k)?;
                                if col.system {
                                    return invalid(format!("{k} is a system column"));
                                }
                                match c.operand(v, col.ty)? {
                                    Operand::Literal(v, _) => out.insert(k.clone(), v),
                                    _ => return invalid("insert values are literals or params"),
                                };
                            }
                            if let Some(k) = t
                                .key
                                .iter()
                                .find(|k| out.get(*k).is_none_or(Value::is_null))
                            {
                                return invalid(format!("key field {k} is required"));
                            }
                            Ok(out)
                        })
                        .collect::<Result<_>>()?;
                    if t.sequenced && i.on_conflict != OnConflict::Skip {
                        return invalid("a sequenced table has no conflicts");
                    }
                    let rows: Vec<BTreeMap<String, Value>> = rows;
                    let mut seen = BTreeSet::new();
                    if !t.sequenced
                        && rows.iter().any(|r| {
                            let key = t.key.iter().map(|k| key_value(&r[k], t.fields[k].ty));
                            !seen.insert(key.collect::<Vec<_>>())
                        })
                    {
                        return invalid("a key appears twice in one insert");
                    }
                    if matches!(i.on_conflict, OnConflict::Update | OnConflict::Merge)
                        && rows.windows(2).any(|w| !w[0].keys().eq(w[1].keys()))
                    {
                        let mode = if i.on_conflict == OnConflict::Merge {
                            "merge"
                        } else {
                            "update"
                        };
                        return invalid(format!(
                            "with on_conflict: {mode}, every row gives the same fields"
                        ));
                    }
                    RStatement::InsertTable(RInsertTable {
                        table: table.clone(),
                        rows,
                        on_conflict: i.on_conflict,
                    })
                }
            }
        }
        Statement::Claim(cl) => {
            let c = ctx(s, &cl.from, params)?;
            c.queue()?;
            RStatement::Claim(RClaim {
                lease_ms: positive_lease(cl.lease)?,
                worker: cl.worker.clone(),
                due: due(&c, cl.limit, &cl.filter, &cl.eligible_at, vec![])?,
            })
        }
        Statement::Lock(l) => {
            let c = ctx(s, &l.from, params)?;
            c.queue()?;
            if c.declared().contains_key("handle") {
                return invalid("lock answers with a handle: rename the field handle");
            }
            let held = scope()?.held(&l.from);
            RStatement::Lock(due(&c, l.limit, &l.filter, &l.eligible_at, held)?)
        }
        Statement::Mark(m) => {
            let c = ctx(s, &m.queue, params)?;
            c.queue()?;
            let l = List {
                items: &m.items,
                filter: &m.filter,
                set: &m.set,
                body: &m.body,
                patches: &none,
            };
            list(c, l, scope()?, |_| {
                Ok(ListAction::Mark {
                    lease_ms: positive_lease(m.lease)?,
                    worker: m.worker.clone(),
                })
            })?
        }
        Statement::Defer(d) => {
            let c = ctx(s, &d.queue, params)?;
            c.queue()?;
            let l = List {
                items: &d.items,
                filter: &d.filter,
                set: &d.set,
                body: &d.body,
                patches: &none,
            };
            list(c, l, scope()?, |c| {
                let due = c.operand(&d.due, FieldType::Timestamp)?;
                Ok(ListAction::Defer { due })
            })?
        }
        Statement::Finish(f) => {
            let c = ctx(s, &f.queue, params)?;
            c.queue()?;
            let l = List {
                items: &f.items,
                filter: &f.filter,
                set: &f.set,
                body: &f.body,
                patches: &none,
            };
            list(c, l, scope()?, |c| {
                let outcome = list_outcome(c, &f.outcome)?;
                Ok(ListAction::Finish { outcome })
            })?
        }
        Statement::Change(u) => {
            let c = ctx(s, &u.target, params)?;
            if c.obj.kind() == Kind::Table && u.leased != LeasedPolicy::Skip {
                return invalid("leased is for queues");
            }
            if u.set.is_empty() && u.body.is_empty() && u.patches.is_empty() {
                return invalid("a change sets or patches at least one field");
            }
            let l = List {
                items: &u.items,
                filter: &u.filter,
                set: &u.set,
                body: &u.body,
                patches: &u.patches,
            };
            list(c, l, scope()?, |_| {
                Ok(ListAction::Change { leased: u.leased })
            })?
        }
        Statement::Settle(x) => {
            let mut c = ctx(s, &x.queue, params)?;
            let queue = c.queue()?;
            if x.after.is_some() && !matches!(x.outcome, Outcome::Retry | Outcome::Release) {
                return invalid("after is for retry and release");
            }
            let items = c.items(&x.items)?;
            c.item_params = Some(items.iter().map(|it| &it.params).collect());
            let set = c.assignments(&x.set, false)?;
            let body = c.body_patches(&x.body)?;
            RStatement::Settle(RSettle {
                items,
                after_ms: x.after.map_or(0, |d| d.0),
                set,
                body,
                require_all: x.require_all,
                outcome: x.outcome,
                queue,
            })
        }
        Statement::Renew(r) => {
            let mut c = ctx(s, &r.queue, params)?;
            let queue = c.queue()?;
            if r.lease.is_none() && r.set.is_empty() && r.body.is_empty() {
                return invalid("a renew needs lease, set or body");
            }
            if let Some(d) = r.lease
                && d.0 <= 0
            {
                return invalid("a lease is longer than 0");
            }
            let items = c.items(&r.items)?;
            c.item_params = Some(items.iter().map(|it| &it.params).collect());
            let set = c.assignments(&r.set, false)?;
            let body = c.body_patches(&r.body)?;
            RStatement::Renew(RRenew {
                items,
                lease_ms: r.lease.map(|d| d.0),
                set,
                body,
                require_all: r.require_all,
                queue,
            })
        }
        Statement::Update(u) => {
            let c = ctx(s, &u.target, params)?;
            if c.obj.table().is_some_and(|t| t.decl.sequenced) {
                return invalid("rows of a sequenced table are never updated");
            }
            if c.obj.kind() == Kind::Table && u.leased != LeasedPolicy::Skip {
                return invalid("leased is for queues");
            }
            if u.set.is_empty() && u.body.is_empty() && u.patches.is_empty() {
                return invalid("an update sets or patches at least one field");
            }
            if u.on_limit == OnLimit::Step && u.expect.is_some() {
                return invalid("a stepped update has no expect");
            }
            if u.step_by == StepOrder::Key {
                if u.on_limit != OnLimit::Step {
                    return invalid("step_by: key requires on_limit: step");
                }
                if !c.obj.table().is_some_and(|t| !t.decl.sequenced) {
                    return invalid("step_by: key is for keyed tables");
                }
            }
            let schedule = c.obj.kind() == Kind::Queue && u.leased != LeasedPolicy::Preserve;
            let body = c.body_patches(&u.body)?;
            let patches = c.column_patches(&u.patches, &u.set, &u.body)?;
            RStatement::Update(RUpdate {
                sel: c.selection(&u.filter, &u.ids, &u.keys)?,
                set: c.assignments(&u.set, schedule)?,
                body,
                patches,
                leased: u.leased,
                limit: limit(u.limit, DEFAULT_UPDATE_LIMIT, MAX_UPDATE)?,
                on_limit: u.on_limit,
                step_by: u.step_by,
                expect: u.expect,
                override_merge: u.override_merge,
                obj: c.obj,
            })
        }
        Statement::Delete(d) => {
            let c = ctx(s, &d.target, params)?;
            if c.obj.kind() == Kind::Table && d.leased != DeleteLeasedPolicy::Any {
                return invalid("leased is for queues");
            }
            if d.on_limit == OnLimit::Step && d.expect.is_some() {
                return invalid("a stepped delete has no expect");
            }
            if d.step_by == StepOrder::Key {
                if d.on_limit != OnLimit::Step {
                    return invalid("step_by: key requires on_limit: step");
                }
                if !c.obj.table().is_some_and(|t| !t.decl.sequenced) {
                    return invalid("step_by: key is for keyed tables");
                }
            }
            RStatement::Delete(RDelete {
                sel: c.selection(&d.filter, &d.ids, &d.keys)?,
                leased: d.leased,
                limit: limit(d.limit, DEFAULT_UPDATE_LIMIT, MAX_UPDATE)?,
                on_limit: d.on_limit,
                step_by: d.step_by,
                expect: d.expect,
                obj: c.obj,
            })
        }
        Statement::Assert(a) => {
            let c = ctx(s, &a.target, params)?;
            if a.expect.min.is_none() && a.expect.max.is_none() {
                return invalid("expect needs min or max");
            }
            RStatement::Assert(RAssert {
                sel: c.selection(&a.filter, &a.ids, &a.keys)?,
                expect: a.expect,
                obj: c.obj,
            })
        }
        Statement::Select(sel) => RStatement::Select(resolve_select(s, sel, params)?),
        Statement::Page(p) => RStatement::Select(resolve_page(s, p, params)?),
        Statement::Read(r) => {
            let decl = s
                .reads
                .iter()
                .find(|d| d.name == r.name && d.version == r.version)
                .ok_or_else(|| {
                    Error::Invalid(format!("no read {} version {}", r.name, r.version))
                })?;
            for (k, v) in &r.params {
                let t = decl
                    .params
                    .get(k)
                    .ok_or_else(|| Error::Invalid(format!("read {}: no param {k}", r.name)))?;
                literal(v.clone(), *t)?;
            }
            if let Some(k) = decl.params.keys().find(|k| !r.params.contains_key(*k)) {
                return invalid(format!("read {}: param {k} missing", r.name));
            }
            RStatement::Select(resolve_select(s, &decl.select, &r.params)?)
        }
        Statement::Pause(q) | Statement::Resume(q) => {
            let c = ctx(s, &q.queue, params)?;
            RStatement::SetPaused(RSetPaused {
                queue: c.queue()?,
                paused: matches!(st, Statement::Pause(_)),
            })
        }
    })
}

fn queue_row(c: &Ctx<'_>, r: &BTreeMap<String, Value>) -> Result<QueueRow> {
    let mut row = QueueRow::default();
    let lit = |v: &Value, t| match c.operand(v, t)? {
        Operand::Literal(v, _) => Ok(v),
        _ => invalid("insert values are literals or params"),
    };
    for (k, v) in r {
        match k.as_str() {
            "key" => row.key = lit(v, FieldType::Text)?.as_str().map(str::to_owned),
            "priority" => row.priority = lit(v, FieldType::Int)?.as_i64().unwrap_or(0),
            "due" => row.due = lit(v, FieldType::Timestamp)?.as_str().map(str::to_owned),
            "after" => {
                let d: Duration =
                    serde_json::from_value(v.clone()).map_err(|e| Error::Invalid(e.to_string()))?;
                row.after_ms = d.0;
            }
            "body" => row.body = Some(lit(v, FieldType::Json)?),
            _ => {
                let col = c.column(k)?;
                if col.system {
                    return invalid(format!("{k} can't be set on insert"));
                }
                row.fields.insert(k.clone(), lit(v, col.ty)?);
            }
        }
    }
    if row.due.is_some() && row.after_ms != 0 {
        return invalid("give due or after, not both");
    }
    Ok(row)
}

pub fn resolve_select(s: &Schema, sel: &Select, params: &Params) -> Result<RSelect> {
    resolve_select_after(s, sel, None, params)
}

fn resolve_page(s: &Schema, p: &Page, params: &Params) -> Result<RSelect> {
    if let Some(t) = s.tables.get(&p.from)
        && t.no_revision
    {
        return Err(Error::NoRevision(format!(
            "table {} has no revision counter, so a page over it could not tell a change",
            p.from
        )));
    }
    let sel = Select {
        from: p.from.clone(),
        filter: p.filter.clone(),
        fields: p.fields.clone(),
        aggregate: BTreeMap::new(),
        group_by: vec![],
        order_by: p.order_by.clone(),
        limit: p.limit,
    };
    resolve_select_after(s, &sel, Some(&p.after), params)
}

fn resolve_select_after(
    s: &Schema,
    sel: &Select,
    after: Option<&Option<Vec<Value>>>,
    params: &Params,
) -> Result<RSelect> {
    let c = ctx(s, &sel.from, params)?;
    let filter = sel.filter.as_ref().map(|p| c.pred(p));
    let judged = after
        .map(|_| {
            let mut bound = BTreeSet::new();
            match &filter {
                Some(Ok(p)) => eq_bound(p, &mut bound),
                Some(Err(_)) => {
                    if let Some(p) = &sel.filter {
                        raw_eq_bound(&c, p, &mut bound);
                    }
                }
                None => {}
            }
            let order: Vec<(String, bool)> = sel
                .order_by
                .iter()
                .map(|o| (o.field.clone(), o.desc))
                .collect();
            c.seek_order(
                &order,
                &bound,
                filter.as_ref().and_then(|f| f.as_ref().ok()),
            )
        })
        .transpose()?;
    let range_page = judged.as_ref().is_some_and(|j| j.ranged);
    let filter = filter.transpose()?;
    let output = match (sel.fields.is_empty(), sel.aggregate.is_empty()) {
        (false, true) => {
            if !sel.group_by.is_empty() {
                return invalid("group_by goes with aggregate");
            }
            Output::Fields(
                sel.fields
                    .iter()
                    .map(|f| c.column(f))
                    .collect::<Result<_>>()?,
            )
        }
        (true, false) => {
            let mut aggs = vec![];
            for (name, a) in &sel.aggregate {
                if !valid_name(name) {
                    return invalid(format!("aggregate name {name:?}"));
                }
                aggs.push((name.clone(), agg(&c, a)?));
            }
            Output::Aggregate {
                aggs,
                group_by: sel
                    .group_by
                    .iter()
                    .map(|f| c.column(f))
                    .collect::<Result<_>>()?,
            }
        }
        _ => return invalid("select has fields or aggregate"),
    };
    let output_columns = match &output {
        Output::Fields(cols) => cols,
        Output::Aggregate { group_by, .. } => group_by,
    };
    let order_by: Vec<(String, bool)> = sel
        .order_by
        .iter()
        .map(|o| {
            if after.is_some() {
                return Ok((o.field.clone(), o.desc));
            }
            let Some(col) = output_columns.iter().find(|col| col.name == o.field) else {
                return invalid(format!(
                    "order_by {} is not in the output as a field",
                    o.field
                ));
            };
            match col.ty {
                FieldType::Json => {
                    return invalid(format!("order_by {} cannot sort a json field", o.field));
                }
                FieldType::TextSet => {
                    return invalid(format!("order_by {} cannot sort a text_set field", o.field));
                }
                _ => {}
            }
            Ok((o.field.clone(), o.desc))
        })
        .collect::<Result<_>>()?;
    let seek = judged
        .zip(after)
        .map(|(judged, after)| c.seek(judged, after, &output))
        .transpose()?;
    if seek.is_some()
        && let Some(why) = filter.as_ref().and_then(|p| time_driven(p, &c.obj))
    {
        return invalid(format!(
            "a page's where can't read {why}: its rows would change with the clock while the \
             revision stood still (API-008 §Seek paging)"
        ));
    }
    let access = range_page || filter.as_ref().is_some_and(|p| c.has_access(p));
    if !access && !(seek.is_some() && filter.is_none()) {
        let mut cols = vec![];
        let readable = filter.as_ref().is_none_or(|p| pred_columns(p, &mut cols));
        let covered = match &output {
            Output::Aggregate { aggs, group_by } if readable => {
                cols.extend(group_by);
                cols.extend(aggs.iter().filter_map(|(_, a)| match a {
                    Agg::Count => None,
                    Agg::Sum(c) | Agg::Min(c) | Agg::Max(c) | Agg::Avg(c) => Some(c),
                    Agg::Percentile(c, _) => Some(c),
                }));
                c.covered(&cols)
            }
            _ => false,
        };
        if !covered {
            return invalid(
                "where needs a condition on an indexed column, or the aggregate must read only \
                 the columns of one index (API-008 §Index rule)",
            );
        }
    }
    Ok(RSelect {
        obj: c.obj.clone(),
        filter,
        output,
        order_by,
        seek,
        limit: limit(Some(sel.limit), 1, MAX_SELECT)?,
    })
}

fn agg(c: &Ctx<'_>, a: &Value) -> Result<Agg> {
    if a.as_str() == Some("count") {
        return Ok(Agg::Count);
    }
    let Value::Object(m) = a else {
        return invalid(format!("aggregate {a}"));
    };
    let (k, arg) = match m.iter().next() {
        Some(x) if m.len() == 1 => x,
        _ => return invalid(format!("aggregate {a}")),
    };
    let numeric = |name: &Value| -> Result<Column> {
        let col = c.column(name.as_str().unwrap_or(""))?;
        if !matches!(
            col.ty,
            FieldType::Int | FieldType::Float | FieldType::Timestamp
        ) {
            return invalid(format!("{k} needs a number or time"));
        }
        Ok(col)
    };
    Ok(match k.as_str() {
        "sum" | "avg" => {
            let col = numeric(arg)?;
            if col.ty == FieldType::Timestamp {
                return invalid(format!("{k} needs a number"));
            }
            if k == "sum" {
                Agg::Sum(col)
            } else {
                Agg::Avg(col)
            }
        }
        "min" => Agg::Min(numeric(arg)?),
        "max" => Agg::Max(numeric(arg)?),
        "percentile" => {
            let [f, p] = two(arg.as_array().map(Vec::as_slice).unwrap_or(&[]))?;
            let p = p
                .as_f64()
                .filter(|p| (0.0..=1.0).contains(p))
                .ok_or_else(|| Error::Invalid("percentile is 0 to 1".into()))?;
            Agg::Percentile(numeric(f)?, p)
        }
        _ => return invalid(format!("aggregate {k}")),
    })
}
