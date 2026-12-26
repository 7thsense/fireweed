//! The document types: schemas, programs and responses (API-008).

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

/// A duration, serialized as milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Duration(pub i64);

impl Duration {
    pub fn parse(s: &str) -> Option<Duration> {
        let s = s.trim();
        let split = s.find(|c: char| !c.is_ascii_digit())?;
        let (n, unit) = s.split_at(split);
        let n: i64 = n.parse().ok()?;
        let ms = match unit {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            _ => return None,
        };
        n.checked_mul(ms).map(Duration)
    }
}

impl Serialize for Duration {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_i64(self.0)
    }
}

impl<'de> Deserialize<'de> for Duration {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Ms(i64),
            Text(String),
        }
        match Raw::deserialize(d)? {
            Raw::Ms(n) if n >= 0 => Ok(Duration(n)),
            Raw::Ms(_) => Err(serde::de::Error::custom("a duration can't be negative")),
            Raw::Text(t) => Duration::parse(&t)
                .ok_or_else(|| serde::de::Error::custom(format!("not a duration: {t:?}"))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    Text,
    Int,
    Float,
    Bool,
    Timestamp,
    Json,
    TextSet,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    pub version: i64,
    #[serde(default = "default_request_retention")]
    pub request_retention: Duration,
    #[serde(default)]
    pub queues: BTreeMap<String, QueueDecl>,
    #[serde(default)]
    pub tables: BTreeMap<String, TableDecl>,
    #[serde(default)]
    pub reads: Vec<ReadDecl>,
    /// The types of finished data `Executor::retire` may remove, by name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub retire: BTreeMap<String, RetireDecl>,
}

/// One retire type, such as a run or a campaign (API-008 §Retiring finished data).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetireDecl {
    /// The indexed `text` or `int` field that names the run or campaign in every object.
    pub field: String,
    /// The queues and tables whose rows are removed, listed by no other type; at least one queue, whose items say whether the work is finished.
    pub objects: Vec<String>,
}

impl RetireDecl {
    pub(crate) fn ty(&self, s: &Schema) -> crate::Result<FieldType> {
        self.objects
            .first()
            .and_then(|o| s.fields_of(o)?.get(&self.field))
            .map(|f| f.ty)
            .ok_or_else(|| crate::Error::Invalid(format!("no field {:?}", self.field)))
    }
}

impl Schema {
    pub(crate) fn fields_of(&self, object: &str) -> Option<&BTreeMap<String, FieldDecl>> {
        let queue = self.queues.get(object).map(|q| &q.fields);
        queue.or_else(|| self.tables.get(object).map(|t| &t.fields))
    }
}

fn default_request_retention() -> Duration {
    Duration(86_400_000)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaxAttempts {
    Count(u32),
    Unlimited,
}

impl Serialize for MaxAttempts {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            MaxAttempts::Count(n) => s.serialize_u32(*n),
            MaxAttempts::Unlimited => s.serialize_str("unlimited"),
        }
    }
}

impl<'de> Deserialize<'de> for MaxAttempts {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Count(u32),
            Text(String),
        }
        match Raw::deserialize(d)? {
            Raw::Count(n) if n > 0 => Ok(MaxAttempts::Count(n)),
            Raw::Text(t) if t == "unlimited" => Ok(MaxAttempts::Unlimited),
            _ => Err(serde::de::Error::custom(
                "max_attempts is a positive integer or \"unlimited\"",
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriorityOrder {
    #[default]
    Asc,
    Desc,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueDecl {
    #[serde(default = "default_max_attempts")]
    pub max_attempts: MaxAttempts,
    #[serde(default = "default_retention")]
    pub retention: Duration,
    #[serde(default)]
    pub priority: PriorityOrder,
    #[serde(default)]
    pub fields: BTreeMap<String, FieldDecl>,
}

fn default_max_attempts() -> MaxAttempts {
    MaxAttempts::Count(10)
}

fn default_retention() -> Duration {
    Duration(7 * 86_400_000)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableDecl {
    #[serde(default)]
    pub key: Vec<String>,
    #[serde(default)]
    pub sequenced: bool,
    #[serde(default)]
    pub expire_after_write: Option<Duration>,
    /// No revision counter: writes never touch one and a `page` over the table is refused.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_revision: bool,
    #[serde(default)]
    pub fields: BTreeMap<String, FieldDecl>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldDecl {
    #[serde(rename = "type")]
    pub ty: FieldType,
    #[serde(default)]
    pub index: bool,
    #[serde(default)]
    pub merge: Option<MergeRule>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeRule {
    AddOnly,
    NonDecreasing,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadDecl {
    pub name: String,
    pub version: u32,
    #[serde(default)]
    pub params: BTreeMap<String, FieldType>,
    pub select: Select,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Program {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// RFC 3339; taken once, resent unchanged on every retry, and required with a request id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issued_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<Durability>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, Value>,
    pub statements: Vec<Statement>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    FireAndForget,
    Tracked,
    Durable,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Statement {
    Insert(Insert),
    Claim(Claim),
    Settle(Settle),
    Renew(Renew),
    Update(Update),
    Delete(Delete),
    Assert(Assert),
    Select(Select),
    Page(Page),
    Read(ReadCall),
    Pause(QueueRef),
    Resume(QueueRef),
    Lock(Lock),
    Mark(Mark),
    Defer(Defer),
    Finish(Finish),
    Change(Change),
}

impl Statement {
    /// Runs in a scope and nowhere else (API-008 §Statements of a scope).
    pub fn needs_scope(&self) -> bool {
        matches!(
            self,
            Statement::Lock(_)
                | Statement::Mark(_)
                | Statement::Defer(_)
                | Statement::Finish(_)
                | Statement::Change(_)
        )
    }

    pub fn writes(&self) -> bool {
        !matches!(
            self,
            Statement::Select(_) | Statement::Page(_) | Statement::Read(_) | Statement::Assert(_)
        )
    }

    /// May appear without a `request_id` (ADR-027 D72): reads, `claim`, `settle`, or a `renew` with neither `set` nor `body`.
    pub fn allows_no_request_id(&self) -> bool {
        match self {
            Statement::Select(_)
            | Statement::Page(_)
            | Statement::Read(_)
            | Statement::Assert(_) => true,
            Statement::Claim(_) | Statement::Settle(_) => true,
            Statement::Renew(r) => r.set.is_empty() && r.body.is_empty(),
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnConflict {
    #[default]
    Skip,
    Reject,
    Update,
    Merge,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Insert {
    pub into: String,
    pub rows: Vec<BTreeMap<String, Value>>,
    #[serde(default)]
    pub on_conflict: OnConflict,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub from: String,
    pub limit: u32,
    pub lease: Duration,
    pub worker: String,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eligible_at: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemRef {
    pub id: Value,
    pub token: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Complete,
    Fail,
    /// Pending after `after`; failed if attempts are used up.
    Retry,
    /// Pending after `after`, with the claim's attempt given back.
    Release,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settle {
    pub queue: String,
    pub outcome: Outcome,
    pub items: Vec<ItemRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Duration>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Patch>,
    #[serde(default)]
    pub require_all: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Renew {
    pub queue: String,
    pub items: Vec<ItemRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<Duration>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Patch>,
    #[serde(default)]
    pub require_all: bool,
}

/// Takes due items for the rest of the scope and stores nothing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lock {
    pub from: String,
    pub limit: u32,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eligible_at: Option<Value>,
}

/// One entry of a list: an item by the handle that `lock` gave out, or a row by its key.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    /// A queue item's key, or an object with a table's key fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, Value>,
}

impl ListItem {
    pub fn by_handle(handle: impl Into<String>) -> Self {
        Self {
            handle: Some(handle.into()),
            ..Self::default()
        }
    }

    pub fn by_key(key: impl Into<Value>) -> Self {
        Self {
            key: Some(key.into()),
            ..Self::default()
        }
    }

    pub fn with(mut self, param: impl Into<String>, value: impl Into<Value>) -> Self {
        self.params.insert(param.into(), value.into());
        self
    }
}

/// Leases the items of a list to `worker`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mark {
    pub queue: String,
    pub items: Vec<ListItem>,
    pub lease: Duration,
    pub worker: String,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Patch>,
}

/// Makes the items of a list pending, each due at its own time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Defer {
    pub queue: String,
    pub items: Vec<ListItem>,
    pub due: Value,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Patch>,
}

/// Settles the items of a list, by handle or by key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Finish {
    pub queue: String,
    pub items: Vec<ListItem>,
    /// `"complete"`, `"fail"` or a param with one of them.
    pub outcome: Value,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Patch>,
}

/// Updates the rows of a list by key, in a queue or a keyed table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub target: String,
    pub items: Vec<ListItem>,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Patch>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub patches: BTreeMap<String, Vec<Patch>>,
    #[serde(default)]
    pub leased: LeasedPolicy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeleteLeasedPolicy {
    #[default]
    Any,
    Skip,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeasedPolicy {
    #[default]
    Skip,
    Preserve,
    Break,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnLimit {
    #[default]
    Reject,
    Step,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepOrder {
    #[default]
    Id,
    /// Canonical UTF-8 byte order over the table's `key` columns; returns `last_key` alongside `last`.
    Key,
}

fn is_default_step_order(o: &StepOrder) -> bool {
    *o == StepOrder::Id
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnUnmet {
    #[default]
    Reject,
    Report,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    #[serde(default)]
    pub on_unmet: OnUnmet,
    #[serde(default)]
    pub min: Option<u64>,
    #[serde(default)]
    pub max: Option<u64>,
}

impl Expect {
    pub fn holds(&self, n: u64) -> bool {
        self.min.is_none_or(|m| n >= m) && self.max.is_none_or(|m| n <= m)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Update {
    pub target: String,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<Patch>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub patches: BTreeMap<String, Vec<Patch>>,
    #[serde(default)]
    pub leased: LeasedPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default)]
    pub on_limit: OnLimit,
    #[serde(default, skip_serializing_if = "is_default_step_order")]
    pub step_by: StepOrder,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<Expect>,
    #[serde(default)]
    pub override_merge: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delete {
    pub target: String,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<Vec<Value>>,
    #[serde(default)]
    pub leased: DeleteLeasedPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default)]
    pub on_limit: OnLimit,
    #[serde(default, skip_serializing_if = "is_default_step_order")]
    pub step_by: StepOrder,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<Expect>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assert {
    pub target: String,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<Vec<Value>>,
    pub expect: Expect,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderBy {
    pub field: String,
    #[serde(default)]
    pub desc: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Select {
    pub from: String,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub aggregate: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub order_by: Vec<OrderBy>,
    pub limit: u32,
}

/// A page of rows in a total order, after the key tuple of the last row of the previous page; without `after`, the first page.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub from: String,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Pred>,
    pub fields: Vec<String>,
    pub order_by: Vec<OrderBy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Vec<Value>>,
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadCall {
    pub name: String,
    pub version: u32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueRef {
    pub queue: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pred {
    And(Vec<Pred>),
    Or(Vec<Pred>),
    Not(Box<Pred>),
    Eq(Vec<Value>),
    Ne(Vec<Value>),
    Lt(Vec<Value>),
    Le(Vec<Value>),
    Gt(Vec<Value>),
    Ge(Vec<Value>),
    In(Vec<Value>),
    Contains(Vec<Value>),
    IsNull(Value),
    NotNull(Value),
    Exists(Lookup),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lookup {
    #[serde(rename = "in")]
    pub object: String,
    #[serde(rename = "match")]
    pub matches: BTreeMap<String, Value>,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub filter: Option<Box<Pred>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Patch {
    Set(PatchSet),
    Remove(PatchRemove),
    Append(PatchAppend),
    Replace(PatchReplace),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchSet {
    pub set: String,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchRemove {
    pub remove: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchAppend {
    pub append: String,
    pub value: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_last: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchReplace {
    pub replace: Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Committed,
    Rejected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RejectReason {
    KeyConflict,
    StaleLease,
    LimitExceeded,
    ExpectUnmet,
    MergeViolation,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rejection {
    pub statement: usize,
    pub reason: RejectReason,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Response {
    pub request_id: Option<String>,
    pub status: Status,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejected: Option<Rejection>,
    pub results: Vec<Value>,
    /// Absent (`None`) for an unrecorded read-only program (ADR-027 D73).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<Durability>,
    #[serde(default)]
    pub replayed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InsertStatus {
    Inserted,
    Exists,
    Updated,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InsertItem {
    pub id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    pub status: InsertStatus,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClaimSnapshot {
    pub key: Option<String>,
    pub attempts: i64,
    pub priority: i64,
    pub version: i64,
    pub body: Value,
    pub fields: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClaimItem {
    pub id: i64,
    pub token: String,
    /// `None` only when a replayed claim's item no longer exists.
    pub snapshot: Option<ClaimSnapshot>,
}

/// An item that a `lock` took. The handle is valid in the same scope only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LockedItem {
    pub id: i64,
    pub handle: String,
    pub snapshot: ClaimSnapshot,
}

/// What a list statement did to one entry. The other fields are `None` unless it changed it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListItemResult {
    pub changed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    /// The lease token that `mark` stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeaseStatus {
    #[serde(rename = "ok")]
    Applied,
    Stale,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseItemResult {
    pub id: i64,
    pub status: LeaseStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AffectedResult {
    pub matched: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub met: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub more: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_key: Option<Value>,
}

/// Typed decoding of one statement's JSON result (API-008 §Typed results).
#[derive(Clone, Debug, PartialEq)]
pub enum StatementResult {
    Insert(Vec<InsertItem>),
    Claim(Vec<ClaimItem>),
    Lock(Vec<LockedItem>),
    ListItems(Vec<ListItemResult>),
    LeaseItems(Vec<LeaseItemResult>),
    Affected(AffectedResult),
    Rows(Vec<BTreeMap<String, Value>>),
    Page {
        rows: Vec<BTreeMap<String, Value>>,
        revision: i64,
    },
    Empty,
}

impl Response {
    pub fn committed_at_least(&self, minimum: Durability) -> bool {
        self.status == Status::Committed && self.durability.is_some_and(|d| d >= minimum)
    }

    pub fn statement_result(
        &self,
        program: &Program,
        statement_index: usize,
    ) -> crate::Result<StatementResult> {
        if self.status != Status::Committed {
            return crate::invalid("program was rejected; no statement results");
        }
        let st = program.statements.get(statement_index).ok_or_else(|| {
            crate::Error::Invalid(format!("statement index {statement_index} out of range"))
        })?;
        let raw = self.results.get(statement_index).ok_or_else(|| {
            crate::Error::Invalid(format!("missing result at statement {statement_index}"))
        })?;
        let bad =
            |msg: String| crate::Error::Invalid(format!("statement {statement_index}: {msg}"));
        match st {
            Statement::Insert(_) => {
                let items: Vec<InsertItem> =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                Ok(StatementResult::Insert(items))
            }
            Statement::Claim(_) => {
                let arr = raw
                    .as_array()
                    .ok_or_else(|| bad("claim result is not a list".into()))?;
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    let obj = item
                        .as_object()
                        .ok_or_else(|| bad("claim item is not an object".into()))?;
                    let id = obj
                        .get("id")
                        .and_then(Value::as_i64)
                        .ok_or_else(|| bad("claim item missing integer id".into()))?;
                    let token = obj
                        .get("token")
                        .and_then(Value::as_str)
                        .ok_or_else(|| bad("claim item missing string token".into()))?
                        .to_owned();
                    let snapshot = if obj.len() == 2 && !obj.contains_key("version") {
                        if !self.replayed {
                            return Err(bad("fresh claim item missing snapshot fields".into()));
                        }
                        None
                    } else {
                        Some(snapshot(obj).map_err(bad)?)
                    };
                    out.push(ClaimItem {
                        id,
                        token,
                        snapshot,
                    });
                }
                Ok(StatementResult::Claim(out))
            }
            Statement::Lock(_) => {
                let items: Vec<serde_json::Map<String, Value>> =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                let locked = items.into_iter().map(|mut obj| {
                    let id = obj.get("id").and_then(Value::as_i64);
                    let (Some(id), Some(Value::String(handle))) = (id, obj.remove("handle")) else {
                        return Err(bad("locked item missing id or handle".into()));
                    };
                    Ok(LockedItem {
                        id,
                        handle,
                        snapshot: snapshot(&obj).map_err(bad)?,
                    })
                });
                Ok(StatementResult::Lock(locked.collect::<crate::Result<_>>()?))
            }
            Statement::Mark(_)
            | Statement::Defer(_)
            | Statement::Finish(_)
            | Statement::Change(_) => {
                let items: Vec<ListItemResult> =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                Ok(StatementResult::ListItems(items))
            }
            Statement::Settle(_) => {
                let items: Vec<LeaseItemResult> =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                if items.iter().any(|i| i.version.is_some()) {
                    return Err(bad("settle result must not carry version".into()));
                }
                Ok(StatementResult::LeaseItems(items))
            }
            Statement::Renew(_) => {
                let items: Vec<LeaseItemResult> =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                for i in &items {
                    match (i.status, i.version) {
                        (LeaseStatus::Applied, Some(_)) | (LeaseStatus::Stale, None) => {}
                        (LeaseStatus::Applied, None) => {
                            return Err(bad("applied renew item missing version".into()));
                        }
                        (LeaseStatus::Stale, Some(_)) => {
                            return Err(bad("stale renew item must not carry version".into()));
                        }
                    }
                }
                Ok(StatementResult::LeaseItems(items))
            }
            Statement::Update(_) | Statement::Delete(_) | Statement::Assert(_) => {
                let aff: AffectedResult =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                Ok(StatementResult::Affected(aff))
            }
            Statement::Page(_) => {
                #[derive(Deserialize)]
                struct Page {
                    rows: Vec<BTreeMap<String, Value>>,
                    revision: i64,
                }
                let page: Page =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                Ok(StatementResult::Page {
                    rows: page.rows,
                    revision: page.revision,
                })
            }
            Statement::Select(_) | Statement::Read(_) => {
                let rows: Vec<BTreeMap<String, Value>> =
                    serde_json::from_value(raw.clone()).map_err(|e| bad(e.to_string()))?;
                Ok(StatementResult::Rows(rows))
            }
            Statement::Pause(_) | Statement::Resume(_) => {
                let obj = raw
                    .as_object()
                    .ok_or_else(|| bad("pause/resume result is not an object".into()))?;
                if !obj.is_empty() {
                    return Err(bad("pause/resume result must be empty".into()));
                }
                Ok(StatementResult::Empty)
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Applied {
    pub version: i64,
    pub changed: bool,
}

fn snapshot(obj: &serde_json::Map<String, Value>) -> std::result::Result<ClaimSnapshot, String> {
    let key = match obj.get("key") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            return Err("item key is not text or null".to_owned());
        }
    };
    let attempts = obj
        .get("attempts")
        .and_then(Value::as_i64)
        .ok_or_else(|| "item missing integer attempts".to_owned())?;
    let priority = obj
        .get("priority")
        .and_then(Value::as_i64)
        .ok_or_else(|| "item missing integer priority".to_owned())?;
    let version = obj
        .get("version")
        .and_then(Value::as_i64)
        .ok_or_else(|| "item missing integer version".to_owned())?;
    let body = obj.get("body").cloned().unwrap_or(Value::Null);
    let mut fields = BTreeMap::new();
    for (k, v) in obj {
        if !matches!(
            k.as_str(),
            "id" | "token" | "key" | "attempts" | "priority" | "version" | "body"
        ) {
            fields.insert(k.clone(), v.clone());
        }
    }
    Ok(ClaimSnapshot {
        key,
        attempts,
        priority,
        version,
        body,
        fields,
    })
}
