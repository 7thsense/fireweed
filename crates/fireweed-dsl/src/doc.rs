//! The document types: schemas, programs and responses (API-008).

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

// ------------------------------------------------------------------ basics

/// A duration: `250ms`, `30s`, `5m`, `2h`, `7d`, or an integer of
/// milliseconds. Serialized as milliseconds.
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

/// A field's type (API-008 §Documents).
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

// ------------------------------------------------------------------ schema

/// A space's schema document.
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

/// A named, versioned `select` stored in the schema.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadDecl {
    pub name: String,
    pub version: u32,
    #[serde(default)]
    pub params: BTreeMap<String, FieldType>,
    pub select: Select,
}

// ----------------------------------------------------------------- program

/// A program: statements run in order as one transaction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Program {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// When the caller created the request id, as RFC 3339. Taken once and
    /// resent unchanged on every retry; required with a request id.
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
}

impl Statement {
    /// True if the statement changes rows.
    pub fn writes(&self) -> bool {
        !matches!(
            self,
            Statement::Select(_) | Statement::Page(_) | Statement::Read(_) | Statement::Assert(_)
        )
    }

    /// True if this statement may appear in a program without a `request_id`
    /// (ADR-027 D72): reads, `claim`, `settle`, or a `renew` with neither
    /// `set` nor `body`.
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

/// An item addressed by id, lease token, optional expected version, and
/// optional per-item `params` (API-008 §Items of settle and renew).
/// `id`, `token` and `version` may be literals or program `{param: …}`.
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

/// How a `settle` ends a lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Done: `complete`.
    Complete,
    /// Given up: `failed`.
    Fail,
    /// Back to pending after `after`; failed if attempts are used up.
    Retry,
    /// Back to pending after `after`, with the claim's attempt given back.
    Release,
}

/// Ends leases: `complete`, `fail`, `retry` or `release`.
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

/// How `on_limit: step` orders matched rows when paging through an `update` or
/// `delete` (API-008 §update, §delete).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepOrder {
    /// Order by internal row `id` ascending (default); returns `last: <i64>`.
    #[default]
    Id,
    /// Order by a keyed table's declared `key` columns ascending (canonical
    /// UTF-8 byte / `COLLATE "C"` order for text); returns `last_key` (scalar
    /// for a single-column key, JSON object for a composite key) alongside
    /// `last`.
    Key,
}

fn is_default_step_order(o: &StepOrder) -> bool {
    *o == StepOrder::Id
}

/// What an unmet `expect` does (API-008 §update).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnUnmet {
    /// Reject the whole program with `expect_unmet`.
    #[default]
    Reject,
    /// Change nothing for this statement, report `met: false`, and go on.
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

/// A page of rows in a total order, after a position (API-008 §`page`). It
/// is a `select` of fields with an `order_by`, plus `after`: the key tuple of
/// the last row of the previous page, one value per `order_by` field and then
/// the row `id` unless the order is already unique. Without `after`, it
/// returns the first page.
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

/// A predicate. Comparison operands are raw values: the first is a column
/// name or an operand object, the second a literal or an operand object
/// (API-008 §Operands).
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
    /// A row exists in another object of the same space (API-008 §Lookups).
    Exists(Lookup),
}

/// `{exists: {in: suppression, match: {address: {field: email}}, where: …}}`:
/// rows of `in` whose `match` fields equal the given operands, where the
/// operands are literals, params or the outer row's fields.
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

/// A body patch (API-008 §Body patches).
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

// ---------------------------------------------------------------- response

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
    /// Index of the statement that rejected.
    pub statement: usize,
    pub reason: RejectReason,
}

/// A program's response. Each result is the JSON API-008 gives for its
/// statement; use [`Response::statement_result`] for typed decoding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Response {
    pub request_id: Option<String>,
    pub status: Status,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejected: Option<Rejection>,
    pub results: Vec<Value>,
    /// Achieved durability. Absent (`None`) for an unrecorded read-only program
    /// that did not ask for `durable` (ADR-027 D73).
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
    /// Present for items that `renew` applied to.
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
    LeaseItems(Vec<LeaseItemResult>),
    Affected(AffectedResult),
    Rows(Vec<BTreeMap<String, Value>>),
    /// A seek page: its rows and the revision of the objects it reads, read with them.
    Page {
        rows: Vec<BTreeMap<String, Value>>,
        revision: i64,
    },
    Empty,
}

impl Response {
    /// True iff `status` is `Committed` and `durability` is present and at
    /// least `minimum` (API-008 §Durability).
    pub fn committed_at_least(&self, minimum: Durability) -> bool {
        self.status == Status::Committed && self.durability.is_some_and(|d| d >= minimum)
    }

    /// Decodes `self.results[statement_index]` using the corresponding
    /// statement in `program` (API-008 §Typed results).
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
                        let key = match obj.get("key") {
                            None | Some(Value::Null) => None,
                            Some(Value::String(s)) => Some(s.clone()),
                            Some(_) => {
                                return Err(bad("claim item key is not text or null".into()));
                            }
                        };
                        let attempts = obj
                            .get("attempts")
                            .and_then(Value::as_i64)
                            .ok_or_else(|| bad("claim item missing integer attempts".into()))?;
                        let priority = obj
                            .get("priority")
                            .and_then(Value::as_i64)
                            .ok_or_else(|| bad("claim item missing integer priority".into()))?;
                        let version = obj
                            .get("version")
                            .and_then(Value::as_i64)
                            .ok_or_else(|| bad("claim item missing integer version".into()))?;
                        let body = obj.get("body").cloned().unwrap_or(Value::Null);
                        let mut fields = BTreeMap::new();
                        for (k, v) in obj {
                            if !matches!(
                                k.as_str(),
                                "id" | "token"
                                    | "key"
                                    | "attempts"
                                    | "priority"
                                    | "version"
                                    | "body"
                            ) {
                                fields.insert(k.clone(), v.clone());
                            }
                        }
                        Some(ClaimSnapshot {
                            key,
                            attempts,
                            priority,
                            version,
                            body,
                            fields,
                        })
                    };
                    out.push(ClaimItem {
                        id,
                        token,
                        snapshot,
                    });
                }
                Ok(StatementResult::Claim(out))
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

/// The result of `apply_schema`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Applied {
    pub version: i64,
    pub changed: bool,
}
