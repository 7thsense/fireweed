//! Lowering resolved operands, predicates and assignments to Turso SQL with
//! bound parameters. Values are bound, never spliced into
//! SQL; names in SQL are validated DSL names.

use std::collections::{BTreeMap, HashMap};

use fireweed_dsl::check::{
    CmpOp, Column, Expr, Kind, Obj as DslObj, Operand, QueueObj, RPred, TableObj,
};
use fireweed_dsl::{Error, FieldDecl, FieldType, MaxAttempts, MergeRule, Result, time};
use serde_json::Value;

use crate::ddl::{field_index, queue_table, set_table, table_table};
use crate::sql::{V, Val};

/// A statement being built: SQL text and its parameters, numbered `?N`.
pub struct Q {
    pub sql: String,
    pub params: Vec<Val>,
    now: i64,
    now_slot: Option<String>,
}

impl Q {
    pub fn new(now: i64) -> Q {
        Q {
            sql: String::new(),
            params: vec![],
            now,
            now_slot: None,
        }
    }

    pub fn bind(&mut self, v: Val) -> String {
        self.params.push(v);
        format!("?{}", self.params.len())
    }

    pub fn int(&mut self, n: i64) -> String {
        self.bind(Val::I(n))
    }

    pub fn text(&mut self, s: impl Into<String>) -> String {
        self.bind(Val::T(s.into()))
    }

    /// The request time, bound once per statement.
    pub fn now(&mut self) -> String {
        if let Some(s) = &self.now_slot {
            return s.clone();
        }
        let s = self.int(self.now);
        self.now_slot = Some(s.clone());
        s
    }

    /// A literal of a DSL type.
    pub fn literal(&mut self, v: &Value, ty: FieldType) -> Result<String> {
        Ok(match to_val(v, ty)? {
            Val::Null => "NULL".into(),
            other => self.bind(other),
        })
    }

    /// A JSON array of values, bound as one parameter, for `json_each`.
    pub fn list(&mut self, vs: Vec<Value>) -> String {
        self.text(Value::Array(vs).to_string())
    }
}

/// A JSON value with object keys sorted, so equal values have equal text.
pub fn canon(v: &Value) -> String {
    fn sorted(v: &Value) -> Value {
        match v {
            Value::Object(m) => {
                let b: BTreeMap<&String, Value> = m.iter().map(|(k, v)| (k, sorted(v))).collect();
                let mut out = serde_json::Map::new();
                for (k, v) in b {
                    out.insert(k.clone(), v);
                }
                Value::Object(out)
            }
            Value::Array(a) => Value::Array(a.iter().map(sorted).collect()),
            other => other.clone(),
        }
    }
    sorted(v).to_string()
}

/// A text set as stored: sorted, without duplicates, as a JSON array.
pub fn text_set(v: &Value) -> Result<String> {
    let Value::Array(a) = v else {
        return Err(Error::Invalid(format!("{v} is not a text_set")));
    };
    let mut s: Vec<&str> = a
        .iter()
        .map(|x| {
            x.as_str()
                .ok_or_else(|| Error::Invalid(format!("{v} is not a text_set")))
        })
        .collect::<Result<_>>()?;
    s.sort_unstable();
    s.dedup();
    Ok(Value::from(s).to_string())
}

pub fn timestamp(s: &str) -> Result<i64> {
    time::parse(s).ok_or_else(|| Error::Invalid(format!("not a timestamp: {s:?}")))
}

/// A DSL literal as a bound value.
pub fn to_val(v: &Value, ty: FieldType) -> Result<Val> {
    if v.is_null() {
        return Ok(Val::Null);
    }
    let bad = || Error::Invalid(format!("{v} is not a {ty:?}"));
    Ok(match ty {
        FieldType::Text => Val::T(v.as_str().ok_or_else(bad)?.to_owned()),
        FieldType::Int => Val::I(v.as_i64().ok_or_else(bad)?),
        FieldType::Float => Val::F(v.as_f64().ok_or_else(bad)?),
        FieldType::Bool => Val::I(i64::from(v.as_bool().ok_or_else(bad)?)),
        FieldType::Timestamp => Val::I(timestamp(v.as_str().ok_or_else(bad)?)?),
        FieldType::Json => Val::T(canon(v)),
        FieldType::TextSet => Val::T(text_set(v)?),
    })
}

/// A stored value as JSON.
pub fn decode(v: &V, ty: FieldType) -> Result<Value> {
    let bad = |what: &str| Error::Unavailable(format!("stored {ty:?} is {what}: {v:?}"));
    Ok(match (v, ty) {
        (V::Null, _) => Value::Null,
        (V::I(i), FieldType::Int) => Value::from(*i),
        (V::F(f), FieldType::Int) => Value::from(*f as i64),
        (V::I(i), FieldType::Float) => Value::from(*i as f64),
        (V::F(f), FieldType::Float) => Value::from(*f),
        (V::I(i), FieldType::Bool) => Value::from(*i != 0),
        (V::I(i), FieldType::Timestamp) => Value::from(time::format(*i)),
        (V::T(t), FieldType::Text) => Value::from(t.clone()),
        (V::T(t), FieldType::Json | FieldType::TextSet) => {
            serde_json::from_str(t).map_err(|_| bad("not JSON"))?
        }
        (V::I(i), FieldType::Text) => Value::from(i.to_string()),
        (V::F(f), FieldType::Text) => Value::from(f.to_string()),
        (V::I(i), FieldType::Json) => Value::from(*i),
        (V::F(f), FieldType::Json) => Value::from(*f),
        _ => return Err(bad("of another type")),
    })
}

/// A JSON path for SQLite's JSON functions: `$."a"."b"`.
pub fn json_path(p: &[String]) -> String {
    let mut s = String::from("$");
    for part in p {
        s.push_str(&format!(".\"{}\"", part.replace('"', "")));
    }
    s
}

/// Lowers an RFC 3339 body timestamp to the same integer microseconds as a
/// DSL literal. Use unixepoch for the UTC calendar conversion and apply the
/// offset and leap second explicitly.
fn body_timestamp(alias: &str, path: &str) -> String {
    let value = format!("upper({alias}.body ->> {path})");
    let tail = format!("substr({value},20)");
    let fraction = format!("substr({tail},1,1) = '.'");
    let zone = format!(
        "(CASE WHEN {fraction} THEN ltrim(substr({tail},2), '0123456789') ELSE {tail} END)"
    );
    let hour = format!("CAST(substr({zone},2,2) AS INTEGER)");
    let minute = format!("CAST(substr({zone},5,2) AS INTEGER)");
    let second = format!("substr({value},18,2)");
    // Removing the zone gives exactly the digits spelled by the fraction.
    // Right-pad to six digits and truncate before converting to an integer.
    let digits = format!("substr({tail},2,length({tail}) - length({zone}) - 1)");
    let day = format!("substr({value},1,10)");
    let secs = format!(
        "(unixepoch(substr({value},1,17) || \
                     CASE WHEN {second} = '60' THEN '59' ELSE {second} END || 'Z') \
          + ({second} = '60') \
          + CASE substr({zone},1,1) \
              WHEN '-' THEN {hour} * 3600 + {minute} * 60 \
              WHEN '+' THEN -({hour} * 3600 + {minute} * 60) \
              ELSE 0 END)"
    );
    // Force calendar normalization to reject dates such as February 30.
    // Check the year bounds on the UTC instant after applying the offset.
    format!(
        "(CASE WHEN json_type({alias}.body, {path}) = 'text' \
           AND instr({value}, char(0)) = 0 \
           AND substr({value},1,19) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9][T ][0-2][0-9]:[0-5][0-9]:[0-6][0-9]' \
           AND substr({value},12,2) <= '23' AND {second} <= '60' \
           AND date({day}, '+0 days') = {day} \
           AND (NOT ({fraction}) OR substr({tail},2,1) GLOB '[0-9]') \
           AND ({zone} = 'Z' OR ({zone} GLOB '[+-][0-9][0-9]:[0-9][0-9]' \
                                AND {hour} <= 23 AND {minute} <= 59)) \
           AND {secs} BETWEEN unixepoch('0001-01-01') AND unixepoch('9999-12-31T23:59:59Z') \
         THEN {secs} * 1000000 \
              + CASE WHEN {fraction} THEN CAST(substr({digits} || '000000',1,6) AS INTEGER) \
                     ELSE 0 END \
         END)"
    )
}

/// The object being lowered. A statement's own object is aliased `o`, or
/// by its table name in an `UPDATE`; a lookup into another object of the
/// space gets the alias `<alias>_x`.
#[derive(Clone)]
pub struct Obj<'a> {
    pub table: String,
    pub kind: Kind,
    pub max_attempts: MaxAttempts,
    /// A table's key fields.
    pub key: Vec<String>,
    pub expires: bool,
    pub alias: String,
    fields: &'a BTreeMap<String, FieldDecl>,
    item_params: Option<&'a HashMap<(String, FieldType), usize>>,
}

pub const ACTIVE: &str = "('pending', 'leased')";

impl<'a> Obj<'a> {
    pub fn new(o: &'a DslObj, alias: &str) -> Obj<'a> {
        match o {
            DslObj::Queue(q) => Obj::queue(q, alias),
            DslObj::Table(t) => Obj::table(t, alias),
        }
    }

    pub fn queue(q: &'a QueueObj, alias: &str) -> Obj<'a> {
        Obj {
            table: queue_table(&q.name),
            kind: Kind::Queue,
            max_attempts: q.decl.max_attempts,
            key: vec![],
            expires: false,
            alias: alias.into(),
            fields: &q.decl.fields,
            item_params: None,
        }
    }

    pub fn table(t: &'a TableObj, alias: &str) -> Obj<'a> {
        Obj {
            table: table_table(&t.name),
            kind: Kind::Table,
            max_attempts: MaxAttempts::Unlimited,
            key: t.decl.key.clone(),
            expires: t.decl.expire_after_write.is_some(),
            alias: alias.into(),
            fields: &t.decl.fields,
            item_params: None,
        }
    }

    /// The object as used by an `UPDATE` or `DELETE`, named by its table.
    pub fn for_write(mut self) -> Obj<'a> {
        self.alias = self.table.clone();
        self
    }

    /// Binds per-item parameter slots (`i.p{slot}`) for a `settle` or `renew`.
    pub fn with_item_params(mut self, m: &'a HashMap<(String, FieldType), usize>) -> Obj<'a> {
        self.item_params = Some(m);
        self
    }

    pub fn fields(&self) -> &'a BTreeMap<String, FieldDecl> {
        self.fields
    }

    /// Declared `text_set` fields with an index, which have side tables.
    pub fn indexed_sets(&self) -> Vec<String> {
        self.fields()
            .iter()
            .filter(|(_, d)| d.index && d.ty == FieldType::TextSet)
            .map(|(f, _)| f.clone())
            .collect()
    }

    pub fn set_table(&self, field: &str) -> String {
        set_table(&self.table, field)
    }

    /// The SQL name of a column, unqualified.
    pub fn col_name(c: &Column) -> String {
        if c.system {
            c.name.clone()
        } else {
            format!("\"f_{}\"", c.name)
        }
    }

    /// True when a queue item has used up its attempts.
    pub fn exhausted(&self) -> String {
        match self.max_attempts {
            MaxAttempts::Unlimited => "0".into(),
            MaxAttempts::Count(n) => format!("{}.attempts >= {n}", self.alias),
        }
    }

    /// A column. A queue's `state` is its effective state (API-008 §Time).
    pub fn col(&self, q: &mut Q, c: &Column) -> String {
        let a = &self.alias;
        if self.kind == Kind::Queue && c.system && c.name == "state" {
            let now = q.now();
            return format!(
                "(CASE WHEN {a}.state = 'leased' AND {a}.due_at <= {now} THEN CASE WHEN {} THEN 'failed' ELSE 'pending' END ELSE {a}.state END)",
                self.exhausted()
            );
        }
        format!("{a}.{}", Self::col_name(c))
    }

    /// Rows that are live: a row of an expiring table past its expiry is
    /// gone.
    pub fn live(&self, q: &mut Q) -> String {
        if self.expires {
            let now = q.now();
            format!(
                "({a}.expires_at IS NULL OR {a}.expires_at > {now})",
                a = self.alias
            )
        } else {
            "1".into()
        }
    }

    pub fn operand(&self, q: &mut Q, o: &Operand) -> Result<String> {
        Ok(match o {
            Operand::Column(c) => self.col(q, c),
            Operand::Literal(v, t) => q.literal(v, *t)?,
            Operand::Now(0) => q.now(),
            Operand::Now(off) => {
                let n = q.now();
                format!("({n} + {})", q.int(off.saturating_mul(1000)))
            }
            Operand::Path(p, t) => {
                let path = q.text(json_path(p));
                let a = &self.alias;
                match t {
                    FieldType::Json => format!("({a}.body -> {path})"),
                    FieldType::Text => format!("CAST({a}.body ->> {path} AS TEXT)"),
                    FieldType::Int => format!("CAST({a}.body ->> {path} AS INTEGER)"),
                    FieldType::Float => format!("CAST({a}.body ->> {path} AS REAL)"),
                    FieldType::Bool => format!("({a}.body ->> {path})"),
                    FieldType::Timestamp => body_timestamp(a, &path),
                    FieldType::TextSet => format!(
                        "(SELECT json_group_array(value) FROM (SELECT DISTINCT value FROM json_each({a}.body -> {path}) ORDER BY value))"
                    ),
                }
            }
            Operand::ItemParam(name, ty) => {
                let slot = self
                    .item_params
                    .and_then(|m| m.get(&(name.clone(), *ty)))
                    .ok_or_else(|| Error::Invalid(format!("unknown item param {name:?}")))?;
                format!("i.p{slot}")
            }
        })
    }

    /// An operand as a JSON value for `json_set` and friends.
    pub fn json_operand(&self, q: &mut Q, o: &Operand) -> Result<String> {
        Ok(match o {
            Operand::Literal(Value::Null, _) => "json('null')".into(),
            Operand::ItemParam(..) => {
                let expr = self.operand(q, o)?;
                format!("CASE WHEN {expr} IS NULL THEN json('null') ELSE json({expr}) END")
            }
            other => format!("json({})", self.operand(q, other)?),
        })
    }

    pub fn pred(&self, q: &mut Q, p: &RPred) -> Result<String> {
        Ok(match p {
            RPred::And(ps) if ps.is_empty() => "1".into(),
            RPred::Or(ps) if ps.is_empty() => "0".into(),
            RPred::And(ps) => format!(
                "({})",
                ps.iter()
                    .map(|p| self.pred(q, p))
                    .collect::<Result<Vec<_>>>()?
                    .join(" AND ")
            ),
            RPred::Or(ps) => format!(
                "({})",
                ps.iter()
                    .map(|p| self.pred(q, p))
                    .collect::<Result<Vec<_>>>()?
                    .join(" OR ")
            ),
            RPred::Not(p) => format!("({} IS NOT TRUE)", self.pred(q, p)?),
            RPred::Cmp(op, a, b) => {
                let op = match op {
                    CmpOp::Eq => "=",
                    CmpOp::Ne => "<>",
                    CmpOp::Lt => "<",
                    CmpOp::Le => "<=",
                    CmpOp::Gt => ">",
                    CmpOp::Ge => ">=",
                };
                format!("({} {op} {})", self.operand(q, a)?, self.operand(q, b)?)
            }
            RPred::In(_, vs) if vs.is_empty() => "0".into(),
            RPred::In(a, vs) => {
                let a = self.operand(q, a)?;
                // Literals go as one JSON list, so the statement text doesn't
                // depend on how many there are.
                if vs.iter().all(|v| matches!(v, Operand::Literal(..))) {
                    let mut list = vec![];
                    for v in vs {
                        let Operand::Literal(v, t) = v else {
                            unreachable!()
                        };
                        list.push(match to_val(v, *t)? {
                            Val::Null => Value::Null,
                            Val::I(i) => Value::from(i),
                            Val::F(f) => Value::from(f),
                            Val::T(s) => Value::from(s),
                        });
                    }
                    let p = q.list(list);
                    format!("({a} IN (SELECT value FROM json_each({p})))")
                } else {
                    let vs: Vec<String> = vs
                        .iter()
                        .map(|v| self.operand(q, v))
                        .collect::<Result<_>>()?;
                    format!("({a} IN ({}))", vs.join(", "))
                }
            }
            RPred::Contains(a, v) => {
                let v = self.operand(q, v)?;
                match a {
                    Operand::Column(c) if !c.system && self.indexed_sets().contains(&c.name) => {
                        format!(
                            "({}.id IN (SELECT id FROM \"{}\" WHERE value = {v}))",
                            self.alias,
                            self.set_table(&c.name)
                        )
                    }
                    other => format!(
                        "EXISTS (SELECT 1 FROM json_each({}) WHERE value = {v})",
                        self.operand(q, other)?
                    ),
                }
            }
            RPred::IsNull(a) => format!("({} IS NULL)", self.operand(q, a)?),
            RPred::NotNull(a) => format!("({} IS NOT NULL)", self.operand(q, a)?),
            RPred::Exists {
                obj,
                matches,
                filter,
            } => {
                // An indexed lookup into another object of the same space.
                let inner = Obj::new(obj, &format!("{}_x", self.alias));
                let mut conds = vec![inner.live(q)];
                for (c, v) in matches {
                    conds.push(format!("{} = {}", inner.col(q, c), self.operand(q, v)?));
                }
                if let Some(f) = filter {
                    conds.push(inner.pred(q, f)?);
                }
                format!(
                    "EXISTS (SELECT 1 FROM \"{}\" AS {} WHERE {})",
                    inner.table,
                    inner.alias,
                    conds.join(" AND ")
                )
            }
        })
    }

    /// The new value of an assignment, over the row's old values.
    pub fn assign(&self, q: &mut Q, c: &Column, e: &Expr) -> Result<String> {
        let me = self.col(q, c);
        Ok(match e {
            Expr::Operand(o) => self.operand(q, o)?,
            Expr::Add(a, b) => format!("({} + {})", self.operand(q, a)?, self.operand(q, b)?),
            Expr::Sub(a, b) => format!("({} - {})", self.operand(q, a)?, self.operand(q, b)?),
            Expr::Coalesce(a, b) => {
                format!("coalesce({}, {})", self.operand(q, a)?, self.operand(q, b)?)
            }
            Expr::SetAdd(v) => format!(
                "(SELECT json_group_array(value) FROM (SELECT DISTINCT value FROM \
                 (SELECT value FROM json_each(coalesce({me}, '[]')) UNION ALL SELECT value FROM json_each(coalesce({}, '[]'))) \
                 ORDER BY value))",
                self.operand(q, v)?
            ),
            Expr::SetRemove(v) => format!(
                "(SELECT json_group_array(value) FROM (SELECT DISTINCT value FROM json_each(coalesce({me}, '[]')) \
                 WHERE value NOT IN (SELECT value FROM json_each(coalesce({}, '[]'))) ORDER BY value))",
                self.operand(q, v)?
            ),
        })
    }

    /// The index an access term in `filter` reads (API-008 §Index rule), if
    /// it is one Turso should be told to use: a key or an
    /// indexed field. Without the hint, a statement ordered by id or by
    /// claim order may read the table in that order instead.
    pub fn access_index(&self, filter: &RPred) -> Option<String> {
        fn terms<'p>(p: &'p RPred, out: &mut Vec<&'p Column>) {
            match p {
                RPred::And(ps) => ps.iter().for_each(|p| terms(p, out)),
                RPred::Cmp(CmpOp::Eq, Operand::Column(c), b)
                    if !matches!(b, Operand::Column(_) | Operand::Path(..)) =>
                {
                    out.push(c)
                }
                // The same comparison with its operands reversed (API-008
                // §Operands puts `{field: name}` in any operand position)
                // reads the same index; the checker admits it too (§Index
                // rule compares an indexed column with a value, whichever
                // side each sits on).
                RPred::Cmp(CmpOp::Eq, a, Operand::Column(c))
                    if !matches!(a, Operand::Column(_) | Operand::Path(..)) =>
                {
                    out.push(c)
                }
                RPred::In(Operand::Column(c), vs)
                    if vs
                        .iter()
                        .all(|v| !matches!(v, Operand::Column(_) | Operand::Path(..))) =>
                {
                    out.push(c)
                }
                _ => {}
            }
        }
        let mut cols = vec![];
        terms(filter, &mut cols);
        cols.into_iter().find_map(|c| {
            if c.system {
                return (self.kind == Kind::Queue && c.name == "key")
                    .then(|| format!("{}_key", self.table));
            }
            if self.key.first() == Some(&c.name) {
                return Some(format!("{}_key", self.table));
            }
            let d = self.fields().get(&c.name)?;
            (d.index && d.ty != FieldType::TextSet).then(|| field_index(&self.table, &c.name))
        })
    }
}

/// True when `new` keeps a field's merge rule against `old` (ADR-027 D20).
pub fn merge_ok(rule: MergeRule, old: &str, new: &str) -> String {
    match rule {
        MergeRule::AddOnly => format!(
            "({old} IS NULL OR ({new} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM json_each({old}) a \
             WHERE a.value NOT IN (SELECT value FROM json_each({new})))))"
        ),
        MergeRule::NonDecreasing => format!("({old} IS NULL OR coalesce({new} >= {old}, 0))"),
    }
}
