//! Lowering resolved operands, predicates, assignments and patches to SQL
//! fragments with bound parameters. Every value is bound as text and cast in
//! SQL; names are validated DSL names.

use fireweed_dsl::check::{
    CmpOp, Column, Expr, Kind, Obj as DslObj, Operand, QueueObj, RPatch, RPred, TableObj,
};
use fireweed_dsl::{FieldType, MaxAttempts, MergeRule};
use serde_json::Value;

/// A statement being built: SQL text and its parameters.
#[derive(Default)]
pub struct Q {
    pub sql: String,
    pub params: Vec<Option<String>>,
}

impl Q {
    /// Binds a text parameter and returns its placeholder.
    pub fn bind(&mut self, v: Option<String>) -> String {
        self.params.push(v);
        format!("(${}::text)", self.params.len())
    }

    pub fn bind_i64(&mut self, n: i64) -> String {
        format!("{}::bigint", self.bind(Some(n.to_string())))
    }

    /// A JSON value bound as `jsonb`.
    pub fn bind_json(&mut self, v: &Value) -> String {
        format!("{}::jsonb", self.bind(Some(v.to_string())))
    }

    /// A literal of a DSL type.
    pub fn literal(&mut self, v: &Value, ty: FieldType) -> String {
        if v.is_null() {
            return format!("NULL::{}", cast(ty));
        }
        match ty {
            FieldType::Json => self.bind_json(v),
            FieldType::TextSet => format!("fireweed.text_set({})", self.bind_json(v)),
            FieldType::Text | FieldType::Timestamp => {
                let p = self.bind(v.as_str().map(str::to_owned));
                format!("{p}::{}", cast(ty))
            }
            _ => {
                let p = self.bind(Some(v.to_string()));
                format!("{p}::{}", cast(ty))
            }
        }
    }

    pub fn path(&mut self, p: &[String]) -> String {
        let parts: Vec<String> = p.iter().map(|s| self.bind(Some(s.clone()))).collect();
        format!("ARRAY[{}]::text[]", parts.join(", "))
    }

    /// Integers bound as one `bigint[]` parameter.
    pub fn bind_ids(&mut self, ids: &[i64]) -> String {
        let list: Vec<String> = ids.iter().map(i64::to_string).collect();
        format!(
            "{}::bigint[]",
            self.bind(Some(format!("{{{}}}", list.join(","))))
        )
    }

    pub fn duration(&mut self, ms: i64) -> String {
        format!("({} * interval '1 millisecond')", self.bind_i64(ms))
    }
}

pub fn cast(t: FieldType) -> &'static str {
    match t {
        FieldType::Text => "text",
        FieldType::Int => "bigint",
        FieldType::Float => "double precision",
        FieldType::Bool => "boolean",
        FieldType::Timestamp => "timestamptz",
        FieldType::Json => "jsonb",
        FieldType::TextSet => "text[]",
    }
}

/// The object being lowered. A statement's own object is aliased `o`; a
/// lookup into another object of the space gets its own alias.
pub struct Obj {
    /// The qualified table name.
    pub table: String,
    pub kind: Kind,
    pub max_attempts: MaxAttempts,
    /// A table's key fields.
    pub key: Vec<String>,
    /// A table that declares `expire_after_write`.
    pub expires: bool,
    pub alias: String,
    /// The space's PostgreSQL schema, for lookups into its other objects.
    pub schema_name: String,
}

impl Obj {
    pub fn new(schema_name: &str, o: &DslObj, alias: &str) -> Obj {
        match o {
            DslObj::Queue(q) => Obj::queue(schema_name, q, alias),
            DslObj::Table(t) => Obj::table(schema_name, t, alias),
        }
    }

    pub fn queue(schema_name: &str, q: &QueueObj, alias: &str) -> Obj {
        Obj {
            table: crate::ddl::queue_table(schema_name, &q.name),
            kind: Kind::Queue,
            max_attempts: q.decl.max_attempts,
            key: vec![],
            expires: false,
            alias: alias.into(),
            schema_name: schema_name.into(),
        }
    }

    pub fn table(schema_name: &str, t: &TableObj, alias: &str) -> Obj {
        Obj {
            table: crate::ddl::table_table(schema_name, &t.name),
            kind: Kind::Table,
            max_attempts: MaxAttempts::Unlimited,
            key: t.decl.key.clone(),
            expires: t.decl.expire_after_write.is_some(),
            alias: alias.into(),
            schema_name: schema_name.into(),
        }
    }
}

/// Match the grammar of `fireweed_dsl::time::parse` before converting. Build
/// the instant from numeric parts so PostgreSQL's text parser cannot reject
/// large offsets, round fractions, or reinterpret special timestamp words.
fn body_timestamp(alias: &str, path: &str) -> String {
    format!(
        r#"(WITH parts AS (
             SELECT regexp_match(({alias}.body #>> {path}) COLLATE "C",
               '^([0-9]{{4}})-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])[Tt ]([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9]|60)(?:[.]([0-9]+))?(?:[Zz]|([+-])([01][0-9]|2[0-3]):([0-5][0-9]))$') AS p
             WHERE jsonb_typeof({alias}.body #> {path}) = 'string'
         ), calendar AS (
             SELECT p, make_date(coalesce(nullif(p[1]::int, 0), -1), p[2]::int, 1)
                       + (p[3]::int - 1) AS day
             FROM parts
         ), utc AS (
             SELECT day + (p[4]::int * 3600 + p[5]::int * 60 + p[6]::int
                 + CASE p[8] WHEN '-' THEN p[9]::int * 3600 + p[10]::int * 60
                             WHEN '+' THEN -(p[9]::int * 3600 + p[10]::int * 60)
                             ELSE 0 END) * interval '1 second'
                 + coalesce(rpad(p[7], 6, '0')::int, 0) * interval '1 microsecond' AS instant
             FROM calendar
             WHERE extract(month FROM day) = p[2]::int
         )
         SELECT instant AT TIME ZONE 'UTC' FROM utc
         WHERE instant >= timestamp '0001-01-01' AND instant < timestamp '10000-01-01')"#
    )
}

pub const NOW: &str = "fireweed.now()";

/// True when `new` keeps a field's merge rule against `old` (ADR-027 D20).
pub fn merge_ok(rule: MergeRule, old: &str, new: &str) -> String {
    match rule {
        MergeRule::AddOnly => format!("({old} IS NULL OR coalesce({new} @> {old}, false))"),
        MergeRule::NonDecreasing => format!("({old} IS NULL OR coalesce({new} >= {old}, false))"),
    }
}

impl Obj {
    /// The SQL name of a column, unqualified.
    pub fn col_name(c: &Column) -> String {
        if c.system {
            c.name.clone()
        } else {
            format!("\"f_{}\"", c.name)
        }
    }

    /// `true` when a queue item has used up its attempts.
    pub fn exhausted(&self, alias: &str) -> String {
        match self.max_attempts {
            MaxAttempts::Unlimited => "false".into(),
            MaxAttempts::Count(n) => format!("{alias}.attempts >= {n}"),
        }
    }

    /// A column read through alias `o`. A queue's `state` is its effective
    /// state (API-008 §Time).
    pub fn col(&self, c: &Column) -> String {
        let a = &self.alias;
        if self.kind == Kind::Queue && c.system && c.name == "state" {
            return format!(
                "(CASE WHEN {a}.state = 'leased' AND {a}.due_at <= {NOW} THEN CASE WHEN {} THEN 'failed' ELSE 'pending' END ELSE {a}.state END)",
                self.exhausted(a)
            );
        }
        format!("{a}.{}", Self::col_name(c))
    }

    /// A new version for a written row. Versions come from one sequence
    /// per space, so they never repeat, even after a delete and a reinsert
    /// with the same key (ADR-027 D61). The call is schema-qualified so a
    /// caller's `search_path` cannot replace it.
    pub fn next_version(&self) -> String {
        format!("pg_catalog.nextval('\"{}\".fw_versions')", self.schema_name)
    }

    /// Rows that are live: a row of an expiring table past its expiry is
    /// gone. Other objects don't read `expires_at`, so a count over them can
    /// be answered from an index.
    pub fn live(&self) -> String {
        if self.expires {
            format!(
                "({a}.expires_at IS NULL OR {a}.expires_at > {NOW})",
                a = self.alias
            )
        } else {
            "true".into()
        }
    }

    pub fn operand(&self, q: &mut Q, o: &Operand) -> String {
        match o {
            Operand::Column(c) => self.col(c),
            Operand::Literal(v, t) => q.literal(v, *t),
            Operand::Now(0) => NOW.into(),
            Operand::Now(off) => format!("({NOW} + {})", q.duration(*off)),
            Operand::Path(p, t) => {
                let path = q.path(p);
                match t {
                    FieldType::Json => format!("({}.body #> {path})", self.alias),
                    FieldType::TextSet => {
                        format!("fireweed.text_set({}.body #> {path})", self.alias)
                    }
                    FieldType::Text => format!("({}.body #>> {path})", self.alias),
                    FieldType::Timestamp => body_timestamp(&self.alias, &path),
                    other => format!("(({}.body #>> {path})::{})", self.alias, cast(*other)),
                }
            }
            Operand::ItemParam(name, t) => {
                let k = q.bind(Some(name.clone()));
                match t {
                    FieldType::Json => format!(
                        "(CASE WHEN i.params -> {k} = 'null'::jsonb THEN NULL::jsonb ELSE i.params -> {k} END)"
                    ),
                    FieldType::TextSet => format!(
                        "(CASE WHEN i.params -> {k} = 'null'::jsonb THEN NULL::text[] ELSE fireweed.text_set(i.params -> {k}) END)"
                    ),
                    FieldType::Text => format!("(i.params ->> {k})"),
                    other => format!("((i.params ->> {k})::{})", cast(*other)),
                }
            }
        }
    }

    pub fn pred(&self, q: &mut Q, p: &RPred) -> String {
        match p {
            RPred::And(ps) if ps.is_empty() => "true".into(),
            RPred::Or(ps) if ps.is_empty() => "false".into(),
            RPred::And(ps) => format!(
                "({})",
                ps.iter()
                    .map(|p| self.pred(q, p))
                    .collect::<Vec<_>>()
                    .join(" AND ")
            ),
            RPred::Or(ps) => format!(
                "({})",
                ps.iter()
                    .map(|p| self.pred(q, p))
                    .collect::<Vec<_>>()
                    .join(" OR ")
            ),
            RPred::Not(p) => format!("({} IS NOT TRUE)", self.pred(q, p)),
            RPred::Cmp(op, a, b) => {
                let op = match op {
                    CmpOp::Eq => "=",
                    CmpOp::Ne => "<>",
                    CmpOp::Lt => "<",
                    CmpOp::Le => "<=",
                    CmpOp::Gt => ">",
                    CmpOp::Ge => ">=",
                };
                format!("({} {op} {})", self.operand(q, a), self.operand(q, b))
            }
            RPred::In(_, vs) if vs.is_empty() => "false".into(),
            RPred::In(a, vs) => {
                let a = self.operand(q, a);
                let vs: Vec<String> = vs.iter().map(|v| self.operand(q, v)).collect();
                format!("({a} IN ({}))", vs.join(", "))
            }
            RPred::Contains(a, v) => {
                format!("({} @> ARRAY[{}])", self.operand(q, a), self.operand(q, v))
            }
            RPred::IsNull(a) => format!("({} IS NULL)", self.operand(q, a)),
            RPred::NotNull(a) => format!("({} IS NOT NULL)", self.operand(q, a)),
            RPred::Exists {
                obj,
                matches,
                filter,
            } => {
                // An indexed lookup into another object of the same space.
                let inner = Obj::new(&self.schema_name, obj, &format!("{}_x", self.alias));
                let mut conds = vec![inner.live()];
                for (c, v) in matches {
                    conds.push(format!("{} = {}", inner.col(c), self.operand(q, v)));
                }
                if let Some(f) = filter {
                    conds.push(inner.pred(q, f));
                }
                format!(
                    "EXISTS (SELECT 1 FROM {} {} WHERE {})",
                    inner.table,
                    inner.alias,
                    conds.join(" AND ")
                )
            }
        }
    }

    /// `"f_x" = <expr>` for an assignment.
    pub fn assign(&self, q: &mut Q, c: &Column, e: &Expr) -> String {
        format!("{} = {}", Self::col_name(c), self.assigned(q, c, e))
    }

    /// The value an assignment gives `c`, over the old row.
    fn assigned(&self, q: &mut Q, c: &Column, e: &Expr) -> String {
        let me = self.col(c);
        match e {
            Expr::Operand(o) => self.operand(q, o),
            Expr::Add(a, b) => format!("({} + {})", self.operand(q, a), self.operand(q, b)),
            Expr::Sub(a, b) => format!("({} - {})", self.operand(q, a), self.operand(q, b)),
            Expr::Coalesce(a, b) => {
                format!("coalesce({}, {})", self.operand(q, a), self.operand(q, b))
            }
            Expr::SetAdd(v) => format!(
                "ARRAY(SELECT DISTINCT x FROM unnest(coalesce({me}, '{{}}'::text[]) || {}) x ORDER BY x)",
                self.operand(q, v)
            ),
            Expr::SetRemove(v) => format!(
                "ARRAY(SELECT x FROM unnest(coalesce({me}, '{{}}'::text[])) x WHERE x <> ALL(coalesce({}, '{{}}'::text[])) ORDER BY x)",
                self.operand(q, v)
            ),
        }
    }

    /// A patch's value. It reads fields as `set` leaves them and the patched
    /// column from `cur`, which holds the patches before it.
    fn patch_value(
        &self,
        q: &mut Q,
        col: &Column,
        v: &Operand,
        cur: &str,
        set: &[(Column, Expr)],
    ) -> String {
        match v {
            Operand::Path(p, _) if is_body(col) => format!("({cur} #> {})", q.path(p)),
            Operand::Column(c) if c == col => cur.to_string(),
            Operand::Column(c) => match set.iter().find(|(s, _)| s == c) {
                Some((_, e)) => self.assigned(q, c, e),
                None => self.col(c),
            },
            _ => self.operand(q, v),
        }
    }

    /// `body = <patched>` for a list of body patches, applied in order after
    /// `set` (API-008 §Body patches).
    pub fn patches(&self, q: &mut Q, ps: &[RPatch], set: &[(Column, Expr)]) -> Option<String> {
        let body = Column {
            name: "body".into(),
            system: true,
            ty: FieldType::Json,
        };
        self.column_patches(q, &body, ps, set)
    }

    /// `<col> = <patched>` for a list of JSON patches on any `jsonb` column,
    /// applied in order after `set`.
    pub fn column_patches(
        &self,
        q: &mut Q,
        col: &Column,
        ps: &[RPatch],
        set: &[(Column, Expr)],
    ) -> Option<String> {
        if ps.is_empty() {
            return None;
        }
        let old = self.col(col);
        let mut e = old.clone();
        for p in ps {
            let reads_self = match p {
                RPatch::Set(_, v) | RPatch::Append(_, v, _) | RPatch::Replace(v) => match v {
                    Operand::Path(..) => is_body(col),
                    Operand::Column(c) => c == col,
                    _ => false,
                },
                RPatch::Remove(_) => false,
            };
            // A patch that reads the patched column uses it twice, so the
            // patches before it become a subquery; `OFFSET 0` keeps the
            // planner from copying their expression into both places.
            let from = (reads_self && e != old).then(|| std::mem::replace(&mut e, "b.j".into()));
            e = match p {
                // A SQL null would make `jsonb_set` return null and empty the
                // column; the patch writes a JSON null.
                RPatch::Set(path, v) => format!(
                    "fireweed.json_set({e}, {}, coalesce({}, 'null'::jsonb))",
                    q.path(path),
                    self.patch_value(q, col, v, &e, set)
                ),
                RPatch::Remove(path) => {
                    format!("(coalesce({e}, '{{}}'::jsonb) #- {})", q.path(path))
                }
                RPatch::Append(path, v, keep) => {
                    let keep = keep.map_or("NULL::int".to_string(), |k| {
                        format!("{}::int", q.bind_i64(k as i64))
                    });
                    format!(
                        "fireweed.json_append({e}, {}, {}, {keep})",
                        q.path(path),
                        self.patch_value(q, col, v, &e, set)
                    )
                }
                RPatch::Replace(v) => self.patch_value(q, col, v, &e, set),
            };
            if let Some(before) = from {
                e = format!("(SELECT {e} FROM (SELECT {before} AS j OFFSET 0) b)");
            }
        }
        Some(format!("{} = {e}", Self::col_name(col)))
    }

    /// A JSON object of the given columns, as `jsonb`.
    pub fn json_of(&self, cols: &[(String, String)]) -> String {
        if cols.is_empty() {
            return "'{}'::jsonb".into();
        }
        // jsonb_build_object takes at most 100 arguments.
        let parts: Vec<String> = cols
            .chunks(40)
            .map(|ch| {
                let args: Vec<String> = ch.iter().map(|(k, v)| format!("'{k}', {v}")).collect();
                format!("jsonb_build_object({})", args.join(", "))
            })
            .collect();
        format!("({})", parts.join(" || "))
    }
}

fn is_body(c: &Column) -> bool {
    c.system && c.name == "body"
}
