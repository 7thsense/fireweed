//! Transactional action qualification and lowering for `umf.actions.tx/2`
//! (CONTRACT-911), `umf.actions.sets/1` (CONTRACT-912), and `umf.actions.emit/1`
//! (CONTRACT-913) (API-010).
//!
//! Fireweed's executors (`fireweed-postgres` and `fireweed-turso`) evaluate
//! guards in-database inside one transaction, enforce a 5-minute future-skew
//! bound and a persisted monotonic receipt horizon, support bounded `where`
//! updates and deletes with key-ordered `on_limit: step` (`step_by: key`), and
//! stage transactional emissions atomically with business writes.
//!
//! This module provides:
//! - Executor capability declarations ([`pg_capabilities`], [`turso_capabilities`])
//!   and UMF admission/profile validators ([`check_admission`],
//!   [`validate_sets_where`], [`validate_sets_effect`], [`validate_emit_effect`]).
//! - Schema construction directly from UMF record declarations
//!   ([`schema_from_records`]).
//! - Complete UMF action-to-Fireweed [`Program`] lowering ([`lower_action`],
//!   [`lower_predicate`], [`lower_expect`]) and response decoding
//!   ([`decode_action_response`]), including key-ordered step pagination using
//!   Fireweed's native `step_by: key` / `last_key` cursor with zero extra
//!   round-trip queries.

use std::collections::{BTreeMap, BTreeSet};

use fireweed_dsl::{
    Assert, Delete, DeleteLeasedPolicy, Durability, Expect, FieldDecl, FieldType, Insert,
    LeasedPolicy, MergeRule, OnConflict, OnLimit, OnUnmet, Pred, Program, RejectReason, Response,
    Schema, Statement, StatementResult, Status, StepOrder, TableDecl, Update,
};
use serde_json::{Map, Value as Json, json};
pub use umf_codegen::actions::tx_v2::{
    ActionRequirements, CallerKeyPolicy, EvaluationMode, ExecutorCapabilities, IsolationLevel,
    PredicateProtection, check_horizon, derive_emit_causation_id, derive_emit_message_id,
    parse_utc_rfc3339_ms,
};

use crate::{Error, Problem, Result, problem, to_umf};

/// UMF transactional action v2 profile identifier (CONTRACT-911).
pub const PROFILE_TX_V2: &str = "umf.actions.tx/2";
/// UMF bounded set-effect profile identifier (CONTRACT-912).
pub const PROFILE_SETS_V1: &str = "umf.actions.sets/1";
/// UMF transactional emit profile identifier (CONTRACT-913).
pub const PROFILE_EMIT_V1: &str = "umf.actions.emit/1";

/// Capability name for transactional outbox emission (`umf.actions.emit/1`).
pub const CAP_TRANSACTIONAL_EMIT: &str = "transactional_emit";
/// Capability name for bounded step pagination (`on_limit: step`).
pub const CAP_ON_LIMIT_STEP: &str = "on_limit_step";

/// Transactional outbox table name used by [`lower_action`] for `emit` effects.
pub const OUTBOX_TABLE: &str = "outbox";

/// Fireweed's future-skew bound for `issued_at` (5 minutes), enforced by both
/// `fireweed-postgres` (`fireweed.open_space`) and `fireweed-turso`.
pub const FUTURE_SKEW_MS: i64 = 300_000;

fn base_profiles() -> BTreeSet<String> {
    [PROFILE_TX_V2, PROFILE_SETS_V1, PROFILE_EMIT_V1]
        .into_iter()
        .map(String::from)
        .collect()
}

fn base_capabilities() -> BTreeSet<String> {
    [CAP_TRANSACTIONAL_EMIT, CAP_ON_LIMIT_STEP]
        .into_iter()
        .map(String::from)
        .collect()
}

/// Capabilities declared by `fireweed-postgres` (`PgExecutor`) for a space
/// whose `request_retention` is `retention_ms` milliseconds.
///
/// PostgreSQL runs DSL programs at `READ COMMITTED` with in-database guard
/// evaluation and row-level locking on matched rows (`MatchedRows`). Actions
/// that require `Serializable` isolation or full `Predicate` phantom protection
/// are refused at admission unless executed under a stronger executor.
pub fn pg_capabilities(retention_ms: i64) -> ExecutorCapabilities {
    ExecutorCapabilities {
        isolation: IsolationLevel::ReadCommitted,
        evaluation: EvaluationMode::InDatabase,
        predicate_protection: PredicateProtection::MatchedRows,
        profiles: base_profiles(),
        capabilities: base_capabilities(),
        retention_ms,
        future_skew_ms: FUTURE_SKEW_MS,
        supports_step: true,
    }
}

/// Capabilities declared by `fireweed-turso` (`TursoExecutor`) for a space
/// whose `request_retention` is `retention_ms` milliseconds.
///
/// `TursoExecutor` serializes every program for a space behind a single local
/// writer on MVCC storage, giving `Serializable` isolation, in-database guard
/// evaluation, and `Predicate`-level phantom protection within the space.
pub fn turso_capabilities(retention_ms: i64) -> ExecutorCapabilities {
    ExecutorCapabilities {
        isolation: IsolationLevel::Serializable,
        evaluation: EvaluationMode::InDatabase,
        predicate_protection: PredicateProtection::Predicate,
        profiles: base_profiles(),
        capabilities: base_capabilities(),
        retention_ms,
        future_skew_ms: FUTURE_SKEW_MS,
        supports_step: true,
    }
}

fn tx_error(e: umf_core::EngineError, fallback_path: &str) -> Error {
    let path = e
        .path
        .to_utf8()
        .ok()
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| fallback_path.to_owned());
    Error::Invalid(vec![Problem {
        code: e.code.to_string(),
        path,
        message: e.message.to_utf8().unwrap_or_default(),
    }])
}

/// Validates whether `executor` admits an action with `requirements`
/// (`CONTRACT-911` / `CONTRACT-912` / `CONTRACT-913`).
pub fn check_admission(
    executor: &ExecutorCapabilities,
    requirements: &ActionRequirements,
) -> Result<()> {
    umf_codegen::actions::tx_v2::check_executor_admission(executor, requirements)
        .map_err(|e| tx_error(e, ""))
}

/// Parses a strict UTC RFC 3339 `issued_at` timestamp ending in `Z` into epoch
/// milliseconds (`CONTRACT-911`).
pub fn parse_issued_at_ms(text: &str, path: &str) -> Result<i64> {
    parse_utc_rfc3339_ms(text, path).map_err(|e| tx_error(e, path))
}

/// Validates a `umf.actions.sets/1` `where` predicate against `indexed_fields`
/// (`CONTRACT-912`).
pub fn validate_sets_where(
    predicate: &Json,
    indexed_fields: &BTreeSet<String>,
    path: &str,
) -> Result<()> {
    let val = to_umf(predicate)?;
    umf_codegen::actions::tx_v2::validate_sets_where(&val, indexed_fields, path)
        .map_err(|e| tx_error(e, path))
}

/// Validates a `umf.actions.sets/1` effect (`set`, `delete`, or `assert`)
/// against `indexed_fields` (`CONTRACT-912`).
pub fn validate_sets_effect(
    effect: &Json,
    indexed_fields: &BTreeSet<String>,
    path: &str,
) -> Result<()> {
    let val = to_umf(effect)?;
    umf_codegen::actions::tx_v2::validate_sets_effect(&val, indexed_fields, path)
        .map_err(|e| tx_error(e, path))
}

/// Validates a `umf.actions.emit/1` effect against `declared_channels`
/// (`CONTRACT-913`).
pub fn validate_emit_effect(
    effect: &Json,
    declared_channels: &BTreeSet<String>,
    path: &str,
) -> Result<()> {
    let val = to_umf(effect)?;
    umf_codegen::actions::tx_v2::validate_emit_effect(&val, declared_channels, path)
        .map_err(|e| tx_error(e, path))
}

/// Returns the set of indexed field names for a Fireweed table in `schema`,
/// matching API-008 §Index rule: the leading `key` field, every declared field
/// with `index: true`, and system `id` when not shadowed by a declared user
/// field named `id`.
pub fn indexed_fields_for_table(schema: &Schema, table: &str) -> Option<BTreeSet<String>> {
    let decl = schema.tables.get(table)?;
    let mut fields = BTreeSet::new();
    if !decl.fields.contains_key("id") {
        fields.insert("id".to_owned());
    }
    if let Some(first_key) = decl.key.first() {
        fields.insert(first_key.clone());
    }
    for (name, field) in &decl.fields {
        if field.index {
            fields.insert(name.clone());
        }
    }
    Some(fields)
}

// ------------------------------------------------------------------ schema

fn parse_field_type(raw: &str, path: &str) -> Result<FieldType> {
    match raw {
        "text" | "string" => Ok(FieldType::Text),
        "int" | "integer" => Ok(FieldType::Int),
        "float" | "number" => Ok(FieldType::Float),
        "bool" | "boolean" => Ok(FieldType::Bool),
        "timestamp" => Ok(FieldType::Timestamp),
        "json" => Ok(FieldType::Json),
        "text_set" => Ok(FieldType::TextSet),
        other => Err(problem(
            "UMF_ACTION_SCHEMA",
            path,
            format!("unsupported field type {other:?}"),
        )),
    }
}

fn parse_merge_rule(raw: &str, path: &str) -> Result<MergeRule> {
    match raw {
        "add_only" => Ok(MergeRule::AddOnly),
        "non_decreasing" => Ok(MergeRule::NonDecreasing),
        other => Err(problem(
            "UMF_ACTION_SCHEMA",
            path,
            format!("unsupported merge rule {other:?}"),
        )),
    }
}

/// Builds a Fireweed [`Schema`] from UMF record declarations.
///
/// `records` is a JSON object mapping table/record name to its declaration:
/// ```json
/// {
///   "weeks": {
///     "key": ["id"],
///     "fields": { "id": "text", "status": "text" }
///   },
///   "entries": {
///     "key": "id",
///     "fields": {
///       "id": "text",
///       "week": { "type": "text", "index": true },
///       "locked": "bool"
///     }
///   }
/// }
/// ```
///
/// If `"key"` is omitted and `"id"` is declared in `"fields"`, `"key"` defaults
/// to `["id"]`. Optional `indexed_fields` (`{ "<record>": ["<field>", ...] }`)
/// marks additional fields as `index: true`. When `include_outbox` is true and
/// `"outbox"` is not already declared in `records`, the canonical transactional
/// outbox table ([`OUTBOX_TABLE`]) for `umf.actions.emit/1` is added.
pub fn schema_from_records(
    records: &Json,
    indexed_fields: Option<&Json>,
    retention_ms: i64,
    include_outbox: bool,
) -> Result<Schema> {
    let rec_map = records
        .as_object()
        .ok_or_else(|| problem("UMF_ACTION_SCHEMA", "/records", "expected a records object"))?;
    let idx_map = indexed_fields.and_then(Json::as_object);

    let mut tables = BTreeMap::new();
    for (rec_name, rec_val) in rec_map {
        let rpath = format!("/records/{rec_name}");
        let rec_obj = rec_val
            .as_object()
            .ok_or_else(|| problem("UMF_ACTION_SCHEMA", &rpath, "expected record object"))?;
        let fields_obj = rec_obj
            .get("fields")
            .and_then(Json::as_object)
            .ok_or_else(|| {
                problem(
                    "UMF_ACTION_SCHEMA",
                    format!("{rpath}/fields"),
                    "expected record fields object",
                )
            })?;

        let extra_indexed: BTreeSet<&str> = idx_map
            .and_then(|m| m.get(rec_name))
            .and_then(Json::as_array)
            .map(|a| a.iter().filter_map(Json::as_str).collect())
            .unwrap_or_default();

        let mut fields = BTreeMap::new();
        for (fname, fspec) in fields_obj {
            let fpath = format!("{rpath}/fields/{fname}");
            let (ty, mut index, merge) = match fspec {
                Json::String(s) => (parse_field_type(s, &fpath)?, false, None),
                Json::Object(o) => {
                    let tstr = o.get("type").and_then(Json::as_str).ok_or_else(|| {
                        problem(
                            "UMF_ACTION_SCHEMA",
                            format!("{fpath}/type"),
                            "field object requires a string type",
                        )
                    })?;
                    let ty = parse_field_type(tstr, &format!("{fpath}/type"))?;
                    let idx = o.get("index").and_then(Json::as_bool).unwrap_or(false);
                    let merge = match o.get("merge").and_then(Json::as_str) {
                        Some(m) => Some(parse_merge_rule(m, &format!("{fpath}/merge"))?),
                        None => None,
                    };
                    (ty, idx, merge)
                }
                _ => {
                    return Err(problem(
                        "UMF_ACTION_SCHEMA",
                        &fpath,
                        "field spec must be a type string or object",
                    ));
                }
            };
            if extra_indexed.contains(fname.as_str()) {
                index = true;
            }
            fields.insert(fname.clone(), FieldDecl { ty, index, merge });
        }

        let sequenced = rec_obj
            .get("sequenced")
            .and_then(Json::as_bool)
            .unwrap_or(false);
        let key: Vec<String> = match rec_obj.get("key") {
            Some(Json::String(s)) => vec![s.clone()],
            Some(Json::Array(arr)) => arr
                .iter()
                .map(|v| {
                    v.as_str().map(String::from).ok_or_else(|| {
                        problem(
                            "UMF_ACTION_SCHEMA",
                            format!("{rpath}/key"),
                            "key entries must be strings",
                        )
                    })
                })
                .collect::<Result<_>>()?,
            None if !sequenced && fields.contains_key("id") => vec!["id".to_owned()],
            None => Vec::new(),
            Some(_) => {
                return Err(problem(
                    "UMF_ACTION_SCHEMA",
                    format!("{rpath}/key"),
                    "key must be a field name or array of field names",
                ));
            }
        };

        let expire_after_write = rec_obj
            .get("expire_after_write_ms")
            .and_then(Json::as_i64)
            .map(fireweed_dsl::Duration);

        tables.insert(
            rec_name.clone(),
            TableDecl {
                key,
                sequenced,
                expire_after_write,
                fields,
            },
        );
    }

    if include_outbox && !tables.contains_key(OUTBOX_TABLE) {
        let field = |ty, index| FieldDecl {
            ty,
            index,
            merge: None,
        };
        tables.insert(
            OUTBOX_TABLE.to_owned(),
            TableDecl {
                key: vec!["message_id".to_owned()],
                sequenced: false,
                expire_after_write: None,
                fields: BTreeMap::from([
                    ("message_id".to_owned(), field(FieldType::Text, true)),
                    ("causation_id".to_owned(), field(FieldType::Text, false)),
                    ("channel".to_owned(), field(FieldType::Text, true)),
                    ("payload".to_owned(), field(FieldType::Json, false)),
                ]),
            },
        );
    }

    let schema = Schema {
        version: 1,
        request_retention: fireweed_dsl::Duration(retention_ms),
        queues: BTreeMap::new(),
        tables,
        reads: Vec::new(),
    };
    fireweed_dsl::check::schema(&schema)
        .map_err(|e| problem("UMF_ACTION_SCHEMA", "/records", e.to_string()))?;
    Ok(schema)
}

// --------------------------------------------------------------- lowering

/// Extracts [`ActionRequirements`] from a UMF action document containing
/// `profiles`, optional `required_capabilities`, and `action.effects`.
pub fn action_requirements(doc: &Json) -> Result<ActionRequirements> {
    let profiles: BTreeSet<String> = doc
        .get("profiles")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let required_capabilities: BTreeSet<String> = doc
        .get("required_capabilities")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let effects = doc
        .pointer("/action/effects")
        .and_then(Json::as_array)
        .ok_or_else(|| problem("UMF_ACTION", "/action/effects", "expected effects array"))?;
    let uses_step = effects
        .iter()
        .any(|e| e.get("on_limit").and_then(Json::as_str) == Some("step"));
    let uses_emit = effects
        .iter()
        .any(|e| e.get("kind").and_then(Json::as_str) == Some("emit"));
    let uses_late_sets = effects
        .iter()
        .enumerate()
        .any(|(i, e)| i > 0 && e.get("where").is_some());
    Ok(ActionRequirements {
        profiles,
        min_isolation: None,
        required_evaluation: None,
        min_predicate_protection: None,
        caller_key: CallerKeyPolicy::Required,
        required_capabilities,
        uses_step,
        uses_emit,
        uses_late_sets,
    })
}

/// Resolves `{"input": "<name>"}` value expressions against `inputs`.
pub fn resolve_expr(expr: &Json, inputs: &Map<String, Json>, path: &str) -> Result<Json> {
    if let Some(obj) = expr.as_object() {
        if obj.len() == 1
            && let Some(name) = obj.get("input").and_then(Json::as_str)
        {
            return inputs.get(name).cloned().ok_or_else(|| {
                problem("UMF_ACTION_INPUT", path, format!("missing input {name:?}"))
            });
        }
        let mut out = Map::with_capacity(obj.len());
        for (k, v) in obj {
            out.insert(k.clone(), resolve_expr(v, inputs, &format!("{path}/{k}"))?);
        }
        return Ok(Json::Object(out));
    }
    if let Some(arr) = expr.as_array() {
        let mut out = Vec::with_capacity(arr.len());
        for (i, v) in arr.iter().enumerate() {
            out.push(resolve_expr(v, inputs, &format!("{path}/{i}"))?);
        }
        return Ok(Json::Array(out));
    }
    Ok(expr.clone())
}

/// Lowers a UMF `sets/1` predicate into a Fireweed [`Pred`], preserving field
/// names directly (including `id` on keyed tables).
pub fn lower_predicate(pred: &Json, inputs: &Map<String, Json>, path: &str) -> Result<Pred> {
    let obj = pred
        .as_object()
        .ok_or_else(|| problem("UMF_ACTION_PRED", path, "predicate must be an object"))?;
    if obj.len() != 1 {
        return Err(problem(
            "UMF_ACTION_PRED",
            path,
            "predicate must have exactly one operator",
        ));
    }
    let (op, arg) = obj.iter().next().expect("len == 1");
    let op_path = format!("{path}/{op}");
    let binary = |pair: &Json| -> Result<Vec<Json>> {
        let arr = pair
            .as_array()
            .filter(|a| a.len() == 2)
            .ok_or_else(|| problem("UMF_ACTION_PRED", &op_path, "expected [field, value]"))?;
        let field = arr[0].as_str().ok_or_else(|| {
            problem(
                "UMF_ACTION_PRED",
                format!("{op_path}/0"),
                "expected field name",
            )
        })?;
        let val = resolve_expr(&arr[1], inputs, &format!("{op_path}/1"))?;
        Ok(vec![Json::String(field.to_owned()), val])
    };
    match op.as_str() {
        "and" => {
            let arr = arg
                .as_array()
                .ok_or_else(|| problem("UMF_ACTION_PRED", &op_path, "expected predicate array"))?;
            let ps = arr
                .iter()
                .enumerate()
                .map(|(i, p)| lower_predicate(p, inputs, &format!("{op_path}/{i}")))
                .collect::<Result<_>>()?;
            Ok(Pred::And(ps))
        }
        "or" => {
            let arr = arg
                .as_array()
                .ok_or_else(|| problem("UMF_ACTION_PRED", &op_path, "expected predicate array"))?;
            let ps = arr
                .iter()
                .enumerate()
                .map(|(i, p)| lower_predicate(p, inputs, &format!("{op_path}/{i}")))
                .collect::<Result<_>>()?;
            Ok(Pred::Or(ps))
        }
        "not" => Ok(Pred::Not(Box::new(lower_predicate(arg, inputs, &op_path)?))),
        "eq" => Ok(Pred::Eq(binary(arg)?)),
        "ne" => Ok(Pred::Ne(binary(arg)?)),
        "lt" => Ok(Pred::Lt(binary(arg)?)),
        "le" | "lte" => Ok(Pred::Le(binary(arg)?)),
        "gt" => Ok(Pred::Gt(binary(arg)?)),
        "ge" | "gte" => Ok(Pred::Ge(binary(arg)?)),
        "in" => {
            let arr = arg
                .as_array()
                .filter(|a| a.len() == 2)
                .ok_or_else(|| problem("UMF_ACTION_PRED", &op_path, "expected [field, values]"))?;
            let field = arr[0].as_str().ok_or_else(|| {
                problem(
                    "UMF_ACTION_PRED",
                    format!("{op_path}/0"),
                    "expected field name",
                )
            })?;
            let list = arr[1].as_array().ok_or_else(|| {
                problem(
                    "UMF_ACTION_PRED",
                    format!("{op_path}/1"),
                    "expected values array",
                )
            })?;
            let vals = list
                .iter()
                .enumerate()
                .map(|(i, v)| resolve_expr(v, inputs, &format!("{op_path}/1/{i}")))
                .collect::<Result<Vec<_>>>()?;
            Ok(Pred::In(vec![
                Json::String(field.to_owned()),
                Json::Array(vals),
            ]))
        }
        "contains" => Ok(Pred::Contains(binary(arg)?)),
        "is_null" => {
            let field = arg
                .as_str()
                .ok_or_else(|| problem("UMF_ACTION_PRED", &op_path, "expected field name"))?;
            Ok(Pred::IsNull(Json::String(field.to_owned())))
        }
        other => Err(problem(
            "UMF_ACTION_PRED",
            &op_path,
            format!("unsupported predicate operator {other:?}"),
        )),
    }
}

/// Lowers a UMF `expect` block (`{min?, max?, on_unmet?}`) into a Fireweed
/// [`Expect`].
pub fn lower_expect(exp: &Json, path: &str) -> Result<Expect> {
    let obj = exp
        .as_object()
        .ok_or_else(|| problem("UMF_ACTION_EXPECT", path, "expect must be an object"))?;
    let on_unmet = match obj.get("on_unmet").and_then(Json::as_str) {
        None | Some("reject") => OnUnmet::Reject,
        Some("report") => OnUnmet::Report,
        Some(other) => {
            return Err(problem(
                "UMF_ACTION_EXPECT",
                format!("{path}/on_unmet"),
                format!("unsupported on_unmet {other:?}"),
            ));
        }
    };
    Ok(Expect {
        on_unmet,
        min: obj.get("min").and_then(Json::as_u64),
        max: obj.get("max").and_then(Json::as_u64),
    })
}

/// Builds a lexicographic key-order resume predicate (`key > cursor`) for a
/// keyed table's declared key columns.
fn key_cursor_predicate(key_cols: &[String], cursor: &Json, path: &str) -> Result<Pred> {
    if key_cols.is_empty() {
        return Err(problem(
            "UMF_ACTION_CURSOR",
            path,
            "key cursor requires a keyed table",
        ));
    }
    if key_cols.len() == 1 {
        return Ok(Pred::Gt(vec![
            Json::String(key_cols[0].clone()),
            cursor.clone(),
        ]));
    }
    let obj = cursor.as_object().ok_or_else(|| {
        problem(
            "UMF_ACTION_CURSOR",
            path,
            "composite-key cursor must be a JSON object",
        )
    })?;
    let mut branches = Vec::with_capacity(key_cols.len());
    for i in 0..key_cols.len() {
        let mut terms = Vec::with_capacity(i + 1);
        for k in &key_cols[..i] {
            let v = obj.get(k).ok_or_else(|| {
                problem(
                    "UMF_ACTION_CURSOR",
                    path,
                    format!("cursor missing key field {k:?}"),
                )
            })?;
            terms.push(Pred::Eq(vec![Json::String(k.clone()), v.clone()]));
        }
        let k = &key_cols[i];
        let v = obj.get(k).ok_or_else(|| {
            problem(
                "UMF_ACTION_CURSOR",
                path,
                format!("cursor missing key field {k:?}"),
            )
        })?;
        terms.push(Pred::Gt(vec![Json::String(k.clone()), v.clone()]));
        branches.push(if terms.len() == 1 {
            terms.pop().expect("one term")
        } else {
            Pred::And(terms)
        });
    }
    Ok(Pred::Or(branches))
}

fn lower_key_arg(
    table: &TableDecl,
    raw_key: &Json,
    inputs: &Map<String, Json>,
    path: &str,
) -> Result<Json> {
    let resolved = resolve_expr(raw_key, inputs, path)?;
    if table.key.len() == 1 {
        if let Some(obj) = resolved.as_object()
            && obj.len() == 1
            && obj.contains_key(&table.key[0])
        {
            return Ok(resolved);
        }
        let mut m = Map::new();
        m.insert(table.key[0].clone(), resolved);
        return Ok(Json::Object(m));
    }
    if resolved.is_object() {
        Ok(resolved)
    } else {
        Err(problem(
            "UMF_ACTION_KEY",
            path,
            "composite-key table requires an object key",
        ))
    }
}

/// Parameters for one invocation of a UMF `umf.actions.tx/2` action.
#[derive(Clone, Debug)]
pub struct Invocation<'a> {
    /// Caller idempotency key (mapped to Fireweed `request_id`).
    pub caller_key: &'a str,
    /// Strict UTC RFC 3339 timestamp ending in `Z` (mapped to Fireweed `issued_at`).
    pub issued_at: &'a str,
    /// Action input bindings referenced by `{"input": "..."}` expressions.
    pub inputs: &'a Map<String, Json>,
    /// Optional key-order resume cursor returned by the previous `on_limit: step`
    /// invocation (`StepOutcome.last`).
    pub cursor: Option<&'a Json>,
    /// Optional Fireweed commit durability level.
    pub durability: Option<Durability>,
}

/// Result of lowering a UMF action invocation to a Fireweed [`Program`].
#[derive(Clone, Debug)]
pub struct ActionLowering {
    /// The Fireweed DSL program to pass to [`fireweed_dsl::Executor::execute`].
    pub program: Program,
    /// Effect IDs aligned 1:1 with `program.statements`.
    pub effect_ids: Vec<String>,
    /// `(statement_index, derived_message_id)` for every `emit` effect.
    pub emit_messages: Vec<(usize, String)>,
    /// Statement indices of effects lowered with `on_limit: step`.
    pub step_statements: Vec<usize>,
}

/// Lowers a UMF `umf.actions.tx/2` action JSON object and [`Invocation`] into
/// a Fireweed [`Program`] and metadata needed to decode its response.
///
/// - Validates `invocation.issued_at` (strict UTC RFC 3339 `Z`).
/// - Validates every `sets/1` effect (`set`, `delete`, `assert` with `where`)
///   against the target table's indexed fields in `schema`, and validates every
///   `emit/1` effect against `action.channels` when declared.
/// - Lowers `on_limit: step` effects with `step_by: key` so pagination always
///   follows the table's declared key order inside the single transaction,
///   resuming from `invocation.cursor` via a key-order predicate without extra
///   lookup queries.
pub fn lower_action(
    schema: &Schema,
    action: &Json,
    invocation: &Invocation<'_>,
) -> Result<ActionLowering> {
    parse_issued_at_ms(invocation.issued_at, "/issued_at")?;
    let effects = action
        .get("effects")
        .and_then(Json::as_array)
        .ok_or_else(|| problem("UMF_ACTION", "/action/effects", "expected effects array"))?;
    let declared_channels: Option<BTreeSet<String>> = action
        .get("channels")
        .and_then(Json::as_object)
        .map(|m| m.keys().cloned().collect());

    let mut statements = Vec::with_capacity(effects.len());
    let mut effect_ids = Vec::with_capacity(effects.len());
    let mut emit_messages = Vec::new();
    let mut step_statements = Vec::new();
    let mut emit_ordinal = 0usize;

    for (idx, eff) in effects.iter().enumerate() {
        let epath = format!("/action/effects/{idx}");
        let eff_id = eff
            .get("id")
            .and_then(Json::as_str)
            .map(String::from)
            .unwrap_or_else(|| format!("effect-{idx}"));
        let kind = eff
            .get("kind")
            .and_then(Json::as_str)
            .ok_or_else(|| problem("UMF_ACTION", format!("{epath}/kind"), "missing effect kind"))?;

        match kind {
            "set" => {
                let record = eff.get("record").and_then(Json::as_str).ok_or_else(|| {
                    problem("UMF_ACTION", format!("{epath}/record"), "missing record")
                })?;
                let table = schema.tables.get(record).ok_or_else(|| {
                    problem(
                        "UMF_ACTION",
                        format!("{epath}/record"),
                        format!("unknown table {record:?}"),
                    )
                })?;
                if eff.get("where").is_some() {
                    let indexed = indexed_fields_for_table(schema, record).unwrap_or_default();
                    validate_sets_effect(eff, &indexed, &epath)?;
                }
                let raw_vals = eff.get("values").and_then(Json::as_object).ok_or_else(|| {
                    problem(
                        "UMF_ACTION",
                        format!("{epath}/values"),
                        "missing values object",
                    )
                })?;
                let mut set = BTreeMap::new();
                for (k, v) in raw_vals {
                    set.insert(
                        k.clone(),
                        resolve_expr(v, invocation.inputs, &format!("{epath}/values/{k}"))?,
                    );
                }
                let on_limit = match eff.get("on_limit").and_then(Json::as_str) {
                    Some("step") => OnLimit::Step,
                    None | Some("reject") => OnLimit::Reject,
                    Some(other) => {
                        return Err(problem(
                            "UMF_ACTION",
                            format!("{epath}/on_limit"),
                            format!("unsupported on_limit {other:?}"),
                        ));
                    }
                };
                let step_by = if on_limit == OnLimit::Step {
                    step_statements.push(idx);
                    StepOrder::Key
                } else {
                    StepOrder::Id
                };
                let (keys, filter) = if let Some(k) = eff.get("key") {
                    (
                        Some(vec![lower_key_arg(
                            table,
                            k,
                            invocation.inputs,
                            &format!("{epath}/key"),
                        )?]),
                        None,
                    )
                } else if let Some(w) = eff.get("where") {
                    let mut p = lower_predicate(w, invocation.inputs, &format!("{epath}/where"))?;
                    if on_limit == OnLimit::Step
                        && let Some(cur) = invocation.cursor
                    {
                        let cur_pred =
                            key_cursor_predicate(&table.key, cur, &format!("{epath}/cursor"))?;
                        p = Pred::And(vec![p, cur_pred]);
                    }
                    (None, Some(p))
                } else {
                    return Err(problem(
                        "UMF_ACTION",
                        &epath,
                        "set effect requires key or where",
                    ));
                };
                let expect = eff
                    .get("expect")
                    .map(|e| lower_expect(e, &format!("{epath}/expect")))
                    .transpose()?;
                let limit = eff.get("limit").and_then(Json::as_u64).map(|n| n as u32);
                statements.push(Statement::Update(Update {
                    target: record.to_owned(),
                    filter,
                    ids: None,
                    keys,
                    set,
                    body: Vec::new(),
                    leased: LeasedPolicy::Skip,
                    limit,
                    on_limit,
                    step_by,
                    expect,
                    override_merge: eff
                        .get("override_merge")
                        .and_then(Json::as_bool)
                        .unwrap_or(false),
                }));
            }
            "delete" => {
                let record = eff.get("record").and_then(Json::as_str).ok_or_else(|| {
                    problem("UMF_ACTION", format!("{epath}/record"), "missing record")
                })?;
                let table = schema.tables.get(record).ok_or_else(|| {
                    problem(
                        "UMF_ACTION",
                        format!("{epath}/record"),
                        format!("unknown table {record:?}"),
                    )
                })?;
                if eff.get("where").is_some() {
                    let indexed = indexed_fields_for_table(schema, record).unwrap_or_default();
                    validate_sets_effect(eff, &indexed, &epath)?;
                }
                let on_limit = match eff.get("on_limit").and_then(Json::as_str) {
                    Some("step") => OnLimit::Step,
                    None | Some("reject") => OnLimit::Reject,
                    Some(other) => {
                        return Err(problem(
                            "UMF_ACTION",
                            format!("{epath}/on_limit"),
                            format!("unsupported on_limit {other:?}"),
                        ));
                    }
                };
                let step_by = if on_limit == OnLimit::Step {
                    step_statements.push(idx);
                    StepOrder::Key
                } else {
                    StepOrder::Id
                };
                let (keys, filter) = if let Some(k) = eff.get("key") {
                    (
                        Some(vec![lower_key_arg(
                            table,
                            k,
                            invocation.inputs,
                            &format!("{epath}/key"),
                        )?]),
                        None,
                    )
                } else if let Some(w) = eff.get("where") {
                    let mut p = lower_predicate(w, invocation.inputs, &format!("{epath}/where"))?;
                    if on_limit == OnLimit::Step
                        && let Some(cur) = invocation.cursor
                    {
                        let cur_pred =
                            key_cursor_predicate(&table.key, cur, &format!("{epath}/cursor"))?;
                        p = Pred::And(vec![p, cur_pred]);
                    }
                    (None, Some(p))
                } else {
                    return Err(problem(
                        "UMF_ACTION",
                        &epath,
                        "delete effect requires key or where",
                    ));
                };
                let expect = eff
                    .get("expect")
                    .map(|e| lower_expect(e, &format!("{epath}/expect")))
                    .transpose()?;
                let limit = eff.get("limit").and_then(Json::as_u64).map(|n| n as u32);
                statements.push(Statement::Delete(Delete {
                    target: record.to_owned(),
                    filter,
                    ids: None,
                    keys,
                    leased: DeleteLeasedPolicy::Any,
                    limit,
                    on_limit,
                    step_by,
                    expect,
                }));
            }
            "assert" => {
                let record = eff.get("record").and_then(Json::as_str).ok_or_else(|| {
                    problem("UMF_ACTION", format!("{epath}/record"), "missing record")
                })?;
                let table = schema.tables.get(record).ok_or_else(|| {
                    problem(
                        "UMF_ACTION",
                        format!("{epath}/record"),
                        format!("unknown table {record:?}"),
                    )
                })?;
                if eff.get("where").is_some() {
                    let indexed = indexed_fields_for_table(schema, record).unwrap_or_default();
                    validate_sets_effect(eff, &indexed, &epath)?;
                }
                let (keys, filter) = if let Some(k) = eff.get("key") {
                    (
                        Some(vec![lower_key_arg(
                            table,
                            k,
                            invocation.inputs,
                            &format!("{epath}/key"),
                        )?]),
                        None,
                    )
                } else if let Some(w) = eff.get("where") {
                    (
                        None,
                        Some(lower_predicate(
                            w,
                            invocation.inputs,
                            &format!("{epath}/where"),
                        )?),
                    )
                } else {
                    return Err(problem(
                        "UMF_ACTION",
                        &epath,
                        "assert effect requires key or where",
                    ));
                };
                let expect = eff
                    .get("expect")
                    .ok_or_else(|| {
                        problem("UMF_ACTION", format!("{epath}/expect"), "missing expect")
                    })
                    .and_then(|e| lower_expect(e, &format!("{epath}/expect")))?;
                statements.push(Statement::Assert(Assert {
                    target: record.to_owned(),
                    filter,
                    ids: None,
                    keys,
                    expect,
                }));
            }
            "emit" => {
                if let Some(channels) = &declared_channels {
                    validate_emit_effect(eff, channels, &epath)?;
                }
                let channel = eff.get("channel").and_then(Json::as_str).ok_or_else(|| {
                    problem("UMF_ACTION", format!("{epath}/channel"), "missing channel")
                })?;
                let payload = eff
                    .get("payload")
                    .ok_or_else(|| {
                        problem("UMF_ACTION", format!("{epath}/payload"), "missing payload")
                    })
                    .and_then(|p| {
                        resolve_expr(p, invocation.inputs, &format!("{epath}/payload"))
                    })?;
                let msg_id = derive_emit_message_id(invocation.caller_key, emit_ordinal);
                let causation_id = derive_emit_causation_id(invocation.caller_key);
                emit_ordinal += 1;
                emit_messages.push((idx, msg_id.clone()));
                let row = BTreeMap::from([
                    ("message_id".to_owned(), json!(msg_id)),
                    ("causation_id".to_owned(), json!(causation_id)),
                    ("channel".to_owned(), json!(channel)),
                    ("payload".to_owned(), payload),
                ]);
                statements.push(Statement::Insert(Insert {
                    into: OUTBOX_TABLE.to_owned(),
                    rows: vec![row],
                    on_conflict: OnConflict::Reject,
                }));
            }
            other => {
                return Err(problem(
                    "UMF_ACTION",
                    format!("{epath}/kind"),
                    format!("unsupported effect kind {other:?}"),
                ));
            }
        }
        effect_ids.push(eff_id);
    }

    let program = Program {
        request_id: Some(invocation.caller_key.to_owned()),
        issued_at: Some(invocation.issued_at.to_owned()),
        durability: invocation.durability,
        params: BTreeMap::new(),
        statements,
    };

    Ok(ActionLowering {
        program,
        effect_ids,
        emit_messages,
        step_statements,
    })
}

/// Decoded pagination result for one `on_limit: step` effect.
#[derive(Clone, Debug, PartialEq)]
pub struct StepOutcome {
    pub effect: String,
    pub index: usize,
    pub matched: u64,
    pub more: bool,
    /// Key-ordered cursor (`last_key`) to pass as [`Invocation::cursor`] on the
    /// next step, or `None` when no rows matched.
    pub last: Option<Json>,
}

/// Normalized UMF `umf.actions.tx/2` outcome decoded from a Fireweed [`Response`].
#[derive(Clone, Debug, PartialEq)]
pub enum ActionOutcome {
    Committed {
        replayed: bool,
        emitted_message_ids: Vec<String>,
        steps: Vec<StepOutcome>,
    },
    Rejected {
        replayed: bool,
        code: &'static str,
        effect: Option<String>,
        index: usize,
    },
}

/// Decodes a Fireweed [`Response`] produced by executing `lowering.program`
/// into an [`ActionOutcome`].
pub fn decode_action_response(
    lowering: &ActionLowering,
    response: &Response,
) -> Result<ActionOutcome> {
    match response.status {
        Status::Committed => {
            let mut steps = Vec::with_capacity(lowering.step_statements.len());
            for &stmt_idx in &lowering.step_statements {
                let res = response
                    .statement_result(&lowering.program, stmt_idx)
                    .map_err(|e| {
                        problem(
                            "UMF_ACTION_RESULT",
                            format!("/results/{stmt_idx}"),
                            e.to_string(),
                        )
                    })?;
                let StatementResult::Affected(a) = res else {
                    return Err(problem(
                        "UMF_ACTION_RESULT",
                        format!("/results/{stmt_idx}"),
                        "expected Affected result for stepped effect",
                    ));
                };
                steps.push(StepOutcome {
                    effect: lowering.effect_ids[stmt_idx].clone(),
                    index: stmt_idx,
                    matched: a.matched,
                    more: a.more.unwrap_or(false),
                    last: a.last_key,
                });
            }
            let emitted_message_ids = lowering
                .emit_messages
                .iter()
                .map(|(_, id)| id.clone())
                .collect();
            Ok(ActionOutcome::Committed {
                replayed: response.replayed,
                emitted_message_ids,
                steps,
            })
        }
        Status::Rejected => {
            let rej = response.rejected.as_ref().ok_or_else(|| {
                problem(
                    "UMF_ACTION_RESULT",
                    "/rejected",
                    "rejected response missing details",
                )
            })?;
            let code = match rej.reason {
                RejectReason::ExpectUnmet => "expect_unmet",
                RejectReason::LimitExceeded => "limit_exceeded",
                RejectReason::KeyConflict => "key_conflict",
                RejectReason::MergeViolation => "merge_violation",
                RejectReason::StaleLease => "stale_lease",
            };
            Ok(ActionOutcome::Rejected {
                replayed: response.replayed,
                code,
                effect: lowering.effect_ids.get(rej.statement).cloned(),
                index: rej.statement,
            })
        }
    }
}
