//! Transactional action qualification and lowering for portable UMF action
//! profiles (`umf.actions.tx/2`, `umf.actions.sets/1`, `umf.actions.emit/1`,
//! `umf.actions.insert/1`, `umf.actions.read/1`, `umf.actions.patch/1`, and
//! `umf.actions.merge/1`) and Fireweed's `fireweed.actions` (`0.1.0`) host
//! extension (ADR-028, API-010).
//!
//! Fireweed's executors (`fireweed-postgres` and `fireweed-turso`) evaluate
//! guards in-database inside one transaction, enforce a 5-minute future-skew
//! bound and a persisted monotonic receipt horizon, support bounded `where`
//! updates, deletes, and JSON patches with key-ordered `on_limit: step`
//! (`step_by: key`), enforce monotonic field merge rules (`add_only` and
//! `non_decreasing`), execute bounded queries and declared reads with
//! cross-record `exists` lookups, and stage transactional emissions atomically
//! with business writes.
//!
//! Per ADR-028, hot-path schema compilation and action lowering operate
//! directly on the typed serde IR exposed by [`umf_codegen::actions::ir`]
//! without walking UTF-16 `umf_core::Value` trees per transaction.
//!
//! This module provides:
//! - Re-exports of [`ir`] and all seven portable profile constants plus
//!   registration-time UMF validators.
//! - Executor capability declarations ([`pg_capabilities`],
//!   [`turso_capabilities`]) and capability admission ([`check_admission`]).
//! - Typed schema compilation from [`ir::RecordDecl`] and [`ir::ReadDecl`]
//!   ([`schema_from_record_decls`], plus JSON convenience wrappers
//!   [`schema_from_records`] and [`schema_from_records_with_reads`]).
//! - Direct typed lowering from [`ir::ActionDoc`] + [`ir::InvokeRequest`]
//!   ([`lower_action_doc`], [`lower_action`]) and unified Fireweed extension
//!   programs ([`FireweedActionProgram`], [`FireweedEffect`],
//!   [`lower_fireweed_action`]).
//! - Response decoding ([`decode_action_response`]) producing per-effect
//!   results, step cursors, emitted message IDs, and rejection diagnostics.

use std::collections::{BTreeMap, BTreeSet};

use fireweed_dsl::{
    Assert, Claim, Delete, DeleteLeasedPolicy, Durability, Expect, FieldDecl, FieldType, Insert,
    InsertStatus, ItemRef, LeasedPolicy, Lookup, MergeRule, OnConflict, OnLimit, OnUnmet, OrderBy,
    Patch, PatchAppend, PatchRemove, PatchReplace, PatchSet, Pred, Program, QueueRef, ReadCall,
    ReadDecl, RejectReason, Renew, Response, Schema, Select, Settle, Statement, StatementResult,
    Status, StepOrder, TableDecl, Update,
};
use serde_json::{Map, Value as Json, json};
use sha2::{Digest, Sha256};
pub use umf_codegen::actions::ir;
pub use umf_codegen::actions::tx_v2::{
    ActionRequirements, CallerKeyPolicy, EvaluationMode, ExecutorCapabilities, IsolationLevel,
    PROFILE_EMIT_V1, PROFILE_INSERT_V1, PROFILE_MERGE_V1, PROFILE_PATCH_V1, PROFILE_READ_V1,
    PROFILE_SETS_V1, PROFILE_TX_V2, PredicateProtection, check_horizon, derive_emit_causation_id,
    derive_emit_message_id, parse_utc_rfc3339_ms,
};

use crate::{Error, Problem, Result, pointer_escape, problem, to_umf};

/// Capability name for transactional outbox emission (`umf.actions.emit/1`).
pub const CAP_TRANSACTIONAL_EMIT: &str = "transactional_emit";
/// Capability name for bounded step pagination (`on_limit: step`).
pub const CAP_ON_LIMIT_STEP: &str = "on_limit_step";
/// Capability name for monotonic field merge rules (`umf.actions.merge/1`).
pub const CAP_MERGE_RULES: &str = "merge_rules";

/// Transactional outbox table name used by [`lower_action_doc`] for `emit` effects.
pub const OUTBOX_TABLE: &str = "outbox";

/// Fireweed's future-skew bound for `issued_at` (5 minutes), enforced by both
/// `fireweed-postgres` (`fireweed.open_space`) and `fireweed-turso`.
pub const FUTURE_SKEW_MS: i64 = 300_000;

fn base_profiles() -> BTreeSet<String> {
    [
        PROFILE_TX_V2,
        PROFILE_SETS_V1,
        PROFILE_EMIT_V1,
        PROFILE_INSERT_V1,
        PROFILE_READ_V1,
        PROFILE_PATCH_V1,
        PROFILE_MERGE_V1,
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

fn base_capabilities() -> BTreeSet<String> {
    [CAP_TRANSACTIONAL_EMIT, CAP_ON_LIMIT_STEP, CAP_MERGE_RULES]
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

/// Validates whether `executor` admits an action with `requirements`.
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

/// Validates a `umf.actions.insert/1` batch `insert` effect (`CONTRACT-914`).
pub fn validate_insert_effect(effect: &Json, allow_merge: bool, path: &str) -> Result<()> {
    let val = to_umf(effect)?;
    umf_codegen::actions::tx_v2::validate_insert_effect(&val, allow_merge, path)
        .map_err(|e| tx_error(e, path))
}

/// Validates a `umf.actions.read/1` bounded `select` effect (`CONTRACT-915`).
pub fn validate_select_effect(
    effect: &Json,
    indexed_fields: &BTreeSet<String>,
    path: &str,
) -> Result<()> {
    let val = to_umf(effect)?;
    umf_codegen::actions::tx_v2::validate_select_effect(&val, indexed_fields, path)
        .map_err(|e| tx_error(e, path))
}

/// Validates a `umf.actions.read/1` declared `read` effect (`CONTRACT-915`).
pub fn validate_read_effect(effect: &Json, path: &str) -> Result<()> {
    let val = to_umf(effect)?;
    umf_codegen::actions::tx_v2::validate_read_effect(&val, path).map_err(|e| tx_error(e, path))
}

/// Validates a `umf.actions.patch/1` JSON field `patch` effect (`CONTRACT-916`).
pub fn validate_patch_effect(
    effect: &Json,
    indexed_fields: &BTreeSet<String>,
    path: &str,
) -> Result<()> {
    let val = to_umf(effect)?;
    umf_codegen::actions::tx_v2::validate_patch_effect(&val, indexed_fields, path)
        .map_err(|e| tx_error(e, path))
}

/// Validates a field merge rule declaration against `umf.actions.merge/1`
/// (`CONTRACT-917`).
pub fn validate_merge_rule(field_type: &str, rule: &str, path: &str) -> Result<()> {
    umf_codegen::actions::tx_v2::validate_merge_rule(field_type, rule, path)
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

fn indexed_fields_for_object(schema: &Schema, name: &str) -> Option<BTreeSet<String>> {
    if let Some(fields) = indexed_fields_for_table(schema, name) {
        return Some(fields);
    }
    let queue = schema.queues.get(name)?;
    let mut fields = BTreeSet::from(["id".to_owned(), "key".to_owned()]);
    for (fname, field) in &queue.fields {
        if field.index {
            fields.insert(fname.clone());
        }
    }
    Some(fields)
}

/// Normalizes a UMF read identifier into a Fireweed-valid snake_case read name
/// (`^[a-z][a-z0-9_]{0,47}$`). Names that are already valid Fireweed
/// identifiers are returned unchanged.
pub fn normalize_read_name(name: &str) -> String {
    if fireweed_dsl::check::valid_name(name) {
        return name.to_owned();
    }
    let mut out = String::with_capacity(name.len() + 8);
    let mut prev_lower_or_digit = false;
    for ch in name.chars() {
        if ch.is_ascii_uppercase() {
            if prev_lower_or_digit && !out.ends_with('_') {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            prev_lower_or_digit = true;
        } else if ch.is_ascii_lowercase() || ch.is_ascii_digit() {
            out.push(ch);
            prev_lower_or_digit = true;
        } else {
            if !out.is_empty() && !out.ends_with('_') {
                out.push('_');
            }
            prev_lower_or_digit = false;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    if out.is_empty() || !out.as_bytes()[0].is_ascii_lowercase() {
        out.insert_str(0, "r_");
    }
    if out.len() > 48 {
        let digest = Sha256::digest(name.as_bytes());
        let suffix: String = digest.iter().take(4).map(|b| format!("{b:02x}")).collect();
        out.truncate(39);
        while out.ends_with('_') {
            out.pop();
        }
        out.push('_');
        out.push_str(&suffix);
    }
    out
}

// ------------------------------------------------------------------ schema

fn map_field_type(ty: ir::FieldType) -> FieldType {
    match ty {
        ir::FieldType::Text => FieldType::Text,
        ir::FieldType::Int => FieldType::Int,
        ir::FieldType::Float => FieldType::Float,
        ir::FieldType::Bool => FieldType::Bool,
        ir::FieldType::Timestamp => FieldType::Timestamp,
        ir::FieldType::Json => FieldType::Json,
        ir::FieldType::TextSet => FieldType::TextSet,
    }
}

fn map_merge_rule(rule: ir::MergeRule) -> MergeRule {
    match rule {
        ir::MergeRule::AddOnly => MergeRule::AddOnly,
        ir::MergeRule::NonDecreasing => MergeRule::NonDecreasing,
    }
}

fn map_on_conflict(mode: ir::OnConflict) -> OnConflict {
    match mode {
        ir::OnConflict::Reject => OnConflict::Reject,
        ir::OnConflict::Skip => OnConflict::Skip,
        ir::OnConflict::Update => OnConflict::Update,
        ir::OnConflict::Merge => OnConflict::Merge,
    }
}

fn map_on_limit(mode: ir::OnLimit) -> OnLimit {
    match mode {
        ir::OnLimit::Reject => OnLimit::Reject,
        ir::OnLimit::Step => OnLimit::Step,
    }
}

fn collect_action_pred_fields(pred: &ir::ActionPred, out: &mut BTreeSet<String>) {
    match pred {
        ir::ActionPred::And(ps) | ir::ActionPred::Or(ps) => {
            for p in ps {
                collect_action_pred_fields(p, out);
            }
        }
        ir::ActionPred::Not(p) => collect_action_pred_fields(p, out),
        ir::ActionPred::Eq(pair)
        | ir::ActionPred::Ne(pair)
        | ir::ActionPred::Lt(pair)
        | ir::ActionPred::Lte(pair)
        | ir::ActionPred::Gt(pair)
        | ir::ActionPred::Gte(pair)
        | ir::ActionPred::In(pair)
        | ir::ActionPred::Contains(pair) => {
            if let Some(field) = pair.first().and_then(Json::as_str) {
                out.insert(field.to_owned());
            }
            if let Some(field) = pair
                .get(1)
                .and_then(Json::as_object)
                .filter(|m| m.len() == 1)
                .and_then(|m| m.get("field"))
                .and_then(Json::as_str)
            {
                out.insert(field.to_owned());
            }
        }
        ir::ActionPred::IsNull(v) | ir::ActionPred::NotNull(v) => {
            if let Some(field) = v.as_str() {
                out.insert(field.to_owned());
            }
        }
        ir::ActionPred::Exists(lookup) => {
            for v in lookup.matches.values() {
                if let Some(field) = v
                    .as_object()
                    .filter(|m| m.len() == 1)
                    .and_then(|m| m.get("field"))
                    .and_then(Json::as_str)
                {
                    out.insert(field.to_owned());
                }
            }
        }
    }
}

fn collect_select_fields(spec: &ir::SelectSpec) -> BTreeSet<String> {
    let mut fields = BTreeSet::new();
    for f in &spec.fields {
        fields.insert(f.clone());
    }
    for g in &spec.group_by {
        fields.insert(g.clone());
    }
    for v in spec.aggregate.values() {
        if let Some(obj) = v.as_object()
            && obj.len() == 1
        {
            let (_, arg) = obj.iter().next().expect("len == 1");
            if let Some(f) = arg.as_str() {
                fields.insert(f.to_owned());
            } else if let Some(f) = arg
                .as_array()
                .and_then(|a| a.first())
                .and_then(Json::as_str)
            {
                fields.insert(f.to_owned());
            }
        }
    }
    if let Some(filter) = &spec.filter {
        collect_action_pred_fields(filter, &mut fields);
    }
    fields
}

fn table_has_field(table: &TableDecl, name: &str) -> bool {
    if table.fields.contains_key(name) {
        return true;
    }
    matches!(name, "version" | "created_at" | "updated_at" | "expires_at")
        || (name == "id" && !table.fields.contains_key("id"))
}

fn infer_read_table(
    tables: &BTreeMap<String, TableDecl>,
    read: &ir::ReadDecl,
    path: &str,
) -> Result<String> {
    let needed = collect_select_fields(&read.select);
    let mut candidates: Vec<&String> = tables
        .iter()
        .filter(|(_, decl)| needed.iter().all(|f| table_has_field(decl, f)))
        .map(|(name, _)| name)
        .collect();
    if candidates.len() > 1
        && let Some(filter) = &read.select.filter
    {
        let indexed_matches: Vec<&String> = candidates
            .iter()
            .copied()
            .filter(|name| {
                let decl = &tables[*name];
                let mut idx: BTreeSet<String> = decl
                    .fields
                    .iter()
                    .filter(|(_, f)| f.index)
                    .map(|(k, _)| k.clone())
                    .collect();
                if let Some(first_key) = decl.key.first() {
                    idx.insert(first_key.clone());
                }
                filter.has_top_level_indexed_access(&idx)
            })
            .collect();
        if !indexed_matches.is_empty() {
            candidates = indexed_matches;
        }
    }
    match candidates.as_slice() {
        [only] => Ok((*only).clone()),
        [] => Err(problem(
            "UMF_ACTION_SCHEMA",
            path,
            format!(
                "no record schema matches all fields referenced by read {:?}",
                read.name
            ),
        )),
        many => Err(problem(
            "UMF_ACTION_SCHEMA",
            path,
            format!(
                "ambiguous target record for read {:?}: candidates {many:?}",
                read.name
            ),
        )),
    }
}

#[derive(Default)]
struct TableExtras {
    sequenced: bool,
    expire_after_write: Option<fireweed_dsl::Duration>,
}

fn schema_from_record_decls_inner(
    records: &BTreeMap<String, ir::RecordDecl>,
    reads: &[ir::ReadDecl],
    read_targets: &BTreeMap<(String, u32), String>,
    indexed_fields: &BTreeMap<String, Vec<String>>,
    table_extras: &BTreeMap<String, TableExtras>,
    retention_ms: i64,
    include_outbox: bool,
) -> Result<Schema> {
    let mut tables = BTreeMap::new();
    for (rec_name, rec_decl) in records {
        let rpath = format!("/records/{rec_name}");
        let extra_indexed: BTreeSet<&str> = indexed_fields
            .get(rec_name)
            .map(|list| list.iter().map(String::as_str).collect())
            .unwrap_or_default();

        let mut fields = BTreeMap::new();
        for (fname, fdecl) in &rec_decl.fields {
            if let Some(rule) = fdecl.merge
                && !rule.is_valid_for(fdecl.ty)
            {
                return Err(problem(
                    "MERGE_RULE_INCOMPATIBLE",
                    format!("{rpath}/fields/{fname}/merge"),
                    format!(
                        "{} merge rule is not valid for field type {}",
                        rule.as_str(),
                        fdecl.ty.as_str()
                    ),
                ));
            }
            let ty = map_field_type(fdecl.ty);
            let index = fdecl.index || extra_indexed.contains(fname.as_str());
            let merge = fdecl.merge.map(map_merge_rule);
            fields.insert(fname.clone(), FieldDecl { ty, index, merge });
        }

        let extras = table_extras.get(rec_name);
        let sequenced = extras.is_some_and(|e| e.sequenced);
        let expire_after_write = extras.and_then(|e| e.expire_after_write);
        let key = if !rec_decl.key.is_empty() {
            rec_decl.key.clone()
        } else if !sequenced && fields.contains_key("id") {
            vec!["id".to_owned()]
        } else {
            Vec::new()
        };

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

    let mut dsl_reads = Vec::with_capacity(reads.len());
    for (idx, r) in reads.iter().enumerate() {
        let rpath = format!("/reads/{idx}");
        let from = match read_targets.get(&(r.name.clone(), r.version)) {
            Some(target) => target.clone(),
            None => infer_read_table(&tables, r, &rpath)?,
        };
        let params = r
            .params
            .iter()
            .map(|(k, ty)| (k.clone(), map_field_type(*ty)))
            .collect();
        let select = lower_select_spec(&from, &r.select, None, &format!("{rpath}/select"))?;
        dsl_reads.push(ReadDecl {
            name: normalize_read_name(&r.name),
            version: r.version,
            params,
            select,
        });
    }

    let schema = Schema {
        version: 1,
        request_retention: fireweed_dsl::Duration(retention_ms),
        queues: BTreeMap::new(),
        tables,
        reads: dsl_reads,
    };
    fireweed_dsl::check::schema(&schema)
        .map_err(|e| problem("UMF_ACTION_SCHEMA", "/records", e.to_string()))?;
    Ok(schema)
}

/// Compiles a Fireweed [`Schema`] directly from typed [`ir::RecordDecl`] and
/// [`ir::ReadDecl`] declarations without intermediate UTF-16 `umf_core::Value`
/// conversion.
///
/// Preserves monotonic `merge` rules (`add_only`, `non_decreasing`),
/// secondary indexes from both `RecordDecl.fields` and `indexed_fields`,
/// declared `key` columns (including native user `id` fields), declared
/// `ReadDecl`s, and the optional transactional outbox table ([`OUTBOX_TABLE`]).
pub fn schema_from_record_decls(
    records: &BTreeMap<String, ir::RecordDecl>,
    reads: &[ir::ReadDecl],
    indexed_fields: &BTreeMap<String, Vec<String>>,
    retention_ms: i64,
    include_outbox: bool,
) -> Result<Schema> {
    schema_from_record_decls_inner(
        records,
        reads,
        &BTreeMap::new(),
        indexed_fields,
        &BTreeMap::new(),
        retention_ms,
        include_outbox,
    )
}

fn normalize_field_type_alias(raw: &str) -> &str {
    match raw {
        "string" => "text",
        "integer" => "int",
        "number" => "float",
        "boolean" => "bool",
        other => other,
    }
}

fn normalize_records_json(
    records: &Json,
) -> Result<(
    BTreeMap<String, ir::RecordDecl>,
    BTreeMap<String, TableExtras>,
)> {
    let rec_map = records
        .as_object()
        .ok_or_else(|| problem("UMF_ACTION_SCHEMA", "/records", "expected a records object"))?;
    let mut normalized = Map::with_capacity(rec_map.len());
    let mut extras = BTreeMap::new();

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

        let mut norm_fields = Map::with_capacity(fields_obj.len());
        for (fname, fspec) in fields_obj {
            let fpath = format!("{rpath}/fields/{fname}");
            let norm_spec = match fspec {
                Json::String(s) => json!({ "type": normalize_field_type_alias(s) }),
                Json::Object(o) => {
                    let mut copy = o.clone();
                    if let Some(t) = o.get("type").and_then(Json::as_str) {
                        copy.insert(
                            "type".to_owned(),
                            Json::String(normalize_field_type_alias(t).to_owned()),
                        );
                    }
                    Json::Object(copy)
                }
                _ => {
                    return Err(problem(
                        "UMF_ACTION_SCHEMA",
                        &fpath,
                        "field spec must be a type string or object",
                    ));
                }
            };
            norm_fields.insert(fname.clone(), norm_spec);
        }

        let norm_key = match rec_obj.get("key") {
            None => Json::Array(Vec::new()),
            Some(Json::String(s)) => Json::Array(vec![Json::String(s.clone())]),
            Some(Json::Array(arr)) => Json::Array(arr.clone()),
            Some(_) => {
                return Err(problem(
                    "UMF_ACTION_SCHEMA",
                    format!("{rpath}/key"),
                    "key must be a field name or array of field names",
                ));
            }
        };

        let sequenced = rec_obj
            .get("sequenced")
            .and_then(Json::as_bool)
            .unwrap_or(false);
        let expire_after_write = rec_obj
            .get("expire_after_write_ms")
            .and_then(Json::as_i64)
            .map(fireweed_dsl::Duration);
        if sequenced || expire_after_write.is_some() {
            extras.insert(
                rec_name.clone(),
                TableExtras {
                    sequenced,
                    expire_after_write,
                },
            );
        }

        normalized.insert(
            rec_name.clone(),
            json!({
                "key": norm_key,
                "fields": Json::Object(norm_fields),
            }),
        );
    }

    let decls: BTreeMap<String, ir::RecordDecl> = serde_json::from_value(Json::Object(normalized))
        .map_err(|e| problem("UMF_ACTION_SCHEMA", "/records", e.to_string()))?;
    Ok((decls, extras))
}

fn parse_indexed_fields_json(
    indexed_fields: Option<&Json>,
) -> Result<BTreeMap<String, Vec<String>>> {
    match indexed_fields {
        None | Some(Json::Null) => Ok(BTreeMap::new()),
        Some(v) => serde_json::from_value(v.clone())
            .map_err(|e| problem("UMF_ACTION_SCHEMA", "/indexed_fields", e.to_string())),
    }
}

/// Convenience JSON wrapper around [`schema_from_record_decls`] that also
/// accepts optional declared `reads` JSON (including explicit
/// `select.record` / `select.from` bindings).
pub fn schema_from_records_with_reads(
    records: &Json,
    reads: Option<&Json>,
    indexed_fields: Option<&Json>,
    retention_ms: i64,
    include_outbox: bool,
) -> Result<Schema> {
    let (record_decls, extras) = normalize_records_json(records)?;
    let idx_map = parse_indexed_fields_json(indexed_fields)?;
    let mut read_decls: Vec<ir::ReadDecl> = Vec::new();
    let mut read_targets: BTreeMap<(String, u32), String> = BTreeMap::new();

    if let Some(reads_val) = reads
        && !reads_val.is_null()
    {
        let arr = reads_val
            .as_array()
            .ok_or_else(|| problem("UMF_ACTION_SCHEMA", "/reads", "expected reads array"))?;
        for (i, item) in arr.iter().enumerate() {
            let decl: ir::ReadDecl = serde_json::from_value(item.clone())
                .map_err(|e| problem("UMF_ACTION_SCHEMA", format!("/reads/{i}"), e.to_string()))?;
            if let Some(target) = item
                .pointer("/select/record")
                .or_else(|| item.pointer("/select/from"))
                .and_then(Json::as_str)
            {
                read_targets.insert((decl.name.clone(), decl.version), target.to_owned());
            }
            read_decls.push(decl);
        }
    }

    schema_from_record_decls_inner(
        &record_decls,
        &read_decls,
        &read_targets,
        &idx_map,
        &extras,
        retention_ms,
        include_outbox,
    )
}

/// Convenience JSON wrapper around [`schema_from_record_decls`] for UMF record
/// declarations without declared reads.
pub fn schema_from_records(
    records: &Json,
    indexed_fields: Option<&Json>,
    retention_ms: i64,
    include_outbox: bool,
) -> Result<Schema> {
    schema_from_records_with_reads(records, None, indexed_fields, retention_ms, include_outbox)
}

// --------------------------------------------------------------- requirements

/// Computes [`ActionRequirements`] directly from typed [`ir::ActionDoc`]s,
/// top-level `profiles`, and `required_capabilities`.
pub fn action_requirements_for_docs(
    profiles: &[String],
    required_capabilities: &[String],
    actions: &[&ir::ActionDoc],
) -> ActionRequirements {
    let mut all_profiles: BTreeSet<String> = profiles.iter().cloned().collect();
    let mut uses_step = false;
    let mut uses_emit = false;
    let mut uses_late_sets = false;

    for action in actions {
        all_profiles.extend(action.profiles.iter().cloned());
        for (i, eff) in action.effects.iter().enumerate() {
            match eff {
                ir::ActionEffect::Set(e) => {
                    if e.on_limit == ir::OnLimit::Step {
                        uses_step = true;
                    }
                    if i > 0 && e.filter.is_some() {
                        uses_late_sets = true;
                    }
                }
                ir::ActionEffect::Delete(e) => {
                    if e.on_limit == ir::OnLimit::Step {
                        uses_step = true;
                    }
                    if i > 0 && e.filter.is_some() {
                        uses_late_sets = true;
                    }
                }
                ir::ActionEffect::Patch(e) => {
                    if e.on_limit == ir::OnLimit::Step {
                        uses_step = true;
                    }
                    if i > 0 && e.filter.is_some() {
                        uses_late_sets = true;
                    }
                }
                ir::ActionEffect::Assert(e) => {
                    if i > 0 && e.filter.is_some() {
                        uses_late_sets = true;
                    }
                }
                ir::ActionEffect::Emit(_) => {
                    uses_emit = true;
                }
                ir::ActionEffect::Insert(_)
                | ir::ActionEffect::Select(_)
                | ir::ActionEffect::Read(_) => {}
            }
        }
    }

    ActionRequirements {
        profiles: all_profiles,
        min_isolation: None,
        required_evaluation: None,
        min_predicate_protection: None,
        caller_key: CallerKeyPolicy::Required,
        required_capabilities: required_capabilities.iter().cloned().collect(),
        uses_step,
        uses_emit,
        uses_late_sets,
    }
}

/// Extracts [`ActionRequirements`] from a UMF action or fixture JSON document
/// containing `profiles`, optional `required_capabilities`, and either
/// `action`, `actions` (map), or top-level `effects`.
pub fn action_requirements(doc: &Json) -> Result<ActionRequirements> {
    let profiles: Vec<String> = doc
        .get("profiles")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let required_capabilities: Vec<String> = doc
        .get("required_capabilities")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    let mut action_docs: Vec<ir::ActionDoc> = Vec::new();
    if let Some(action) = doc.get("action") {
        let parsed: ir::ActionDoc = serde_json::from_value(action.clone())
            .map_err(|e| problem("UMF_ACTION", "/action", e.to_string()))?;
        action_docs.push(parsed);
    } else if let Some(actions) = doc.get("actions").and_then(Json::as_object) {
        if actions.is_empty() {
            return Err(problem(
                "UMF_ACTION",
                "/actions",
                "expected non-empty actions object",
            ));
        }
        for (name, action) in actions {
            let parsed: ir::ActionDoc = serde_json::from_value(action.clone())
                .map_err(|e| problem("UMF_ACTION", format!("/actions/{name}"), e.to_string()))?;
            action_docs.push(parsed);
        }
    } else if doc.get("effects").is_some() {
        let parsed: ir::ActionDoc = serde_json::from_value(doc.clone())
            .map_err(|e| problem("UMF_ACTION", "", e.to_string()))?;
        action_docs.push(parsed);
    } else {
        return Err(problem(
            "UMF_ACTION",
            "/action/effects",
            "expected action, actions, or effects",
        ));
    }

    let refs: Vec<&ir::ActionDoc> = action_docs.iter().collect();
    Ok(action_requirements_for_docs(
        &profiles,
        &required_capabilities,
        &refs,
    ))
}

// --------------------------------------------------------------- expressions

/// Resolves `{"input": "<name>"}` value expressions against a `BTreeMap` of inputs.
pub fn resolve_input_expr(
    expr: &Json,
    inputs: &BTreeMap<String, Json>,
    path: &str,
) -> Result<Json> {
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
            out.insert(
                k.clone(),
                resolve_input_expr(v, inputs, &format!("{path}/{k}"))?,
            );
        }
        return Ok(Json::Object(out));
    }
    if let Some(arr) = expr.as_array() {
        let mut out = Vec::with_capacity(arr.len());
        for (i, v) in arr.iter().enumerate() {
            out.push(resolve_input_expr(v, inputs, &format!("{path}/{i}"))?);
        }
        return Ok(Json::Array(out));
    }
    Ok(expr.clone())
}

/// Resolves `{"input": "<name>"}` value expressions against a JSON map of inputs.
pub fn resolve_expr(expr: &Json, inputs: &Map<String, Json>, path: &str) -> Result<Json> {
    let btree: BTreeMap<String, Json> =
        inputs.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    resolve_input_expr(expr, &btree, path)
}

/// Rewrites `{"input": "<name>"}` to `{"param": "<name>"}` inside declared read
/// templates, leaving existing `{"param": ...}` references unchanged.
fn rewrite_inputs_to_params(expr: &Json) -> Json {
    match expr {
        Json::Object(obj) => {
            if obj.len() == 1
                && let Some(name) = obj.get("input").and_then(Json::as_str)
            {
                return json!({ "param": name });
            }
            let out = obj
                .iter()
                .map(|(k, v)| (k.clone(), rewrite_inputs_to_params(v)))
                .collect();
            Json::Object(out)
        }
        Json::Array(arr) => Json::Array(arr.iter().map(rewrite_inputs_to_params).collect()),
        other => other.clone(),
    }
}

// --------------------------------------------------------------- lowering

fn lower_pred_inner(
    pred: &ir::ActionPred,
    inputs: Option<&BTreeMap<String, Json>>,
    path: &str,
) -> Result<Pred> {
    let resolve = |v: &Json, p: &str| -> Result<Json> {
        match inputs {
            Some(inp) => resolve_input_expr(v, inp, p),
            None => Ok(rewrite_inputs_to_params(v)),
        }
    };
    let binary = |pair: &[Json], op_path: &str| -> Result<Vec<Json>> {
        if pair.len() != 2 {
            return Err(problem(
                "UMF_ACTION_PRED",
                op_path,
                "expected [field, value]",
            ));
        }
        let field = pair[0].as_str().ok_or_else(|| {
            problem(
                "UMF_ACTION_PRED",
                format!("{op_path}/0"),
                "expected field name",
            )
        })?;
        let val = resolve(&pair[1], &format!("{op_path}/1"))?;
        Ok(vec![Json::String(field.to_owned()), val])
    };

    match pred {
        ir::ActionPred::And(ps) => {
            let op_path = format!("{path}/and");
            let lowered = ps
                .iter()
                .enumerate()
                .map(|(i, p)| lower_pred_inner(p, inputs, &format!("{op_path}/{i}")))
                .collect::<Result<_>>()?;
            Ok(Pred::And(lowered))
        }
        ir::ActionPred::Or(ps) => {
            let op_path = format!("{path}/or");
            let lowered = ps
                .iter()
                .enumerate()
                .map(|(i, p)| lower_pred_inner(p, inputs, &format!("{op_path}/{i}")))
                .collect::<Result<_>>()?;
            Ok(Pred::Or(lowered))
        }
        ir::ActionPred::Not(inner) => Ok(Pred::Not(Box::new(lower_pred_inner(
            inner,
            inputs,
            &format!("{path}/not"),
        )?))),
        ir::ActionPred::Eq(pair) => Ok(Pred::Eq(binary(pair, &format!("{path}/eq"))?)),
        ir::ActionPred::Ne(pair) => Ok(Pred::Ne(binary(pair, &format!("{path}/ne"))?)),
        ir::ActionPred::Lt(pair) => Ok(Pred::Lt(binary(pair, &format!("{path}/lt"))?)),
        ir::ActionPred::Lte(pair) => Ok(Pred::Le(binary(pair, &format!("{path}/lte"))?)),
        ir::ActionPred::Gt(pair) => Ok(Pred::Gt(binary(pair, &format!("{path}/gt"))?)),
        ir::ActionPred::Gte(pair) => Ok(Pred::Ge(binary(pair, &format!("{path}/gte"))?)),
        ir::ActionPred::Contains(pair) => {
            Ok(Pred::Contains(binary(pair, &format!("{path}/contains"))?))
        }
        ir::ActionPred::In(pair) => {
            let op_path = format!("{path}/in");
            if pair.len() != 2 {
                return Err(problem(
                    "UMF_ACTION_PRED",
                    &op_path,
                    "expected [field, values]",
                ));
            }
            let field = pair[0].as_str().ok_or_else(|| {
                problem(
                    "UMF_ACTION_PRED",
                    format!("{op_path}/0"),
                    "expected field name",
                )
            })?;
            let resolved_list = resolve(&pair[1], &format!("{op_path}/1"))?;
            let is_param_ref = resolved_list
                .as_object()
                .is_some_and(|m| m.len() == 1 && m.contains_key("param"));
            if !resolved_list.is_array() && !is_param_ref {
                return Err(problem(
                    "UMF_ACTION_PRED",
                    format!("{op_path}/1"),
                    "expected values array",
                ));
            }
            Ok(Pred::In(vec![
                Json::String(field.to_owned()),
                resolved_list,
            ]))
        }
        ir::ActionPred::IsNull(v) => {
            let field = v.as_str().ok_or_else(|| {
                problem(
                    "UMF_ACTION_PRED",
                    format!("{path}/is_null"),
                    "expected field name",
                )
            })?;
            Ok(Pred::IsNull(Json::String(field.to_owned())))
        }
        ir::ActionPred::NotNull(v) => {
            let field = v.as_str().ok_or_else(|| {
                problem(
                    "UMF_ACTION_PRED",
                    format!("{path}/not_null"),
                    "expected field name",
                )
            })?;
            Ok(Pred::NotNull(Json::String(field.to_owned())))
        }
        ir::ActionPred::Exists(lookup) => {
            let op_path = format!("{path}/exists");
            let mut matches = BTreeMap::new();
            for (k, v) in &lookup.matches {
                matches.insert(k.clone(), resolve(v, &format!("{op_path}/match/{k}"))?);
            }
            let filter = lookup
                .filter
                .as_ref()
                .map(|f| lower_pred_inner(f, inputs, &format!("{op_path}/where")).map(Box::new))
                .transpose()?;
            Ok(Pred::Exists(Lookup {
                object: lookup.record.clone(),
                matches,
                filter,
            }))
        }
    }
}

/// Lowers a typed [`ir::ActionPred`] directly into a Fireweed [`Pred`],
/// resolving `{"input": "..."}` expressions against `inputs`.
pub fn lower_action_pred(
    pred: &ir::ActionPred,
    inputs: &BTreeMap<String, Json>,
    path: &str,
) -> Result<Pred> {
    lower_pred_inner(pred, Some(inputs), path)
}

/// Lowers a JSON UMF `sets/1` / `read/1` predicate into a Fireweed [`Pred`].
pub fn lower_predicate(pred: &Json, inputs: &Map<String, Json>, path: &str) -> Result<Pred> {
    let typed: ir::ActionPred = serde_json::from_value(pred.clone())
        .map_err(|e| problem("UMF_ACTION_PRED", path, e.to_string()))?;
    let btree: BTreeMap<String, Json> =
        inputs.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    lower_action_pred(&typed, &btree, path)
}

/// Lowers a typed [`ir::ActionExpect`] into a Fireweed [`Expect`].
pub fn lower_action_expect(exp: &ir::ActionExpect) -> Expect {
    Expect {
        on_unmet: match exp.on_unmet {
            ir::OnUnmet::Reject => OnUnmet::Reject,
            ir::OnUnmet::Report => OnUnmet::Report,
        },
        min: exp.min,
        max: exp.max,
    }
}

/// Lowers a UMF `expect` JSON block (`{min?, max?, on_unmet?}`) into a Fireweed
/// [`Expect`].
pub fn lower_expect(exp: &Json, path: &str) -> Result<Expect> {
    let typed: ir::ActionExpect = serde_json::from_value(exp.clone())
        .map_err(|e| problem("UMF_ACTION_EXPECT", path, e.to_string()))?;
    Ok(lower_action_expect(&typed))
}

fn is_valid_json_pointer(ptr: &str) -> bool {
    let Some(rest) = ptr.strip_prefix('/') else {
        return false;
    };
    if rest.is_empty() {
        return false;
    }
    for segment in rest.split('/') {
        if segment.is_empty() {
            return false;
        }
        let mut chars = segment.chars();
        while let Some(c) = chars.next() {
            if c == '~' {
                match chars.next() {
                    Some('0' | '1') => {}
                    _ => return false,
                }
            }
        }
    }
    true
}

/// Lowers a typed [`ir::PatchOp`] (`umf.actions.patch/1`) into a Fireweed
/// [`Patch`], resolving `{"input": "..."}` expressions against `inputs`.
pub fn lower_patch_op(
    op: &ir::PatchOp,
    inputs: &BTreeMap<String, Json>,
    path: &str,
) -> Result<Patch> {
    match op {
        ir::PatchOp::Set { set, value } => {
            if !is_valid_json_pointer(set) {
                return Err(problem(
                    "PATCH_EFFECT_INVALID",
                    path,
                    "set patch pointer must be a valid non-empty JSON pointer starting with /",
                ));
            }
            Ok(Patch::Set(PatchSet {
                set: set.clone(),
                value: resolve_input_expr(value, inputs, &format!("{path}/value"))?,
            }))
        }
        ir::PatchOp::Remove { remove } => {
            if !is_valid_json_pointer(remove) {
                return Err(problem(
                    "PATCH_EFFECT_INVALID",
                    path,
                    "remove patch pointer must be a valid non-empty JSON pointer starting with /",
                ));
            }
            Ok(Patch::Remove(PatchRemove {
                remove: remove.clone(),
            }))
        }
        ir::PatchOp::Append {
            append,
            value,
            keep_last,
        } => {
            if !is_valid_json_pointer(append) {
                return Err(problem(
                    "PATCH_EFFECT_INVALID",
                    path,
                    "append patch pointer must be a valid non-empty JSON pointer starting with /",
                ));
            }
            if let Some(k) = keep_last
                && *k < 1
            {
                return Err(problem(
                    "PATCH_EFFECT_INVALID",
                    format!("{path}/keep_last"),
                    "keep_last must be a positive integer",
                ));
            }
            Ok(Patch::Append(PatchAppend {
                append: append.clone(),
                value: resolve_input_expr(value, inputs, &format!("{path}/value"))?,
                keep_last: *keep_last,
            }))
        }
        ir::PatchOp::Replace { replace } => Ok(Patch::Replace(PatchReplace {
            replace: resolve_input_expr(replace, inputs, &format!("{path}/replace"))?,
        })),
    }
}

fn lower_select_spec(
    record: &str,
    spec: &ir::SelectSpec,
    inputs: Option<&BTreeMap<String, Json>>,
    path: &str,
) -> Result<Select> {
    if !(1..=1000).contains(&spec.limit) {
        return Err(problem(
            "READ_EFFECT_INVALID",
            format!("{path}/limit"),
            "select limit must be between 1 and 1000",
        ));
    }
    let has_fields = !spec.fields.is_empty();
    let has_aggregate = !spec.aggregate.is_empty();
    if has_fields == has_aggregate {
        return Err(problem(
            "READ_EFFECT_INVALID",
            path,
            "select must specify non-empty fields or non-empty aggregate, not both",
        ));
    }
    if has_fields && !spec.group_by.is_empty() {
        return Err(problem(
            "READ_EFFECT_INVALID",
            format!("{path}/group_by"),
            "group_by is only valid with aggregate",
        ));
    }
    let filter = spec
        .filter
        .as_ref()
        .map(|p| {
            p.validate_structure(&format!("{path}/where"))
                .map_err(|e| tx_error(e, &format!("{path}/where")))?;
            lower_pred_inner(p, inputs, &format!("{path}/where"))
        })
        .transpose()?;
    let order_by = spec
        .order_by
        .iter()
        .map(|o| OrderBy {
            field: o.field.clone(),
            desc: o.desc,
        })
        .collect();
    Ok(Select {
        from: record.to_owned(),
        filter,
        fields: spec.fields.clone(),
        aggregate: spec.aggregate.clone(),
        group_by: spec.group_by.clone(),
        order_by,
        limit: spec.limit,
    })
}

/// Validates a typed `expect` block on the hot path without `to_umf`.
fn validate_typed_expect(
    exp: &ir::ActionExpect,
    on_limit: ir::OnLimit,
    limit: Option<u32>,
    code: &str,
    path: &str,
) -> Result<()> {
    if exp.min.is_none() && exp.max.is_none() {
        return Err(problem(code, path, "expect must set min, max, or both"));
    }
    if let (Some(lo), Some(hi)) = (exp.min, exp.max)
        && lo > hi
    {
        return Err(problem(code, path, "expect.min must not exceed expect.max"));
    }
    if on_limit == ir::OnLimit::Step {
        let cap = u64::from(limit.unwrap_or(0));
        if exp.min.is_some_and(|n| n > cap) || exp.max.is_some_and(|n| n > cap) {
            return Err(problem(
                code,
                path,
                "on_limit: step requires expect bounds to be at most limit",
            ));
        }
    }
    Ok(())
}

/// Validates a typed `where`-addressed predicate against `indexed_fields` on
/// the hot path without `to_umf`.
fn validate_typed_where(
    pred: &ir::ActionPred,
    indexed_fields: &BTreeSet<String>,
    path: &str,
) -> Result<()> {
    pred.validate_structure(path)
        .map_err(|e| tx_error(e, path))?;
    if !pred.has_top_level_indexed_access(indexed_fields) {
        return Err(problem(
            "SETS_INDEX_REQUIRED",
            path,
            "where must contain a top-level conjunctive eq, in, or contains term on a key or indexed field",
        ));
    }
    Ok(())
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

fn parse_cursor_for_table(table: &TableDecl, raw: &str) -> Json {
    if table.key.len() == 1 {
        let ty = table.fields.get(&table.key[0]).map(|f| f.ty);
        match ty {
            Some(FieldType::Text | FieldType::Timestamp) | None => Json::String(raw.to_owned()),
            Some(_) => serde_json::from_str(raw).unwrap_or_else(|_| Json::String(raw.to_owned())),
        }
    } else {
        serde_json::from_str(raw).unwrap_or_else(|_| Json::String(raw.to_owned()))
    }
}

fn lower_key_arg(
    schema: &Schema,
    record: &str,
    raw_key: &Json,
    inputs: &BTreeMap<String, Json>,
    path: &str,
) -> Result<Json> {
    let resolved = resolve_input_expr(raw_key, inputs, path)?;
    if let Some(table) = schema.tables.get(record) {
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
            return Ok(resolved);
        }
        return Err(problem(
            "UMF_ACTION_KEY",
            path,
            "composite-key table requires an object key",
        ));
    }
    if schema.queues.contains_key(record) {
        return Ok(resolved);
    }
    Err(problem(
        "UMF_ACTION",
        path,
        format!("unknown table or queue {record:?}"),
    ))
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
    /// Resolved UMF key values per row for non-emit `insert` statements.
    pub insert_keys: BTreeMap<usize, Vec<Json>>,
}

#[derive(Clone, Copy)]
enum CursorArg<'a> {
    None,
    Text(&'a str),
    Json(&'a Json),
}

impl CursorArg<'_> {
    fn to_json(self, table: &TableDecl) -> Option<Json> {
        match self {
            CursorArg::None => None,
            CursorArg::Text(s) => Some(parse_cursor_for_table(table, s)),
            CursorArg::Json(v) => Some(v.clone()),
        }
    }
}

struct LowerCtx<'a> {
    schema: &'a Schema,
    declared_channels: Option<&'a BTreeSet<String>>,
    caller_key: Option<&'a str>,
    inputs: &'a BTreeMap<String, Json>,
    cursor: CursorArg<'a>,
    statements: Vec<Statement>,
    effect_ids: Vec<String>,
    emit_messages: Vec<(usize, String)>,
    step_statements: Vec<usize>,
    insert_keys: BTreeMap<usize, Vec<Json>>,
    emit_ordinal: usize,
}

impl<'a> LowerCtx<'a> {
    fn require_object(&self, record: &str, path: &str) -> Result<Option<&'a TableDecl>> {
        if let Some(table) = self.schema.tables.get(record) {
            return Ok(Some(table));
        }
        if self.schema.queues.contains_key(record) {
            return Ok(None);
        }
        Err(problem(
            "UMF_ACTION",
            path,
            format!("unknown table {record:?}"),
        ))
    }

    fn lower_portable_effect(
        &mut self,
        idx: usize,
        eff: &ir::ActionEffect,
        leased: Option<EffectLeased>,
    ) -> Result<()> {
        let epath = format!("/action/effects/{idx}");
        let eff_id = if eff.id().is_empty() {
            format!("effect-{idx}")
        } else {
            eff.id().to_owned()
        };

        if leased.is_some()
            && !matches!(eff, ir::ActionEffect::Set(_) | ir::ActionEffect::Delete(_))
        {
            return Err(problem(
                "QUEUE_POLICY_INVALID",
                format!("{epath}/extensions/fireweed.actions"),
                "a leased policy applies to set and delete effects only",
            ));
        }

        match eff {
            ir::ActionEffect::Insert(e) => {
                let table_opt = self.require_object(&e.record, &format!("{epath}/record"))?;
                if e.rows.is_empty() || e.rows.len() > 1000 {
                    return Err(problem(
                        "INSERT_EFFECT_INVALID",
                        format!("{epath}/rows"),
                        "insert rows must contain between 1 and 1000 objects",
                    ));
                }
                let mut rows = Vec::with_capacity(e.rows.len());
                let mut row_keys = Vec::with_capacity(e.rows.len());
                for (r_idx, raw_row) in e.rows.iter().enumerate() {
                    if raw_row.is_empty() {
                        return Err(problem(
                            "INSERT_EFFECT_INVALID",
                            format!("{epath}/rows/{r_idx}"),
                            "insert row must not be empty",
                        ));
                    }
                    let mut resolved_row = BTreeMap::new();
                    for (k, v) in raw_row {
                        resolved_row.insert(
                            k.clone(),
                            resolve_input_expr(
                                v,
                                self.inputs,
                                &format!("{epath}/rows/{r_idx}/{k}"),
                            )?,
                        );
                    }
                    if let Some(table) = table_opt {
                        if table.key.len() == 1 {
                            row_keys.push(
                                resolved_row
                                    .get(&table.key[0])
                                    .cloned()
                                    .unwrap_or(Json::Null),
                            );
                        } else if !table.key.is_empty() {
                            let mut obj = Map::with_capacity(table.key.len());
                            for k in &table.key {
                                obj.insert(
                                    k.clone(),
                                    resolved_row.get(k).cloned().unwrap_or(Json::Null),
                                );
                            }
                            row_keys.push(Json::Object(obj));
                        }
                    } else if let Some(qkey) = resolved_row.get("key") {
                        row_keys.push(qkey.clone());
                    }
                    rows.push(resolved_row);
                }
                if !row_keys.is_empty() {
                    self.insert_keys.insert(idx, row_keys);
                }
                self.statements.push(Statement::Insert(Insert {
                    into: e.record.clone(),
                    rows,
                    on_conflict: map_on_conflict(e.on_conflict),
                }));
            }
            ir::ActionEffect::Set(e) => {
                let table_opt = self.require_object(&e.record, &format!("{epath}/record"))?;
                if e.key.is_some() == e.filter.is_some() {
                    return Err(problem(
                        "SETS_EFFECT_INVALID",
                        &epath,
                        "set effect must specify exactly one of key or where",
                    ));
                }
                if e.key.is_some() {
                    if e.limit.is_some() {
                        return Err(problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "key-addressed effect must not carry limit",
                        ));
                    }
                    if e.on_limit != ir::OnLimit::Reject {
                        return Err(problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "on_limit is only valid on where-addressed effects",
                        ));
                    }
                } else {
                    let lim = e.limit.ok_or_else(|| {
                        problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "where-addressed effect requires limit",
                        )
                    })?;
                    if !(1..=1000).contains(&lim) {
                        return Err(problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "limit must be between 1 and 1000",
                        ));
                    }
                }
                if let Some(exp) = &e.expect {
                    validate_typed_expect(exp, e.on_limit, e.limit, "SETS_EFFECT_INVALID", &epath)?;
                }

                let mut set = BTreeMap::new();
                for (k, v) in &e.values {
                    set.insert(
                        k.clone(),
                        resolve_input_expr(v, self.inputs, &format!("{epath}/values/{k}"))?,
                    );
                }
                let on_limit = map_on_limit(e.on_limit);
                let step_by = if on_limit == OnLimit::Step {
                    self.step_statements.push(idx);
                    StepOrder::Key
                } else {
                    StepOrder::Id
                };
                let (keys, filter) = if let Some(k) = &e.key {
                    (
                        Some(vec![lower_key_arg(
                            self.schema,
                            &e.record,
                            k,
                            self.inputs,
                            &format!("{epath}/key"),
                        )?]),
                        None,
                    )
                } else {
                    let w = e.filter.as_ref().expect("key xor filter");
                    let indexed =
                        indexed_fields_for_object(self.schema, &e.record).unwrap_or_default();
                    validate_typed_where(w, &indexed, &format!("{epath}/where"))?;
                    let mut p = lower_action_pred(w, self.inputs, &format!("{epath}/where"))?;
                    if on_limit == OnLimit::Step
                        && let Some(table) = table_opt
                        && let Some(cur) = self.cursor.to_json(table)
                    {
                        let cur_pred =
                            key_cursor_predicate(&table.key, &cur, &format!("{epath}/cursor"))?;
                        p = Pred::And(vec![p, cur_pred]);
                    }
                    (None, Some(p))
                };
                let expect = e.expect.as_ref().map(lower_action_expect);
                let leased = update_leased(leased, table_opt.is_some(), &epath)?;
                self.statements.push(Statement::Update(Update {
                    target: e.record.clone(),
                    filter,
                    ids: None,
                    keys,
                    set,
                    body: Vec::new(),
                    patches: BTreeMap::new(),
                    leased,
                    limit: e.limit,
                    on_limit,
                    step_by,
                    expect,
                    override_merge: e.override_merge,
                }));
            }
            ir::ActionEffect::Delete(e) => {
                let table_opt = self.require_object(&e.record, &format!("{epath}/record"))?;
                if e.key.is_some() == e.filter.is_some() {
                    return Err(problem(
                        "SETS_EFFECT_INVALID",
                        &epath,
                        "delete effect must specify exactly one of key or where",
                    ));
                }
                if e.key.is_some() {
                    if e.limit.is_some() {
                        return Err(problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "key-addressed effect must not carry limit",
                        ));
                    }
                    if e.on_limit != ir::OnLimit::Reject {
                        return Err(problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "on_limit is only valid on where-addressed effects",
                        ));
                    }
                } else {
                    let lim = e.limit.ok_or_else(|| {
                        problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "where-addressed effect requires limit",
                        )
                    })?;
                    if !(1..=1000).contains(&lim) {
                        return Err(problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "limit must be between 1 and 1000",
                        ));
                    }
                }
                if let Some(exp) = &e.expect {
                    validate_typed_expect(exp, e.on_limit, e.limit, "SETS_EFFECT_INVALID", &epath)?;
                }

                let on_limit = map_on_limit(e.on_limit);
                let step_by = if on_limit == OnLimit::Step {
                    self.step_statements.push(idx);
                    StepOrder::Key
                } else {
                    StepOrder::Id
                };
                let (keys, filter) = if let Some(k) = &e.key {
                    (
                        Some(vec![lower_key_arg(
                            self.schema,
                            &e.record,
                            k,
                            self.inputs,
                            &format!("{epath}/key"),
                        )?]),
                        None,
                    )
                } else {
                    let w = e.filter.as_ref().expect("key xor filter");
                    let indexed =
                        indexed_fields_for_object(self.schema, &e.record).unwrap_or_default();
                    validate_typed_where(w, &indexed, &format!("{epath}/where"))?;
                    let mut p = lower_action_pred(w, self.inputs, &format!("{epath}/where"))?;
                    if on_limit == OnLimit::Step
                        && let Some(table) = table_opt
                        && let Some(cur) = self.cursor.to_json(table)
                    {
                        let cur_pred =
                            key_cursor_predicate(&table.key, &cur, &format!("{epath}/cursor"))?;
                        p = Pred::And(vec![p, cur_pred]);
                    }
                    (None, Some(p))
                };
                let expect = e.expect.as_ref().map(lower_action_expect);
                let leased = delete_leased(leased, table_opt.is_some(), &epath)?;
                self.statements.push(Statement::Delete(Delete {
                    target: e.record.clone(),
                    filter,
                    ids: None,
                    keys,
                    leased,
                    limit: e.limit,
                    on_limit,
                    step_by,
                    expect,
                }));
            }
            ir::ActionEffect::Assert(e) => {
                self.require_object(&e.record, &format!("{epath}/record"))?;
                if e.key.is_some() == e.filter.is_some() {
                    return Err(problem(
                        "SETS_EFFECT_INVALID",
                        &epath,
                        "assert effect must specify exactly one of key or where",
                    ));
                }
                if e.key.is_some() && e.limit.is_some() {
                    return Err(problem(
                        "SETS_EFFECT_INVALID",
                        &epath,
                        "key-addressed effect must not carry limit",
                    ));
                }
                if e.filter.is_some() {
                    let lim = e.limit.ok_or_else(|| {
                        problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "where-addressed effect requires limit",
                        )
                    })?;
                    if !(1..=1000).contains(&lim) {
                        return Err(problem(
                            "SETS_EFFECT_INVALID",
                            &epath,
                            "limit must be between 1 and 1000",
                        ));
                    }
                }
                validate_typed_expect(
                    &e.expect,
                    ir::OnLimit::Reject,
                    e.limit,
                    "SETS_EFFECT_INVALID",
                    &epath,
                )?;

                let (keys, filter) = if let Some(k) = &e.key {
                    (
                        Some(vec![lower_key_arg(
                            self.schema,
                            &e.record,
                            k,
                            self.inputs,
                            &format!("{epath}/key"),
                        )?]),
                        None,
                    )
                } else {
                    let w = e.filter.as_ref().expect("key xor filter");
                    let indexed =
                        indexed_fields_for_object(self.schema, &e.record).unwrap_or_default();
                    validate_typed_where(w, &indexed, &format!("{epath}/where"))?;
                    (
                        None,
                        Some(lower_action_pred(
                            w,
                            self.inputs,
                            &format!("{epath}/where"),
                        )?),
                    )
                };
                self.statements.push(Statement::Assert(Assert {
                    target: e.record.clone(),
                    filter,
                    ids: None,
                    keys,
                    expect: lower_action_expect(&e.expect),
                }));
            }
            ir::ActionEffect::Emit(e) => {
                if let Some(channels) = self.declared_channels
                    && !channels.contains(&e.channel)
                {
                    return Err(problem(
                        "EMIT_CHANNEL_UNDECLARED",
                        format!("{epath}/channel"),
                        format!("emit references undeclared channel {:?}", e.channel),
                    ));
                }
                if e.payload.is_empty() {
                    return Err(problem(
                        "EMIT_EFFECT_INVALID",
                        format!("{epath}/payload"),
                        "emit payload must be non-empty",
                    ));
                }
                if e.headers.len() > 32 {
                    return Err(problem(
                        "EMIT_EFFECT_INVALID",
                        format!("{epath}/headers"),
                        "headers exceed 32-entry bound",
                    ));
                }
                let caller_key = self.caller_key.ok_or_else(|| {
                    problem("UMF_ACTION", "/key", "emit effects require a caller key")
                })?;
                let mut payload_map = Map::with_capacity(e.payload.len());
                for (k, v) in &e.payload {
                    payload_map.insert(
                        k.clone(),
                        resolve_input_expr(v, self.inputs, &format!("{epath}/payload/{k}"))?,
                    );
                }
                let msg_id = derive_emit_message_id(caller_key, self.emit_ordinal);
                let causation_id = derive_emit_causation_id(caller_key);
                self.emit_ordinal += 1;
                self.emit_messages.push((idx, msg_id.clone()));
                let row = BTreeMap::from([
                    ("message_id".to_owned(), json!(msg_id)),
                    ("causation_id".to_owned(), json!(causation_id)),
                    ("channel".to_owned(), json!(e.channel)),
                    ("payload".to_owned(), Json::Object(payload_map)),
                ]);
                self.statements.push(Statement::Insert(Insert {
                    into: OUTBOX_TABLE.to_owned(),
                    rows: vec![row],
                    on_conflict: OnConflict::Reject,
                }));
            }
            ir::ActionEffect::Select(e) => {
                self.require_object(&e.record, &format!("{epath}/record"))?;
                let indexed = indexed_fields_for_object(self.schema, &e.record).unwrap_or_default();
                if let Some(filter) = &e.spec.filter {
                    filter
                        .validate_structure(&format!("{epath}/where"))
                        .map_err(|err| tx_error(err, &format!("{epath}/where")))?;
                    if !e.spec.fields.is_empty() && !filter.has_top_level_indexed_access(&indexed) {
                        return Err(problem(
                            "SETS_INDEX_REQUIRED",
                            format!("{epath}/where"),
                            "select where must contain a top-level conjunctive eq, in, or contains term on a key or indexed field",
                        ));
                    }
                } else if !e.spec.fields.is_empty() {
                    return Err(problem(
                        "SETS_INDEX_REQUIRED",
                        &epath,
                        "row-returning select requires a where predicate with indexed access",
                    ));
                }
                let select = lower_select_spec(&e.record, &e.spec, Some(self.inputs), &epath)?;
                self.statements.push(Statement::Select(select));
            }
            ir::ActionEffect::Read(e) => {
                if e.version < 1 {
                    return Err(problem(
                        "READ_EFFECT_INVALID",
                        format!("{epath}/version"),
                        "read version must be >= 1",
                    ));
                }
                let mut params = BTreeMap::new();
                for (k, v) in &e.params {
                    params.insert(
                        k.clone(),
                        resolve_input_expr(v, self.inputs, &format!("{epath}/params/{k}"))?,
                    );
                }
                self.statements.push(Statement::Read(ReadCall {
                    name: normalize_read_name(&e.name),
                    version: e.version,
                    params,
                }));
            }
            ir::ActionEffect::Patch(e) => {
                let table_opt = self.require_object(&e.record, &format!("{epath}/record"))?;
                if e.key.is_some() == e.filter.is_some() {
                    return Err(problem(
                        "PATCH_EFFECT_INVALID",
                        &epath,
                        "patch effect must specify exactly one of key or where",
                    ));
                }
                if e.ops.is_empty() {
                    return Err(problem(
                        "PATCH_EFFECT_INVALID",
                        format!("{epath}/ops"),
                        "patch ops must be non-empty",
                    ));
                }
                if e.key.is_some() {
                    if e.limit.is_some() {
                        return Err(problem(
                            "PATCH_EFFECT_INVALID",
                            &epath,
                            "key-addressed patch effect must not carry limit",
                        ));
                    }
                    if e.on_limit != ir::OnLimit::Reject {
                        return Err(problem(
                            "PATCH_EFFECT_INVALID",
                            &epath,
                            "on_limit is only valid on where-addressed patch effects",
                        ));
                    }
                } else {
                    let lim = e.limit.ok_or_else(|| {
                        problem(
                            "PATCH_EFFECT_INVALID",
                            &epath,
                            "where-addressed patch effect requires limit",
                        )
                    })?;
                    if !(1..=1000).contains(&lim) {
                        return Err(problem(
                            "PATCH_EFFECT_INVALID",
                            &epath,
                            "limit must be between 1 and 1000",
                        ));
                    }
                }
                if let Some(exp) = &e.expect {
                    validate_typed_expect(
                        exp,
                        e.on_limit,
                        e.limit,
                        "PATCH_EFFECT_INVALID",
                        &epath,
                    )?;
                }

                let ops = e
                    .ops
                    .iter()
                    .enumerate()
                    .map(|(op_i, op)| {
                        lower_patch_op(op, self.inputs, &format!("{epath}/ops/{op_i}"))
                    })
                    .collect::<Result<Vec<_>>>()?;

                let on_limit = map_on_limit(e.on_limit);
                let step_by = if on_limit == OnLimit::Step {
                    self.step_statements.push(idx);
                    StepOrder::Key
                } else {
                    StepOrder::Id
                };
                let (keys, filter) = if let Some(k) = &e.key {
                    (
                        Some(vec![lower_key_arg(
                            self.schema,
                            &e.record,
                            k,
                            self.inputs,
                            &format!("{epath}/key"),
                        )?]),
                        None,
                    )
                } else {
                    let w = e.filter.as_ref().expect("key xor filter");
                    let indexed =
                        indexed_fields_for_object(self.schema, &e.record).unwrap_or_default();
                    validate_typed_where(w, &indexed, &format!("{epath}/where"))?;
                    let mut p = lower_action_pred(w, self.inputs, &format!("{epath}/where"))?;
                    if on_limit == OnLimit::Step
                        && let Some(table) = table_opt
                        && let Some(cur) = self.cursor.to_json(table)
                    {
                        let cur_pred =
                            key_cursor_predicate(&table.key, &cur, &format!("{epath}/cursor"))?;
                        p = Pred::And(vec![p, cur_pred]);
                    }
                    (None, Some(p))
                };
                let expect = e.expect.as_ref().map(lower_action_expect);
                self.statements.push(Statement::Update(Update {
                    target: e.record.clone(),
                    filter,
                    ids: None,
                    keys,
                    set: BTreeMap::new(),
                    body: Vec::new(),
                    patches: BTreeMap::from([(e.field.clone(), ops)]),
                    leased: LeasedPolicy::Skip,
                    limit: e.limit,
                    on_limit,
                    step_by,
                    expect,
                    override_merge: false,
                }));
            }
        }
        self.effect_ids.push(eff_id);
        Ok(())
    }
}

/// Per-invocation options of [`lower_action_doc_inner`].
#[derive(Clone, Copy)]
struct LowerOptions<'a> {
    durability: Option<Durability>,
    /// The typed leased policy of each effect, by index; empty for none.
    leased: &'a [Option<EffectLeased>],
}

fn lower_action_doc_inner(
    schema: &Schema,
    action: &ir::ActionDoc,
    caller_key: Option<&str>,
    issued_at: Option<&str>,
    inputs: &BTreeMap<String, Json>,
    cursor: CursorArg<'_>,
    options: LowerOptions<'_>,
) -> Result<ActionLowering> {
    let LowerOptions { durability, leased } = options;
    if let Some(ts) = issued_at {
        parse_issued_at_ms(ts, "/issued_at")?;
    } else if caller_key.is_some() {
        return Err(problem(
            "TX2_TIMESTAMP_INVALID",
            "/issued_at",
            "issued_at is required when caller key is provided",
        ));
    }

    let declared_channels: Option<BTreeSet<String>> = if action.channels.is_empty() {
        None
    } else {
        Some(action.declared_channels())
    };

    let mut ctx = LowerCtx {
        schema,
        declared_channels: declared_channels.as_ref(),
        caller_key,
        inputs,
        cursor,
        statements: Vec::with_capacity(action.effects.len()),
        effect_ids: Vec::with_capacity(action.effects.len()),
        emit_messages: Vec::new(),
        step_statements: Vec::new(),
        insert_keys: BTreeMap::new(),
        emit_ordinal: 0,
    };

    for (idx, eff) in action.effects.iter().enumerate() {
        ctx.lower_portable_effect(idx, eff, leased.get(idx).copied().flatten())?;
    }

    let program = Program {
        request_id: caller_key.map(str::to_owned),
        issued_at: issued_at.map(str::to_owned),
        durability,
        params: BTreeMap::new(),
        statements: ctx.statements,
    };

    Ok(ActionLowering {
        program,
        effect_ids: ctx.effect_ids,
        emit_messages: ctx.emit_messages,
        step_statements: ctx.step_statements,
        insert_keys: ctx.insert_keys,
    })
}

/// Lowers a typed [`ir::ActionDoc`] and [`ir::InvokeRequest`] directly into a
/// Fireweed [`Program`] and response-decoding metadata with zero UTF-16
/// `umf_core::Value` conversion on the hot path.
///
/// Supports all eight portable UMF effect kinds: `insert`, `set`, `delete`,
/// `assert`, `emit`, `select`, `read`, and `patch`.
pub fn lower_action_doc(
    schema: &Schema,
    action: &ir::ActionDoc,
    invoke: &ir::InvokeRequest,
) -> Result<ActionLowering> {
    let cursor = match invoke.cursor.as_deref() {
        Some(c) => CursorArg::Text(c),
        None => CursorArg::None,
    };
    lower_action_doc_inner(
        schema,
        action,
        invoke.key.as_deref(),
        invoke.issued_at.as_deref(),
        &invoke.inputs,
        cursor,
        LowerOptions {
            durability: None,
            leased: &[],
        },
    )
}

/// Convenience JSON wrapper around [`lower_action_doc`] accepting an action
/// JSON object and [`Invocation`].
pub fn lower_action(
    schema: &Schema,
    action: &Json,
    invocation: &Invocation<'_>,
) -> Result<ActionLowering> {
    refuse_queue_policy(action, "/action")?;
    let effects = action.get("effects").and_then(Json::as_array);
    let mut leased = Vec::new();
    for (i, effect) in effects.into_iter().flatten().enumerate() {
        leased.push(effect_leased(effect, &format!("/action/effects/{i}"))?);
    }
    let mut normalized = action.clone();
    if let Some(obj) = normalized.as_object_mut()
        && !obj.contains_key("id")
    {
        obj.insert("id".to_owned(), Json::String("action".to_owned()));
    }
    let doc: ir::ActionDoc = serde_json::from_value(normalized)
        .map_err(|e| problem("UMF_ACTION", "/action", e.to_string()))?;
    let inputs: BTreeMap<String, Json> = invocation
        .inputs
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let cursor = match invocation.cursor {
        Some(c) => CursorArg::Json(c),
        None => CursorArg::None,
    };
    lower_action_doc_inner(
        schema,
        &doc,
        Some(invocation.caller_key),
        Some(invocation.issued_at),
        &inputs,
        cursor,
        LowerOptions {
            durability: invocation.durability,
            leased: &leased,
        },
    )
}

// ------------------------------------------------ fireweed.actions extension

fn is_queue_policy(value: &Json) -> bool {
    value.get("kind").and_then(Json::as_str) == Some("queue_policy")
}

fn is_queue_policy_extension(key: &str, payload: &Json) -> bool {
    matches!(key, "queue_policy" | "leased")
        || is_queue_policy(payload)
        || ["queue_policy", "leased", "step_by"]
            .iter()
            .any(|member| payload.get(member).is_some())
}

fn misplaced_queue_policy(path: &str) -> Error {
    problem(
        "QUEUE_POLICY_INVALID",
        path,
        "a queue policy is accepted only in a set or delete effect's extensions.\"fireweed.actions\"",
    )
}

fn refuse_queue_policy(value: &Json, path: &str) -> Result<()> {
    let at = if is_queue_policy(value) {
        "/kind"
    } else if value.get("queue_policy").is_some() {
        "/queue_policy"
    } else if value
        .pointer("/extensions/fireweed.actions")
        .is_some_and(is_queue_policy)
    {
        "/extensions/fireweed.actions"
    } else {
        if value.get("leased").is_some() {
            return Err(misplaced_queue_policy(&format!("{path}/leased")));
        }
        if let Some(extensions) = value.get("extensions").and_then(Json::as_object)
            && let Some((key, _)) = extensions
                .iter()
                .find(|(key, payload)| is_queue_policy_extension(key, payload))
        {
            return Err(misplaced_queue_policy(&format!(
                "{path}/extensions/{}",
                pointer_escape(key)
            )));
        }
        return Ok(());
    };
    Err(problem(
        "QUEUE_POLICY_UNSUPPORTED",
        format!("{path}{at}"),
        "queue_policy is supported only on individual set or delete effects through \
         extensions.\"fireweed.actions\"",
    ))
}

/// The `leased` policy of one `set` or `delete` effect, read from the typed
/// `extensions."fireweed.actions"` payload
/// `{"kind": "queue_policy", "leased": ...}` on that effect (ADR-028 §3).
///
/// `set` accepts `skip`, `preserve` and `break`; `delete` accepts `skip` and
/// `any`, as API-008 does for `update` and `delete`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectLeased {
    Skip,
    Preserve,
    Break,
    Any,
}

impl EffectLeased {
    fn as_str(self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::Preserve => "preserve",
            Self::Break => "break",
            Self::Any => "any",
        }
    }
}

/// Reads the typed leased policy of one effect, and refuses every other
/// spelling of a policy so that none is dropped:
///
/// - `QUEUE_POLICY_UNSUPPORTED`: a `queue_policy` effect or member, or a
///   policy with `step_by` or with no `leased`.
/// - `QUEUE_POLICY_INVALID`: a bare `leased` member, `extensions.queue_policy`,
///   a `fireweed.actions` payload without `kind: queue_policy`, an unknown
///   payload member or extension key, a non-string or unknown `leased`, a
///   value the effect kind does not accept, or a policy on another kind.
fn effect_leased(effect: &Json, path: &str) -> Result<Option<EffectLeased>> {
    let unsupported = |at: &str| {
        problem(
            "QUEUE_POLICY_UNSUPPORTED",
            format!("{path}{at}"),
            "queue_policy is not lowered here: set leased on a set or delete effect through \
             extensions.\"fireweed.actions\"; step_by is not supported yet",
        )
    };
    let invalid =
        |at: &str, message: &str| problem("QUEUE_POLICY_INVALID", format!("{path}{at}"), message);
    let kind = effect.get("kind").and_then(Json::as_str);
    if kind == Some("queue_policy") {
        return Err(unsupported("/kind"));
    }
    if effect.get("queue_policy").is_some() {
        return Err(unsupported("/queue_policy"));
    }
    if effect.get("leased").is_some() {
        return Err(misplaced_queue_policy(&format!("{path}/leased")));
    }
    let Some(extensions) = effect.get("extensions").and_then(Json::as_object) else {
        return Ok(None);
    };
    for (key, payload) in extensions {
        if key != "fireweed.actions"
            && (key.starts_with("fireweed.act") || is_queue_policy_extension(key, payload))
        {
            return Err(misplaced_queue_policy(&format!(
                "{path}/extensions/{}",
                pointer_escape(key)
            )));
        }
    }
    let Some(payload) = extensions.get("fireweed.actions") else {
        return Ok(None);
    };
    let at = "/extensions/fireweed.actions";
    let Some(payload) = payload
        .as_object()
        .filter(|p| p.get("kind").and_then(Json::as_str) == Some("queue_policy"))
    else {
        return Err(invalid(
            at,
            "an effect's fireweed.actions payload must be an object with kind queue_policy",
        ));
    };
    if let Some(key) = payload
        .keys()
        .find(|k| !matches!(k.as_str(), "kind" | "leased" | "step_by"))
    {
        return Err(invalid(
            &format!("{at}/{key}"),
            "unknown queue_policy member; expected leased",
        ));
    }
    if payload.contains_key("step_by") {
        return Err(unsupported(&format!("{at}/step_by")));
    }
    let Some(value) = payload.get("leased") else {
        return Err(unsupported(at));
    };
    let accepted: &[(&str, EffectLeased)] = match kind {
        Some("set") => &[
            ("skip", EffectLeased::Skip),
            ("preserve", EffectLeased::Preserve),
            ("break", EffectLeased::Break),
        ],
        Some("delete") => &[("skip", EffectLeased::Skip), ("any", EffectLeased::Any)],
        _ => {
            return Err(invalid(
                at,
                "a leased policy applies to set and delete effects only",
            ));
        }
    };
    value
        .as_str()
        .and_then(|v| accepted.iter().find(|(name, _)| *name == v))
        .map(|(_, leased)| Some(*leased))
        .ok_or_else(|| {
            let names: Vec<&str> = accepted.iter().map(|(n, _)| *n).collect();
            problem(
                "QUEUE_POLICY_INVALID",
                format!("{path}{at}/leased"),
                format!(
                    "leased on a {} effect must be one of {names:?}",
                    kind.unwrap_or_default()
                ),
            )
        })
}

/// Maps an effect's leased policy to a `set` statement's; API-008's default
/// is `skip`.
fn update_leased(leased: Option<EffectLeased>, on_table: bool, path: &str) -> Result<LeasedPolicy> {
    if leased.is_some() && on_table {
        return Err(leased_on_table(path));
    }
    match leased {
        None | Some(EffectLeased::Skip) => Ok(LeasedPolicy::Skip),
        Some(EffectLeased::Preserve) => Ok(LeasedPolicy::Preserve),
        Some(EffectLeased::Break) => Ok(LeasedPolicy::Break),
        Some(EffectLeased::Any) => Err(problem(
            "QUEUE_POLICY_INVALID",
            format!("{path}/extensions/fireweed.actions/leased"),
            "leased any is not accepted on a set effect",
        )),
    }
}

/// Maps an effect's leased policy to a `delete` statement's. API-008's
/// default is `any`, but a portable delete that targets a queue must say so.
fn delete_leased(
    leased: Option<EffectLeased>,
    on_table: bool,
    path: &str,
) -> Result<DeleteLeasedPolicy> {
    if leased.is_some() && on_table {
        return Err(leased_on_table(path));
    }
    match leased {
        None if !on_table => Err(problem(
            "QUEUE_POLICY_REQUIRED",
            format!("{path}/extensions/fireweed.actions"),
            "a delete that targets a queue must state its leased policy (skip or any) in \
             extensions.\"fireweed.actions\"",
        )),
        None | Some(EffectLeased::Any) => Ok(DeleteLeasedPolicy::Any),
        Some(EffectLeased::Skip) => Ok(DeleteLeasedPolicy::Skip),
        Some(EffectLeased::Preserve | EffectLeased::Break) => Err(problem(
            "QUEUE_POLICY_INVALID",
            format!("{path}/extensions/fireweed.actions/leased"),
            "leased on a delete effect must be skip or any",
        )),
    }
}

fn leased_on_table(path: &str) -> Error {
    problem(
        "QUEUE_POLICY_INVALID",
        format!("{path}/extensions/fireweed.actions/leased"),
        "leased applies to queues only; this effect targets a table",
    )
}

/// One effect in a [`FireweedActionProgram`]: either a portable UMF
/// [`ir::ActionEffect`] or a Fireweed `fireweed.actions` queue/lease effect.
#[derive(Clone, Debug, PartialEq)]
pub enum FireweedEffect {
    Portable(ir::ActionEffect),
    /// A portable `set` or `delete` carrying the typed `leased` policy of the
    /// `fireweed.actions` extension on that effect.
    PortableLeased(ir::ActionEffect, EffectLeased),
    Claim(Claim),
    Settle(Settle),
    Renew(Renew),
    Pause(QueueRef),
    Resume(QueueRef),
}

impl FireweedEffect {
    /// Returns the effect's identifier (or a synthetic fallback for Fireweed
    /// queue statements that carry no explicit `id`).
    pub fn id(&self, index: usize) -> String {
        match self {
            Self::Portable(e) | Self::PortableLeased(e, _) if !e.id().is_empty() => {
                e.id().to_owned()
            }
            Self::Portable(_) | Self::PortableLeased(..) => format!("effect-{index}"),
            Self::Claim(c) => format!("claim-{}-{index}", c.from),
            Self::Settle(s) => format!("settle-{}-{index}", s.queue),
            Self::Renew(r) => format!("renew-{}-{index}", r.queue),
            Self::Pause(q) => format!("pause-{}-{index}", q.queue),
            Self::Resume(q) => format!("resume-{}-{index}", q.queue),
        }
    }

    /// Parses a [`FireweedEffect`] from JSON, dispatching `claim`, `settle`,
    /// `renew`, `pause`, and `resume` to Fireweed's typed DSL structs and all
    /// portable kinds to [`ir::ActionEffect`].
    pub fn from_json(value: &Json) -> Result<Self> {
        let leased = effect_leased(value, "")?;
        let obj = value
            .as_object()
            .ok_or_else(|| problem("UMF_ACTION", "", "effect must be a JSON object"))?;
        let kind = obj
            .get("kind")
            .and_then(Json::as_str)
            .ok_or_else(|| problem("UMF_ACTION", "/kind", "effect missing kind"))?;
        let mut stripped = obj.clone();
        stripped.remove("kind");
        stripped.remove("id");
        match kind {
            "claim" => {
                if let Some(q) = stripped.remove("queue") {
                    stripped.entry("from".to_owned()).or_insert(q);
                }
                let claim: Claim = serde_json::from_value(Json::Object(stripped))
                    .map_err(|e| problem("UMF_ACTION", "", e.to_string()))?;
                Ok(Self::Claim(claim))
            }
            "settle" => {
                let settle: Settle = serde_json::from_value(Json::Object(stripped))
                    .map_err(|e| problem("UMF_ACTION", "", e.to_string()))?;
                Ok(Self::Settle(settle))
            }
            "renew" => {
                let renew: Renew = serde_json::from_value(Json::Object(stripped))
                    .map_err(|e| problem("UMF_ACTION", "", e.to_string()))?;
                Ok(Self::Renew(renew))
            }
            "pause" => {
                let q: QueueRef = serde_json::from_value(Json::Object(stripped))
                    .map_err(|e| problem("UMF_ACTION", "", e.to_string()))?;
                Ok(Self::Pause(q))
            }
            "resume" => {
                let q: QueueRef = serde_json::from_value(Json::Object(stripped))
                    .map_err(|e| problem("UMF_ACTION", "", e.to_string()))?;
                Ok(Self::Resume(q))
            }
            _ => {
                let eff: ir::ActionEffect = serde_json::from_value(value.clone())
                    .map_err(|e| problem("UMF_ACTION", "", e.to_string()))?;
                Ok(match leased {
                    Some(leased) => Self::PortableLeased(eff, leased),
                    None => Self::Portable(eff),
                })
            }
        }
    }

    /// Serializes this [`FireweedEffect`] to a JSON value.
    pub fn to_json(&self) -> Json {
        let with_kind = |kind: &str, mut val: Json| {
            if let Some(obj) = val.as_object_mut() {
                obj.insert("kind".to_owned(), Json::String(kind.to_owned()));
            }
            val
        };
        match self {
            Self::Portable(e) => serde_json::to_value(e).expect("ActionEffect serializes"),
            Self::PortableLeased(e, leased) => {
                let mut val = serde_json::to_value(e).expect("ActionEffect serializes");
                if let Some(obj) = val.as_object_mut() {
                    obj.insert(
                        "extensions".to_owned(),
                        json!({"fireweed.actions": {
                            "kind": "queue_policy",
                            "leased": leased.as_str(),
                        }}),
                    );
                }
                val
            }
            Self::Claim(c) => {
                let mut val = serde_json::to_value(c).expect("Claim serializes");
                // The `fireweed.actions` schema requires `queue` (with
                // `additionalProperties: false`); `from` is fireweed-dsl's
                // internal field name and must never reach the wire.
                if let Some(obj) = val.as_object_mut()
                    && let Some(from) = obj.remove("from")
                {
                    obj.insert("queue".to_owned(), from);
                }
                with_kind("claim", val)
            }
            Self::Settle(s) => with_kind(
                "settle",
                serde_json::to_value(s).expect("Settle serializes"),
            ),
            Self::Renew(r) => {
                with_kind("renew", serde_json::to_value(r).expect("Renew serializes"))
            }
            Self::Pause(q) => with_kind(
                "pause",
                serde_json::to_value(q).expect("QueueRef serializes"),
            ),
            Self::Resume(q) => with_kind(
                "resume",
                serde_json::to_value(q).expect("QueueRef serializes"),
            ),
        }
    }
}

/// Unified UMF-native Fireweed action program (`fireweed.actions` `0.1.0`)
/// composing portable `umf.actions.*` effects with Fireweed queue/lease
/// operations and engine durability tiers in one transactional program.
#[derive(Clone, Debug, PartialEq)]
pub struct FireweedActionProgram {
    pub id: String,
    pub profiles: Vec<String>,
    pub durability: Option<Durability>,
    pub effects: Vec<FireweedEffect>,
}

impl FireweedActionProgram {
    /// Parses a [`FireweedActionProgram`] from JSON.
    pub fn from_json(value: &Json) -> Result<Self> {
        refuse_queue_policy(value, "")?;
        let obj = value
            .as_object()
            .ok_or_else(|| problem("UMF_ACTION", "", "program must be a JSON object"))?;
        let id = obj
            .get("id")
            .and_then(Json::as_str)
            .ok_or_else(|| problem("UMF_ACTION", "/id", "program missing string id"))?
            .to_owned();
        let profiles = match obj.get("profiles") {
            None => Vec::new(),
            Some(v) => serde_json::from_value(v.clone())
                .map_err(|e| problem("UMF_ACTION", "/profiles", e.to_string()))?,
        };
        let durability = match obj.get("durability") {
            None | Some(Json::Null) => None,
            Some(v) => Some(
                serde_json::from_value(v.clone())
                    .map_err(|e| problem("UMF_ACTION", "/durability", e.to_string()))?,
            ),
        };
        let raw_effects = obj
            .get("effects")
            .and_then(Json::as_array)
            .ok_or_else(|| problem("UMF_ACTION", "/effects", "program missing effects array"))?;
        let mut effects = Vec::with_capacity(raw_effects.len());
        for raw in raw_effects {
            effects.push(FireweedEffect::from_json(raw)?);
        }
        Ok(Self {
            id,
            profiles,
            durability,
            effects,
        })
    }

    /// Serializes this [`FireweedActionProgram`] to a JSON value.
    pub fn to_json(&self) -> Json {
        let mut obj = Map::new();
        obj.insert("id".to_owned(), Json::String(self.id.clone()));
        obj.insert("profiles".to_owned(), json!(self.profiles));
        if let Some(d) = self.durability {
            obj.insert(
                "durability".to_owned(),
                serde_json::to_value(d).expect("Durability serializes"),
            );
        }
        obj.insert(
            "effects".to_owned(),
            Json::Array(self.effects.iter().map(FireweedEffect::to_json).collect()),
        );
        Json::Object(obj)
    }
}

fn resolve_dsl_pred_inputs(
    pred: &Pred,
    inputs: &BTreeMap<String, Json>,
    path: &str,
) -> Result<Pred> {
    let val = serde_json::to_value(pred).expect("Pred serializes");
    let resolved = resolve_input_expr(&val, inputs, path)?;
    serde_json::from_value(resolved).map_err(|e| problem("UMF_ACTION_PRED", path, e.to_string()))
}

fn resolve_dsl_patch_inputs(
    patch: &Patch,
    inputs: &BTreeMap<String, Json>,
    path: &str,
) -> Result<Patch> {
    match patch {
        Patch::Set(p) => Ok(Patch::Set(PatchSet {
            set: p.set.clone(),
            value: resolve_input_expr(&p.value, inputs, &format!("{path}/value"))?,
        })),
        Patch::Remove(p) => Ok(Patch::Remove(p.clone())),
        Patch::Append(p) => Ok(Patch::Append(PatchAppend {
            append: p.append.clone(),
            value: resolve_input_expr(&p.value, inputs, &format!("{path}/value"))?,
            keep_last: p.keep_last,
        })),
        Patch::Replace(p) => Ok(Patch::Replace(PatchReplace {
            replace: resolve_input_expr(&p.replace, inputs, &format!("{path}/replace"))?,
        })),
    }
}

fn resolve_item_refs(
    items: &[ItemRef],
    inputs: &BTreeMap<String, Json>,
    path: &str,
) -> Result<Vec<ItemRef>> {
    let mut out = Vec::with_capacity(items.len());
    for (i, it) in items.iter().enumerate() {
        let ip = format!("{path}/{i}");
        let id = resolve_input_expr(&it.id, inputs, &format!("{ip}/id"))?;
        let token = resolve_input_expr(&it.token, inputs, &format!("{ip}/token"))?;
        let version = it
            .version
            .as_ref()
            .map(|v| resolve_input_expr(v, inputs, &format!("{ip}/version")))
            .transpose()?;
        let mut params = BTreeMap::new();
        for (k, v) in &it.params {
            params.insert(
                k.clone(),
                resolve_input_expr(v, inputs, &format!("{ip}/params/{k}"))?,
            );
        }
        out.push(ItemRef {
            id,
            token,
            version,
            params,
        });
    }
    Ok(out)
}

/// Lowers a unified [`FireweedActionProgram`] (`fireweed.actions` `0.1.0` +
/// portable `umf.actions.*` effects) and [`ir::InvokeRequest`] into a single
/// Fireweed [`Program`].
pub fn lower_fireweed_action(
    schema: &Schema,
    program: &FireweedActionProgram,
    invoke: &ir::InvokeRequest,
) -> Result<ActionLowering> {
    if let Some(ts) = invoke.issued_at.as_deref() {
        parse_issued_at_ms(ts, "/issued_at")?;
    } else if invoke.key.is_some() {
        return Err(problem(
            "TX2_TIMESTAMP_INVALID",
            "/issued_at",
            "issued_at is required when caller key is provided",
        ));
    }

    let cursor = match invoke.cursor.as_deref() {
        Some(c) => CursorArg::Text(c),
        None => CursorArg::None,
    };

    let mut ctx = LowerCtx {
        schema,
        declared_channels: None,
        caller_key: invoke.key.as_deref(),
        inputs: &invoke.inputs,
        cursor,
        statements: Vec::with_capacity(program.effects.len()),
        effect_ids: Vec::with_capacity(program.effects.len()),
        emit_messages: Vec::new(),
        step_statements: Vec::new(),
        insert_keys: BTreeMap::new(),
        emit_ordinal: 0,
    };

    for (idx, eff) in program.effects.iter().enumerate() {
        let epath = format!("/effects/{idx}");
        match eff {
            FireweedEffect::Portable(portable) => {
                ctx.lower_portable_effect(idx, portable, None)?;
            }
            FireweedEffect::PortableLeased(portable, leased) => {
                ctx.lower_portable_effect(idx, portable, Some(*leased))?;
            }
            FireweedEffect::Claim(c) => {
                let filter = c
                    .filter
                    .as_ref()
                    .map(|p| resolve_dsl_pred_inputs(p, &invoke.inputs, &format!("{epath}/where")))
                    .transpose()?;
                let eligible_at = c
                    .eligible_at
                    .as_ref()
                    .map(|v| resolve_input_expr(v, &invoke.inputs, &format!("{epath}/eligible_at")))
                    .transpose()?;
                ctx.statements.push(Statement::Claim(Claim {
                    from: c.from.clone(),
                    limit: c.limit,
                    lease: c.lease,
                    worker: c.worker.clone(),
                    filter,
                    eligible_at,
                }));
                ctx.effect_ids.push(eff.id(idx));
            }
            FireweedEffect::Settle(s) => {
                let items = resolve_item_refs(&s.items, &invoke.inputs, &format!("{epath}/items"))?;
                let mut set = BTreeMap::new();
                for (k, v) in &s.set {
                    set.insert(
                        k.clone(),
                        resolve_input_expr(v, &invoke.inputs, &format!("{epath}/set/{k}"))?,
                    );
                }
                let body = s
                    .body
                    .iter()
                    .enumerate()
                    .map(|(pi, p)| {
                        resolve_dsl_patch_inputs(p, &invoke.inputs, &format!("{epath}/body/{pi}"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                ctx.statements.push(Statement::Settle(Settle {
                    queue: s.queue.clone(),
                    outcome: s.outcome,
                    items,
                    after: s.after,
                    set,
                    body,
                    require_all: s.require_all,
                }));
                ctx.effect_ids.push(eff.id(idx));
            }
            FireweedEffect::Renew(r) => {
                let items = resolve_item_refs(&r.items, &invoke.inputs, &format!("{epath}/items"))?;
                let mut set = BTreeMap::new();
                for (k, v) in &r.set {
                    set.insert(
                        k.clone(),
                        resolve_input_expr(v, &invoke.inputs, &format!("{epath}/set/{k}"))?,
                    );
                }
                let body = r
                    .body
                    .iter()
                    .enumerate()
                    .map(|(pi, p)| {
                        resolve_dsl_patch_inputs(p, &invoke.inputs, &format!("{epath}/body/{pi}"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                ctx.statements.push(Statement::Renew(Renew {
                    queue: r.queue.clone(),
                    items,
                    lease: r.lease,
                    set,
                    body,
                    require_all: r.require_all,
                }));
                ctx.effect_ids.push(eff.id(idx));
            }
            FireweedEffect::Pause(q) => {
                ctx.statements.push(Statement::Pause(q.clone()));
                ctx.effect_ids.push(eff.id(idx));
            }
            FireweedEffect::Resume(q) => {
                ctx.statements.push(Statement::Resume(q.clone()));
                ctx.effect_ids.push(eff.id(idx));
            }
        }
    }

    let dsl_program = Program {
        request_id: invoke.key.clone(),
        issued_at: invoke.issued_at.clone(),
        durability: program.durability,
        params: BTreeMap::new(),
        statements: ctx.statements,
    };

    Ok(ActionLowering {
        program: dsl_program,
        effect_ids: ctx.effect_ids,
        emit_messages: ctx.emit_messages,
        step_statements: ctx.step_statements,
        insert_keys: ctx.insert_keys,
    })
}

// --------------------------------------------------------------- decoding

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
        results: Vec<Json>,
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
            let emit_by_stmt: BTreeMap<usize, &str> = lowering
                .emit_messages
                .iter()
                .map(|(i, id)| (*i, id.as_str()))
                .collect();
            let step_set: BTreeSet<usize> = lowering.step_statements.iter().copied().collect();

            let mut steps = Vec::with_capacity(lowering.step_statements.len());
            let mut results = Vec::with_capacity(lowering.program.statements.len());

            for stmt_idx in 0..lowering.program.statements.len() {
                let effect_id = lowering
                    .effect_ids
                    .get(stmt_idx)
                    .cloned()
                    .unwrap_or_else(|| format!("effect-{stmt_idx}"));

                if let Some(&msg_id) = emit_by_stmt.get(&stmt_idx) {
                    results.push(json!({
                        "effect": effect_id,
                        "message_id": msg_id,
                    }));
                    continue;
                }

                let decoded = response
                    .statement_result(&lowering.program, stmt_idx)
                    .map_err(|e| {
                        problem(
                            "UMF_ACTION_RESULT",
                            format!("/results/{stmt_idx}"),
                            e.to_string(),
                        )
                    })?;

                match decoded {
                    StatementResult::Insert(items) => {
                        let row_keys = lowering.insert_keys.get(&stmt_idx);
                        let statuses: Vec<Json> = items
                            .iter()
                            .enumerate()
                            .map(|(i, it)| {
                                let mut obj = Map::new();
                                if let Some(k) = row_keys.and_then(|ks| ks.get(i)) {
                                    obj.insert("key".to_owned(), k.clone());
                                } else if let Some(k) = &it.key {
                                    obj.insert("key".to_owned(), Json::String(k.clone()));
                                } else {
                                    obj.insert("id".to_owned(), json!(it.id));
                                }
                                let status = match it.status {
                                    InsertStatus::Inserted => "inserted",
                                    InsertStatus::Exists => "exists",
                                    InsertStatus::Updated => "updated",
                                };
                                obj.insert("status".to_owned(), Json::String(status.to_owned()));
                                Json::Object(obj)
                            })
                            .collect();
                        results.push(json!({
                            "effect": effect_id,
                            "statuses": statuses,
                        }));
                    }
                    StatementResult::Affected(a) => {
                        if step_set.contains(&stmt_idx) {
                            steps.push(StepOutcome {
                                effect: effect_id.clone(),
                                index: stmt_idx,
                                matched: a.matched,
                                more: a.more.unwrap_or(false),
                                last: a.last_key.clone(),
                            });
                        }
                        let mut obj = Map::new();
                        obj.insert("effect".to_owned(), Json::String(effect_id));
                        obj.insert("matched".to_owned(), json!(a.matched));
                        if let Some(met) = a.met {
                            obj.insert("met".to_owned(), json!(met));
                        }
                        if let Some(more) = a.more {
                            obj.insert("more".to_owned(), json!(more));
                        }
                        if let Some(last) = a.last_key {
                            obj.insert("last".to_owned(), last);
                        } else if let Some(last) = a.last {
                            obj.insert("last".to_owned(), json!(last));
                        }
                        results.push(Json::Object(obj));
                    }
                    StatementResult::Rows(rows) => {
                        results.push(json!({
                            "effect": effect_id,
                            "rows": rows,
                        }));
                    }
                    StatementResult::Claim(_) | StatementResult::LeaseItems(_) => {
                        let raw = response
                            .results
                            .get(stmt_idx)
                            .cloned()
                            .unwrap_or(Json::Array(Vec::new()));
                        results.push(json!({
                            "effect": effect_id,
                            "items": raw,
                        }));
                    }
                    StatementResult::Empty => {
                        results.push(json!({ "effect": effect_id }));
                    }
                }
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
                results,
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
