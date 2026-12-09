//! Transactional action qualification for `umf.actions.tx/2` (CONTRACT-911),
//! `umf.actions.sets/1` (CONTRACT-912), and `umf.actions.emit/1` (CONTRACT-913)
//! (API-010).
//!
//! Fireweed's executors (`fireweed-postgres` and `fireweed-turso`) evaluate
//! guards in-database inside one transaction, enforce a 5-minute future-skew
//! bound and a persisted monotonic receipt horizon, support bounded `where`
//! updates with `on_limit: step`, and stage transactional emissions atomically
//! with business writes.
//!
//! This module declares each executor's [`ExecutorCapabilities`] and exposes
//! UMF's portable admission and `sets/1` validators through `fireweed-umf`'s
//! [`Result`] type.

use std::collections::BTreeSet;

use fireweed_dsl::Schema;
use serde_json::Value as Json;
pub use umf_codegen::actions::tx_v2::{
    ActionRequirements, CallerKeyPolicy, EvaluationMode, ExecutorCapabilities, IsolationLevel,
    PredicateProtection, check_horizon, derive_emit_causation_id, derive_emit_message_id,
    parse_utc_rfc3339_ms,
};

use crate::{Error, Problem, Result, to_umf};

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

/// Returns the set of indexed field names for a Fireweed table in `schema`,
/// matching API-008 §Index rule: system `id`, the leading `key` field, and
/// every declared field with `index: true`.
pub fn indexed_fields_for_table(schema: &Schema, table: &str) -> Option<BTreeSet<String>> {
    let decl = schema.tables.get(table)?;
    let mut fields = BTreeSet::new();
    fields.insert("id".to_owned());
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
