//! Fireweed's data-plane DSL (API-008).
//!
//! A [`Schema`] declares a space's queues, tables and reads. A [`Program`]
//! is a list of [`Statement`]s run as one transaction. Both are read from
//! YAML or JSON. [`check::resolve`] checks a program against a schema and
//! returns the resolved statements an executor lowers to SQL.
//!
//! [`Engine`] is what every executor offers its callers; [`exec`] holds what
//! API-008 defines once for every executor.

#![forbid(unsafe_code)]

pub mod check;
mod doc;
pub mod exec;

use std::future::Future;

pub use doc::*;

/// Errors that change nothing and are not recorded (API-008 §Transactions).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The document doesn't parse, or the program doesn't check against the schema.
    Invalid(String),
    SpaceNotFound,
    /// `apply_schema` with an expected version that isn't the stored one.
    SchemaConflict {
        current: Option<i64>,
    },
    /// A request id reused with a different program.
    RequestIdConflict,
    /// The request was issued before the space's horizon: its record may be
    /// gone, so it is refused rather than run twice (ADR-027 D61).
    RequestExpired,
    /// A guarded program kept failing to serialize.
    Contention,
    /// This process doesn't hold the space: another owner does, or a later
    /// one fenced it. The caller rechecks placement (ADR-027 §10).
    NotOwner,
    /// The backend can't take writes now (its log is behind); the caller
    /// retries after `after_ms`.
    RetryLater {
        after_ms: u64,
    },
    /// A database error.
    Unavailable(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Invalid(m) => write!(f, "invalid: {m}"),
            Error::SpaceNotFound => write!(f, "space not found"),
            Error::SchemaConflict { current } => {
                write!(f, "schema conflict (current version {current:?})")
            }
            Error::RequestIdConflict => write!(f, "request id reused with a different program"),
            Error::RequestExpired => write!(f, "request expired"),
            Error::Contention => write!(f, "contention"),
            Error::NotOwner => write!(f, "not owner: this process does not hold the space"),
            Error::RetryLater { after_ms } => write!(f, "retry later: after {after_ms} ms"),
            Error::Unavailable(m) => write!(f, "unavailable: {m}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

/// A connection to an executor: the four operations every backend offers
/// (API-008, ADR-027 D39). Spaces are named by tenant and space id.
/// Maintenance (sweeps, shipping, ownership) belongs to each executor
/// (ADR-027 §12).
pub trait Engine {
    /// Creates a space, or changes its schema (API-008 §Changing a schema).
    /// `expected` is the version the caller expects to replace: `None` for
    /// a new space.
    fn apply_schema(
        &mut self,
        tenant: &str,
        space: &str,
        schema: &Schema,
        expected: Option<i64>,
    ) -> impl Future<Output = Result<Applied>> + Send;

    /// The stored schema of a space, if it exists.
    fn get_schema(
        &mut self,
        tenant: &str,
        space: &str,
    ) -> impl Future<Output = Result<Option<Schema>>> + Send;

    /// Runs a program as one transaction (API-008 §Transactions).
    fn execute(
        &mut self,
        tenant: &str,
        space: &str,
        program: &Program,
    ) -> impl Future<Output = Result<Response>> + Send;

    /// Runs independent programs in one space as one transaction with one
    /// commit (API-008 §Batches): each gets its own result, in order.
    fn execute_batch(
        &mut self,
        tenant: &str,
        space: &str,
        programs: &[Program],
    ) -> impl Future<Output = Result<Vec<Result<Response>>>> + Send;
}

/// What one sweep pass changed (API-008 §Time).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Swept {
    /// Leased items whose leases expired, written back as pending or failed.
    pub expired_leases: u64,
    /// Finished items, expired table rows and request records deleted.
    pub deleted: u64,
}

pub(crate) fn invalid<T>(msg: impl Into<String>) -> Result<T> {
    Err(Error::Invalid(msg.into()))
}

/// Reads a YAML or JSON document (JSON is YAML). The YAML is read into JSON
/// first, so a statement or predicate is a single-key map in both.
pub fn from_yaml<T: serde::de::DeserializeOwned>(text: &str) -> Result<T> {
    let v: serde_json::Value =
        serde_norway::from_str(text).map_err(|e| Error::Invalid(e.to_string()))?;
    serde_json::from_value(v).map_err(|e| Error::Invalid(e.to_string()))
}
