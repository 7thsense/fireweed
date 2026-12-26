//! Fireweed's data-plane DSL (API-008).

#![forbid(unsafe_code)]

pub mod check;
mod doc;
pub mod exec;
mod executor;
pub mod retire;
mod scope;
pub mod time;

pub use doc::*;
pub use executor::{BoxFuture, Executor, QueueAddress, Retired, SpaceAddress, Swept};
pub use scope::{Opened, Scope, ScopeLimits, ScopeOptions, ScopeSupport};

/// Errors that change nothing and are not recorded (API-008 §Transactions).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The document doesn't parse, or the program doesn't check against the schema.
    Invalid(String),
    UnservableOrder(String),
    NoRevision(String),
    SpaceNotFound,
    SpaceLimitReached {
        limit: u32,
    },
    /// `apply_schema` with an expected version that isn't the stored one.
    SchemaConflict {
        current: Option<i64>,
    },
    /// A request id reused with a different program.
    RequestIdConflict,
    /// Refused rather than run twice: its record may be gone (ADR-027 D61).
    RequestExpired,
    UnknownRetireType(String),
    Unfinished {
        queue: String,
    },
    /// A guarded program kept failing to serialize.
    Contention,
    /// Recheck placement: another owner holds the space (ADR-027 §10).
    NotOwner,
    RetryLater {
        after_ms: u64,
    },
    CatalogOutdated {
        installed: i64,
        needed: i64,
    },
    PermissionDenied(String),
    Unavailable(String),
    Busy,
    NotInScope(String),
    ScopeEnded,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Invalid(m) => write!(f, "invalid: {m}"),
            Error::UnservableOrder(m) => write!(f, "unservable order: {m}"),
            Error::NoRevision(m) => write!(f, "no revision: {m}"),
            Error::SpaceNotFound => write!(f, "space not found"),
            Error::SpaceLimitReached { limit } => {
                write!(
                    f,
                    "space limit reached: the store holds {limit} or more spaces"
                )
            }
            Error::SchemaConflict { current } => {
                write!(f, "schema conflict (current version {current:?})")
            }
            Error::RequestIdConflict => write!(f, "request id reused with a different program"),
            Error::RequestExpired => write!(f, "request expired"),
            Error::UnknownRetireType(t) => write!(f, "unknown retire type {t:?}"),
            Error::Unfinished { queue } => {
                write!(f, "unfinished: queue {queue} has pending or leased items")
            }
            Error::Contention => write!(f, "contention"),
            Error::NotOwner => write!(f, "not owner: this process does not hold the space"),
            Error::RetryLater { after_ms } => write!(f, "retry later: after {after_ms} ms"),
            Error::CatalogOutdated { installed, needed } => write!(
                f,
                "catalog outdated: the database has catalog revision {installed} and this build \
                 needs {needed}; run upgrade_revision (fireweed::upgrade_postgres_revision) as \
                 the role that owns the fireweed schema"
            ),
            Error::PermissionDenied(m) => write!(f, "permission denied: {m}"),
            Error::Unavailable(m) => write!(f, "unavailable: {m}"),
            Error::Busy => write!(
                f,
                "busy: another transaction held on for longer than the limit"
            ),
            Error::NotInScope(m) => write!(f, "not in a scope: {m}"),
            Error::ScopeEnded => write!(f, "the scope has ended"),
        }
    }
}

impl std::error::Error for Error {}

impl Error {
    /// The stable code API-008 lists for this error. Match on it, not on the `Display` text.
    pub fn code(&self) -> &'static str {
        match self {
            Error::Invalid(_) => "invalid",
            Error::UnservableOrder(_) => "unservable_order",
            Error::NoRevision(_) => "no_revision",
            Error::SpaceNotFound => "space_not_found",
            Error::SpaceLimitReached { .. } => "space_limit_reached",
            Error::SchemaConflict { .. } => "schema_conflict",
            Error::RequestIdConflict => "request_id_conflict",
            Error::RequestExpired => "request_expired",
            Error::UnknownRetireType(_) => "unknown_retire_type",
            Error::Unfinished { .. } => "unfinished",
            Error::Contention => "contention",
            Error::NotOwner => "not_owner",
            Error::RetryLater { .. } => "retry_later",
            Error::CatalogOutdated { .. } => "catalog_outdated",
            Error::PermissionDenied(_) => "permission_denied",
            Error::Unavailable(_) => "unavailable",
            Error::Busy => "busy",
            Error::NotInScope(_) => "not_in_scope",
            Error::ScopeEnded => "scope_ended",
        }
    }

    pub fn is_superseded(&self) -> bool {
        matches!(self, Error::NotOwner)
    }

    /// Another process holds the space. False for [`Error::Busy`]: there the space is served here,
    /// and trying again is enough.
    pub fn is_busy(&self) -> bool {
        matches!(self, Error::NotOwner)
    }

    pub fn is_rate_limited(&self) -> bool {
        matches!(self, Error::RetryLater { .. })
    }

    /// Whether resending the same program may succeed; a replay never runs a committed program twice.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Error::Contention | Error::RetryLater { .. } | Error::Unavailable(_) | Error::Busy
        )
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn invalid<T>(msg: impl Into<String>) -> Result<T> {
    Err(Error::Invalid(msg.into()))
}

/// Reads a YAML or JSON document; a statement or predicate is a single-key map in both.
pub fn from_yaml<T: serde::de::DeserializeOwned>(text: &str) -> Result<T> {
    let v: serde_json::Value =
        serde_norway::from_str(text).map_err(|e| Error::Invalid(e.to_string()))?;
    serde_json::from_value(v).map_err(|e| Error::Invalid(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_error_has_its_documented_code() {
        for (e, code) in [
            (Error::Invalid("x".into()), "invalid"),
            (Error::UnservableOrder("x".into()), "unservable_order"),
            (Error::NoRevision("x".into()), "no_revision"),
            (Error::SpaceNotFound, "space_not_found"),
            (
                Error::SpaceLimitReached { limit: 512 },
                "space_limit_reached",
            ),
            (Error::SchemaConflict { current: None }, "schema_conflict"),
            (Error::RequestIdConflict, "request_id_conflict"),
            (Error::RequestExpired, "request_expired"),
            (Error::Contention, "contention"),
            (Error::NotOwner, "not_owner"),
            (Error::RetryLater { after_ms: 50 }, "retry_later"),
            (
                Error::CatalogOutdated {
                    installed: 2,
                    needed: 4,
                },
                "catalog_outdated",
            ),
            (Error::PermissionDenied("x".into()), "permission_denied"),
            (Error::Unavailable("x".into()), "unavailable"),
        ] {
            assert_eq!(e.code(), code);
        }
        assert!(!Error::SpaceLimitReached { limit: 512 }.is_retryable());
    }

    #[test]
    fn errors_classify_the_same_on_every_backend() {
        let limited = Error::RetryLater { after_ms: 50 };
        let db = Error::Unavailable("08006: connection failure".into());
        assert!(Error::NotOwner.is_superseded() && Error::NotOwner.is_busy());
        assert!(!Error::NotOwner.is_retryable());
        assert!(limited.is_rate_limited() && limited.is_retryable());
        assert!(db.is_retryable() && !db.is_superseded() && !db.is_rate_limited());
        assert!(Error::Contention.is_retryable());
        for e in [
            Error::Invalid("x".into()),
            Error::UnservableOrder("x".into()),
            Error::SpaceNotFound,
            Error::SchemaConflict { current: None },
            Error::RequestIdConflict,
            Error::RequestExpired,
        ] {
            assert!(!e.is_retryable(), "{e}");
        }
    }
}
