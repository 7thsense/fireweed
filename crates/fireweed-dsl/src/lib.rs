//! Fireweed's data-plane DSL (API-008).
//!
//! A [`Schema`] declares a space's queues, tables and reads. A [`Program`]
//! is a list of [`Statement`]s run as one transaction. Both are read from
//! YAML or JSON. [`check::resolve`] checks a program against a schema and
//! returns the resolved statements an executor lowers to SQL. [`Executor`]
//! is the interface every backend implements, so a consumer can run against
//! PostgreSQL or Turso without depending on either.

#![forbid(unsafe_code)]

pub mod check;
mod doc;
mod executor;

pub use doc::*;
pub use executor::{BoxFuture, Executor, Swept};

/// Errors that change nothing and are not recorded (API-008 §Transactions).
#[derive(Clone, Debug, PartialEq, Eq)]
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
            Error::Unavailable(m) => write!(f, "unavailable: {m}"),
        }
    }
}

impl std::error::Error for Error {}

/// Fixed prefixes of [`Error::Unavailable`] messages for ownership and
/// backpressure, the same on every backend (API-008 §Executors). Only the
/// local executor produces them today.
pub mod unavailable {
    /// A later owner holds the space (the epoch fence).
    pub const SUPERSEDED: &str = "instance superseded";
    /// Another engine holds the space's files.
    pub const BUSY: &str = "space busy";
    /// Shipping to object storage is behind; writes wait.
    pub const RATE_LIMITED: &str = "rate limited";
}

impl Error {
    fn unavailable_with(&self, prefix: &str) -> bool {
        matches!(self, Error::Unavailable(m) if m.starts_with(prefix))
    }

    /// The space moved to a later owner: this process must stop serving it
    /// and leave it to the new owner.
    pub fn is_superseded(&self) -> bool {
        self.unavailable_with(unavailable::SUPERSEDED)
    }

    /// Another engine holds the space's files.
    pub fn is_busy(&self) -> bool {
        self.unavailable_with(unavailable::BUSY)
    }

    /// The backend is behind; send again after a pause.
    pub fn is_rate_limited(&self) -> bool {
        self.unavailable_with(unavailable::RATE_LIMITED)
    }

    /// Whether sending the same program again, with the same request id and
    /// `issued_at`, may succeed: contention, and any unavailability except a
    /// superseded space. A replay never runs a committed program twice.
    pub fn is_retryable(&self) -> bool {
        match self {
            Error::Contention => true,
            Error::Unavailable(_) => !self.is_superseded(),
            _ => false,
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_classify_the_same_on_every_backend() {
        let superseded = Error::Unavailable(format!("{}: x", unavailable::SUPERSEDED));
        let limited = Error::Unavailable(format!("{}: x", unavailable::RATE_LIMITED));
        let busy = Error::Unavailable(format!("{}: x", unavailable::BUSY));
        let db = Error::Unavailable("08006: connection failure".into());
        assert!(superseded.is_superseded() && !superseded.is_retryable());
        assert!(limited.is_rate_limited() && limited.is_retryable());
        assert!(busy.is_busy() && busy.is_retryable());
        assert!(db.is_retryable() && !db.is_superseded());
        assert!(Error::Contention.is_retryable());
        for e in [
            Error::Invalid("x".into()),
            Error::SpaceNotFound,
            Error::SchemaConflict { current: None },
            Error::RequestIdConflict,
            Error::RequestExpired,
        ] {
            assert!(!e.is_retryable(), "{e}");
        }
    }
}
