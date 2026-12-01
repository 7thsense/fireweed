//! The engine's own failures, and how they reach a caller of the DSL
//! functions. API-008's errors have no variants for ownership or shipping,
//! so those arrive as `unavailable` with a fixed prefix, which
//! [`Error::is_superseded`], [`Error::is_busy`] and
//! [`Error::is_rate_limited`] recognise on any backend.

use fireweed_dsl::Error;

pub type DurabilityLevel = fireweed_dsl::Durability;

pub type DpResult<T> = Result<T, DataPlaneError>;

/// A space: its tenant and space id.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SpaceKey {
    pub tenant: String,
    pub space: String,
}

impl SpaceKey {
    pub fn new(tenant: &str, space: &str) -> Self {
        Self {
            tenant: tenant.into(),
            space: space.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataPlaneError {
    Unavailable(String),
    Internal(String),
    /// A later owner holds the space (the fence).
    InstanceSuperseded,
    /// Another engine holds the space's files.
    SpaceBusy,
    /// Shipping is behind; writes wait.
    RateLimited {
        retry_after_ms: Option<u64>,
    },
    /// A `durable` wait ran out; the commit reached `reached`.
    DurabilityPending {
        reached: DurabilityLevel,
    },
    SpaceNotFound,
    Dsl(Error),
}

pub use fireweed_dsl::unavailable::{BUSY, RATE_LIMITED, SUPERSEDED};

impl From<DataPlaneError> for Error {
    fn from(e: DataPlaneError) -> Error {
        match e {
            DataPlaneError::Unavailable(m) => Error::Unavailable(m),
            DataPlaneError::Internal(m) => Error::Unavailable(format!("internal: {m}")),
            DataPlaneError::InstanceSuperseded => {
                Error::Unavailable(format!("{SUPERSEDED}: a later owner holds this space"))
            }
            DataPlaneError::SpaceBusy => {
                Error::Unavailable(format!("{BUSY}: another engine holds this space's files"))
            }
            DataPlaneError::RateLimited { retry_after_ms } => Error::Unavailable(format!(
                "{RATE_LIMITED}: shipping is behind; retry after {} ms",
                retry_after_ms.unwrap_or(10)
            )),
            DataPlaneError::DurabilityPending { reached } => {
                Error::Unavailable(format!("durability pending (reached {reached:?})"))
            }
            DataPlaneError::SpaceNotFound => Error::SpaceNotFound,
            DataPlaneError::Dsl(e) => e,
        }
    }
}

impl From<Error> for DataPlaneError {
    fn from(e: Error) -> Self {
        DataPlaneError::Dsl(e)
    }
}

/// The space moved to a later owner; this engine must stop serving it.
/// Same as [`Error::is_superseded`].
pub fn is_superseded(e: &Error) -> bool {
    e.is_superseded()
}

/// Another engine holds the space's files. Same as [`Error::is_busy`].
pub fn is_busy(e: &Error) -> bool {
    e.is_busy()
}

/// Shipping is behind; the caller retries later. Same as
/// [`Error::is_rate_limited`].
pub fn is_rate_limited(e: &Error) -> bool {
    e.is_rate_limited()
}
