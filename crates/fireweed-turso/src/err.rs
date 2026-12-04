//! The engine's own failures, and how they reach a caller of the DSL
//! functions: a space this engine doesn't hold is `NotOwner`, and shipping
//! that is behind is `RetryLater`.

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
    /// This engine wasn't granted the space, or its grant ended.
    NotGranted,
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

impl From<DataPlaneError> for Error {
    fn from(e: DataPlaneError) -> Error {
        match e {
            DataPlaneError::Unavailable(m) => Error::Unavailable(m),
            DataPlaneError::Internal(m) => Error::Unavailable(format!("internal: {m}")),
            DataPlaneError::InstanceSuperseded
            | DataPlaneError::SpaceBusy
            | DataPlaneError::NotGranted => Error::NotOwner,
            DataPlaneError::RateLimited { retry_after_ms } => Error::RetryLater {
                after_ms: retry_after_ms.unwrap_or(10),
            },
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
