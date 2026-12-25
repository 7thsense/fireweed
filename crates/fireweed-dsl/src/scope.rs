//! One transaction that the caller opens and commits (API-008 §Scopes).

use std::any::Any;
use std::time::Duration;

use serde_json::Value;

use crate::{BoxFuture, Durability, Program, Response, Result};

/// What an executor lets a caller do in one transaction (API-008 §Scopes): nothing, run
/// programs, or run programs and the host's own SQL.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ScopeSupport {
    #[default]
    None,
    Programs,
    HostSql,
}

/// How long a scope may wait, from 1 ms to 24 hours each. The defaults are 2 s for a lock, 5 s
/// for a statement and 5 s idle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScopeLimits {
    /// For a lock that another transaction holds, and for the first scope with the same number.
    pub lock_wait: Duration,
    /// For one statement.
    pub statement: Duration,
    /// Between two calls. A scope that is idle for longer is rolled back.
    pub idle: Duration,
}

impl Default for ScopeLimits {
    fn default() -> Self {
        Self {
            lock_wait: Duration::from_secs(2),
            statement: Duration::from_secs(5),
            idle: Duration::from_secs(5),
        }
    }
}

/// How to open a scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeOptions {
    /// The number of this transaction. Programs and scopes of a space share one set of numbers.
    pub request_id: String,
    /// When the caller made the number, RFC 3339. Send it unchanged when opening again.
    pub issued_at: String,
    /// The caller's digest of what the scope is going to do.
    pub digest: String,
    pub limits: ScopeLimits,
    pub durability: Durability,
}

impl ScopeOptions {
    /// The default limits, and a `durable` commit.
    pub fn new(
        request_id: impl Into<String>,
        issued_at: impl Into<String>,
        digest: impl Into<String>,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            issued_at: issued_at.into(),
            digest: digest.into(),
            limits: ScopeLimits::default(),
            durability: Durability::Durable,
        }
    }
}

/// What opening a scope found: nothing under this number, so do the work and commit, or the
/// answer that a scope with this number and digest stored, so there is nothing left to do.
pub enum Opened {
    Fresh(Box<dyn Scope>),
    Stored {
        answer: Value,
        durability: Durability,
    },
}

impl std::fmt::Debug for Opened {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Opened::Fresh(_) => f.write_str("Fresh"),
            Opened::Stored { answer, durability } => f
                .debug_struct("Stored")
                .field("answer", answer)
                .field("durability", durability)
                .finish(),
        }
    }
}

/// An open transaction in one space. The first error or rejection ends it, and a scope that ends
/// without a [`commit`](Scope::commit) stores nothing. Dropping a scope, or an `execute` part
/// way, rolls it back.
///
/// `commit` stores the work together with the caller's answer and returns the durability reached.
/// Dropping a `commit` part way does not take it back: the work may be stored, now or a little
/// later. After such a drop, and after `unavailable` or `not_owner` from `commit`, the outcome is
/// unknown: open the scope again with the same options, the same `request_id` and `digest` above
/// all. That answers [`Opened::Stored`] if the work was stored and [`Opened::Fresh`] if it was
/// not. After any other error nothing is stored.
pub trait Scope: Any + Send {
    fn execute<'a>(&'a mut self, program: &'a Program) -> BoxFuture<'a, Result<Response>>;

    fn commit(self: Box<Self>, answer: Value) -> BoxFuture<'static, Result<Durability>>;

    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
}
