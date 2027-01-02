//! The executor interface every backend implements (API-008 §Executors).

use std::future::Future;
use std::pin::Pin;

use serde_json::Value;

use crate::{
    Applied, Error, Opened, Program, Response, Result, Schema, ScopeOptions, ScopeSupport,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Swept {
    pub expired_leases: u64,
    pub deleted: u64,
}

/// What one call of [`Executor::retire`] removed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Retired {
    pub deleted: u64,
    /// Rows remain: call again with the same arguments.
    pub more: bool,
}

/// One queue, named the way a program names it: tenant, space and queue.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct QueueAddress {
    pub tenant: String,
    pub space: String,
    pub queue: String,
}

impl QueueAddress {
    pub fn new(
        tenant: impl Into<String>,
        space: impl Into<String>,
        queue: impl Into<String>,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            space: space.into(),
            queue: queue.into(),
        }
    }
}

/// A space: its tenant and space id.
///
/// [`Executor::list_spaces`] names the spaces this store holds on this machine,
/// once, ordered by tenant and then space id. It opens and creates nothing; a
/// store without a space gives an empty list. A space counts once its schema
/// was applied; a creation that failed leaves none. A space that exists only
/// in the shipped log is named once it has been opened here.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SpaceAddress {
    pub tenant: String,
    pub space: String,
}

impl SpaceAddress {
    pub fn new(tenant: impl Into<String>, space: impl Into<String>) -> Self {
        Self {
            tenant: tenant.into(),
            space: space.into(),
        }
    }
}

/// A Fireweed backend; calls may run concurrently, each its own transaction; needs a Tokio runtime.
pub trait Executor: Send + Sync {
    /// `expected` is the stored version being replaced; `None` for a new space.
    fn apply_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        schema: &'a Schema,
        expected: Option<i64>,
    ) -> BoxFuture<'a, Result<Applied>>;

    fn get_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
    ) -> BoxFuture<'a, Result<Option<Schema>>>;

    fn execute<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        program: &'a Program,
    ) -> BoxFuture<'a, Result<Response>>;

    /// One commit for all the programs; each gets its own result, in order.
    fn execute_batch<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        programs: &'a [Program],
    ) -> BoxFuture<'a, Result<Vec<Result<Response>>>>;

    fn sweep<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        batch: u32,
    ) -> BoxFuture<'a, Result<Swept>>;

    fn retire<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        kind: &'a str,
        value: &'a Value,
        batch: u32,
    ) -> BoxFuture<'a, Result<Retired>>;

    fn next_due<'a>(
        &'a self,
        queues: &'a [QueueAddress],
    ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>>;

    fn list_spaces(&self) -> BoxFuture<'_, Result<Vec<SpaceAddress>>>;

    fn scope_support(&self) -> ScopeSupport {
        ScopeSupport::None
    }

    fn open_scope<'a>(
        &'a self,
        _tenant: &'a str,
        _space: &'a str,
        _options: &'a ScopeOptions,
    ) -> BoxFuture<'a, Result<Opened>> {
        Box::pin(async { Err(Error::Invalid("this executor has no scopes".into())) })
    }
}

impl<E: Executor + ?Sized> Executor for std::sync::Arc<E> {
    fn apply_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        schema: &'a Schema,
        expected: Option<i64>,
    ) -> BoxFuture<'a, Result<Applied>> {
        (**self).apply_schema(tenant, space, schema, expected)
    }
    fn get_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
    ) -> BoxFuture<'a, Result<Option<Schema>>> {
        (**self).get_schema(tenant, space)
    }
    fn execute<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        program: &'a Program,
    ) -> BoxFuture<'a, Result<Response>> {
        (**self).execute(tenant, space, program)
    }
    fn execute_batch<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        programs: &'a [Program],
    ) -> BoxFuture<'a, Result<Vec<Result<Response>>>> {
        (**self).execute_batch(tenant, space, programs)
    }
    fn sweep<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        batch: u32,
    ) -> BoxFuture<'a, Result<Swept>> {
        (**self).sweep(tenant, space, batch)
    }
    fn retire<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        kind: &'a str,
        value: &'a Value,
        batch: u32,
    ) -> BoxFuture<'a, Result<Retired>> {
        (**self).retire(tenant, space, kind, value, batch)
    }
    fn next_due<'a>(
        &'a self,
        queues: &'a [QueueAddress],
    ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>> {
        (**self).next_due(queues)
    }
    fn list_spaces(&self) -> BoxFuture<'_, Result<Vec<SpaceAddress>>> {
        (**self).list_spaces()
    }
    fn scope_support(&self) -> ScopeSupport {
        (**self).scope_support()
    }
    fn open_scope<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        options: &'a ScopeOptions,
    ) -> BoxFuture<'a, Result<Opened>> {
        (**self).open_scope(tenant, space, options)
    }
}
