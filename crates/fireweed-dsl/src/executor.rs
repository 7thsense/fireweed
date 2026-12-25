//! The executor interface every backend implements (API-008 §Executors).

use std::future::Future;
use std::pin::Pin;

use crate::{Applied, Program, Response, Result, Schema};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Swept {
    pub expired_leases: u64,
    pub deleted: u64,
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

    /// The earliest time a `claim` on each queue would get an item (API-008
    /// §Next due), in the order asked: RFC 3339, or `None` when nothing can be
    /// claimed (empty, every item finished or out of attempts, or paused). A time
    /// already past means a claim gets something now. Reads only: no request
    /// record, lease, revision or write. A space that does not exist answers
    /// `SpaceNotFound` for its own queues; an unknown queue answers `Invalid`;
    /// the other queues still get their time.
    fn next_due<'a>(
        &'a self,
        queues: &'a [QueueAddress],
    ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>>;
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
    fn next_due<'a>(
        &'a self,
        queues: &'a [QueueAddress],
    ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>> {
        (**self).next_due(queues)
    }
}
