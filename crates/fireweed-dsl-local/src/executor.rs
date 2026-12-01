//! [`fireweed_dsl::Executor`] for [`Local`]. Calls block on file I/O, fsync
//! and, for `durable`, on shipping, so each runs on Tokio's blocking pool.

use fireweed_dsl::{Applied, BoxFuture, Error, Executor, Program, Response, Result, Schema, Swept};

use crate::Local;

/// Runs `f` with a clone of the engine on the blocking pool.
fn blocking<T: Send + 'static>(
    l: &Local,
    f: impl FnOnce(Local) -> Result<T> + Send + 'static,
) -> BoxFuture<'static, Result<T>> {
    let l = l.clone();
    Box::pin(async move {
        tokio::task::spawn_blocking(move || f(l))
            .await
            .map_err(|e| Error::Unavailable(format!("internal: executor task: {e}")))?
    })
}

impl Executor for Local {
    fn apply_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        schema: &'a Schema,
        expected: Option<i64>,
    ) -> BoxFuture<'a, Result<Applied>> {
        let (t, s, schema) = (tenant.to_owned(), space.to_owned(), schema.clone());
        blocking(self, move |l| l.apply_schema(&t, &s, &schema, expected))
    }

    fn get_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
    ) -> BoxFuture<'a, Result<Option<Schema>>> {
        let (t, s) = (tenant.to_owned(), space.to_owned());
        blocking(self, move |l| l.get_schema(&t, &s))
    }

    fn execute<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        program: &'a Program,
    ) -> BoxFuture<'a, Result<Response>> {
        let (t, s, p) = (tenant.to_owned(), space.to_owned(), program.clone());
        blocking(self, move |l| l.execute(&t, &s, &p))
    }

    fn execute_batch<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        programs: &'a [Program],
    ) -> BoxFuture<'a, Result<Vec<Result<Response>>>> {
        let (t, s, ps) = (tenant.to_owned(), space.to_owned(), programs.to_vec());
        blocking(self, move |l| l.execute_batch(&t, &s, &ps))
    }

    fn sweep<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        batch: u32,
    ) -> BoxFuture<'a, Result<Swept>> {
        let (t, s) = (tenant.to_owned(), space.to_owned());
        blocking(self, move |l| l.sweep(&t, &s, batch))
    }
}
