use fireweed_dsl::{
    Applied, BoxFuture, Error, Executor, Opened, Program, QueueAddress, Response, Result, Retired,
    Schema, ScopeOptions, ScopeSupport, SpaceAddress, Swept,
};

use crate::{Session, TursoExecutor};

pub(crate) fn blocking<T: Send + 'static>(
    s: Session,
    f: impl FnOnce(Session) -> Result<T> + Send + 'static,
) -> BoxFuture<'static, Result<T>> {
    Box::pin(async move {
        tokio::task::spawn_blocking(move || f(s))
            .await
            .map_err(|e| Error::Unavailable(format!("executor task: {e}")))?
    })
}

macro_rules! executor {
    ($t:ty) => {
        impl Executor for $t {
            fn apply_schema<'a>(
                &'a self,
                tenant: &'a str,
                space: &'a str,
                schema: &'a Schema,
                expected: Option<i64>,
            ) -> BoxFuture<'a, Result<Applied>> {
                let (t, sp, schema) = (tenant.to_owned(), space.to_owned(), schema.clone());
                blocking(self.session(), move |s| {
                    s.blocking_apply_schema(&t, &sp, &schema, expected)
                })
            }

            fn get_schema<'a>(
                &'a self,
                tenant: &'a str,
                space: &'a str,
            ) -> BoxFuture<'a, Result<Option<Schema>>> {
                let (t, sp) = (tenant.to_owned(), space.to_owned());
                blocking(self.session(), move |s| s.blocking_get_schema(&t, &sp))
            }

            fn execute<'a>(
                &'a self,
                tenant: &'a str,
                space: &'a str,
                program: &'a Program,
            ) -> BoxFuture<'a, Result<Response>> {
                let (t, sp, p) = (tenant.to_owned(), space.to_owned(), program.clone());
                blocking(self.session(), move |s| s.blocking_execute(&t, &sp, &p))
            }

            fn execute_batch<'a>(
                &'a self,
                tenant: &'a str,
                space: &'a str,
                programs: &'a [Program],
            ) -> BoxFuture<'a, Result<Vec<Result<Response>>>> {
                let (t, sp, ps) = (tenant.to_owned(), space.to_owned(), programs.to_vec());
                blocking(self.session(), move |s| {
                    s.blocking_execute_batch(&t, &sp, &ps)
                })
            }

            fn sweep<'a>(
                &'a self,
                tenant: &'a str,
                space: &'a str,
                batch: u32,
            ) -> BoxFuture<'a, Result<Swept>> {
                let (t, sp) = (tenant.to_owned(), space.to_owned());
                blocking(self.session(), move |s| s.blocking_sweep(&t, &sp, batch))
            }

            fn retire<'a>(
                &'a self,
                tenant: &'a str,
                space: &'a str,
                kind: &'a str,
                value: &'a serde_json::Value,
                batch: u32,
            ) -> BoxFuture<'a, Result<Retired>> {
                let (t, sp) = (tenant.to_owned(), space.to_owned());
                let (kind, value) = (kind.to_owned(), value.clone());
                blocking(self.session(), move |s| {
                    s.blocking_retire(&t, &sp, &kind, &value, batch)
                })
            }

            fn next_due<'a>(
                &'a self,
                queues: &'a [QueueAddress],
            ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>> {
                let queues = queues.to_vec();
                blocking(self.session(), move |s| s.blocking_next_due(&queues))
            }

            fn list_spaces(&self) -> BoxFuture<'_, Result<Vec<SpaceAddress>>> {
                blocking(self.session(), |s| s.blocking_list_spaces())
            }

            fn scope_support(&self) -> ScopeSupport {
                ScopeSupport::Programs
            }

            fn open_scope<'a>(
                &'a self,
                tenant: &'a str,
                space: &'a str,
                options: &'a ScopeOptions,
            ) -> BoxFuture<'a, Result<Opened>> {
                let (t, sp, o) = (tenant.to_owned(), space.to_owned(), options.clone());
                blocking(self.session(), move |s| s.blocking_open_scope(&t, &sp, &o))
            }
        }
    };
}

executor!(TursoExecutor);

impl Session {
    fn session(&self) -> Session {
        self.clone()
    }
}

executor!(Session);
