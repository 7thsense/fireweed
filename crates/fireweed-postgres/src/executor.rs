use std::future::Future;
use std::sync::{Arc, Mutex};

use fireweed_dsl::check;
use fireweed_dsl::time::Clock;
use fireweed_dsl::{
    Applied, BoxFuture, Error, Executor, Opened, Program, QueueAddress, Response, Result, Retired,
    Schema, ScopeOptions, ScopeSupport, SpaceAddress, Swept,
};
use tokio_postgres::{Client, NoTls};

type Connect = Box<
    dyn Fn() -> BoxFuture<'static, std::result::Result<Client, tokio_postgres::Error>>
        + Send
        + Sync,
>;

/// The PostgreSQL executor as a [`fireweed_dsl::Executor`]. A call that is
/// dropped part way drops its connection, so no open transaction is reused.
pub struct PgExecutor {
    connect: Connect,
    idle: Idle,
    clock: Option<Clock>,
    max_spaces: u32,
}

#[derive(Clone)]
pub(crate) struct Idle {
    clients: Arc<Mutex<Vec<Client>>>,
    max: usize,
}

impl Idle {
    fn take(&self) -> Option<Client> {
        let mut clients = self.clients.lock().unwrap_or_else(|p| p.into_inner());
        while let Some(c) = clients.pop() {
            if !c.is_closed() {
                return Some(c);
            }
        }
        None
    }

    pub(crate) fn give(&self, c: Client) {
        if c.is_closed() {
            return;
        }
        let mut clients = self.clients.lock().unwrap_or_else(|p| p.into_inner());
        if clients.len() < self.max {
            clients.push(c);
        }
    }
}

impl PgExecutor {
    /// Connects without TLS using `config`, spawning each connection's task
    /// on the current Tokio runtime.
    pub fn new(config: tokio_postgres::Config) -> Self {
        Self::with_connector(move || {
            let config = config.clone();
            async move {
                let (client, conn) = config.connect(NoTls).await?;
                tokio::spawn(conn);
                Ok(client)
            }
        })
    }

    /// Opens connections with `connect`, for TLS or other settings. It must
    /// also drive (spawn) each connection's task.
    pub fn with_connector<F, Fut>(connect: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Client, tokio_postgres::Error>> + Send + 'static,
    {
        Self {
            connect: Box::new(move || Box::pin(connect())),
            idle: Idle {
                clients: Arc::default(),
                max: 16,
            },
            clock: None,
            max_spaces: crate::MAX_SPACES,
        }
    }

    /// How many idle connections to keep between calls (default 16).
    pub fn max_idle(mut self, n: usize) -> Self {
        self.idle.max = n;
        self
    }

    /// The most spaces the database may hold: 512, or fewer with this option. A larger
    /// number counts as 512. A call that would create one more fails with [`Error::SpaceLimitReached`]. Spaces that
    /// exist are never refused.
    pub fn max_spaces(mut self, n: u32) -> Self {
        self.max_spaces = n;
        self
    }

    /// Uses the supplied clock for program, sweep and retire transactions.
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = Some(clock);
        self
    }

    async fn take(&self) -> Result<Client> {
        if let Some(c) = self.idle.take() {
            return Ok(c);
        }
        (self.connect)()
            .await
            .map_err(|e| Error::Unavailable(format!("connect: {e}")))
    }

    fn give(&self, c: Client) {
        self.idle.give(c);
    }
}

impl Executor for PgExecutor {
    fn apply_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        schema: &'a Schema,
        expected: Option<i64>,
    ) -> BoxFuture<'a, Result<Applied>> {
        Box::pin(async move {
            check::space_ids(tenant, space)?;
            let mut c = self.take().await?;
            let r = crate::apply_schema_limited(
                &mut c,
                tenant,
                space,
                schema,
                expected,
                self.max_spaces,
            )
            .await;
            self.give(c);
            r
        })
    }

    fn get_schema<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
    ) -> BoxFuture<'a, Result<Option<Schema>>> {
        Box::pin(async move {
            check::space_ids(tenant, space)?;
            let c = self.take().await?;
            let r = crate::get_schema(&c, tenant, space).await;
            self.give(c);
            r
        })
    }

    fn execute<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        program: &'a Program,
    ) -> BoxFuture<'a, Result<Response>> {
        Box::pin(async move {
            check::space_ids(tenant, space)?;
            let mut c = self.take().await?;
            let r = crate::execute_with_clock(&mut c, tenant, space, program, self.clock.as_ref())
                .await;
            self.give(c);
            r
        })
    }

    fn execute_batch<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        programs: &'a [Program],
    ) -> BoxFuture<'a, Result<Vec<Result<Response>>>> {
        Box::pin(async move {
            check::space_ids(tenant, space)?;
            let mut c = self.take().await?;
            let r = crate::execute_batch_with_clock(
                &mut c,
                tenant,
                space,
                programs,
                self.clock.as_ref(),
            )
            .await;
            self.give(c);
            r
        })
    }

    fn sweep<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        batch: u32,
    ) -> BoxFuture<'a, Result<Swept>> {
        Box::pin(async move {
            check::space_ids(tenant, space)?;
            let mut c = self.take().await?;
            let r =
                crate::sweep_with_clock(&mut c, tenant, space, batch, self.clock.as_ref()).await;
            self.give(c);
            r
        })
    }

    fn retire<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        kind: &'a str,
        value: &'a serde_json::Value,
        batch: u32,
    ) -> BoxFuture<'a, Result<Retired>> {
        Box::pin(async move {
            check::space_ids(tenant, space)?;
            let mut c = self.take().await?;
            let clock = self.clock.as_ref();
            let r =
                crate::retire_with_clock(&mut c, tenant, space, kind, value, batch, clock).await;
            self.give(c);
            r
        })
    }

    fn next_due<'a>(
        &'a self,
        queues: &'a [QueueAddress],
    ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>> {
        Box::pin(async move {
            let c = self.take().await?;
            let r = crate::next_due(&c, queues).await;
            self.give(c);
            r
        })
    }

    fn list_spaces(&self) -> BoxFuture<'_, Result<Vec<SpaceAddress>>> {
        Box::pin(async move {
            let c = self.take().await?;
            let r = crate::list_spaces(&c).await;
            self.give(c);
            r
        })
    }

    fn scope_support(&self) -> ScopeSupport {
        ScopeSupport::HostSql
    }

    fn open_scope<'a>(
        &'a self,
        tenant: &'a str,
        space: &'a str,
        options: &'a ScopeOptions,
    ) -> BoxFuture<'a, Result<Opened>> {
        Box::pin(async move {
            check::space_ids(tenant, space)?;
            let request = check::scope(options)?;
            let c = self.take().await?;
            crate::scope::open(
                c,
                self.idle.clone(),
                (tenant, space),
                options,
                request,
                self.clock.clone(),
            )
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fireweed_dsl::from_yaml;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn cold_pool() -> (PgExecutor, Arc<AtomicUsize>) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = attempts.clone();
        let exec = PgExecutor::with_connector(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async {
                let mut config = tokio_postgres::Config::new();
                let (client, conn) = config
                    .host("127.0.0.1")
                    .port(1)
                    .connect(tokio_postgres::NoTls)
                    .await?;
                tokio::spawn(conn);
                Ok(client)
            }
        });
        (exec, attempts)
    }

    #[tokio::test]
    async fn empty_ids_are_refused_before_connecting() {
        let (exec, attempts) = cold_pool();
        let schema: Schema = from_yaml(
            "version: 1\nrequest_retention: 10m\nqueues:\n  work: {max_attempts: unlimited}\n",
        )
        .unwrap();
        let read: Program = from_yaml(
            "statements:\n  - select: {from: work, where: {eq: [key, k]}, fields: [id], limit: 1}\n",
        )
        .unwrap();
        for (tenant, space) in [("", "acme"), ("acme", ""), ("", "")] {
            assert!(
                matches!(
                    exec.apply_schema(tenant, space, &schema, None).await,
                    Err(Error::Invalid(_))
                ),
                "apply_schema {tenant:?}/{space:?}"
            );
            assert!(matches!(
                exec.get_schema(tenant, space).await,
                Err(Error::Invalid(_))
            ));
            assert!(matches!(
                exec.execute(tenant, space, &read).await,
                Err(Error::Invalid(_))
            ));
            assert!(matches!(
                exec.execute_batch(tenant, space, std::slice::from_ref(&read))
                    .await,
                Err(Error::Invalid(_))
            ));
            assert!(matches!(
                exec.sweep(tenant, space, 1).await,
                Err(Error::Invalid(_))
            ));
        }
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            0,
            "a connection was taken for an invalid id"
        );
    }
}
