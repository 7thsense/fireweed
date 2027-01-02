use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use fireweed_dsl::check;
use fireweed_dsl::time::Clock;
use fireweed_dsl::{
    Applied, BoxFuture, Error, Executor, Opened, Program, QueueAddress, Response, Result, Retired,
    Schema, ScopeOptions, ScopeSupport, SpaceAddress, Swept,
};

use crate::pool::{AddressPool, PgLoan, PgPool};

/// The PostgreSQL executor as a [`fireweed_dsl::Executor`]. Every call borrows
/// one connection and gives it back when the call has ended and no transaction
/// is open. A call that is dropped part way drops its loan, so no open
/// transaction is reused.
pub struct PgExecutor {
    pool: Arc<dyn PgPool>,
    idle_limit: Option<Arc<AtomicUsize>>,
    clock: Option<Clock>,
    max_spaces: u32,
}

impl PgExecutor {
    /// Connects without TLS using `config`, spawning each connection's task
    /// on the current Tokio runtime.
    pub fn new(config: tokio_postgres::Config) -> Self {
        let (pool, idle_limit) = AddressPool::from_config(config);
        Self::from_pool(pool, Some(idle_limit))
    }

    /// Opens connections with `connect`, for TLS or other settings. It must
    /// also drive (spawn) each connection's task.
    pub fn with_connector<F, Fut>(connect: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<tokio_postgres::Client, tokio_postgres::Error>>
            + Send
            + 'static,
    {
        let (pool, idle_limit) = AddressPool::from_fn(connect);
        Self::from_pool(pool, Some(idle_limit))
    }

    /// Borrows every connection from `pool`. Fireweed opens none.
    pub fn with_pool(pool: Arc<dyn PgPool>) -> Self {
        Self::from_pool(pool, None)
    }

    fn from_pool(pool: Arc<dyn PgPool>, idle_limit: Option<Arc<AtomicUsize>>) -> Self {
        Self {
            pool,
            idle_limit,
            clock: None,
            max_spaces: crate::MAX_SPACES,
        }
    }

    /// How many idle connections to keep between calls (default 16) when this
    /// executor opens them from an address. A host's pool keeps its own limit.
    pub fn max_idle(self, n: usize) -> Self {
        if let Some(limit) = &self.idle_limit {
            limit.store(n, Ordering::Relaxed);
        }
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

    /// Runs [`crate::upgrade_revision`] on one borrowed connection.
    pub async fn upgrade_revision(
        &self,
        tenant: &str,
        space: &str,
        schema: &Schema,
        runtime_roles: &[&str],
    ) -> Result<crate::RevisionUpgrade> {
        let mut loan = self.loan().await?;
        let revised =
            crate::upgrade_revision(loan.client(), tenant, space, schema, runtime_roles).await;
        crate::pool::hand_back(loan, revised.is_ok()).await;
        revised
    }

    async fn loan(&self) -> Result<PgLoan> {
        self.pool
            .borrow()
            .await
            .map_err(|e| Error::Unavailable(e.to_string()))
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
            let mut loan = self.loan().await?;
            let r = crate::apply_schema_limited(
                loan.client(),
                tenant,
                space,
                schema,
                expected,
                self.max_spaces,
            )
            .await;
            crate::pool::hand_back(loan, r.is_ok()).await;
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
            let mut loan = self.loan().await?;
            let r = crate::get_schema(loan.client(), tenant, space).await;
            crate::pool::hand_back(loan, r.is_ok()).await;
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
            let mut loan = self.loan().await?;
            let r = crate::execute_with_clock(
                loan.client(),
                tenant,
                space,
                program,
                self.clock.as_ref(),
            )
            .await;
            crate::pool::hand_back(loan, r.is_ok()).await;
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
            let mut loan = self.loan().await?;
            let r = crate::execute_batch_with_clock(
                loan.client(),
                tenant,
                space,
                programs,
                self.clock.as_ref(),
            )
            .await;
            let clean = matches!(
                &r,
                Ok(items) if !items.iter().any(|item| matches!(item, Err(Error::Contention)))
            );
            crate::pool::hand_back(loan, clean).await;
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
            let mut loan = self.loan().await?;
            let r =
                crate::sweep_with_clock(loan.client(), tenant, space, batch, self.clock.as_ref())
                    .await;
            crate::pool::hand_back(loan, r.is_ok()).await;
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
            let mut loan = self.loan().await?;
            let clock = self.clock.as_ref();
            let r =
                crate::retire_with_clock(loan.client(), tenant, space, kind, value, batch, clock)
                    .await;
            crate::pool::hand_back(loan, r.is_ok()).await;
            r
        })
    }

    fn next_due<'a>(
        &'a self,
        queues: &'a [QueueAddress],
    ) -> BoxFuture<'a, Result<Vec<Result<Option<String>>>>> {
        Box::pin(async move {
            let mut loan = self.loan().await?;
            let r = crate::next_due(loan.client(), queues).await;
            crate::pool::hand_back(loan, r.is_ok()).await;
            r
        })
    }

    fn list_spaces(&self) -> BoxFuture<'_, Result<Vec<SpaceAddress>>> {
        Box::pin(async move {
            let mut loan = self.loan().await?;
            let r = crate::list_spaces(loan.client()).await;
            crate::pool::hand_back(loan, r.is_ok()).await;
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
            let loan = self.loan().await?;
            crate::scope::open(loan, (tenant, space), options, request, self.clock.clone()).await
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
