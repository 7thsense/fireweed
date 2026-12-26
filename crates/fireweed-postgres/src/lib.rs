//! PostgreSQL executor for Fireweed's data-plane DSL (API-008).

#![forbid(unsafe_code)]

mod ddl;
mod executor;
mod lower;
mod pool;
mod run;
mod scope;
#[cfg(feature = "telemetry")]
mod telemetry;

use fireweed_dsl::check;
use fireweed_dsl::exec::{TxPages, pending_revision, plan_pages};
use fireweed_dsl::time::{self, Clock};
use fireweed_dsl::{
    Applied, Durability, Error, MaxAttempts, Program, QueueAddress, Response, Result, Retired,
    Schema, SpaceAddress, Swept,
};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Row, Transaction};

use ddl::catalog;
pub use executor::PgExecutor;
use lower::Q;
pub use pool::{BorrowError, PgLoan, PgPool};
pub use scope::{ScopeSql, scope_sql};

/// The most spaces one database may hold. [`apply_schema`] refuses to create another with
/// [`Error::SpaceLimitReached`]; existing spaces are never refused.
pub const MAX_SPACES: u32 = 512;

const RETRIES: usize = 5;

const SCHEMA_LOCK_TIMEOUT_MS: u64 = 4_000;

const RETIRE_LOCK_TIMEOUT_MS: u64 = 500;

fn db(e: tokio_postgres::Error) -> Error {
    db_with_scope(
        e,
        #[cfg(feature = "telemetry")]
        telemetry::CancellationScope::Ambiguous,
    )
}

fn db_with_scope(
    e: tokio_postgres::Error,
    #[cfg(feature = "telemetry")] scope: telemetry::CancellationScope,
) -> Error {
    let diagnostic = e.as_db_error();
    #[cfg(feature = "telemetry")]
    if let Some(diagnostic) = diagnostic {
        telemetry::canceled(diagnostic, scope);
    }
    match diagnostic {
        Some(d) if d.code().code().starts_with("22") => Error::Invalid(d.message().to_owned()),
        Some(d) => Error::Unavailable(format!("{}: {}", d.code().code(), d.message())),
        None => Error::Unavailable(e.to_string()),
    }
}

fn retryable(e: &tokio_postgres::Error) -> bool {
    e.code()
        .is_some_and(|c| matches!(c.code(), "40001" | "40P01"))
}

fn reads_a_page(p: &Program) -> bool {
    p.statements
        .iter()
        .any(|s| matches!(s, fireweed_dsl::Statement::Page(_)))
}

async fn begin(c: &mut Client, page: bool) -> Result<tokio_postgres::Transaction<'_>> {
    let level = if page {
        tokio_postgres::IsolationLevel::RepeatableRead
    } else {
        tokio_postgres::IsolationLevel::ReadCommitted
    };
    let b = c.build_transaction().isolation_level(level);
    b.start().await.map_err(db)
}

async fn begin_programs<'c>(
    c: &'c mut Client,
    (tenant, space): (&str, &str),
    mut settings: String,
    paged: bool,
    writing: bool,
) -> std::result::Result<(Transaction<'c>, String), Attempt> {
    if !(paged && writing) {
        if writing {
            settings.push_str(&share_with_retire(tenant, space));
        }
        return Ok((begin(c, paged).await?, settings));
    }
    let params: [(&(dyn ToSql + Sync), Type); 2] = [(&tenant, Type::TEXT), (&space, Type::TEXT)];
    let select = format!(
        "SELECT s.id, c.installed FROM (SELECT {} AS installed) c \
         LEFT JOIN fireweed.spaces s ON s.tenant = $1 AND s.space = $2",
        ddl::installed_revision()
    );
    let row = match c.query_typed_one(&select, &params).await {
        Ok(row) => row,
        Err(e)
            if e.code()
                .is_some_and(|code| matches!(code.code(), "42883" | "3F000" | "42P01")) =>
        {
            return Err(Error::SpaceNotFound.into());
        }
        Err(e) => return Err(e.into()),
    };
    check_catalog(row.get(1))?;
    let id: i64 = row.get::<_, Option<i64>>(0).ok_or(Error::SpaceNotFound)?;
    let tx = begin(c, paged).await?;
    settings.push_str(&format!(
        " LOCK TABLE \"{}\".fw_revision IN ROW SHARE MODE;",
        ddl::schema_name(id)
    ));
    if let Err(e) = tx.batch_execute(&settings).await {
        let attempt: Attempt = e.into();
        match attempt {
            Attempt::Retry { .. } => tx.rollback().await.map_err(db)?,
            Attempt::Failed(_) | Attempt::LockWait(_) => {
                let _ = tx.rollback().await;
            }
        }
        return Err(attempt);
    }
    Ok((tx, String::new()))
}

pub(crate) async fn rows(
    tx: &Client,
    q: &Q,
) -> std::result::Result<Vec<Row>, tokio_postgres::Error> {
    let params: Vec<(&(dyn ToSql + Sync), Type)> = q
        .params
        .iter()
        .map(|p| (p as &(dyn ToSql + Sync), Type::TEXT))
        .collect();
    tx.query_typed(&q.sql, &params).await
}

pub(crate) struct Space {
    pub id: i64,
    pub schema_name: String,
    pub schema: Schema,
}

async fn load(c: &Client, tenant: &str, space: &str) -> Result<Option<(i64, Schema)>> {
    let row = c
        .query_typed_opt(
            "SELECT id, schema_doc::text FROM fireweed.spaces WHERE tenant = $1 AND space = $2",
            &[(&tenant, Type::TEXT), (&space, Type::TEXT)],
        )
        .await;
    let row = match row {
        Ok(r) => r,
        Err(e)
            if e.code()
                .is_some_and(|c| c.code() == "42P01" || c.code() == "3F000") =>
        {
            return Ok(None);
        }
        Err(e) => return Err(db(e)),
    };
    match row {
        None => Ok(None),
        Some(r) => {
            let doc: String = r.get(1);
            let schema = serde_json::from_str(&doc)
                .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
            Ok(Some((r.get(0), schema)))
        }
    }
}

/// Every space of the database, ordered by tenant and space; empty when the
/// database has no Fireweed catalog.
pub async fn list_spaces(c: &Client) -> Result<Vec<SpaceAddress>> {
    let rows = match c
        .query_typed(
            "SELECT tenant, space FROM fireweed.spaces ORDER BY tenant COLLATE \"C\", space COLLATE \"C\"",
            &[],
        )
        .await
    {
        Ok(r) => r,
        Err(e)
            if e.code()
                .is_some_and(|c| c.code() == "42P01" || c.code() == "3F000") =>
        {
            return Ok(Vec::new());
        }
        Err(e) => return Err(db(e)),
    };
    Ok(rows
        .iter()
        .map(|r| SpaceAddress::new(r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect())
}

/// The stored schema of a space, if it exists.
pub async fn get_schema(c: &Client, tenant: &str, space: &str) -> Result<Option<Schema>> {
    check::space_ids(tenant, space)?;
    Ok(load(c, tenant, space).await?.map(|(_, s)| s))
}

fn check_catalog(installed: i64) -> Result<()> {
    if installed < ddl::CATALOG_REVISION {
        return Err(Error::CatalogOutdated {
            installed,
            needed: ddl::CATALOG_REVISION,
        });
    }
    Ok(())
}

fn open_statement() -> String {
    format!(
        "SELECT o.space_id, o.schema_doc, o.fingerprint, o.response, o.fresh, o.expired, c.installed \
         FROM (SELECT {} AS installed OFFSET 0) c, \
         LATERAL fireweed.open_space($1, $2, CASE WHEN c.installed >= {} THEN $3 END, $4, $5::timestamptz) o",
        ddl::installed_revision(),
        ddl::CATALOG_REVISION
    )
}

fn denied(needs: &str, e: tokio_postgres::Error) -> Error {
    match e.as_db_error() {
        Some(d) if d.code().code() == "42501" => {
            Error::PermissionDenied(format!("{needs}: {}", d.message()))
        }
        _ => db(e),
    }
}

async fn install_catalog(tx: &Transaction<'_>) -> Result<i64> {
    let installed: i64 = tx
        .query_one(&format!("SELECT {}", ddl::installed_revision()), &[])
        .await
        .map_err(|e| {
            denied(
                "reading the installed catalog revision needs USAGE on the schema fireweed",
                e,
            )
        })?
        .get(0);
    if installed >= ddl::CATALOG_REVISION {
        return Ok(installed);
    }
    tx.batch_execute(&catalog()).await.map_err(|e| {
        denied(
            &format!(
                "installing catalog revision {} needs CREATE on the database and ownership of \
                 the schema fireweed and everything in it",
                ddl::CATALOG_REVISION
            ),
            e,
        )
    })?;
    Ok(ddl::CATALOG_REVISION)
}

async fn grant_catalog(tx: &Transaction<'_>, grantees: &str) -> Result<()> {
    let functions: String = tx
        .query_one(
            "SELECT string_agg(oid::pg_catalog.regprocedure::text, ', ') FROM pg_catalog.pg_proc \
             WHERE pronamespace = 'fireweed'::pg_catalog.regnamespace AND proname = ANY($1)",
            &[&ddl::catalog_functions()],
        )
        .await
        .map_err(db)?
        .get(0);
    tx.batch_execute(&format!(
        "GRANT EXECUTE ON FUNCTION {functions} TO {grantees}"
    ))
    .await
    .map_err(|e| {
        denied(
            "granting the runtime roles EXECUTE on the catalog functions needs ownership of them",
            e,
        )
    })
}

/// Creates a space, or changes its schema (API-008 §Changing a schema).
pub async fn apply_schema(
    c: &mut Client,
    tenant: &str,
    space: &str,
    schema: &Schema,
    expected: Option<i64>,
) -> Result<Applied> {
    apply_schema_limited(c, tenant, space, schema, expected, MAX_SPACES).await
}

/// [`apply_schema`] with `max_spaces` as the most spaces the database may hold. It lowers
/// [`MAX_SPACES`] and cannot raise it: a larger number counts as [`MAX_SPACES`].
pub async fn apply_schema_limited(
    c: &mut Client,
    tenant: &str,
    space: &str,
    schema: &Schema,
    expected: Option<i64>,
    max_spaces: u32,
) -> Result<Applied> {
    let max_spaces = max_spaces.min(MAX_SPACES);
    check::space_ids(tenant, space)?;
    check::schema(schema)?;
    let tx = c
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
        .start()
        .await
        .map_err(db)?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(7342651001)")
        .await
        .map_err(db)?;
    install_catalog(&tx).await?;
    tx.batch_execute(&format!(
        "SET LOCAL lock_timeout = '{SCHEMA_LOCK_TIMEOUT_MS}ms'; SET LOCAL statement_timeout = '5s';"
    ))
    .await
    .map_err(db)?;
    let doc = serde_json::to_string(schema).expect("schemas serialize");
    let version = schema.version.to_string();
    let row = tx
        .query_typed_opt(
            "SELECT id, schema_doc::text FROM fireweed.spaces WHERE tenant = $1 AND space = $2 FOR UPDATE",
            &[(&tenant, Type::TEXT), (&space, Type::TEXT)],
        )
        .await
        .map_err(|e| {
            db_with_scope(
                e,
                #[cfg(feature = "telemetry")]
                telemetry::CancellationScope::CatalogRowLock {
                    limit_ms: SCHEMA_LOCK_TIMEOUT_MS,
                },
            )
        })?;
    let applied = match row {
        None => {
            if expected.is_some() {
                return Err(Error::SchemaConflict { current: None });
            }
            let id: i64 = tx
                .query_typed_opt(
                    &format!(
                        "INSERT INTO fireweed.spaces (tenant, space, version, schema_doc) \
                         SELECT $1, $2, $3::bigint, $4::jsonb \
                         WHERE (SELECT count(*) FROM fireweed.spaces) < {max_spaces} RETURNING id"
                    ),
                    &[
                        (&tenant, Type::TEXT),
                        (&space, Type::TEXT),
                        (&version, Type::TEXT),
                        (&doc, Type::TEXT),
                    ],
                )
                .await
                .map_err(db)?
                .ok_or(Error::SpaceLimitReached { limit: max_spaces })?
                .get(0);
            tx.batch_execute(&ddl::create(&ddl::schema_name(id), schema))
                .await
                .map_err(db)?;
            Applied {
                version: schema.version,
                changed: true,
            }
        }
        Some(r) => {
            let id: i64 = r.get(0);
            let old: Schema = serde_json::from_str(r.get::<_, &str>(1))
                .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
            if &old == schema {
                tx.commit().await.map_err(db)?;
                return Ok(Applied {
                    version: old.version,
                    changed: false,
                });
            }
            if expected != Some(old.version) {
                return Err(Error::SchemaConflict {
                    current: Some(old.version),
                });
            }
            check::change(&old, schema)?;
            tx.batch_execute(&share_with_retire(tenant, space))
                .await
                .map_err(db)?;
            tx.batch_execute(&ddl::change(&ddl::schema_name(id), &old, schema))
                .await
                .map_err(db)?;
            let id = id.to_string();
            tx.execute_typed(
                "UPDATE fireweed.spaces SET version = $2::bigint, schema_doc = $3::jsonb WHERE id = $1::bigint",
                &[(&id, Type::TEXT), (&version, Type::TEXT), (&doc, Type::TEXT)],
            )
            .await
            .map_err(db)?;
            Applied {
                version: schema.version,
                changed: true,
            }
        }
    };
    tx.commit().await.map_err(db)?;
    Ok(applied)
}

/// What [`upgrade_revision`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RevisionUpgrade {
    /// Spaces looked at.
    pub spaces: u64,
    /// Counters that were missing and got created: at 0, or, for a space-wide counter carried from before, at its old value.
    pub created: u64,
    /// The catalog revision now installed: this build's, or a newer one that was already there.
    pub catalog_revision: i64,
    pub removed: u64,
}

/// Installs this build's catalog where missing or older, then gives one existing space the
/// per-object revision counters a `page` reads, makes its tables declared without a revision counter
/// lose theirs, stores `schema` as the space's schema, and gives the runtime roles access to the
/// counters and catalog functions in one transaction.
/// `schema` may differ from the stored one only in a higher version and in tables that gain `no_revision`.
/// Fails with [`Error::PermissionDenied`] if the role may not replace the catalog.
/// Idempotent: run it for each space as the catalog and space owner before the new build takes traffic.
pub async fn upgrade_revision(
    c: &mut Client,
    tenant: &str,
    space: &str,
    schema: &Schema,
    runtime_roles: &[&str],
) -> Result<RevisionUpgrade> {
    check::space_ids(tenant, space)?;
    check::schema(schema)?;
    for r in runtime_roles {
        if r.is_empty() || r.contains('\0') {
            return Err(Error::Invalid(format!("not a role name: {r:?}")));
        }
    }
    let tx = c.transaction().await.map_err(db)?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(7342651001)")
        .await
        .map_err(db)?;
    for r in runtime_roles {
        let known: bool = tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1)",
                &[r],
            )
            .await
            .map_err(db)?
            .get(0);
        if !known {
            return Err(Error::Invalid(format!("no role {r:?}")));
        }
    }
    let catalog_revision = install_catalog(&tx).await?;
    let row = match tx
        .query_typed_opt(
            "SELECT id, schema_doc::text FROM fireweed.spaces WHERE tenant = $1 AND space = $2 FOR UPDATE",
            &[(&tenant, Type::TEXT), (&space, Type::TEXT)],
        )
        .await
    {
        Ok(Some(r)) => r,
        Ok(None) => return Err(Error::SpaceNotFound),
        Err(e)
            if e.code()
                .is_some_and(|c| c.code() == "42P01" || c.code() == "3F000") =>
        {
            return Err(Error::SpaceNotFound);
        }
        Err(e) => return Err(db(e)),
    };
    let old: Schema = serde_json::from_str(row.get::<_, &str>(1))
        .map_err(|e| Error::Unavailable(format!("stored schema of {tenant}/{space}: {e}")))?;
    only_revision_declarations_differ(&old, schema)?;
    let spaces = vec![(row.get::<_, i64>(0), schema)];
    let grantees = runtime_roles
        .iter()
        .map(|r| format!("\"{}\"", r.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    if !grantees.is_empty() {
        grant_catalog(&tx, &grantees).await?;
    }
    let mut out = RevisionUpgrade {
        catalog_revision,
        ..RevisionUpgrade::default()
    };
    for (id, stored) in spaces {
        let schema = ddl::schema_name(id);
        let spacewide = tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = 'fw_revision' AND column_name = 'k')",
                &[&schema],
            )
            .await
            .map_err(db)?
            .get::<_, bool>(0);
        let mut carried = 0;
        if spacewide {
            tx.batch_execute(&format!(
                "ALTER TABLE \"{schema}\".fw_revision RENAME TO fw_revision_spacewide"
            ))
            .await
            .map_err(db)?;
            tx.batch_execute(&ddl::revision_table(&schema))
                .await
                .map_err(db)?;
            if let Some(sql) = ddl::revision_rows(&schema, stored) {
                let sql = sql.replace(
                    ", 0)",
                    &format!(", (SELECT n FROM \"{schema}\".fw_revision_spacewide))"),
                );
                carried = tx.execute(sql.as_str(), &[]).await.map_err(db)?;
            }
            tx.batch_execute(&format!("DROP TABLE \"{schema}\".fw_revision_spacewide"))
                .await
                .map_err(db)?;
        }
        tx.batch_execute(&ddl::revision_table(&schema))
            .await
            .map_err(db)?;
        let seeded = carried
            + match ddl::revision_rows(&schema, stored) {
                Some(sql) => tx.execute(sql.as_str(), &[]).await.map_err(db)?,
                None => 0,
            };
        let uncounted: Vec<&String> = stored
            .queues
            .keys()
            .chain(
                stored
                    .tables
                    .iter()
                    .filter(|(_, t)| t.no_revision)
                    .map(|(n, _)| n),
            )
            .collect();
        if !uncounted.is_empty() {
            let queues = uncounted;
            out.removed += tx
                .execute(
                    format!("DELETE FROM \"{schema}\".fw_revision WHERE obj = ANY($1)").as_str(),
                    &[&queues],
                )
                .await
                .map_err(db)?;
        }
        if !grantees.is_empty() {
            tx.batch_execute(&format!(
                "GRANT SELECT, UPDATE ON \"{schema}\".fw_revision TO {grantees}"
            ))
            .await
            .map_err(db)?;
        }
        if &old != stored {
            let id = id.to_string();
            let version = stored.version.to_string();
            let doc = serde_json::to_string(stored).expect("schemas serialize");
            tx.execute_typed(
                "UPDATE fireweed.spaces SET version = $2::bigint, schema_doc = $3::jsonb WHERE id = $1::bigint",
                &[(&id, Type::TEXT), (&version, Type::TEXT), (&doc, Type::TEXT)],
            )
            .await
            .map_err(db)?;
        }
        out.spaces += 1;
        out.created += seeded;
    }
    tx.commit().await.map_err(db)?;
    Ok(out)
}

fn only_revision_declarations_differ(old: &Schema, new: &Schema) -> Result<()> {
    if new.version < old.version {
        return Err(Error::Invalid(
            "the schema version can't go down".to_owned(),
        ));
    }
    let mut counted = old.clone();
    counted.version = new.version;
    for (n, t) in &mut counted.tables {
        match new.tables.get(n) {
            Some(nt) if nt.no_revision && !t.no_revision => t.no_revision = true,
            Some(nt) if !nt.no_revision && t.no_revision => {
                return Err(Error::Invalid(format!(
                    "table {n}: a table without a revision counter can't get one back"
                )));
            }
            _ => {}
        }
    }
    if &counted != new {
        return Err(Error::Invalid(
            "the upgrade may only declare tables without a revision counter; \
             any other change goes through apply_schema"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Runs a program as one transaction (API-008 §Transactions).
pub async fn execute(c: &mut Client, tenant: &str, space: &str, p: &Program) -> Result<Response> {
    execute_with_clock(c, tenant, space, p, None).await
}

#[cfg(feature = "telemetry")]
async fn execute_with_clock(
    c: &mut Client,
    tenant: &str,
    space: &str,
    p: &Program,
    clock: Option<&Clock>,
) -> Result<Response> {
    let start = telemetry::start_execute();
    let result = execute_inner(c, tenant, space, p, clock).await;
    telemetry::execute(start, &result);
    result
}

#[cfg(not(feature = "telemetry"))]
use execute_inner as execute_with_clock;

async fn execute_inner(
    c: &mut Client,
    tenant: &str,
    space: &str,
    p: &Program,
    clock: Option<&Clock>,
) -> Result<Response> {
    check::space_ids(tenant, space)?;
    let request = check::request(p)?;
    let achieved = achieved_durability(p);
    let sync = match achieved {
        Some(Durability::FireAndForget) => SyncCommit::Off,
        Some(_) => SyncCommit::ForceOn,
        None => SyncCommit::Leave,
    };
    for _attempt in 0..RETRIES {
        let settings = setup(sync, clock)?;
        let begun = begin_programs(c, (tenant, space), settings, reads_a_page(p), writes(p)).await;
        let (tx, settings) = match begun {
            Ok(x) => x,
            Err(a) => {
                settle_attempt(a, "execute", _attempt + 2)?;
                continue;
            }
        };
        match program(
            &tx,
            (tenant, space),
            None,
            p,
            &request,
            &settings,
            achieved,
            TxPages::default(),
        )
        .await
        {
            Ok(ran) => {
                if let Err(a) =
                    run::bump_revision(tx.client(), &ran.schema, &ran.after.written).await
                {
                    rollback_attempt(tx, a, "execute", _attempt + 2).await?;
                    continue;
                }
                let r = ran.resp;
                if achieved == Some(Durability::Durable) {
                    match tx.batch_execute(FLUSH_RECORD).await {
                        Ok(_) => {}
                        Err(e) => {
                            rollback_attempt(tx, e.into(), "execute", _attempt + 2).await?;
                            continue;
                        }
                    }
                }
                if matches!(sync, SyncCommit::ForceOn) {
                    tx.batch_execute(FORCE_SYNC_ON).await.map_err(db)?;
                }
                match tx.commit().await {
                    Ok(()) => return Ok(r),
                    Err(e) if retryable(&e) => {
                        #[cfg(feature = "telemetry")]
                        commit_retry(&e, "execute", _attempt + 2);
                        continue;
                    }
                    Err(e) => return Err(db(e)),
                }
            }
            Err(a) => {
                rollback_attempt(tx, a, "execute", _attempt + 2).await?;
                continue;
            }
        }
    }
    Err(Error::Contention)
}

/// Runs independent programs in one space as one transaction with one commit (API-008 §Batches).
pub async fn execute_batch(
    c: &mut Client,
    tenant: &str,
    space: &str,
    programs: &[Program],
) -> Result<Vec<Result<Response>>> {
    execute_batch_with_clock(c, tenant, space, programs, None).await
}

#[cfg(feature = "telemetry")]
async fn execute_batch_with_clock(
    c: &mut Client,
    tenant: &str,
    space: &str,
    programs: &[Program],
    clock: Option<&Clock>,
) -> Result<Vec<Result<Response>>> {
    let start = telemetry::start_batch();
    let result = execute_batch_inner(c, tenant, space, programs, clock).await;
    telemetry::batch(start, programs.len(), &result);
    result
}

#[cfg(not(feature = "telemetry"))]
use execute_batch_inner as execute_batch_with_clock;

async fn execute_batch_inner(
    c: &mut Client,
    tenant: &str,
    space: &str,
    programs: &[Program],
    clock: Option<&Clock>,
) -> Result<Vec<Result<Response>>> {
    check::space_ids(tenant, space)?;
    if programs.len() > check::MAX_BATCH {
        return Err(Error::Invalid(format!(
            "a batch has at most {} programs",
            check::MAX_BATCH
        )));
    }
    let requests: Vec<_> = programs.iter().map(check::request).collect();
    let mut out: Vec<Option<Result<Response>>> = requests
        .iter()
        .map(|r| r.as_ref().err().cloned().map(Err))
        .collect();
    for _attempt in 0..RETRIES {
        let pending: Vec<usize> = (0..programs.len()).filter(|&i| out[i].is_none()).collect();
        if pending.is_empty() {
            break;
        }
        let any_durable = pending
            .iter()
            .any(|&i| achieved_durability(&programs[i]) == Some(Durability::Durable));
        let any_async = pending
            .iter()
            .any(|&i| achieved_durability(&programs[i]) == Some(Durability::FireAndForget));
        let sync = if any_durable {
            SyncCommit::ForceOn
        } else if any_async {
            SyncCommit::Off
        } else {
            SyncCommit::Leave
        };
        let settings = setup(sync, clock)?;
        let paged = pending.iter().any(|&i| reads_a_page(&programs[i]));
        let writing = pending.iter().any(|&i| writes(&programs[i]));
        let begun = begin_programs(c, (tenant, space), settings, paged, writing).await;
        let (tx, settings) = match begun {
            Ok(x) => x,
            Err(a) => {
                settle_attempt(a, "execute_batch", _attempt + 2)?;
                continue;
            }
        };
        let sp = match load_in_tx(&tx, tenant, space, &settings).await {
            Ok(Some(sp)) => sp,
            Ok(None) => {
                let _ = tx.rollback().await;
                return Err(Error::SpaceNotFound);
            }
            Err(a) => {
                rollback_attempt(tx, a, "execute_batch", _attempt + 2).await?;
                continue;
            }
        };
        let mut done = vec![];
        let mut state = TxPages::default();
        #[cfg(feature = "telemetry")]
        let mut retry_details = Vec::new();
        for &i in &pending {
            let Ok(request) = &requests[i] else { continue };
            let p = &programs[i];
            let achieved = achieved_durability(p);
            let mut r = program(
                &tx,
                (tenant, space),
                Some(&sp),
                p,
                request,
                "",
                achieved,
                state.clone(),
            )
            .await;
            if r.is_ok()
                && achieved == Some(Durability::Durable)
                && let Err(e) = tx.batch_execute(FLUSH_RECORD).await
            {
                r = Err(e.into());
            }
            let undo = if r.is_ok() {
                "RELEASE SAVEPOINT open"
            } else {
                "ROLLBACK TO SAVEPOINT open; RELEASE SAVEPOINT open"
            };
            tx.batch_execute(undo).await.map_err(db)?;
            match r {
                Ok(ran) => {
                    state = ran.after;
                    done.push((i, Ok(ran.resp)));
                }
                Err(Attempt::Failed(e) | Attempt::LockWait(e)) => done.push((i, Err(e))),
                Err(Attempt::Retry {
                    #[cfg(feature = "telemetry")]
                    detail,
                }) => {
                    #[cfg(feature = "telemetry")]
                    if _attempt + 1 < RETRIES
                        && let Some(detail) = detail
                    {
                        retry_details.push(detail);
                    }
                }
            }
        }
        if let Err(a) = run::bump_revision(tx.client(), &sp.schema_name, &state.written).await {
            rollback_attempt(tx, a, "execute_batch", _attempt + 2).await?;
            continue;
        }
        if matches!(sync, SyncCommit::ForceOn) {
            tx.batch_execute(FORCE_SYNC_ON).await.map_err(db)?;
        }
        match tx.commit().await {
            Ok(()) => {
                done.into_iter().for_each(|(i, r)| out[i] = Some(r));
                #[cfg(feature = "telemetry")]
                for detail in retry_details {
                    detail.emit("execute_batch", _attempt + 2);
                }
            }
            Err(e) if retryable(&e) => {
                #[cfg(feature = "telemetry")]
                commit_retry(&e, "execute_batch", _attempt + 2);
            }
            Err(e) => return Err(db(e)),
        }
    }
    Ok(out
        .into_iter()
        .map(|r| r.unwrap_or(Err(Error::Contention)))
        .collect())
}

const FLUSH_RECORD: &str = "SELECT pg_catalog.pg_logical_emit_message(true, 'fireweed', '')";

const FORCE_SYNC_ON: &str = concat!(
    "SELECT pg_catalog.set_config('synchronous_commit', CASE WHEN ",
    "pg_catalog.current_setting('synchronous_commit') OPERATOR(pg_catalog.=) 'off' THEN 'on' ",
    "ELSE pg_catalog.current_setting('synchronous_commit') END, true);"
);

fn achieved_durability(p: &Program) -> Option<Durability> {
    if p.request_id.is_none() && !writes(p) {
        return match p.durability {
            Some(Durability::Durable) => Some(Durability::Durable),
            _ => None,
        };
    }
    match p.durability {
        Some(Durability::FireAndForget) => Some(Durability::FireAndForget),
        _ => Some(Durability::Durable),
    }
}

#[derive(Clone, Copy)]
enum SyncCommit {
    Off,
    ForceOn,
    Leave,
}

fn setup(sync: SyncCommit, clock: Option<&Clock>) -> Result<String> {
    let mut s = String::from(
        "SET LOCAL TimeZone = 'UTC'; SET LOCAL statement_timeout = '5s'; \
         SET LOCAL enable_seqscan = off;",
    );
    match sync {
        SyncCommit::Off => s.push_str(" SET LOCAL synchronous_commit = off;"),
        SyncCommit::ForceOn | SyncCommit::Leave => {}
    }
    clock_setting(s, clock)
}

fn writes(p: &Program) -> bool {
    p.statements.iter().any(fireweed_dsl::Statement::writes)
}

fn share_with_retire(tenant: &str, space: &str) -> String {
    format!(
        " SELECT pg_catalog.pg_advisory_xact_lock_shared({});",
        retire_lock_key(tenant, space)
    )
}

fn retire_lock_key(tenant: &str, space: &str) -> i64 {
    let bytes = ["fireweed retire", tenant, space].join("\0");
    bytes.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    }) as i64
}

fn clock_setting(mut settings: String, clock: Option<&Clock>) -> Result<String> {
    use std::fmt::Write;

    if let Some(clock) = clock {
        let at = clock();
        let micros =
            time::parse(&at).ok_or_else(|| Error::Invalid(format!("not a timestamp: {at:?}")))?;
        write!(
            settings,
            " SET LOCAL fireweed.now = '{}';",
            time::format(micros)
        )
        .unwrap();
    }
    Ok(settings)
}

#[cfg(feature = "telemetry")]
fn commit_retry(e: &tokio_postgres::Error, operation: &'static str, next_attempt: usize) {
    if next_attempt <= RETRIES
        && let Some(detail) =
            telemetry::Retry::capture(telemetry::Phase::Commit, e.code().unwrap().code())
    {
        detail.emit(operation, next_attempt);
    }
}

#[cfg(feature = "telemetry")]
struct SqlFailure {
    error: tokio_postgres::Error,
    phase: telemetry::Phase,
}

macro_rules! pg_query {
    ($future:expr, $phase:ident) => {{
        #[cfg(feature = "telemetry")]
        let future = futures::TryFutureExt::map_err($future, |error| SqlFailure {
            error,
            phase: telemetry::Phase::$phase,
        });
        #[cfg(not(feature = "telemetry"))]
        let future = $future;
        future
    }};
}

#[cfg(not(feature = "telemetry"))]
type SqlFailure = tokio_postgres::Error;

fn missing_catalog(failure: &SqlFailure) -> bool {
    #[cfg(feature = "telemetry")]
    let failure = &failure.error;
    failure
        .code()
        .is_some_and(|c| matches!(c.code(), "42883" | "3F000" | "42P01"))
}

async fn load_in_tx(
    tx: &Transaction<'_>,
    tenant: &str,
    space: &str,
    setup: &str,
) -> std::result::Result<Option<Space>, Attempt> {
    let params: [(&(dyn ToSql + Sync), Type); 2] = [(&tenant, Type::TEXT), (&space, Type::TEXT)];
    let select = format!(
        "SELECT s.id, s.schema_doc::text, c.installed FROM (SELECT {} AS installed) c \
         LEFT JOIN fireweed.spaces s ON s.tenant = $1 AND s.space = $2",
        ddl::installed_revision()
    );
    let (_, r) = match futures::try_join!(
        pg_query!(tx.batch_execute(setup), Load),
        pg_query!(tx.query_typed_one(&select, &params), Load),
    ) {
        Ok(x) => x,
        Err(e) if missing_catalog(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    check_catalog(r.get(2))?;
    let Some(id) = r.get::<_, Option<i64>>(0) else {
        return Ok(None);
    };
    let schema: Schema = serde_json::from_str(r.get::<_, &str>(1))
        .map_err(|e| Attempt::Failed(Error::Unavailable(format!("stored schema: {e}"))))?;
    Ok(Some(Space {
        id,
        schema_name: ddl::schema_name(id),
        schema,
    }))
}

pub(crate) enum Attempt {
    Retry {
        #[cfg(feature = "telemetry")]
        detail: Option<telemetry::Retry>,
    },
    Failed(Error),
    LockWait(Error),
}

fn lock_timeout(e: &tokio_postgres::Error) -> bool {
    e.code().is_some_and(|c| c.code() == "55P03")
}

impl From<tokio_postgres::Error> for Attempt {
    fn from(e: tokio_postgres::Error) -> Self {
        #[cfg(feature = "telemetry")]
        return SqlFailure {
            error: e,
            phase: telemetry::Phase::Program,
        }
        .into();
        #[cfg(not(feature = "telemetry"))]
        if retryable(&e) {
            Attempt::Retry {}
        } else if lock_timeout(&e) {
            Attempt::LockWait(db(e))
        } else {
            Attempt::Failed(db(e))
        }
    }
}

#[cfg(feature = "telemetry")]
impl From<SqlFailure> for Attempt {
    fn from(failure: SqlFailure) -> Self {
        let SqlFailure { error, phase } = failure;
        if retryable(&error) {
            Attempt::Retry {
                detail: telemetry::Retry::capture(phase, error.code().unwrap().code()),
            }
        } else if lock_timeout(&error) {
            Attempt::LockWait(db(error))
        } else {
            Attempt::Failed(db(error))
        }
    }
}

impl From<Error> for Attempt {
    fn from(e: Error) -> Self {
        Attempt::Failed(e)
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "program takes eight parameters: the transaction, the tenant and space, the loaded space, the page, the request, the setup SQL, the durability and the transaction state before"
)]
async fn program(
    tx: &Transaction<'_>,
    (tenant, space): (&str, &str),
    loaded: Option<&Space>,
    p: &Program,
    request: &check::Request,
    setup: &str,
    durability: Option<Durability>,
    before: TxPages,
) -> std::result::Result<Ran, Attempt> {
    let owned_sp: Option<Space>;
    let sp: &Space;
    let mut replay_row: Option<(Option<String>, Option<String>)> = None;

    if let Some(existing) = loaded
        && p.request_id.is_none()
    {
        tx.batch_execute(&format!("{setup} SAVEPOINT open; SAVEPOINT program;"))
            .await?;
        sp = existing;
    } else {
        let rid = p.request_id.clone();
        let fp = request.fingerprint.clone().unwrap_or_default();
        let issued = request.issued_at.map(fireweed_dsl::time::format);
        let open = open_statement();
        let open_params: [(&(dyn ToSql + Sync), Type); 5] = [
            (&tenant, Type::TEXT),
            (&space, Type::TEXT),
            (&rid, Type::TEXT),
            (&fp, Type::TEXT),
            (&issued, Type::TEXT),
        ];
        let first = format!("{setup} SAVEPOINT open;");
        let (_, row, _) = match futures::try_join!(
            pg_query!(tx.batch_execute(&first), Program),
            pg_query!(tx.query_typed_one(&open, &open_params), Load),
            pg_query!(tx.batch_execute("SAVEPOINT program"), Program),
        ) {
            Ok(x) => x,
            Err(e) if missing_catalog(&e) => return Err(Attempt::Failed(Error::SpaceNotFound)),
            Err(e) => return Err(e.into()),
        };
        check_catalog(row.get(6))?;
        let Some(id) = row.get::<_, Option<i64>>(0) else {
            return Err(Attempt::Failed(Error::SpaceNotFound));
        };
        if row.get::<_, bool>(5) {
            return Err(Attempt::Failed(Error::RequestExpired));
        }
        sp = match loaded {
            Some(existing) => existing,
            None => {
                let schema: Schema = serde_json::from_str(row.get::<_, &str>(1)).map_err(|e| {
                    Attempt::Failed(Error::Unavailable(format!("stored schema: {e}")))
                })?;
                owned_sp = Some(Space {
                    id,
                    schema_name: ddl::schema_name(id),
                    schema,
                });
                owned_sp.as_ref().unwrap()
            }
        };
        if !row.get::<_, bool>(4) {
            replay_row = Some((row.get(2), row.get(3)));
        }
    }

    let r = check::resolve_checked(&sp.schema, p)?;
    if let Some((rfp, rresp)) = replay_row {
        if rfp.as_deref() != request.fingerprint.as_deref() {
            return Err(Attempt::Failed(Error::RequestIdConflict));
        }
        let mut resp: Response = serde_json::from_str(rresp.as_deref().unwrap_or("null"))
            .map_err(|e| Attempt::Failed(Error::Unavailable(format!("stored response: {e}"))))?;
        run::rehydrate_claims(tx.client(), sp, &r, &mut resp).await?;
        resp.durability = durability;
        resp.replayed = true;
        return Ok(Ran {
            resp,
            after: before,
            schema: sp.schema_name.clone(),
        });
    }
    let (pending, mut after) = plan_pages(p, &r, before.clone())?;
    let mut results = fireweed_dsl::exec::Results::default();
    for (st, pending) in r.statements.iter().zip(pending) {
        let outcome = pending_revision(run::statement(tx.client(), sp, st).await?, pending);
        if !results.push(outcome) {
            break;
        }
    }
    let is_rejected = results.is_rejected();
    let resp = results.response(p.request_id.clone(), durability);
    if is_rejected {
        tx.batch_execute("ROLLBACK TO SAVEPOINT program").await?;
        after = before;
    }
    let ran = |resp| Ran {
        resp,
        after,
        schema: sp.schema_name.clone(),
    };
    let Some(rid) = &p.request_id else {
        return Ok(ran(resp));
    };
    let recorded = fireweed_dsl::exec::compact_claims(&r, &resp);
    let mut q = Q::default();
    let (id, doc) = (
        q.bind(Some(rid.clone())),
        q.bind(Some(
            serde_json::to_string(&recorded).expect("responses serialize"),
        )),
    );
    q.sql = format!(
        "UPDATE \"{}\".fw_requests SET response = {doc}::jsonb WHERE request_id = {id}",
        sp.schema_name
    );
    rows(tx.client(), &q).await?;
    Ok(ran(resp))
}

struct Ran {
    resp: Response,
    after: TxPages,
    schema: String,
}

fn settle_attempt(a: Attempt, _operation: &'static str, _next_attempt: usize) -> Result<()> {
    match a {
        Attempt::Retry {
            #[cfg(feature = "telemetry")]
            detail,
        } => {
            #[cfg(feature = "telemetry")]
            if let Some(detail) = detail {
                detail.emit(_operation, _next_attempt);
            }
            Ok(())
        }
        Attempt::Failed(e) | Attempt::LockWait(e) => Err(e),
    }
}

async fn rollback_attempt(
    tx: Transaction<'_>,
    a: Attempt,
    operation: &'static str,
    next_attempt: usize,
) -> Result<()> {
    match a {
        Attempt::Retry { .. } => {
            tx.rollback().await.map_err(db)?;
            settle_attempt(a, operation, next_attempt)
        }
        Attempt::Failed(e) | Attempt::LockWait(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

pub async fn sweep(c: &mut Client, tenant: &str, space: &str, batch: u32) -> Result<Swept> {
    sweep_with_clock(c, tenant, space, batch, None).await
}

async fn sweep_with_clock(
    c: &mut Client,
    tenant: &str,
    space: &str,
    batch: u32,
    clock: Option<&Clock>,
) -> Result<Swept> {
    check::space_ids(tenant, space)?;
    let batch = batch.min(check::MAX_SWEEP_BATCH);
    let (id, schema) = load(c, tenant, space).await?.ok_or(Error::SpaceNotFound)?;
    let sp = Space {
        id,
        schema_name: ddl::schema_name(id),
        schema,
    };
    let settings = clock_setting(
        "SET LOCAL TimeZone = 'UTC'; SET LOCAL statement_timeout = '5s';".into(),
        clock,
    )?;
    let tx = c.transaction().await.map_err(db)?;
    tx.batch_execute(&settings).await.map_err(db)?;
    let out = run::sweep(tx.client(), &sp, batch as i64)
        .await
        .map_err(|a| match a {
            Attempt::Failed(e) | Attempt::LockWait(e) => e,
            _ => Error::Unavailable("the sweep must be retried".into()),
        })?;
    tx.commit().await.map_err(db)?;
    #[cfg(feature = "telemetry")]
    telemetry::sweep(&out);
    Ok(out)
}

/// Removes a finished run's or campaign's rows by its declared type, at most `batch`
/// rows per object, in one durable transaction (API-008 §Retiring finished data).
pub async fn retire(
    c: &mut Client,
    tenant: &str,
    space: &str,
    kind: &str,
    value: &serde_json::Value,
    batch: u32,
) -> Result<Retired> {
    retire_with_clock(c, tenant, space, kind, value, batch, None).await
}

async fn retire_with_clock(
    c: &mut Client,
    tenant: &str,
    space: &str,
    kind: &str,
    value: &serde_json::Value,
    batch: u32,
    clock: Option<&Clock>,
) -> Result<Retired> {
    check::space_ids(tenant, space)?;
    for _ in 0..RETRIES {
        let mut settings = setup(SyncCommit::ForceOn, clock)?;
        settings.push_str(&format!(
            " SET LOCAL lock_timeout = '{RETIRE_LOCK_TIMEOUT_MS}ms';"
        ));
        let tx = begin(c, false).await?;
        let progress = match retire_in(&tx, (tenant, space), &settings, kind, value, batch).await {
            Ok(p) => p,
            Err(Attempt::Retry { .. } | Attempt::LockWait(_)) => {
                tx.rollback().await.map_err(db)?;
                continue;
            }
            Err(Attempt::Failed(e)) => {
                let _ = tx.rollback().await;
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(()) => return Ok(progress.retired),
            Err(e) if retryable(&e) || lock_timeout(&e) => continue,
            Err(e) => return Err(db(e)),
        }
    }
    Err(Error::Contention)
}

async fn retire_in(
    tx: &Transaction<'_>,
    (tenant, space): (&str, &str),
    settings: &str,
    kind: &str,
    value: &serde_json::Value,
    batch: u32,
) -> std::result::Result<fireweed_dsl::retire::Progress, Attempt> {
    let sp = load_in_tx(tx, tenant, space, settings)
        .await?
        .ok_or(Error::SpaceNotFound)?;
    let mut progress = fireweed_dsl::retire::Progress::default();
    let (checks, deletes): (Vec<_>, Vec<_>) =
        fireweed_dsl::retire::plan(&sp.schema, kind, value, batch)?
            .into_iter()
            .partition(|st| matches!(st, check::RStatement::Select(_)));
    run::refuse_unfinished(tx.client(), &sp, &checks).await?;
    for st in &deletes {
        progress.record(st, run::statement(tx.client(), &sp, st).await?)?;
    }
    if progress.retired.deleted == 0 {
        return Ok(progress);
    }
    run::hold_off_writers(tx.client(), &sp, retire_lock_key(tenant, space)).await?;
    let now = load_in_tx(tx, tenant, space, "")
        .await?
        .ok_or(Error::SpaceNotFound)?;
    if now.schema.retire.get(kind) != sp.schema.retire.get(kind) {
        return Err(Attempt::Retry {
            #[cfg(feature = "telemetry")]
            detail: None,
        });
    }
    run::refuse_unfinished(tx.client(), &sp, &checks).await?;
    run::bump_revision(tx.client(), &sp.schema_name, &progress.written).await?;
    tx.batch_execute(FORCE_SYNC_ON).await?;
    Ok(progress)
}

const NEXT_DUE_CHUNK: usize = 100;

/// The earliest time a claim gets an item from each queue, in the order asked
/// (API-008 §Next due): one statement for the schema names of the whole list,
/// then one statement per 100 queues. It writes nothing.
pub async fn next_due(c: &Client, queues: &[QueueAddress]) -> Result<Vec<Result<Option<String>>>> {
    let mut out: Vec<Option<Result<Option<String>>>> = vec![None; queues.len()];
    let mut open: Vec<usize> = Vec::new();
    for (i, q) in queues.iter().enumerate() {
        match check::space_ids(&q.tenant, &q.space) {
            Ok(()) => open.push(i),
            Err(e) => out[i] = Some(Err(e)),
        }
    }
    let spaces = resolve_spaces(c, queues, &open).await?;
    let mut ready: Vec<(usize, String, MaxAttempts, String)> = Vec::new();
    for &i in &open {
        let q = &queues[i];
        match spaces.get(&(q.tenant.as_str(), q.space.as_str())) {
            None => out[i] = Some(Err(Error::SpaceNotFound)),
            Some((id, schema)) => match schema.queues.get(&q.queue) {
                None => {
                    out[i] = Some(Err(Error::Invalid(format!("unknown queue {:?}", q.queue))));
                }
                Some(decl) => {
                    let schema_name = ddl::schema_name(*id);
                    ready.push((
                        i,
                        ddl::queue_table(&schema_name, &q.queue),
                        decl.max_attempts,
                        schema_name,
                    ));
                }
            },
        }
    }
    for chunk in ready.chunks(NEXT_DUE_CHUNK) {
        match due_chunk(c, queues, chunk).await {
            Ok(times) => {
                for ((i, ..), t) in chunk.iter().zip(times) {
                    out[*i] = Some(Ok(t));
                }
            }
            Err(e) if missing_object(&e) => {
                for item in chunk {
                    out[item.0] = Some(
                        match due_chunk(c, queues, std::slice::from_ref(item)).await {
                            Ok(mut t) => Ok(t.remove(0)),
                            Err(e) if missing_object(&e) => Err(Error::SpaceNotFound),
                            Err(e) => return Err(db(e)),
                        },
                    );
                }
            }
            Err(e) => return Err(db(e)),
        }
    }
    Ok(out
        .into_iter()
        .map(|r| r.expect("every queue is answered"))
        .collect())
}

fn missing_object(e: &tokio_postgres::Error) -> bool {
    e.code()
        .is_some_and(|c| matches!(c.code(), "42P01" | "3F000"))
}

type Spaces<'a> = std::collections::HashMap<(&'a str, &'a str), (i64, Schema)>;

async fn resolve_spaces<'a>(
    c: &Client,
    queues: &'a [QueueAddress],
    open: &[usize],
) -> Result<Spaces<'a>> {
    let mut seen = std::collections::HashSet::new();
    let (mut tenants, mut names): (Vec<&str>, Vec<&str>) = (Vec::new(), Vec::new());
    for &i in open {
        let q = &queues[i];
        if seen.insert((q.tenant.as_str(), q.space.as_str())) {
            tenants.push(&q.tenant);
            names.push(&q.space);
        }
    }
    let rows = match c
        .query_typed(
            "SELECT s.tenant, s.space, s.id, s.schema_doc::text FROM fireweed.spaces s \
             JOIN unnest($1::text[], $2::text[]) AS w(tenant, space) \
             ON s.tenant = w.tenant AND s.space = w.space",
            &[(&tenants, Type::TEXT_ARRAY), (&names, Type::TEXT_ARRAY)],
        )
        .await
    {
        Ok(r) => r,
        Err(e) if missing_object(&e) => return Ok(Spaces::new()),
        Err(e) => return Err(db(e)),
    };
    let mut found: std::collections::HashMap<(String, String), (i64, Schema)> =
        std::collections::HashMap::new();
    for r in rows {
        let schema = serde_json::from_str(r.get::<_, &str>(3))
            .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
        found.insert((r.get(0), r.get(1)), (r.get(2), schema));
    }
    let mut out = Spaces::new();
    for &i in open {
        let q = &queues[i];
        if let Some(v) = found.get(&(q.tenant.clone(), q.space.clone())) {
            out.insert((q.tenant.as_str(), q.space.as_str()), v.clone());
        }
    }
    Ok(out)
}

async fn due_chunk(
    c: &Client,
    queues: &[QueueAddress],
    chunk: &[(usize, String, MaxAttempts, String)],
) -> std::result::Result<Vec<Option<String>>, tokio_postgres::Error> {
    let mut branches = Vec::with_capacity(chunk.len());
    let mut params: Vec<&str> = Vec::with_capacity(chunk.len());
    for (n, (i, table, max, schema)) in chunk.iter().enumerate() {
        params.push(&queues[*i].queue);
        let exhausted = match max {
            MaxAttempts::Unlimited => "false".to_string(),
            MaxAttempts::Count(k) => format!("o.attempts >= {k}"),
        };
        branches.push(format!(
            "SELECT {n} AS n, (SELECT floor(extract(epoch FROM o.due_at) * 1000000)::bigint FROM {table} o \
             WHERE o.state IN ('pending', 'leased') \
             AND (o.state = 'pending' OR NOT ({exhausted})) \
             AND NOT EXISTS (SELECT 1 FROM \"{schema}\".fw_queue_state p WHERE p.queue = ${p} AND p.paused) \
             ORDER BY o.due_at LIMIT 1) AS due",
            p = n + 1
        ));
    }
    let typed: Vec<(&(dyn ToSql + Sync), Type)> = params
        .iter()
        .map(|p| (p as &(dyn ToSql + Sync), Type::TEXT))
        .collect();
    let rows = c.query_typed(&branches.join(" UNION ALL "), &typed).await?;
    let mut times = vec![None; chunk.len()];
    for r in rows {
        let n: i32 = r.get(0);
        let us: Option<i64> = r.get(1);
        times[n as usize] = us.map(time::format);
    }
    Ok(times)
}
