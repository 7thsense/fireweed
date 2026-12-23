//! PostgreSQL executor for Fireweed's data-plane DSL (API-008).

#![forbid(unsafe_code)]

mod ddl;
mod executor;
mod lower;
mod run;
#[cfg(feature = "telemetry")]
mod telemetry;

use fireweed_dsl::check;
use fireweed_dsl::time::{self, Clock};
use fireweed_dsl::{Applied, Durability, Error, Program, Response, Result, Schema, Swept};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Row, Transaction};

use ddl::catalog;
pub use executor::PgExecutor;
use lower::Q;

const RETRIES: usize = 5;

const SCHEMA_LOCK_TIMEOUT_MS: u64 = 4_000;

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

pub(crate) async fn rows(
    tx: &Transaction<'_>,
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

/// The stored schema of a space, if it exists.
pub async fn get_schema(c: &Client, tenant: &str, space: &str) -> Result<Option<Schema>> {
    check::space_ids(tenant, space)?;
    Ok(load(c, tenant, space).await?.map(|(_, s)| s))
}

/// Creates a space, or changes its schema (API-008 §Changing a schema).
pub async fn apply_schema(
    c: &mut Client,
    tenant: &str,
    space: &str,
    schema: &Schema,
    expected: Option<i64>,
) -> Result<Applied> {
    check::space_ids(tenant, space)?;
    check::schema(schema)?;
    let tx = c.transaction().await.map_err(db)?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(7342651001)")
        .await
        .map_err(db)?;
    let catalog_ready: bool = tx
        .query_one(
            &format!(
                "SELECT EXISTS (
                   SELECT 1 FROM information_schema.columns
                   WHERE table_schema = 'fireweed' AND table_name = 'spaces' AND column_name = 'horizon'
                 ) AND to_regprocedure('fireweed.open_space(text,text,text,text,timestamptz)') IS NOT NULL
                   AND to_regprocedure('fireweed.json_append(jsonb,text[],jsonb,integer)') IS NOT NULL
                   AND EXISTS (
                     SELECT 1 FROM pg_catalog.pg_proc
                      WHERE oid = to_regprocedure('fireweed.json_set(jsonb,text[],jsonb)')
                        AND strpos(prosrc, '{}:' ) > 0
                   )",
                ddl::CATALOG_REVISION
            ),
            &[],
        )
        .await
        .map_err(db)?
        .get(0);
    if !catalog_ready {
        tx.batch_execute(&catalog()).await.map_err(db)?;
    }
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
                .query_typed_one(
                    "INSERT INTO fireweed.spaces (tenant, space, version, schema_doc) VALUES ($1, $2, $3::bigint, $4::jsonb) RETURNING id",
                    &[(&tenant, Type::TEXT), (&space, Type::TEXT), (&version, Type::TEXT), (&doc, Type::TEXT)],
                )
                .await
                .map_err(db)?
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
        let tx = c.transaction().await.map_err(db)?;
        match program(&tx, tenant, space, None, p, &request, &settings, achieved).await {
            Ok(r) => {
                if achieved == Some(Durability::Durable) {
                    match tx.batch_execute(FLUSH_RECORD).await {
                        Ok(_) => {}
                        Err(e) => match e.into() {
                            Attempt::Retry {
                                #[cfg(feature = "telemetry")]
                                detail,
                            } => {
                                #[cfg(feature = "telemetry")]
                                if let Some(detail) = detail {
                                    detail.emit("execute", _attempt + 2);
                                }
                                continue;
                            }
                            Attempt::Failed(e) => return Err(e),
                        },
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
            Err(Attempt::Retry {
                #[cfg(feature = "telemetry")]
                detail,
            }) => {
                #[cfg(feature = "telemetry")]
                if let Some(detail) = detail {
                    detail.emit("execute", _attempt + 2);
                }
                continue;
            }
            Err(Attempt::Failed(e)) => return Err(e),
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
        let tx = c.transaction().await.map_err(db)?;
        let sp = match load_in_tx(&tx, tenant, space, &settings).await {
            Ok(Some(sp)) => sp,
            Ok(None) => return Err(Error::SpaceNotFound),
            Err(Attempt::Retry {
                #[cfg(feature = "telemetry")]
                detail,
            }) => {
                #[cfg(feature = "telemetry")]
                if let Some(detail) = detail {
                    detail.emit("execute_batch", _attempt + 2);
                }
                continue;
            }
            Err(Attempt::Failed(e)) => return Err(e),
        };
        let mut done = vec![];
        #[cfg(feature = "telemetry")]
        let mut retry_details = Vec::new();
        for &i in &pending {
            let Ok(request) = &requests[i] else { continue };
            let p = &programs[i];
            let achieved = achieved_durability(p);
            let mut r = program(&tx, tenant, space, Some(&sp), p, request, "", achieved).await;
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
                Ok(resp) => done.push((i, Ok(resp))),
                Err(Attempt::Failed(e)) => done.push((i, Err(e))),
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
    if p.request_id.is_none() && !p.statements.iter().any(fireweed_dsl::Statement::writes) {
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
    let (_, row) = match futures::try_join!(
        pg_query!(tx.batch_execute(setup), Load),
        pg_query!(
            tx.query_typed_opt(
                "SELECT id, schema_doc::text FROM fireweed.spaces WHERE tenant = $1 AND space = $2",
                &params,
            ),
            Load
        ),
    ) {
        Ok(x) => x,
        Err(e) if missing_catalog(&e) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let Some(r) = row else { return Ok(None) };
    let id: i64 = r.get(0);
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

#[allow(clippy::too_many_arguments)]
async fn program(
    tx: &Transaction<'_>,
    tenant: &str,
    space: &str,
    loaded: Option<&Space>,
    p: &Program,
    request: &check::Request,
    setup: &str,
    durability: Option<Durability>,
) -> std::result::Result<Response, Attempt> {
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
        let open = "SELECT space_id, schema_doc, fingerprint, response, fresh, expired \
                    FROM fireweed.open_space($1, $2, $3, $4, $5::timestamptz)";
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
            pg_query!(tx.query_typed_one(open, &open_params), Load),
            pg_query!(tx.batch_execute("SAVEPOINT program"), Program),
        ) {
            Ok(x) => x,
            Err(e) if missing_catalog(&e) => return Err(Attempt::Failed(Error::SpaceNotFound)),
            Err(e) => return Err(e.into()),
        };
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
        run::rehydrate_claims(tx, sp, &r, &mut resp).await?;
        resp.durability = durability;
        resp.replayed = true;
        return Ok(resp);
    }
    let mut results = fireweed_dsl::exec::Results::default();
    for st in &r.statements {
        if !results.push(run::statement(tx, sp, st).await?) {
            break;
        }
    }
    let is_rejected = results.is_rejected();
    let resp = results.response(p.request_id.clone(), durability);
    if is_rejected {
        tx.batch_execute("ROLLBACK TO SAVEPOINT program").await?;
    }
    let Some(rid) = &p.request_id else {
        return Ok(resp);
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
    rows(tx, &q).await?;
    Ok(resp)
}

/// Writes back time-driven state and deletes what retention has expired, at most
/// `batch` rows per object (API-008 §Time). Rows other transactions hold are skipped.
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
    let out = run::sweep(&tx, &sp, batch as i64).await.map_err(db)?;
    tx.commit().await.map_err(db)?;
    #[cfg(feature = "telemetry")]
    telemetry::sweep(&out);
    Ok(out)
}
