//! PostgreSQL executor for Fireweed's data-plane DSL (API-008).
//!
//! [`PgExecutor`] implements [`fireweed_dsl::Executor`] over a pool of
//! connections, so a consumer can hold it as a `dyn Executor`.
//! `apply_schema` creates a space's tables and indexes from its schema,
//! `execute` runs a program as one transaction of plain SQL statements over
//! those tables, and `sweep` writes back time-driven state and deletes what
//! retention has expired.
//!
//! The same operations are free functions over one connection, for a caller
//! that keeps its own. They keep nothing in the process between calls: each
//! call reads the space's schema from the database, checks the program
//! against it, and runs it. Queries are sent unprepared with text parameters
//! (`query_typed`), so each costs one round trip.

#![forbid(unsafe_code)]

mod ddl;
mod executor;
mod lower;
mod run;
#[cfg(feature = "telemetry")]
mod telemetry;

use fireweed_dsl::check;
use fireweed_dsl::exec::{TxPages, pending_revision, plan_pages};
use fireweed_dsl::time::{self, Clock};
use fireweed_dsl::{Applied, Durability, Error, Program, Response, Result, Schema, Swept};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Row, Transaction};

use ddl::catalog;
pub use executor::PgExecutor;
use lower::Q;

/// How many times a program retries a deadlock or serialization failure.
const RETRIES: usize = 5;

// Keep the schema lock wait below the 5 s statement timeout so lock waits
// reach their own deadline first.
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
        // Data exceptions: a value didn't convert (a bad timestamp, an
        // overflow, a body path that isn't a number).
        Some(d) if d.code().code().starts_with("22") => Error::Invalid(d.message().to_owned()),
        Some(d) => Error::Unavailable(format!("{}: {}", d.code().code(), d.message())),
        None => Error::Unavailable(e.to_string()),
    }
}

fn retryable(e: &tokio_postgres::Error) -> bool {
    e.code()
        .is_some_and(|c| matches!(c.code(), "40001" | "40P01"))
}

/// True if the program has a `page`, which reads under one snapshot.
fn reads_a_page(p: &Program) -> bool {
    p.statements
        .iter()
        .any(|s| matches!(s, fireweed_dsl::Statement::Page(_)))
}

/// Starts a transaction. One that reads a page runs at REPEATABLE READ: the
/// revision of the objects it reads and every row range of the page come from one snapshot
/// (API-008 §Seek paging). Everything else keeps READ COMMITTED.
async fn begin(c: &mut Client, page: bool) -> Result<tokio_postgres::Transaction<'_>> {
    let mut b = c.build_transaction();
    if page {
        b = b.isolation_level(tokio_postgres::IsolationLevel::RepeatableRead);
    }
    b.start().await.map_err(db)
}

/// Runs `q` unprepared, every parameter typed `text`.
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

/// A space as stored in the catalog.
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
        // The catalog doesn't exist yet: no space does.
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
/// `expected` is the version the caller expects to replace: `None` for a
/// new space.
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
    // One catalog change at a time, across every process.
    tx.batch_execute("SELECT pg_advisory_xact_lock(7342651001)")
        .await
        .map_err(db)?;
    // Skip re-executing catalog DDL once installed so apply_schema never queues
    // ACCESS EXCLUSIVE locks on fireweed.spaces behind concurrent execute() calls.
    // Readiness is read from the installed catalog itself: signatures resolve
    // through to_regprocedure (to_regproc takes no argument list and misses every
    // signature form), and fireweed.json_set must carry this build's revision tag
    // in its prosrc, matched with the tag's trailing colon so revision 1 does not
    // match a catalog installed by a revision-10 build. An older build reinstalling
    // its own bodies drops the tag with them, so the next apply_schema here notices
    // the stale catalog instead of skipping the upgrade.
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
    // ALTER TABLE waits for an exclusive lock, and claims would queue behind
    // that wait: bound both lock wait and statement duration (API-008 §Limits).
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
            // This blocking read of Fireweed's catalog table invokes no
            // triggers and has no NOWAIT clause.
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
                // Commit rather than drop: this transaction may have
                // reinstalled an outdated catalog, and dropping rolls it back.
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

/// What [`upgrade_revision`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RevisionUpgrade {
    /// Spaces looked at.
    pub spaces: u64,
    /// Counters that were missing and got created, at 0: one per queue and
    /// table of a space that had none.
    pub created: u64,
}

/// Gives every existing space the per-object revision counters a `page`
/// reads (API-008 §Seek paging), and the runtime roles the access they need.
///
/// A space made before the counters existed has no `fw_revision` table, so
/// its first `page` and its first write would fail; a space whose runtime
/// roles were granted its tables one by one has no grant on a table made
/// later. Run this once, as the role that owns the space schemas, before the
/// new build takes traffic, and again after any `apply_schema` that adds a
/// space or changes a pre-counter one. It is idempotent: a counter that
/// exists is left as it is, so a repeat never moves a revision back, and the
/// grants are the same each time. For each space it creates `fw_revision` if
/// it is missing and seeds one counter, at 0, for each queue and table in the
/// space's stored schema that has none. It grants `SELECT` and `UPDATE` on
/// `fw_revision` to each of `runtime_roles` (no `INSERT`: the rows are seeded
/// here, and a program only reads them and adds one), and changes no space's
/// schema version.
pub async fn upgrade_revision(c: &mut Client, runtime_roles: &[&str]) -> Result<RevisionUpgrade> {
    for r in runtime_roles {
        if r.is_empty() || r.contains('\0') {
            return Err(Error::Invalid(format!("not a role name: {r:?}")));
        }
    }
    let tx = c.transaction().await.map_err(db)?;
    // The same lock as `apply_schema`: one catalog change at a time.
    tx.batch_execute("SELECT pg_advisory_xact_lock(7342651001)")
        .await
        .map_err(db)?;
    // Roles first: a database with no catalog yet refuses an unknown role
    // like any other.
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
    let spaces = match tx
        .query(
            "SELECT id, schema_doc::text FROM fireweed.spaces ORDER BY id",
            &[],
        )
        .await
    {
        Ok(rows) => rows
            .iter()
            .map(|r| (r.get::<_, i64>(0), r.get::<_, String>(1)))
            .collect::<Vec<_>>(),
        // No catalog yet: no space exists.
        Err(e)
            if e.code()
                .is_some_and(|c| c.code() == "42P01" || c.code() == "3F000") =>
        {
            return Ok(RevisionUpgrade::default());
        }
        Err(e) => return Err(db(e)),
    };
    let grantees = runtime_roles
        .iter()
        .map(|r| format!("\"{}\"", r.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let mut out = RevisionUpgrade::default();
    for (id, doc) in spaces {
        let schema = ddl::schema_name(id);
        let stored: Schema = serde_json::from_str(&doc)
            .map_err(|e| Error::Unavailable(format!("stored schema of space {id}: {e}")))?;
        // The space-wide counter of a build before the per-object ones
        // (`fw_revision (k, n)`, one row) is carried forward: each object
        // starts at its value, so no revision a cursor holds is repeated.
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
            if let Some(sql) = ddl::revision_rows(&schema, &stored) {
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
            + match ddl::revision_rows(&schema, &stored) {
                Some(sql) => tx.execute(sql.as_str(), &[]).await.map_err(db)?,
                None => 0,
            };
        if !grantees.is_empty() {
            tx.batch_execute(&format!(
                "GRANT SELECT, UPDATE ON \"{schema}\".fw_revision TO {grantees}"
            ))
            .await
            .map_err(db)?;
        }
        out.spaces += 1;
        out.created += seeded;
    }
    tx.commit().await.map_err(db)?;
    Ok(out)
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
        // Durable, and `Tracked`, which `achieved_durability` never returns
        // on this executor.
        Some(_) => SyncCommit::ForceOn,
        None => SyncCommit::Leave,
    };
    for _attempt in 0..RETRIES {
        let settings = setup(sync, clock)?;
        let tx = begin(c, reads_a_page(p)).await?;
        match program(
            &tx,
            tenant,
            space,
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
                // The revision moves last: once per committing transaction,
                // after every statement and the request record, so no page
                // of the transaction can read it moved (API-008 §Seek paging).
                if let Err(a) = run::bump_revision(&tx, &ran.schema, &ran.after.written).await {
                    settle_attempt(a, "execute", _attempt + 2)?;
                    continue;
                }
                let r = ran.resp;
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

/// Runs independent programs in one space as one transaction with one
/// commit (API-008 §Batches). Space and schema lookup are amortized once per
/// batch; each program runs under its own savepoint, so one that fails or
/// rejects leaves the others alone. A program that hits a deadlock is run again.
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
        // One commit for all: wait for WAL flush unless every writing program
        // asks for fire_and_forget (and no read asks for durable).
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
        let tx = begin(c, paged).await?;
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
        // What the transaction has done so far, for its pages.
        let mut state = TxPages::default();
        #[cfg(feature = "telemetry")]
        let mut retry_details = Vec::new();
        for &i in &pending {
            let Ok(request) = &requests[i] else { continue };
            let p = &programs[i];
            let achieved = achieved_durability(p);
            let mut r = program(
                &tx,
                tenant,
                space,
                Some(&sp),
                p,
                request,
                "",
                achieved,
                state.clone(),
            )
            .await;
            // Keep the record inside the savepoint so a failed emit rolls back
            // only its program.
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
        // The revision moves once, last: after every program and request
        // record of the batch, only if a program's writes survived.
        if let Err(a) = run::bump_revision(&tx, &sp.schema_name, &state.written).await {
            settle_attempt(a, "execute_batch", _attempt + 2)?;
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

// Each durable program emits a transactional WAL record so the commit flushes
// any earlier fire-and-forget WAL, even when the program itself changed no rows.
const FLUSH_RECORD: &str = "SELECT pg_catalog.pg_logical_emit_message(true, 'fireweed', '')";

/// Raises an inherited `synchronous_commit = off` to `on` so a durable commit
/// waits for the WAL flush (API-008 §Durability), keeping stronger values such
/// as `remote_apply`. Run immediately before COMMIT, after every program
/// statement, so nothing executed earlier can undo it; `set_config(..., true)`
/// is this transaction's own `SET LOCAL`. The comparison is spelled
/// `OPERATOR(pg_catalog.=)` because a caller's `search_path` may place a lying
/// `text =` operator ahead of the catalog.
const FORCE_SYNC_ON: &str = concat!(
    "SELECT pg_catalog.set_config('synchronous_commit', CASE WHEN ",
    "pg_catalog.current_setting('synchronous_commit') OPERATOR(pg_catalog.=) 'off' THEN 'on' ",
    "ELSE pg_catalog.current_setting('synchronous_commit') END, true);"
);

/// Achieved durability on PostgreSQL (API-008 §Durability, ADR-027 D73):
/// unrecorded read-only programs report `None` unless they ask for `durable`.
/// A mutating statement gets write durability even if it affects zero rows.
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

/// What a transaction requires of `synchronous_commit` when it commits
/// (API-008 §Durability): [`SyncCommit::Off`] for fire-and-forget tails,
/// [`SyncCommit::ForceOn`] when durability is promised and the role or server
/// might have turned syncing off, and [`SyncCommit::Leave`] when nothing
/// promises durability and the session default stands.
#[derive(Clone, Copy)]
enum SyncCommit {
    Off,
    ForceOn,
    Leave,
}

/// A transaction's settings. The timeouts come first, so even a wait on a
/// duplicate request's record is bounded. The checker admits only
/// statements with an index path (API-008 §Index rule), so the planner is
/// told to take it rather than read a whole table it judges small.
fn setup(sync: SyncCommit, clock: Option<&Clock>) -> Result<String> {
    let mut s = String::from(
        "SET LOCAL TimeZone = 'UTC'; SET LOCAL statement_timeout = '5s'; \
         SET LOCAL enable_seqscan = off;",
    );
    match sync {
        SyncCommit::Off => s.push_str(" SET LOCAL synchronous_commit = off;"),
        // [`SyncCommit::ForceOn`] applies [`FORCE_SYNC_ON`] immediately before
        // COMMIT instead, so nothing the program statements ran can undo it.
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
        // Render the parsed instant so only canonical timestamp text enters SQL.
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

// Tag each pipelined operation before joining, but keep the raw error until
// the missing-catalog check. Only the first failing operation is mapped.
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

/// Runs one program inside `tx`, under savepoint `open`, which the caller
/// releases or rolls back to. When `loaded` is `Some` (from `execute_batch`)
/// and the program has no `request_id`, space lookup is skipped completely.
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
            // No catalog yet: no space exists.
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
        return Ok(Ran {
            resp,
            after: before,
            schema: sp.schema_name.clone(),
        });
    }
    // Where the pages stand in this transaction, judged before anything runs.
    let (pending, mut after) = plan_pages(p, &r, before.clone())?;
    let mut results = fireweed_dsl::exec::Results::default();
    for (st, pending) in r.statements.iter().zip(pending) {
        let outcome = pending_revision(run::statement(tx, sp, st).await?, pending);
        if !results.push(outcome) {
            break;
        }
    }
    let is_rejected = results.is_rejected();
    let resp = results.response(p.request_id.clone(), durability);
    // A rejection undoes the statements but keeps the request record, and
    // moves nothing of the transaction's state.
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
    // Claims are recorded as ids and tokens; a replay re-reads the items.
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
    Ok(ran(resp))
}

/// What a program leaves of its transaction.
struct Ran {
    resp: Response,
    /// The transaction's state once the program has run; unchanged by a
    /// replay or a rejection.
    after: TxPages,
    /// The space's schema, for the revision the transaction moves.
    schema: String,
}

/// Ends a failed attempt: `Ok` if it is to be run again, the error if not.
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
        Attempt::Failed(e) => Err(e),
    }
}

/// Writes back time-driven state and deletes what retention has expired,
/// at most `batch` rows per object (API-008 §Time). Rows other
/// transactions hold are skipped.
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
    let out = run::sweep(&tx, &sp, batch as i64)
        .await
        .map_err(|a| match a {
            Attempt::Failed(e) => e,
            _ => Error::Unavailable("the sweep must be retried".into()),
        })?;
    tx.commit().await.map_err(db)?;
    #[cfg(feature = "telemetry")]
    telemetry::sweep(&out);
    Ok(out)
}
