use std::any::Any;
use std::collections::BTreeSet;
use std::time::Duration;

use fireweed_dsl::check::{self, Handles, ScopeRequest};
use fireweed_dsl::exec::Results;
use fireweed_dsl::time::Clock;
use fireweed_dsl::{
    BoxFuture, Durability, Error, Opened, Program, Response, Result, Schema, Scope, ScopeOptions,
};
use serde_json::Value;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Row};

use crate::pool::PgLoan;
use crate::{
    Attempt, FLUSH_RECORD, FORCE_SYNC_ON, Space, clock_setting, db, ddl, run, share_with_retire,
};

struct PgScope {
    loan: Option<PgLoan>,
    space: Space,
    request_id: String,
    durability: Durability,
    clock: Option<Clock>,
    written: BTreeSet<String>,
    handles: Handles,
}

fn attempt(a: Attempt) -> Error {
    match a {
        Attempt::Retry { .. } => Error::Contention,
        Attempt::LockWait(_) => Error::Busy,
        Attempt::Failed(e) => e,
    }
}

fn failed(e: tokio_postgres::Error) -> Error {
    attempt(Attempt::from(e))
}

fn host_failed(e: tokio_postgres::Error) -> Error {
    use std::error::Error as _;
    let Some(d) = e.as_db_error() else {
        let lost = e.is_closed() || e.source().is_some_and(|s| s.is::<std::io::Error>());
        return if lost {
            Error::Unavailable(e.to_string())
        } else {
            Error::Invalid(match e.source() {
                Some(cause) => format!("{e}: {cause}"),
                None => e.to_string(),
            })
        };
    };
    match d.code().code() {
        "40001" | "40P01" | "55P03" => failed(e),
        code if ["08", "25", "40", "53", "55", "57", "58", "XX"]
            .iter()
            .any(|class| code.starts_with(class)) =>
        {
            db(e)
        }
        code => Error::Invalid(format!("{code}: {}", d.message())),
    }
}

fn opening(o: &ScopeOptions, clock: Option<&Clock>) -> Result<String> {
    let ms = |d: Duration| d.as_millis();
    let mut s = format!(
        "BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL TimeZone = 'UTC'; \
         SET LOCAL enable_seqscan = off; SET LOCAL lock_timeout = '{}ms'; \
         SET LOCAL statement_timeout = '{}ms'; \
         SET LOCAL idle_in_transaction_session_timeout = '{}ms';",
        ms(o.limits.lock_wait),
        ms(o.limits.statement),
        ms(o.limits.idle),
    );
    if o.durability == Durability::FireAndForget {
        s.push_str(" SET LOCAL synchronous_commit = off;");
    } else {
        s.push_str(FORCE_SYNC_ON);
    }
    clock_setting(s, clock)
}

fn reached(asked: Durability) -> Durability {
    match asked {
        Durability::FireAndForget => Durability::FireAndForget,
        Durability::Tracked | Durability::Durable => Durability::Durable,
    }
}

async fn end(mut loan: PgLoan) -> Result<()> {
    loan.client().batch_execute("ROLLBACK").await.map_err(db)?;
    if loan.is_closed() {
        return Err(Error::Unavailable("connection closed".into()));
    }
    loan.return_to_pool();
    Ok(())
}

enum Found {
    Fresh(Space),
    Stored(Value),
}

pub(crate) async fn open(
    mut loan: PgLoan,
    at: (&str, &str),
    options: &ScopeOptions,
    request: ScopeRequest,
    clock: Option<Clock>,
) -> Result<Opened> {
    let durability = reached(options.durability);
    let mut begin = opening(options, clock.as_ref())?;
    begin.push_str(&share_with_retire(at.0, at.1));
    let space = match find(loan.client(), &begin, at, options, &request).await {
        Ok(Found::Fresh(space)) => space,
        Ok(Found::Stored(answer)) => {
            if durability == Durability::Durable {
                loan.client()
                    .batch_execute(&format!("{FLUSH_RECORD}; COMMIT"))
                    .await
                    .map_err(failed)?;
                if loan.is_closed() {
                    drop(loan);
                } else {
                    loan.return_to_pool();
                }
            } else {
                end(loan).await?;
            }
            return Ok(Opened::Stored { answer, durability });
        }
        Err(e) => {
            let _ = end(loan).await;
            return Err(e);
        }
    };
    Ok(Opened::Fresh(Box::new(PgScope {
        loan: Some(loan),
        space,
        request_id: options.request_id.clone(),
        durability,
        clock,
        written: BTreeSet::new(),
        handles: Handles::default(),
    })))
}

async fn find(
    client: &Client,
    begin: &str,
    (tenant, space): (&str, &str),
    options: &ScopeOptions,
    request: &ScopeRequest,
) -> Result<Found> {
    let issued = fireweed_dsl::time::format(request.issued_at);
    let params: [(&(dyn ToSql + Sync), Type); 5] = [
        (&tenant, Type::TEXT),
        (&space, Type::TEXT),
        (&options.request_id, Type::TEXT),
        (&request.fingerprint, Type::TEXT),
        (&issued, Type::TEXT),
    ];
    let (begun, row) = futures::join!(
        client.batch_execute(begin),
        client.query_typed_one(
            "SELECT space_id, schema_doc, fingerprint, response, fresh, expired \
             FROM fireweed.open_space($1, $2, $3, $4, $5::timestamptz)",
            &params,
        ),
    );
    begun.map_err(failed)?;
    let row = row.map_err(|e| {
        let missing = e
            .code()
            .is_some_and(|c| matches!(c.code(), "42883" | "3F000" | "42P01"));
        if missing {
            Error::SpaceNotFound
        } else {
            failed(e)
        }
    })?;
    let id = row
        .get::<_, Option<i64>>("space_id")
        .ok_or(Error::SpaceNotFound)?;
    if row.get("expired") {
        return Err(Error::RequestExpired);
    }
    if !row.get::<_, bool>("fresh") {
        if row.get::<_, Option<&str>>("fingerprint") != Some(&request.fingerprint) {
            return Err(Error::RequestIdConflict);
        }
        let answer = row.get::<_, Option<&str>>("response").unwrap_or("null");
        return serde_json::from_str(answer)
            .map(Found::Stored)
            .map_err(|e| Error::Unavailable(format!("stored answer: {e}")));
    }
    let schema: Schema = serde_json::from_str(row.get("schema_doc"))
        .map_err(|e| Error::Unavailable(format!("stored schema: {e}")))?;
    Ok(Found::Fresh(Space {
        id,
        schema_name: ddl::schema_name(id),
        schema,
    }))
}

impl PgScope {
    fn take(&mut self) -> Result<PgLoan> {
        self.loan.take().ok_or(Error::ScopeEnded)
    }

    async fn give<T>(&mut self, loan: PgLoan, r: Result<T>) -> Result<T> {
        if r.is_err() {
            let _ = end(loan).await;
        } else {
            self.loan = Some(loan);
        }
        r
    }

    async fn program(&mut self, client: &Client, p: &Program) -> Result<Response> {
        let now = match &self.clock {
            Some(_) => clock_setting(String::new(), self.clock.as_ref())?,
            None => "SELECT pg_catalog.set_config('fireweed.now', \
                     pg_catalog.clock_timestamp()::text, true)"
                .into(),
        };
        let resolved = check::resolve_in_scope(&self.space.schema, p, &self.handles)?;
        let work = async {
            let mut results = Results::default();
            for st in &resolved.statements {
                if !results.push(run::statement(client, &self.space, st).await?) {
                    break;
                }
            }
            Ok::<_, Attempt>(results)
        };
        let (timed, results) = futures::join!(client.batch_execute(&now), work);
        timed.map_err(failed)?;
        let results = results.map_err(attempt)?;
        let written = resolved.statements.iter().filter_map(|st| st.written());
        self.written.extend(written.map(str::to_owned));
        let mut response = results.response(None, None);
        self.handles.give(&resolved, &mut response.results);
        Ok(response)
    }

    async fn store(&self, client: &Client, answer: &Value) -> Result<()> {
        let answer = check::scope_answer(answer)?;
        run::bump_revision(client, &self.space.schema_name, &self.written)
            .await
            .map_err(attempt)?;
        let sql = format!(
            "UPDATE \"{}\".fw_requests SET response = $2::jsonb WHERE request_id = $1",
            self.space.schema_name
        );
        let params: [(&(dyn ToSql + Sync), Type); 2] =
            [(&self.request_id, Type::TEXT), (&answer, Type::TEXT)];
        let (stored, committed) = futures::join!(
            client.execute_typed(&sql, &params),
            client.batch_execute("COMMIT"),
        );
        stored.map_err(host_failed)?;
        committed.map_err(host_failed)
    }
}

impl Scope for PgScope {
    fn execute<'a>(&'a mut self, program: &'a Program) -> BoxFuture<'a, Result<Response>> {
        Box::pin(async move {
            let mut loan = self.take()?;
            let r = self.program(loan.client(), program).await;
            if matches!(&r, Ok(r) if r.rejected.is_some()) {
                let _ = end(loan).await;
                return r;
            }
            self.give(loan, r).await
        })
    }

    fn commit(mut self: Box<Self>, answer: Value) -> BoxFuture<'static, Result<Durability>> {
        Box::pin(async move {
            let mut loan = self.take()?;
            match self.store(loan.client(), &answer).await {
                Ok(()) => {
                    if loan.is_closed() {
                        drop(loan);
                    } else {
                        loan.return_to_pool();
                    }
                    Ok(self.durability)
                }
                Err(e) => {
                    let _ = end(loan).await;
                    Err(e)
                }
            }
        })
    }

    fn rollback(mut self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            match self.loan.take() {
                Some(loan) => end(loan).await,
                None => Ok(()),
            }
        })
    }
}

/// The host's own SQL in an open scope (API-008 §Scopes): what it writes is stored with the
/// scope or not at all. `None` for a scope of another engine.
pub fn scope_sql(scope: &mut dyn Scope) -> Option<ScopeSql<'_>> {
    let scope: &mut dyn Any = scope;
    scope
        .downcast_mut::<PgScope>()
        .map(|scope| ScopeSql { scope })
}

/// Runs the host's statements in an open scope, one statement per call.
///
/// Refused with [`Error::NotInScope`]: `COMMIT`, `ROLLBACK`, savepoints and everything else that
/// begins, ends or divides a transaction, and `SET`, `RESET`, `DISCARD` and `PREPARE`, whose
/// effect could outlive it. Any error ends the scope, as an error of a program does. An error
/// that another try cannot cure, such as a violated constraint, is [`Error::Invalid`] with the
/// SQLSTATE in front.
pub struct ScopeSql<'a> {
    scope: &'a mut PgScope,
}

impl ScopeSql<'_> {
    /// Runs a statement and returns its rows.
    pub async fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>> {
        let mut loan = self.scope.take()?;
        let r = match allowed(sql) {
            Ok(()) => loan.client().query(sql, params).await.map_err(host_failed),
            Err(e) => Err(e),
        };
        self.scope.give(loan, r).await
    }

    /// Like [`query`](ScopeSql::query), in one round trip because the types are given.
    pub async fn query_typed(
        &mut self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<Vec<Row>> {
        let mut loan = self.scope.take()?;
        let r = match allowed(sql) {
            Ok(()) => loan
                .client()
                .query_typed(sql, params)
                .await
                .map_err(host_failed),
            Err(e) => Err(e),
        };
        self.scope.give(loan, r).await
    }

    /// Runs a statement and returns how many rows it changed.
    pub async fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64> {
        let mut loan = self.scope.take()?;
        let r = match allowed(sql) {
            Ok(()) => loan
                .client()
                .execute(sql, params)
                .await
                .map_err(host_failed),
            Err(e) => Err(e),
        };
        self.scope.give(loan, r).await
    }

    /// Like [`execute`](ScopeSql::execute), in one round trip because the types are given.
    pub async fn execute_typed(
        &mut self,
        sql: &str,
        params: &[(&(dyn ToSql + Sync), Type)],
    ) -> Result<u64> {
        let mut loan = self.scope.take()?;
        let r = match allowed(sql) {
            Ok(()) => loan
                .client()
                .execute_typed(sql, params)
                .await
                .map_err(host_failed),
            Err(e) => Err(e),
        };
        self.scope.give(loan, r).await
    }
}

fn allowed(sql: &str) -> Result<()> {
    const REFUSED: &[&str] = &[
        "ABORT",
        "BEGIN",
        "COMMIT",
        "DEALLOCATE",
        "DISCARD",
        "END",
        "PREPARE",
        "RELEASE",
        "RESET",
        "ROLLBACK",
        "SAVEPOINT",
        "SET",
        "START",
    ];
    let start = statement_start(sql);
    let len = start
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(start.len());
    let word = start[..len].to_ascii_uppercase();
    if REFUSED.contains(&word.as_str()) {
        return Err(Error::NotInScope(format!(
            "{word}; the scope begins and ends the transaction and has its settings"
        )));
    }
    Ok(())
}

fn statement_start(sql: &str) -> &str {
    let mut rest = sql;
    loop {
        rest = rest.trim_start_matches([' ', '\t', '\n', '\r', '\x0b', '\x0c', ';']);
        if rest.starts_with("--") {
            match rest.find(['\n', '\r']) {
                Some(end) => rest = &rest[end..],
                None => return "",
            }
        } else if rest.starts_with("/*") {
            match comment_end(rest) {
                Some(end) => rest = &rest[end..],
                None => return "",
            }
        } else {
            return rest;
        }
    }
}

fn comment_end(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    let (mut depth, mut i) = (0, 0);
    while i + 1 < b.len() {
        match (b[i], b[i + 1]) {
            (b'/', b'*') => (depth, i) = (depth + 1, i + 2),
            (b'*', b'/') => {
                (depth, i) = (depth - 1, i + 2);
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => i += 1,
        }
    }
    None
}
