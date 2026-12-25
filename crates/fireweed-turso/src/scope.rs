//! A scope on the local engine (API-008 §Scopes): one transaction that stays open on the space's
//! lane and takes its programs from a channel. The lane makes a second scope wait its turn.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fireweed_dsl::check::{self, Handles, ScopeRequest};
use fireweed_dsl::exec::Results;
use fireweed_dsl::{
    BoxFuture, Durability, Error, Opened, Program, Response, Result, Scope, ScopeOptions,
};
use serde_json::Value;
use tokio::sync::oneshot;

use crate::executor::blocking;
use crate::run::{Counters, Run};
use crate::sql::{Db, Val};
use crate::{Session, SpaceKey, Wait, admit_request, cached_schema, lane, publish_revision};

enum Call {
    Program(Program, oneshot::Sender<Result<Response>>),
    Commit(String),
}

enum End {
    Committed,
    Stored(Value),
}

type Ending = lane::Pending<Result<(End, Wait)>>;

#[derive(Default)]
struct Turn(AtomicU8);

impl Turn {
    const TAKEN: u8 = 1;
    const GIVEN_UP: u8 = 2;

    fn settle(&self, to: u8) -> bool {
        self.0
            .compare_exchange(0, to, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

struct TursoScope {
    calls: Option<Sender<Call>>,
    ending: Arc<Mutex<Option<Ending>>>,
    session: Session,
    durability: Durability,
}

struct Work {
    session: Session,
    request_id: String,
    request: ScopeRequest,
    statement: Duration,
    idle: Duration,
    calls: Receiver<Call>,
    written: BTreeSet<String>,
    handles: Handles,
}

impl Work {
    fn run(
        mut self,
        db: &mut Db,
        now: i64,
        counters: &mut Counters,
        opened: impl FnOnce() -> bool,
    ) -> Result<(End, bool)> {
        let (schema, horizon) = cached_schema(db, counters)?;
        let known = (&*schema, horizon);
        let recorded = admit_request(db, now, known, &self.request_id, self.request.issued_at)?;
        if let Some((fingerprint, answer)) = recorded {
            if fingerprint != self.request.fingerprint {
                return Err(Error::RequestIdConflict);
            }
            let answer = serde_json::from_str(answer.as_deref().unwrap_or("null"))
                .map_err(|e| Error::Unavailable(format!("stored answer: {e}")))?;
            return Ok((End::Stored(answer), true));
        }
        self.record(db)?;
        if !opened() {
            return Err(Error::ScopeEnded);
        }
        let mut last = now;
        loop {
            match self.calls.recv_timeout(self.idle) {
                Ok(Call::Program(p, reply)) => {
                    last = self.session.clock_at_least(last)?;
                    let r = self.program(db, last, counters, &p);
                    let ended = match &r {
                        Ok(r) if r.rejected.is_some() => Some(Error::ScopeEnded),
                        Ok(_) => None,
                        Err(e) => Some(e.clone()),
                    };
                    let heard = reply.send(r).is_ok();
                    if let Some(e) = ended {
                        return Err(e);
                    }
                    if !heard {
                        return Err(Error::ScopeEnded);
                    }
                }
                Ok(Call::Commit(answer)) => {
                    self.store(db, last, counters, answer)?;
                    return Ok((End::Committed, false));
                }
                Err(RecvTimeoutError::Disconnected) => return Err(Error::ScopeEnded),
                Err(RecvTimeoutError::Timeout) => {
                    return Err(Error::Unavailable(
                        "the scope was idle for longer than its limit and was rolled back".into(),
                    ));
                }
            }
        }
    }

    fn program(
        &mut self,
        db: &mut Db,
        now: i64,
        counters: &mut Counters,
        p: &Program,
    ) -> Result<Response> {
        let (schema, _) = cached_schema(db, counters)?;
        let resolved = check::resolve_in_scope(&schema, p, &self.handles)?;
        let mut results = Results::default();
        let mut run = Run {
            db,
            schema: &schema,
            now,
            counters,
        };
        for st in &resolved.statements {
            if !results.push(run.statement(st)?) {
                break;
            }
        }
        let written = resolved.statements.iter().filter_map(|st| st.written());
        self.written.extend(written.map(str::to_owned));
        let mut response = results.response(None, None);
        self.handles.give(&resolved, &mut response.results);
        Ok(response)
    }

    fn record(&self, db: &mut Db) -> Result<()> {
        db.exec(
            "INSERT INTO fw_requests (request_id, fingerprint, response, issued_at) \
             VALUES (?1, ?2, NULL, ?3)",
            &[
                Val::T(self.request_id.clone()),
                Val::T(self.request.fingerprint.clone()),
                Val::I(self.request.issued_at),
            ],
        )?;
        Ok(())
    }

    fn store(&self, db: &mut Db, now: i64, counters: &mut Counters, answer: String) -> Result<()> {
        db.exec(
            "UPDATE fw_requests SET response = ?2 WHERE request_id = ?1",
            &[Val::T(self.request_id.clone()), Val::T(answer)],
        )?;
        publish_revision(db, now, counters, &self.written)
    }
}

impl Session {
    pub(crate) fn blocking_open_scope(
        &self,
        tenant: &str,
        space: &str,
        options: &ScopeOptions,
    ) -> Result<Opened> {
        check::space_ids(tenant, space)?;
        let request = check::scope(options)?;
        let durability = options.durability;
        let (calls, taken) = channel();
        let work = Work {
            session: self.clone(),
            request_id: options.request_id.clone(),
            request,
            statement: options.limits.statement,
            idle: options.limits.idle,
            calls: taken,
            written: BTreeSet::new(),
            handles: Handles::default(),
        };
        let turn = Arc::new(Turn::default());
        let (opened, wait_open) = sync_channel::<()>(1);
        let mine = turn.clone();
        let ending = self.start_transaction(
            &SpaceKey::new(tenant, space),
            false,
            true,
            durability != Durability::FireAndForget,
            durability == Durability::Durable,
            move |db, now, counters| {
                if !turn.settle(Turn::TAKEN) {
                    return Err(Error::Busy);
                }
                db.limit_statements(work.statement);
                work.run(db, now, counters, move || opened.send(()).is_ok())
            },
        )?;
        let open = match wait_open.recv_timeout(options.limits.lock_wait) {
            Err(RecvTimeoutError::Timeout) if mine.settle(Turn::GIVEN_UP) => {
                return Err(Error::Busy);
            }
            Err(RecvTimeoutError::Timeout) => wait_open.recv().is_ok(),
            r => r.is_ok(),
        };
        if open {
            return Ok(Opened::Fresh(Box::new(TursoScope {
                calls: Some(calls),
                ending: Arc::new(Mutex::new(Some(ending))),
                session: self.clone(),
                durability,
            })));
        }
        match ending.wait()? {
            (End::Stored(answer), wait) => Ok(Opened::Stored {
                answer,
                durability: Self::reached(durability, &wait)?,
            }),
            (End::Committed, _) => Err(Error::ScopeEnded),
        }
    }
}

impl TursoScope {
    fn ended(&self) -> BoxFuture<'static, Result<(End, Wait)>> {
        let ending = crate::lock(&self.ending).take();
        blocking(self.session.clone(), move |_| {
            ending.ok_or(Error::ScopeEnded)?.wait()
        })
    }
}

impl Scope for TursoScope {
    fn execute<'a>(&'a mut self, program: &'a Program) -> BoxFuture<'a, Result<Response>> {
        Box::pin(async move {
            let calls = self.calls.take().ok_or(Error::ScopeEnded)?;
            let (reply, answer) = oneshot::channel();
            let sent = calls.send(Call::Program(program.clone(), reply)).is_ok();
            let r = match answer.await {
                Ok(r) if sent => r,
                _ => return Err(self.ended().await.err().unwrap_or(Error::ScopeEnded)),
            };
            if matches!(&r, Ok(r) if r.rejected.is_none()) {
                self.calls = Some(calls);
            } else {
                drop(calls);
                let _ = self.ended().await;
            }
            r
        })
    }

    fn commit(mut self: Box<Self>, answer: Value) -> BoxFuture<'static, Result<Durability>> {
        Box::pin(async move {
            let calls = self.calls.take().ok_or(Error::ScopeEnded)?;
            let answer = check::scope_answer(&answer)?;
            let _ = calls.send(Call::Commit(answer));
            drop(calls);
            let (_, wait) = self.ended().await?;
            let durability = self.durability;
            blocking(self.session.clone(), move |_| {
                Session::reached(durability, &wait)
            })
            .await
        })
    }

    fn rollback(mut self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            drop(self.calls.take());
            let _ = self.ended().await;
            Ok(())
        })
    }
}
