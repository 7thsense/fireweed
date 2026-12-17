use std::time::Instant;

use fireweed_dsl::{Error, Response, Result, Status, Swept};
use tokio_postgres::error::DbError;
use tracing::callsite::{Callsite, DefaultCallsite};
use tracing::{Event, Level, Metadata, dispatcher, field::Value, metadata::Kind};

// Use the same named callsite for the early check and the event so subscribers
// can filter by event name or field set before we read a clock or collect fields.
macro_rules! event {
    ($name:ident, $level:ident, $($field:ident: $ty:ty),+ $(,)?) => {
        pub(super) mod $name {
            use super::*;

            static META: Metadata<'static> = tracing::metadata! {
                name: stringify!($name),
                target: "fireweed::runtime",
                level: Level::$level,
                fields: &["backend", $(stringify!($field)),+],
                callsite: &SITE,
                kind: Kind::EVENT,
            };
            static SITE: DefaultCallsite = DefaultCallsite::new(&META);

            pub(in crate::telemetry) fn enabled() -> bool {
                if Level::$level > tracing::level_filters::LevelFilter::current() {
                    return false;
                }
                let interest = SITE.interest();
                interest.is_always()
                    || (!interest.is_never() && dispatcher::get_default(|d| d.enabled(SITE.metadata())))
            }

            pub(in crate::telemetry) fn emit($($field: $ty),+) {
                let values = [Some(&"postgres" as &dyn Value), $(Some(&$field as &dyn Value)),+];
                Event::child_of(None, &META, &META.fields().value_set_all(&values));
            }
        }
    };
}

event!(execute_finished, INFO, elapsed_us: u64, outcome: &str);
event!(
    execute_batch_finished, INFO, elapsed_us: u64, outcome: &str,
    program_count: u64, item_errors: u64,
);
event!(
    contention_retry, WARN, operation: &str, phase: &str, sqlstate: &str,
    next_attempt: u64,
);
event!(statement_canceled, WARN, reason: &str, configured_limit_ms: u64);
event!(sweep_finished, INFO, expired_leases: u64, deleted: u64);

pub(super) fn start_execute() -> Option<Instant> {
    execute_finished::enabled().then(start)
}

pub(super) fn start_batch() -> Option<Instant> {
    execute_batch_finished::enabled().then(start)
}

fn start() -> Instant {
    #[cfg(test)]
    record_work();
    Instant::now()
}

fn elapsed_us(start: Instant) -> u64 {
    start.elapsed().as_micros().try_into().unwrap_or(u64::MAX)
}

pub(super) fn execute(start: Option<Instant>, result: &Result<Response>) {
    if let Some(start) = start
        && execute_finished::enabled()
    {
        let outcome = match result {
            Ok(r) if r.status == Status::Committed => "committed",
            Ok(_) => "rejected",
            Err(Error::NotOwner) => "not_owner",
            Err(_) => "error",
        };
        execute_finished::emit(elapsed_us(start), outcome);
    }
}

pub(super) fn batch(
    start: Option<Instant>,
    program_count: usize,
    result: &Result<Vec<Result<Response>>>,
) {
    if let Some(start) = start
        && execute_batch_finished::enabled()
    {
        #[cfg(test)]
        record_work();
        let (outcome, item_errors) = match result {
            Ok(items) => (
                "ok",
                items.iter().filter(|item| item.is_err()).count() as u64,
            ),
            Err(Error::NotOwner) => ("not_owner", 0),
            Err(_) => ("error", 0),
        };
        execute_batch_finished::emit(
            elapsed_us(start),
            outcome,
            program_count as u64,
            item_errors,
        );
    }
}

pub(super) fn sweep(out: &Swept) {
    if sweep_finished::enabled() {
        sweep_finished::emit(out.expired_leases, out.deleted);
    }
}

pub(super) enum CancellationScope {
    Ambiguous,
    CatalogRowLock { limit_ms: u64 },
}

pub(super) fn canceled(error: &DbError, scope: CancellationScope) {
    if statement_canceled::enabled()
        && let Some((reason, limit_ms)) = classify_cancel(error.code().code(), scope)
    {
        statement_canceled::emit(reason, limit_ms);
    }
}

fn classify_cancel(sqlstate: &str, scope: CancellationScope) -> Option<(&'static str, u64)> {
    match (sqlstate, scope) {
        ("55P03", CancellationScope::CatalogRowLock { limit_ms }) => {
            Some(("lock_timeout", limit_ms))
        }
        // Statement timeouts and external cancels (such as pg_cancel_backend)
        // both use 57014. Elsewhere 55P03 can be raised by NOWAIT, including
        // in database hooks, or by a timeout Fireweed did not configure.
        ("57014" | "55P03", _) => Some(("cancel_cause_unknown", 0)),
        _ => None,
    }
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Load,
    Program,
    Commit,
}

pub(super) struct Retry {
    phase: Phase,
    sqlstate: &'static str,
}

impl Retry {
    pub(super) fn capture(phase: Phase, sqlstate: &str) -> Option<Self> {
        if !contention_retry::enabled() {
            return None;
        }
        #[cfg(test)]
        record_work();
        let sqlstate = match sqlstate {
            "40001" => "40001",
            "40P01" => "40P01",
            _ => return None,
        };
        Some(Self { phase, sqlstate })
    }

    pub(super) fn emit(self, operation: &'static str, next_attempt: usize) {
        if next_attempt <= super::RETRIES && contention_retry::enabled() {
            let phase = match self.phase {
                Phase::Load => "load",
                Phase::Program => "program",
                Phase::Commit => "commit",
            };
            contention_retry::emit(operation, phase, self.sqlstate, next_attempt as u64);
        }
    }
}

#[cfg(test)]
thread_local! {
    static WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn record_work() {
    WORK.with(|work| work.set(work.get() + 1));
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::span::{Attributes, Id, Record};

    #[test]
    fn cancellation_classification_uses_sqlstate_and_scope() {
        let unknown = Some(("cancel_cause_unknown", 0));
        for (sqlstate, ambiguous, catalog_lock) in [
            ("57014", unknown, unknown),
            ("55P03", unknown, Some(("lock_timeout", 1_234))),
            ("40P01", None, None),
        ] {
            assert_eq!(
                classify_cancel(sqlstate, CancellationScope::Ambiguous),
                ambiguous
            );
            assert_eq!(
                classify_cancel(
                    sqlstate,
                    CancellationScope::CatalogRowLock { limit_ms: 1_234 }
                ),
                catalog_lock
            );
        }
    }

    struct Reject;

    impl tracing::Subscriber for Reject {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            false
        }

        fn new_span(&self, _: &Attributes<'_>) -> Id {
            unreachable!()
        }

        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, _: &Event<'_>) {
            panic!("disabled event dispatched");
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    #[test]
    fn disabled_callsites_skip_clocks_and_field_collection() {
        tracing::subscriber::with_default(Reject, || {
            execute(start_execute(), &Err(Error::Contention));
            batch(start_batch(), 1, &Ok(vec![Err(Error::Contention)]));
            assert!(Retry::capture(Phase::Program, "40P01").is_none());
            assert_eq!(WORK.with(std::cell::Cell::get), 0);
        });
    }
}
