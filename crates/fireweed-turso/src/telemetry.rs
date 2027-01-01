use std::time::Instant;

use fireweed_dsl::{Error, Response, Result, Status, Swept};
use tracing::callsite::{Callsite, DefaultCallsite};
use tracing::{Event, Level, Metadata, dispatcher, field::Value, metadata::Kind};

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
                let values = [Some(&"turso" as &dyn Value), $(Some(&$field as &dyn Value)),+];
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
event!(sweep_finished, INFO, expired_leases: u64, deleted: u64);
event!(
    shipping_backlog, DEBUG, unshipped_bytes: u64, max_unshipped_bytes: u64, change: &str,
);
event!(checkpoint_finished, DEBUG, mode: &str, elapsed_us: u64, ok: bool);
event!(ownership_fenced, WARN, reason: &str);
event!(space_set_aside, WARN, path: &str);

pub(super) fn start_execute() -> Option<Instant> {
    execute_finished::enabled().then(start)
}

pub(super) fn start_batch() -> Option<Instant> {
    execute_batch_finished::enabled().then(start)
}

pub(super) fn start_checkpoint() -> Option<Instant> {
    checkpoint_finished::enabled().then(start)
}

fn start() -> Instant {
    #[cfg(test)]
    record_work();
    Instant::now()
}

fn elapsed_us(start: Instant) -> u64 {
    #[cfg(test)]
    record_work();
    start.elapsed().as_micros().try_into().unwrap_or(u64::MAX)
}

pub(super) fn execute(start: Option<Instant>, result: &Result<Response>) {
    if let Some(start) = start
        && execute_finished::enabled()
    {
        #[cfg(test)]
        record_work();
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
        #[cfg(test)]
        record_work();
        sweep_finished::emit(out.expired_leases, out.deleted);
    }
}

pub(super) fn checkpoint<T, E>(
    start: Option<Instant>,
    mode: &'static str,
    result: &std::result::Result<T, E>,
) {
    if let Some(start) = start
        && checkpoint_finished::enabled()
    {
        checkpoint_finished::emit(mode, elapsed_us(start), result.is_ok());
    }
}

pub(super) fn backlog(bytes: u64, limit: u64, change: &'static str) {
    if shipping_backlog::enabled() {
        shipping_backlog::emit(bytes, limit, change);
    }
}

pub(super) fn fenced() {
    if ownership_fenced::enabled() {
        ownership_fenced::emit("newer_owner");
    }
}

pub(crate) fn set_aside(path: &std::path::Path) -> bool {
    if space_set_aside::enabled() {
        let p = path.display().to_string();
        space_set_aside::emit(&p);
        true
    } else {
        false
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
    use std::cell::Cell;

    use super::*;
    use crate::telemetry_test::{Entries, Value};
    use crate::{Config, Session, SpaceKey, TursoExecutor, lock, shipped_truncate_checkpoint};
    use fireweed_dsl::{Program, from_yaml};

    #[test]
    fn rejected_callsites_do_no_clock_or_field_work() {
        let events = Entries::default();
        let _subscriber = tracing::subscriber::set_default(events.subscriber(|| false));
        let dir =
            std::env::temp_dir().join(format!("fw-telemetry-disabled-{}", std::process::id()));
        let engine = TursoExecutor::open(Config::new(&dir)).unwrap();
        let session = engine.session();
        let schema = from_yaml("version: 1\nqueues:\n  work: {}\n").unwrap();
        session
            .blocking_apply_schema("t", "s", &schema, None)
            .unwrap();
        let program: Program = from_yaml(
            "statements:\n  - select: {from: work, where: {eq: [key, k]}, fields: [key], limit: 1}\n",
        )
        .unwrap();

        WORK.with(|work| work.set(0));
        session.blocking_execute("t", "s", &program).unwrap();
        let result = session
            .blocking_execute_batch("t", "s", &[program])
            .unwrap();
        assert!(result[0].is_ok());
        session.blocking_sweep("t", "s", 1).unwrap();
        let handle = session
            .space(&SpaceKey::new("t", "s"), false)
            .unwrap()
            .unwrap();
        Session::run_truncate_checkpoint(&mut lock(&handle));
        WORK.with(|work| assert_eq!(work.get(), 0));
        assert!(events.take().is_empty());
        engine.close().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn open_truncate_reports_failure_at_each_stage() {
        use crate::err::DataPlaneError;

        let events = Entries::default();
        let _subscriber = tracing::subscriber::set_default(events.subscriber(|| true));
        for (index, stage) in ["capture", "checkpoint", "queue"].into_iter().enumerate() {
            let calls = Cell::new(0);
            let step = |current| {
                calls.set(calls.get() + 1);
                if current == stage {
                    Err(DataPlaneError::Unavailable(stage.into()))
                } else {
                    Ok(())
                }
            };
            let err = shipped_truncate_checkpoint(
                || step("capture"),
                || step("checkpoint"),
                || step("queue").map(|()| 1),
            )
            .unwrap_err();
            assert!(matches!(err, DataPlaneError::Unavailable(message) if message == stage));
            assert_eq!(calls.get(), index + 1);
            let events = events.take();
            assert_eq!(events.len(), 1, "{events:?}");
            assert_eq!(events[0].name, "checkpoint_finished");
            assert_eq!(events[0].fields["mode"], Value::Str("truncate".into()));
            assert_eq!(events[0].fields["ok"], Value::Bool(false));
        }
    }

    #[test]
    fn local_steady_state_truncate_reports_completion() {
        let events = Entries::default();
        let _subscriber = tracing::subscriber::set_default(events.subscriber(|| true));
        let dir = std::env::temp_dir().join(format!("fw-local-truncate-{}", std::process::id()));
        let engine = TursoExecutor::open(Config::new(&dir)).unwrap();
        let session = engine.session();
        let schema = from_yaml("version: 1\nqueues:\n  work: {}\n").unwrap();
        session
            .blocking_apply_schema("t", "s", &schema, None)
            .unwrap();
        let handle = session
            .space(&SpaceKey::new("t", "s"), false)
            .unwrap()
            .unwrap();
        Session::run_truncate_checkpoint(&mut lock(&handle));

        let events = events.take();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].name, "checkpoint_finished");
        assert_eq!(events[0].fields["mode"], Value::Str("truncate".into()));
        assert_eq!(events[0].fields["ok"], Value::Bool(true));
        engine.close().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
