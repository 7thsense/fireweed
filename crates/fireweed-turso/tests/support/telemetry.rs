use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};

#[derive(Debug, PartialEq, Eq)]
pub enum Value {
    Str(String),
    U64(u64),
    Bool(bool),
    Debug(String),
}

#[derive(Debug)]
pub struct Entry {
    pub name: &'static str,
    level: Level,
    root: bool,
    pub fields: BTreeMap<String, Value>,
}

impl Entry {
    fn check_schema(&self) {
        let (level, strings, numbers, bools): (Level, &[_], &[_], &[_]) = match self.name {
            "execute_finished" => (Level::INFO, &["outcome"], &["elapsed_us"], &[]),
            "execute_batch_finished" => (
                Level::INFO,
                &["outcome"],
                &["elapsed_us", "program_count", "item_errors"],
                &[],
            ),
            "sweep_finished" => (Level::INFO, &[], &["expired_leases", "deleted"], &[]),
            "shipping_backlog" => (
                Level::DEBUG,
                &["change"],
                &["unshipped_bytes", "max_unshipped_bytes"],
                &[],
            ),
            "checkpoint_finished" => (Level::DEBUG, &["mode"], &["elapsed_us"], &["ok"]),
            "ownership_fenced" => (Level::WARN, &["reason"], &[], &[]),
            "space_set_aside" => (Level::WARN, &["path"], &[], &[]),
            name => panic!("unexpected runtime event {name}"),
        };
        assert!(self.root);
        assert_eq!(self.level, level);
        assert_eq!(self.fields["backend"], Value::Str("turso".into()));
        assert_eq!(
            self.fields.len(),
            1 + strings.len() + numbers.len() + bools.len()
        );
        for field in strings {
            assert!(matches!(self.fields[*field], Value::Str(_)), "{self:?}");
        }
        for field in numbers {
            assert!(matches!(self.fields[*field], Value::U64(_)), "{self:?}");
        }
        for field in bools {
            assert!(matches!(self.fields[*field], Value::Bool(_)), "{self:?}");
        }
    }
}

impl Visit for Entry {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.fields
            .insert(field.name().into(), Value::Debug(format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields
            .insert(field.name().into(), Value::Str(value.into()));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(field.name().into(), Value::U64(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields.insert(field.name().into(), Value::Bool(value));
    }
}

#[derive(Clone, Default)]
pub struct Entries(Arc<Mutex<Vec<Entry>>>);

impl Entries {
    pub fn take(&self) -> Vec<Entry> {
        let events = std::mem::take(&mut *self.0.lock().unwrap());
        for event in &events {
            event.check_schema();
        }
        events
    }

    pub fn subscriber<F>(&self, filter: F) -> impl Subscriber + use<F>
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        Recorder {
            entries: self.clone(),
            filter,
        }
    }
}

struct Recorder<F> {
    entries: Entries,
    filter: F,
}

impl<F: Fn() -> bool + Send + Sync + 'static> Subscriber for Recorder<F> {
    fn register_callsite(&self, meta: &'static Metadata<'static>) -> Interest {
        if meta.target() == "fireweed::runtime" {
            Interest::sometimes()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, meta: &Metadata<'_>) -> bool {
        meta.target() == "fireweed::runtime" && (self.filter)()
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        unreachable!()
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        assert_eq!(event.metadata().target(), "fireweed::runtime");
        assert!((self.filter)(), "disabled event dispatched");
        let mut entry = Entry {
            name: event.metadata().name(),
            level: *event.metadata().level(),
            root: event.is_root(),
            fields: BTreeMap::new(),
        };
        event.record(&mut entry);
        self.entries.0.lock().unwrap().push(entry);
    }
}
