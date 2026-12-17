use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use fireweed_dsl::{Error, Executor, Swept};
use fireweed_postgres::{PgExecutor, apply_schema, execute, execute_batch, sweep};
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

use super::{Client, NoTls, Pg, Program, SCHEMA, Schema, Status, from_yaml, space};

mod retries;
mod timeouts;

const TENANT: &str = "sentinel-tenant";

#[derive(Debug, PartialEq, Eq)]
enum Value {
    Text(String),
    Count(u64),
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::Text(s.into())
    }
}

impl From<u64> for Value {
    fn from(n: u64) -> Self {
        Self::Count(n)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Observed {
    name: &'static str,
    level: Level,
    fields: BTreeMap<String, Value>,
}

impl Visit for Observed {
    fn record_str(&mut self, field: &Field, value: &str) {
        assert!(
            self.fields
                .insert(field.name().into(), value.into())
                .is_none()
        );
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        assert!(
            self.fields
                .insert(field.name().into(), value.into())
                .is_none()
        );
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        panic!("unexpected field type or value: {field} = {value:?}");
    }
}

#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<Observed>>>);

impl Subscriber for Recorder {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && metadata.target() == "fireweed::runtime"
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        unreachable!()
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        assert!(event.is_root());
        let metadata = event.metadata();
        assert_eq!(metadata.target(), "fireweed::runtime");
        let mut observed = Observed {
            name: metadata.name(),
            level: *metadata.level(),
            fields: BTreeMap::new(),
        };
        event.record(&mut observed);
        assert_eq!(observed.fields.len(), metadata.fields().len());
        self.0.lock().unwrap().push(observed);
    }
}

pub(super) async fn record<F: Future>(future: F) -> (F::Output, Vec<Observed>) {
    let recorder = Recorder::default();
    let result = future.with_subscriber(recorder.clone()).await;
    let events = std::mem::take(&mut *recorder.0.lock().unwrap());
    (result, events)
}

fn event(
    name: &'static str,
    level: Level,
    fields: impl IntoIterator<Item = (&'static str, Value)>,
) -> Observed {
    Observed {
        name,
        level,
        fields: fields
            .into_iter()
            .chain([("backend", "postgres".into())])
            .map(|(k, v)| (k.into(), v))
            .collect(),
    }
}

pub(super) fn retry(operation: &str, phase: &str, sqlstate: &str, next: u64) -> Observed {
    event(
        "contention_retry",
        Level::WARN,
        [
            ("operation", operation.into()),
            ("phase", phase.into()),
            ("sqlstate", sqlstate.into()),
            ("next_attempt", next.into()),
        ],
    )
}

fn canceled(reason: &str, limit: u64) -> Observed {
    event(
        "statement_canceled",
        Level::WARN,
        [
            ("reason", reason.into()),
            ("configured_limit_ms", limit.into()),
        ],
    )
}

fn swept(out: &Swept) -> Observed {
    event(
        "sweep_finished",
        Level::INFO,
        [
            ("expired_leases", out.expired_leases.into()),
            ("deleted", out.deleted.into()),
        ],
    )
}

pub(super) fn assert_execute(events: &mut Vec<Observed>, outcome: &str) {
    assert_finished(
        events,
        event(
            "execute_finished",
            Level::INFO,
            [("outcome", outcome.into())],
        ),
    );
}

fn assert_batch(events: &mut Vec<Observed>, outcome: &str, count: u64, errors: u64) {
    assert_finished(
        events,
        event(
            "execute_batch_finished",
            Level::INFO,
            [
                ("outcome", outcome.into()),
                ("program_count", count.into()),
                ("item_errors", errors.into()),
            ],
        ),
    );
}

fn assert_finished(events: &mut Vec<Observed>, expected: Observed) {
    let mut actual = events.pop().expect("completion event");
    assert!(matches!(
        actual.fields.remove("elapsed_us"),
        Some(Value::Count(_))
    ));
    assert_eq!(actual, expected);
}

async fn connect(url: &str) -> Client {
    let (client, conn) = tokio_postgres::connect(url, NoTls).await.unwrap();
    tokio::spawn(conn);
    client
}

struct Fixture {
    url: String,
    c: Client,
    sp: String,
    table: String,
    schema: String,
}

impl Fixture {
    async fn new(tag: &str) -> Self {
        let url = Pg::require().url;
        let mut c = connect(&url).await;
        let sp = space(tag);
        apply_schema(&mut c, TENANT, &sp, &from_yaml(SCHEMA).unwrap(), None)
            .await
            .unwrap();
        let schema: String = c
            .query_one(
                "SELECT 'fws_' || id FROM fireweed.spaces WHERE tenant = $1 AND space = $2",
                &[&TENANT, &sp],
            )
            .await
            .unwrap()
            .get(0);
        let table = format!("{schema}.q_work");
        Self {
            url,
            c,
            sp,
            table,
            schema,
        }
    }
}

fn insert(key: &str) -> Program {
    recorded(
        key,
        &format!(
            "statements:\n  - insert: {{into: work, rows: [{{key: {key}, body: {{secret: sentinel-payload}}}}]}}\n"
        ),
    )
}

fn recorded(id: &str, yaml: &str) -> Program {
    let mut program: Program = from_yaml(yaml).unwrap();
    let micros = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros();
    program.request_id = Some(id.into());
    program.issued_at = Some(fireweed_dsl::time::format(micros.try_into().unwrap()));
    program
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn pooled_and_direct_completions_have_only_public_fields() {
    let Fixture {
        url,
        mut c,
        sp,
        table,
        ..
    } = Fixture::new("sentinel-space").await;
    let pool = PgExecutor::new(url.parse().unwrap());
    let seed = insert("sentinel-key");
    let (result, mut events) = record(pool.execute(TENANT, &sp, &seed)).await;
    assert_eq!(result.unwrap().status, Status::Committed);
    assert_execute(&mut events, "committed");
    assert!(events.is_empty());

    let reject = recorded(
        "sentinel-reject",
        "statements:\n  - update: {target: work, keys: [sentinel-absent], set: {step: 2}, expect: {min: 1}}\n",
    );
    let (result, mut events) = record(execute(&mut c, TENANT, &sp, &reject)).await;
    assert_eq!(result.unwrap().status, Status::Rejected);
    assert_execute(&mut events, "rejected");
    assert!(events.is_empty());

    let mut invalid = insert("sentinel-invalid");
    invalid.statements.clear();
    let (result, mut events) = record(execute(&mut c, TENANT, &sp, &invalid)).await;
    assert!(matches!(result, Err(Error::Invalid(_))));
    assert_execute(&mut events, "error");
    assert!(events.is_empty());

    let mut invalid_request = invalid;
    invalid_request.issued_at = None;
    let batch = [insert("sentinel-other"), reject, invalid_request];
    let (result, mut events) = record(pool.execute_batch(TENANT, &sp, &batch)).await;
    let items = result.unwrap();
    assert_eq!(items[0].as_ref().unwrap().status, Status::Committed);
    assert_eq!(items[1].as_ref().unwrap().status, Status::Rejected);
    assert!(matches!(items[2], Err(Error::Invalid(_))));
    assert_batch(&mut events, "ok", 3, 1);
    assert!(events.is_empty());

    c.batch_execute(&format!(
        "UPDATE {table} SET state = 'leased', due_at = now() - interval '1 hour',
         lease_token = 'sentinel-lease', lease_owner = 'sentinel-owner' WHERE key = 'sentinel-key';
         UPDATE {table} SET state = 'complete', finished_at = now() - interval '100 days'
         WHERE key = 'sentinel-other';"
    ))
    .await
    .unwrap();
    let (result, events) = record(pool.sweep(TENANT, &sp, 10)).await;
    let out = result.unwrap();
    assert_eq!(
        out,
        Swept {
            expired_leases: 1,
            deleted: 1
        }
    );
    assert_eq!(events, [swept(&out)]);
    let (result, events) = record(sweep(&mut c, TENANT, &sp, 10)).await;
    assert_eq!(result.unwrap(), Swept::default());
    assert_eq!(events, [swept(&Swept::default())]);
}
