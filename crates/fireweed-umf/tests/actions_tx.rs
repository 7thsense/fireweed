//! Qualifies Fireweed's executors (`fireweed-turso`, `fireweed-turso` with
//! log shipping, and `fireweed-postgres`) against the canonical UMF
//! `umf.actions.tx/2` + `umf.actions.sets/1` + `umf.actions.emit/1` fixtures
//! (`CONTRACT-911`, `CONTRACT-912`, `CONTRACT-913`, API-010), using the public
//! schema-compilation and action-lowering APIs in [`fireweed_umf::actions`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration as StdDuration;

use fireweed_dsl::{
    Error, Insert, OnConflict, OrderBy, Pred, Program, Response, Schema, Select, Statement,
    StatementResult, Status,
};
use fireweed_turso::ship::{DirLogStore, Ownership, Shipping};
use fireweed_turso::{Config, Session, TursoExecutor};
use fireweed_umf::actions::{
    ActionOutcome, ActionRequirements, CAP_ON_LIMIT_STEP, CAP_TRANSACTIONAL_EMIT, CallerKeyPolicy,
    EvaluationMode, ExecutorCapabilities, Invocation, IsolationLevel, OUTBOX_TABLE,
    PROFILE_EMIT_V1, PROFILE_SETS_V1, PROFILE_TX_V2, PredicateProtection, StepOutcome,
    action_requirements, check_admission, decode_action_response, indexed_fields_for_table,
    lower_action, parse_issued_at_ms, pg_capabilities, schema_from_records, turso_capabilities,
    validate_sets_effect, validate_sets_where,
};
use fireweed_umf::{Names, export, load_value, resources};
use serde_json::{Value as Json, json};
use tokio_postgres::{Client, NoTls};
use umf_codegen::CodegenResources;

const TENANT: &str = "umf-tx-v2";

fn umf() -> &'static CodegenResources {
    static R: OnceLock<CodegenResources> = OnceLock::new();
    R.get_or_init(|| resources().expect("UMF resources with fireweed.space"))
}

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/actions-tx")
}

fn fixture_files() -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(fixtures_dir())
        .expect("fixtures/actions-tx dir")
        .filter_map(|e| {
            let p = e.ok()?.path();
            (p.extension().and_then(|x| x.to_str()) == Some("json")).then_some(p)
        })
        .collect();
    files.sort();
    assert!(files.len() >= 4, "expected at least 4 actions-tx fixtures");
    files
}

fn scratch(tag: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let d = std::env::temp_dir().join(format!(
        "fireweed-umf-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn fresh_space(tag: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    format!(
        "{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    )
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

// ----------------------------------------------------------------- backends

trait TxBackend {
    fn capabilities(&self, retention_ms: i64) -> ExecutorCapabilities;
    fn apply_schema(&mut self, space: &str, schema: &Schema);
    fn execute(&mut self, space: &str, program: &Program) -> fireweed_dsl::Result<Response>;
    fn sweep(&mut self, space: &str, batch: u32);
    fn set_now(&mut self, at: &str);
}

struct TursoBackend {
    _engine: TursoExecutor,
    session: Session,
    _dirs: Vec<PathBuf>,
}

impl TursoBackend {
    fn open(shipping: bool) -> Self {
        let tag = if shipping { "turso-ship" } else { "turso" };
        let db_dir = scratch(tag);
        let mut dirs = vec![db_dir.clone()];
        let mut cfg = Config::new(db_dir);
        if shipping {
            let store_dir = scratch(&format!("{tag}-store"));
            dirs.push(store_dir.clone());
            let store = Arc::new(DirLogStore::new(store_dir));
            let mut s = Shipping::new(store, "umf-tx", Ownership::All(1));
            s.interval = StdDuration::from_millis(1);
            s.durable_wait = StdDuration::from_secs(5);
            s.checkpoint_bytes = 256 << 10;
            cfg.shipping = Some(s);
        }
        let engine = TursoExecutor::open(cfg).expect("open TursoExecutor");
        let session = engine.session();
        Self {
            _engine: engine,
            session,
            _dirs: dirs,
        }
    }
}

impl Drop for TursoBackend {
    fn drop(&mut self) {
        for d in &self._dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

impl TxBackend for TursoBackend {
    fn capabilities(&self, retention_ms: i64) -> ExecutorCapabilities {
        turso_capabilities(retention_ms)
    }

    fn apply_schema(&mut self, space: &str, schema: &Schema) {
        self.session
            .blocking_apply_schema(TENANT, space, schema, None)
            .expect("apply_schema on Turso");
    }

    fn execute(&mut self, space: &str, program: &Program) -> fireweed_dsl::Result<Response> {
        self.session.blocking_execute(TENANT, space, program)
    }

    fn sweep(&mut self, space: &str, batch: u32) {
        self.session
            .blocking_sweep(TENANT, space, batch)
            .expect("sweep on Turso");
    }

    fn set_now(&mut self, at: &str) {
        self.session.set_now(Some(at)).expect("set_now on Turso");
    }
}

struct PgBackend {
    rt: tokio::runtime::Runtime,
    client: Client,
}

impl PgBackend {
    fn require() -> Self {
        let url = std::env::var("FIREWEED_PG_TEST_URL")
            .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests");
        let rt = rt();
        let client = rt.block_on(async {
            let (c, conn) = tokio_postgres::connect(&url, NoTls)
                .await
                .expect("connect to PostgreSQL");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            c
        });
        Self { rt, client }
    }
}

impl TxBackend for PgBackend {
    fn capabilities(&self, retention_ms: i64) -> ExecutorCapabilities {
        pg_capabilities(retention_ms)
    }

    fn apply_schema(&mut self, space: &str, schema: &Schema) {
        self.rt
            .block_on(fireweed_postgres::apply_schema(
                &mut self.client,
                TENANT,
                space,
                schema,
                None,
            ))
            .expect("apply_schema on PostgreSQL");
    }

    fn execute(&mut self, space: &str, program: &Program) -> fireweed_dsl::Result<Response> {
        self.rt.block_on(fireweed_postgres::execute(
            &mut self.client,
            TENANT,
            space,
            program,
        ))
    }

    fn sweep(&mut self, space: &str, batch: u32) {
        self.rt
            .block_on(fireweed_postgres::sweep(
                &mut self.client,
                TENANT,
                space,
                batch,
            ))
            .expect("sweep on PostgreSQL");
    }

    fn set_now(&mut self, at: &str) {
        let sql = format!("SET fireweed.now = '{}'", at.replace('\'', "''"));
        self.rt
            .block_on(self.client.batch_execute(&sql))
            .expect("SET fireweed.now on PostgreSQL");
    }
}

// ------------------------------------------------------------ fixture runner

fn select_where(
    backend: &mut dyn TxBackend,
    space: &str,
    table: &str,
    filter: Pred,
    fields: &[&str],
    order_field: &str,
) -> Vec<BTreeMap<String, Json>> {
    let mut cols: Vec<String> = fields.iter().map(|s| (*s).to_owned()).collect();
    if !cols.iter().any(|c| c == order_field) {
        cols.insert(0, order_field.to_owned());
    }
    let prog = Program {
        request_id: None,
        issued_at: None,
        durability: None,
        params: BTreeMap::new(),
        statements: vec![Statement::Select(Select {
            from: table.to_owned(),
            filter: Some(filter),
            fields: cols,
            aggregate: BTreeMap::new(),
            group_by: Vec::new(),
            order_by: vec![OrderBy {
                field: order_field.to_owned(),
                desc: false,
            }],
            limit: 1000,
        })],
    };
    let resp = backend.execute(space, &prog).expect("select state");
    assert_eq!(resp.status, Status::Committed);
    match resp.statement_result(&prog, 0).expect("decode select") {
        StatementResult::Rows(rows) => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[derive(Debug)]
struct NormalizedResponse {
    status: &'static str,
    code: Option<&'static str>,
    detail: Option<String>,
    effect: Option<String>,
    index: Option<usize>,
    replayed: Option<bool>,
    message_id: Option<String>,
    step: Option<StepOutcome>,
}

fn run_fixture(backend: &mut dyn TxBackend, fixture_path: &Path) {
    let raw = std::fs::read_to_string(fixture_path).expect("read fixture");
    let doc: Json = serde_json::from_str(&raw).expect("parse fixture JSON");
    let fixture_id = doc["id"].as_str().expect("fixture id");

    let retention_ms = doc
        .get("retention_ms")
        .and_then(Json::as_i64)
        .unwrap_or(30 * 86_400_000);
    if let Some(skew) = doc.get("future_skew_ms").and_then(Json::as_i64) {
        assert_eq!(
            skew,
            fireweed_umf::actions::FUTURE_SKEW_MS,
            "{fixture_id}: Fireweed enforces a 5-minute future-skew bound"
        );
    }

    // 1. Validate executor capability admission via fireweed_umf::actions.
    let caps = backend.capabilities(retention_ms);
    let reqs = action_requirements(&doc).expect("extract action requirements");
    check_admission(&caps, &reqs)
        .unwrap_or_else(|e| panic!("{fixture_id}: admission refused: {e}"));

    // 2. Compile the Fireweed Schema directly from the fixture's `records`
    //    declarations (no hand-written schema, no `ext_id` field renaming)
    //    and confirm full UMF space-document round-trip.
    let include_outbox = reqs.uses_emit || doc["initial_state"].get(OUTBOX_TABLE).is_some();
    let schema = schema_from_records(
        &doc["records"],
        doc["action"].get("indexed_fields"),
        retention_ms,
        include_outbox,
    )
    .unwrap_or_else(|e| panic!("{fixture_id}: schema_from_records failed: {e}"));
    let space_doc = export(&schema, &Names::default());
    load_value(umf(), space_doc).expect("fixture schema round-trips through fireweed-umf");

    // 3. Provision a fresh space, set initial clock, and load initial_state
    //    in the exact order declared by the fixture (no pre-sorting).
    let space = fresh_space(fixture_id);
    backend.apply_schema(&space, &schema);
    let mut current_now = doc["clock"].as_str().expect("clock").to_owned();
    backend.set_now(&current_now);

    let mut admin_seq = 0u64;
    let init = doc["initial_state"].as_object().expect("initial_state");
    for (table, val) in init {
        if table == OUTBOX_TABLE {
            continue;
        }
        let Some(rows) = val.as_array() else {
            continue;
        };
        if rows.is_empty() {
            continue;
        }
        let mapped_rows: Vec<BTreeMap<String, Json>> = rows
            .iter()
            .map(|r| {
                r.as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            })
            .collect();
        admin_seq += 1;
        let prog = Program {
            request_id: Some(format!("__init-{table}-{admin_seq}")),
            issued_at: Some(current_now.clone()),
            durability: None,
            params: BTreeMap::new(),
            statements: vec![Statement::Insert(Insert {
                into: table.clone(),
                rows: mapped_rows,
                on_conflict: OnConflict::Reject,
            })],
        };
        let resp = backend.execute(&space, &prog).expect("seed initial_state");
        assert_eq!(resp.status, Status::Committed, "{fixture_id}: seed {table}");
    }

    // 4. Execute each fixture step using `lower_action` and `decode_action_response`.
    let mut captured_ids: BTreeMap<String, String> = BTreeMap::new();
    for (step_idx, step) in doc["steps"].as_array().expect("steps").iter().enumerate() {
        if let Some(new_now) = step.get("set_now").and_then(Json::as_str) {
            current_now = new_now.to_owned();
            backend.set_now(&current_now);
        }
        if step.get("prune") == Some(&Json::Bool(true)) {
            backend.sweep(&space, 1000);
        }
        if let Some(entry) = step.get("insert_entry").and_then(Json::as_object) {
            admin_seq += 1;
            let row: BTreeMap<String, Json> =
                entry.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            let prog = Program {
                request_id: Some(format!("__admin-entry-{admin_seq}")),
                issued_at: Some(current_now.clone()),
                durability: None,
                params: BTreeMap::new(),
                statements: vec![Statement::Insert(Insert {
                    into: "entries".to_owned(),
                    rows: vec![row],
                    on_conflict: OnConflict::Reject,
                })],
            };
            let resp = backend.execute(&space, &prog).expect("insert_entry");
            assert_eq!(resp.status, Status::Committed);
        }

        if let Some(invoke) = step.get("invoke").and_then(Json::as_object) {
            let key = invoke["key"].as_str().expect("invoke.key");
            let issued_at = invoke["issued_at"].as_str().expect("invoke.issued_at");
            let inputs = invoke["inputs"].as_object().expect("invoke.inputs");
            let cursor = invoke.get("cursor");

            let inv = Invocation {
                caller_key: key,
                issued_at,
                inputs,
                cursor,
                durability: None,
            };
            let lowering = lower_action(&schema, &doc["action"], &inv)
                .unwrap_or_else(|e| panic!("{fixture_id} step {step_idx}: lower_action: {e}"));

            let normalized = match backend.execute(&space, &lowering.program) {
                Err(Error::Invalid(detail)) => NormalizedResponse {
                    status: "error",
                    code: Some("invalid"),
                    detail: Some(detail),
                    effect: None,
                    index: None,
                    replayed: None,
                    message_id: None,
                    step: None,
                },
                Err(Error::RequestIdConflict) => NormalizedResponse {
                    status: "error",
                    code: Some("invocation_conflict"),
                    detail: None,
                    effect: None,
                    index: None,
                    replayed: None,
                    message_id: None,
                    step: None,
                },
                Err(Error::RequestExpired) => NormalizedResponse {
                    status: "error",
                    code: Some("receipt_expired"),
                    detail: None,
                    effect: None,
                    index: None,
                    replayed: None,
                    message_id: None,
                    step: None,
                },
                Err(other) => panic!("{fixture_id} step {step_idx}: unexpected error: {other}"),
                Ok(resp) => match decode_action_response(&lowering, &resp)
                    .unwrap_or_else(|e| panic!("{fixture_id} step {step_idx}: decode: {e}"))
                {
                    ActionOutcome::Rejected {
                        replayed,
                        code,
                        effect,
                        index,
                    } => NormalizedResponse {
                        status: "rejected",
                        code: Some(code),
                        detail: None,
                        effect,
                        index: Some(index),
                        replayed: Some(replayed),
                        message_id: None,
                        step: None,
                    },
                    ActionOutcome::Committed {
                        replayed,
                        emitted_message_ids,
                        steps,
                    } => NormalizedResponse {
                        status: "committed",
                        code: None,
                        detail: None,
                        effect: None,
                        index: None,
                        replayed: Some(replayed),
                        message_id: emitted_message_ids.into_iter().next(),
                        step: steps.into_iter().next(),
                    },
                },
            };

            if let Some(cap) = step.get("capture_message_id").and_then(Json::as_str) {
                let mid = normalized
                    .message_id
                    .clone()
                    .unwrap_or_else(|| panic!("{fixture_id} step {step_idx}: no message_id"));
                captured_ids.insert(cap.to_owned(), mid);
            }

            if let Some(exp) = step.get("expect_response").and_then(Json::as_object) {
                assert_eq!(
                    normalized.status,
                    exp["status"].as_str().unwrap(),
                    "{fixture_id} step {step_idx}: status mismatch ({normalized:?}, detail={:?})",
                    normalized.detail
                );
                if let Some(code) = exp.get("code").and_then(Json::as_str) {
                    assert_eq!(
                        normalized.code,
                        Some(code),
                        "{fixture_id} step {step_idx}: code mismatch"
                    );
                }
                if let Some(eff) = exp.get("effect").and_then(Json::as_str) {
                    assert_eq!(
                        normalized.effect.as_deref(),
                        Some(eff),
                        "{fixture_id} step {step_idx}: effect mismatch"
                    );
                }
                if let Some(idx) = exp.get("index").and_then(Json::as_u64) {
                    assert_eq!(
                        normalized.index,
                        Some(idx as usize),
                        "{fixture_id} step {step_idx}: index mismatch"
                    );
                }
                if let Some(rep) = exp.get("replayed").and_then(Json::as_bool) {
                    assert_eq!(
                        normalized.replayed,
                        Some(rep),
                        "{fixture_id} step {step_idx}: replayed mismatch"
                    );
                }
                if let Some(mid_ref) = exp.get("message_id").and_then(Json::as_str) {
                    let expected = captured_ids.get(mid_ref).expect("captured message_id");
                    assert_eq!(
                        normalized.message_id.as_deref(),
                        Some(expected.as_str()),
                        "{fixture_id} step {step_idx}: message_id mismatch"
                    );
                }
                if let Some(exp_step) = exp.get("step").and_then(Json::as_object) {
                    let actual = normalized
                        .step
                        .as_ref()
                        .unwrap_or_else(|| panic!("{fixture_id} step {step_idx}: missing step"));
                    assert_eq!(actual.matched, exp_step["matched"].as_u64().unwrap());
                    assert_eq!(actual.more, exp_step["more"].as_bool().unwrap());
                    assert_eq!(actual.last.as_ref(), exp_step.get("last"));
                }
            }

            if let Some(exp_state) = step.get("expect_state").and_then(Json::as_object) {
                if let Some(ws) = exp_state.get("week_status").and_then(Json::as_str) {
                    let weeks = select_where(
                        backend,
                        &space,
                        "weeks",
                        Pred::Eq(vec![json!("id"), json!("week-1")]),
                        &["id", "status"],
                        "id",
                    );
                    let w1 = weeks.first().expect("week-1 row");
                    assert_eq!(
                        w1.get("status").and_then(Json::as_str),
                        Some(ws),
                        "{fixture_id} step {step_idx}: week_status mismatch"
                    );
                }
                if let Some(locked) = exp_state.get("locked_entries").and_then(Json::as_array) {
                    let expected: Vec<&str> = locked.iter().map(|v| v.as_str().unwrap()).collect();
                    let entries = select_where(
                        backend,
                        &space,
                        "entries",
                        Pred::Eq(vec![json!("week"), json!("week-1")]),
                        &["id", "locked"],
                        "id",
                    );
                    let actual: Vec<&str> = entries
                        .iter()
                        .filter(|r| r.get("locked") == Some(&Json::Bool(true)))
                        .map(|r| r["id"].as_str().unwrap())
                        .collect();
                    assert_eq!(
                        actual, expected,
                        "{fixture_id} step {step_idx}: locked_entries mismatch"
                    );
                }
                let outbox_filter = || {
                    let mut channels: Vec<Json> = doc["action"]
                        .get("channels")
                        .and_then(Json::as_object)
                        .map(|m| m.keys().map(|k| Json::String(k.clone())).collect())
                        .unwrap_or_default();
                    if channels.is_empty() {
                        channels.push(json!("timesheet-events"));
                    }
                    Pred::In(vec![json!("channel"), Json::Array(channels)])
                };
                if let Some(oc) = exp_state.get("outbox_count").and_then(Json::as_u64) {
                    let outbox = select_where(
                        backend,
                        &space,
                        OUTBOX_TABLE,
                        outbox_filter(),
                        &["message_id", "channel"],
                        "message_id",
                    );
                    assert_eq!(
                        outbox.len() as u64,
                        oc,
                        "{fixture_id} step {step_idx}: outbox_count mismatch"
                    );
                }
                if let Some(mid_ref) = exp_state.get("outbox_message_id").and_then(Json::as_str) {
                    let expected = captured_ids.get(mid_ref).expect("captured message_id");
                    let outbox = select_where(
                        backend,
                        &space,
                        OUTBOX_TABLE,
                        Pred::Eq(vec![json!("message_id"), json!(expected)]),
                        &["message_id", "channel"],
                        "message_id",
                    );
                    assert!(
                        outbox.iter().any(|r| {
                            r.get("message_id").and_then(Json::as_str) == Some(expected.as_str())
                                && r.get("channel")
                                    .and_then(Json::as_str)
                                    .is_some_and(|c| !c.is_empty())
                        }),
                        "{fixture_id} step {step_idx}: outbox missing message_id {expected:?}"
                    );
                }
            }
        }
    }
}

// ------------------------------------------------------------------- tests

#[test]
fn executor_capability_admission_reflects_backend_guarantees() {
    let pg = pg_capabilities(86_400_000);
    let turso = turso_capabilities(86_400_000);

    let full_tx_action = ActionRequirements {
        profiles: [PROFILE_TX_V2, PROFILE_SETS_V1, PROFILE_EMIT_V1]
            .into_iter()
            .map(String::from)
            .collect(),
        min_isolation: Some(IsolationLevel::ReadCommitted),
        required_evaluation: Some(EvaluationMode::InDatabase),
        min_predicate_protection: Some(PredicateProtection::MatchedRows),
        caller_key: CallerKeyPolicy::Required,
        required_capabilities: [CAP_TRANSACTIONAL_EMIT, CAP_ON_LIMIT_STEP]
            .into_iter()
            .map(String::from)
            .collect(),
        uses_step: true,
        uses_emit: true,
        uses_late_sets: true,
    };
    check_admission(&pg, &full_tx_action).expect("PostgreSQL admits matched-rows tx/2+sets/1+emit");
    check_admission(&turso, &full_tx_action).expect("Turso admits matched-rows tx/2+sets/1+emit");

    // Serializable + Predicate phantom protection is admitted on Turso (single writer
    // per space) and refused on PostgreSQL (READ COMMITTED).
    let serializable_action = ActionRequirements {
        min_isolation: Some(IsolationLevel::Serializable),
        min_predicate_protection: Some(PredicateProtection::Predicate),
        ..full_tx_action.clone()
    };
    check_admission(&turso, &serializable_action).expect("Turso admits serializable predicate");
    let err = check_admission(&pg, &serializable_action).unwrap_err();
    assert_eq!(err.codes(), vec!["TX2_ADMISSION_REFUSED"]);

    // Both executors evaluate in-database and refuse ExternalSnapshot requirements.
    let ext_snap = ActionRequirements {
        required_evaluation: Some(EvaluationMode::ExternalSnapshot),
        ..full_tx_action.clone()
    };
    assert_eq!(
        check_admission(&pg, &ext_snap).unwrap_err().codes(),
        vec!["TX2_ADMISSION_REFUSED"]
    );
    assert_eq!(
        check_admission(&turso, &ext_snap).unwrap_err().codes(),
        vec!["TX2_ADMISSION_REFUSED"]
    );

    // Emit requires a mandatory caller key.
    let optional_key_emit = ActionRequirements {
        caller_key: CallerKeyPolicy::Optional,
        ..full_tx_action
    };
    assert_eq!(
        check_admission(&turso, &optional_key_emit)
            .unwrap_err()
            .codes(),
        vec!["TX2_ADMISSION_REFUSED"]
    );
}

#[test]
fn sets_v1_validation_matches_fireweed_schema_indexes() {
    let records = json!({
        "entries": {
            "key": ["id"],
            "fields": {"id": "text", "week": "text", "locked": "bool"}
        }
    });
    let schema = schema_from_records(
        &records,
        Some(&json!({"entries": ["id", "week"]})),
        86_400_000,
        false,
    )
    .expect("schema from records");
    let indexed = indexed_fields_for_table(&schema, "entries").expect("entries table");
    assert_eq!(
        indexed,
        BTreeSet::from(["id".to_owned(), "week".to_owned()])
    );

    validate_sets_where(
        &json!({"and": [{"eq": ["week", "week-1"]}, {"eq": ["locked", false]}]}),
        &indexed,
        "/where",
    )
    .expect("conjunctive indexed week term accepted");

    let unindexed =
        validate_sets_where(&json!({"eq": ["locked", false]}), &indexed, "/where").unwrap_err();
    assert_eq!(unindexed.codes(), vec!["SETS_INDEX_REQUIRED"]);

    let missing_limit = validate_sets_effect(
        &json!({
            "id": "lock",
            "kind": "set",
            "record": "entries",
            "where": {"eq": ["week", "week-1"]},
            "values": {"locked": true}
        }),
        &indexed,
        "/effect",
    )
    .unwrap_err();
    assert_eq!(missing_limit.codes(), vec!["SETS_EFFECT_INVALID"]);

    assert!(parse_issued_at_ms("2026-01-15T12:00:00Z", "/issued_at").is_ok());
    assert_eq!(
        parse_issued_at_ms("2026-01-15T12:00:00+02:00", "/issued_at")
            .unwrap_err()
            .codes(),
        vec!["TX2_TIMESTAMP_INVALID"]
    );
}

#[test]
fn turso_qualifies_all_umf_actions_tx_v2_fixtures() {
    let mut backend = TursoBackend::open(false);
    for file in fixture_files() {
        run_fixture(&mut backend, &file);
    }
}

#[test]
fn turso_with_shipping_qualifies_all_umf_actions_tx_v2_fixtures() {
    let mut backend = TursoBackend::open(true);
    for file in fixture_files() {
        run_fixture(&mut backend, &file);
    }
}

#[test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
fn postgres_qualifies_all_umf_actions_tx_v2_fixtures() {
    let mut backend = PgBackend::require();
    for file in fixture_files() {
        run_fixture(&mut backend, &file);
    }
}
