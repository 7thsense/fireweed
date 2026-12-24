//! Qualifies Fireweed's executors (`fireweed-turso`, `fireweed-turso` with
//! log shipping, and `fireweed-postgres`) against all seven canonical UMF
//! portable action fixtures (`umf.actions.tx/2`, `sets/1`, `emit/1`,
//! `insert/1`, `read/1`, `patch/1`, `merge/1`) and Fireweed's
//! `fireweed.actions` (`0.1.0`) extension (ADR-028, API-010).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration as StdDuration;

use fireweed_dsl::{
    Claim, Durability, Duration, Error, FieldDecl, FieldType, Insert, ItemRef, OnConflict, OrderBy,
    Outcome, Pred, Program, QueueDecl, QueueRef, Response, Schema, Select, Settle, Statement,
    StatementResult, Status, TableDecl,
};
use fireweed_turso::ship::{DirLogStore, Ownership, Shipping};
use fireweed_turso::{Config, Session, TursoExecutor};
use fireweed_umf::actions::{
    ActionOutcome, ActionRequirements, CAP_MERGE_RULES, CAP_ON_LIMIT_STEP, CAP_TRANSACTIONAL_EMIT,
    CallerKeyPolicy, EvaluationMode, ExecutorCapabilities, FireweedActionProgram, FireweedEffect,
    IsolationLevel, OUTBOX_TABLE, PROFILE_EMIT_V1, PROFILE_INSERT_V1, PROFILE_MERGE_V1,
    PROFILE_PATCH_V1, PROFILE_READ_V1, PROFILE_SETS_V1, PROFILE_TX_V2, PredicateProtection,
    StepOutcome, action_requirements, action_requirements_for_docs, check_admission,
    decode_action_response, indexed_fields_for_table, ir, lower_action_doc, lower_fireweed_action,
    parse_issued_at_ms, pg_capabilities, schema_from_record_decls, schema_from_records,
    turso_capabilities, validate_insert_effect, validate_merge_rule, validate_patch_effect,
    validate_read_effect, validate_select_effect, validate_sets_effect, validate_sets_where,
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
    assert_eq!(
        files.len(),
        7,
        "expected all 7 canonical actions-tx fixtures"
    );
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

fn count_table(backend: &mut dyn TxBackend, space: &str, table: &str) -> i64 {
    let prog = Program {
        request_id: None,
        issued_at: None,
        durability: None,
        params: BTreeMap::new(),
        statements: vec![Statement::Select(Select {
            from: table.to_owned(),
            filter: None,
            fields: Vec::new(),
            aggregate: BTreeMap::from([("n".to_owned(), json!("count"))]),
            group_by: Vec::new(),
            order_by: Vec::new(),
            limit: 1,
        })],
    };
    let resp = backend.execute(space, &prog).expect("count state");
    assert_eq!(resp.status, Status::Committed);
    match resp.statement_result(&prog, 0).expect("decode count") {
        StatementResult::Rows(rows) => rows
            .first()
            .and_then(|r| r.get("n"))
            .and_then(Json::as_i64)
            .unwrap_or(0),
        other => panic!("expected count row, got {other:?}"),
    }
}

fn normalize_row_for_table(table: &TableDecl, row: &BTreeMap<String, Json>) -> Json {
    let mut out = serde_json::Map::new();
    for (k, v) in row {
        let val = if table
            .fields
            .get(k)
            .is_some_and(|f| f.ty == FieldType::TextSet)
            && let Some(arr) = v.as_array()
        {
            let mut sorted: Vec<String> = arr
                .iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect();
            sorted.sort();
            json!(sorted)
        } else {
            v.clone()
        };
        out.insert(k.clone(), val);
    }
    Json::Object(out)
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
    results: Vec<Json>,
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

    // Parse typed UMF IR directly from the fixture JSON (zero UTF-16 Value walking).
    let records: BTreeMap<String, ir::RecordDecl> = serde_json::from_value(doc["records"].clone())
        .unwrap_or_else(|e| panic!("{fixture_id}: parse ir::RecordDecl: {e}"));
    let reads: Vec<ir::ReadDecl> = match doc.get("reads") {
        Some(v) => serde_json::from_value(v.clone())
            .unwrap_or_else(|e| panic!("{fixture_id}: parse ir::ReadDecl: {e}")),
        None => Vec::new(),
    };

    let mut actions: BTreeMap<String, ir::ActionDoc> = BTreeMap::new();
    let default_action: Option<String>;
    if let Some(action_val) = doc.get("action") {
        let action: ir::ActionDoc = serde_json::from_value(action_val.clone())
            .unwrap_or_else(|e| panic!("{fixture_id}: parse ir::ActionDoc: {e}"));
        let name = action.id.clone();
        actions.insert(name.clone(), action);
        default_action = Some(name);
    } else if let Some(actions_obj) = doc.get("actions").and_then(Json::as_object) {
        for (name, action_val) in actions_obj {
            let action: ir::ActionDoc = serde_json::from_value(action_val.clone())
                .unwrap_or_else(|e| panic!("{fixture_id}: parse ir::ActionDoc {name}: {e}"));
            actions.insert(name.clone(), action);
        }
        default_action = None;
    } else {
        panic!("{fixture_id}: fixture missing action or actions");
    }

    let profiles: Vec<String> = doc
        .get("profiles")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let required_capabilities: Vec<String> = doc
        .get("required_capabilities")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    // 1. Validate executor capability admission via typed IR and JSON wrapper.
    let caps = backend.capabilities(retention_ms);
    let action_refs: Vec<&ir::ActionDoc> = actions.values().collect();
    let reqs = action_requirements_for_docs(&profiles, &required_capabilities, &action_refs);
    assert_eq!(
        reqs,
        action_requirements(&doc).expect("extract action requirements from JSON"),
        "{fixture_id}: typed and JSON action_requirements diverged"
    );
    check_admission(&caps, &reqs)
        .unwrap_or_else(|e| panic!("{fixture_id}: admission refused: {e}"));

    // 2. Compile the Fireweed Schema directly from typed ir::RecordDecl + ir::ReadDecl
    //    and confirm full UMF space-document round-trip.
    let mut merged_indexed: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for action in actions.values() {
        for (rec, fields) in &action.indexed_fields {
            let entry = merged_indexed.entry(rec.clone()).or_default();
            for f in fields {
                if !entry.contains(f) {
                    entry.push(f.clone());
                }
            }
        }
    }
    let include_outbox = reqs.uses_emit || doc["initial_state"].get(OUTBOX_TABLE).is_some();
    let schema = schema_from_record_decls(
        &records,
        &reads,
        &merged_indexed,
        retention_ms,
        include_outbox,
    )
    .unwrap_or_else(|e| panic!("{fixture_id}: schema_from_record_decls failed: {e}"));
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

    // 4. Execute each fixture step using typed `lower_action_doc` and `decode_action_response`.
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
        if let Some(insert_row) = step.get("insert_row").and_then(Json::as_object) {
            let record = insert_row["record"].as_str().expect("insert_row.record");
            let row: BTreeMap<String, Json> = insert_row["row"]
                .as_object()
                .expect("insert_row.row")
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            admin_seq += 1;
            let prog = Program {
                request_id: Some(format!("__admin-row-{admin_seq}")),
                issued_at: Some(current_now.clone()),
                durability: None,
                params: BTreeMap::new(),
                statements: vec![Statement::Insert(Insert {
                    into: record.to_owned(),
                    rows: vec![row],
                    on_conflict: OnConflict::Reject,
                })],
            };
            let resp = backend.execute(&space, &prog).expect("insert_row");
            assert_eq!(resp.status, Status::Committed);
        }

        if let Some(invoke_val) = step.get("invoke") {
            let action_name = step
                .get("action")
                .and_then(Json::as_str)
                .or(default_action.as_deref())
                .unwrap_or_else(|| panic!("{fixture_id} step {step_idx}: missing action name"));
            let action_doc = actions.get(action_name).unwrap_or_else(|| {
                panic!("{fixture_id} step {step_idx}: unknown action {action_name}")
            });
            let invoke_req: ir::InvokeRequest = serde_json::from_value(invoke_val.clone())
                .unwrap_or_else(|e| {
                    panic!("{fixture_id} step {step_idx}: parse ir::InvokeRequest: {e}")
                });

            let lowering = lower_action_doc(&schema, action_doc, &invoke_req)
                .unwrap_or_else(|e| panic!("{fixture_id} step {step_idx}: lower_action_doc: {e}"));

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
                    results: Vec::new(),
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
                    results: Vec::new(),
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
                    results: Vec::new(),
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
                        results: Vec::new(),
                    },
                    ActionOutcome::Committed {
                        replayed,
                        emitted_message_ids,
                        steps,
                        results,
                    } => NormalizedResponse {
                        status: "committed",
                        code: None,
                        detail: None,
                        effect: None,
                        index: None,
                        replayed: Some(replayed),
                        message_id: emitted_message_ids.into_iter().next(),
                        step: steps.into_iter().next(),
                        results,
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
                if let Some(exp_results) = exp.get("results").and_then(Json::as_array) {
                    assert_eq!(
                        &normalized.results, exp_results,
                        "{fixture_id} step {step_idx}: results mismatch"
                    );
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
                    let mut channels: Vec<Json> = actions
                        .values()
                        .flat_map(|a| a.channels.keys())
                        .map(|k| Json::String(k.clone()))
                        .collect();
                    channels.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
                    channels.dedup();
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

                // Generic table-state verification (for insert-and-merge, read-and-exists,
                // json-patch, and future fixtures).
                for (state_key, state_val) in exp_state {
                    let Some(table_decl) = schema.tables.get(state_key) else {
                        continue;
                    };
                    let Some(exp_rows) = state_val.as_array() else {
                        continue;
                    };
                    let total = count_table(backend, &space, state_key);
                    assert_eq!(
                        total as usize,
                        exp_rows.len(),
                        "{fixture_id} step {step_idx}: table {state_key} row count mismatch"
                    );
                    if exp_rows.is_empty() {
                        continue;
                    }
                    let key_col = table_decl
                        .key
                        .first()
                        .expect("keyed table for state verification");
                    let key_vals: Vec<Json> = exp_rows
                        .iter()
                        .map(|r| {
                            r.get(key_col)
                                .cloned()
                                .unwrap_or_else(|| panic!("expected row missing key {key_col}"))
                        })
                        .collect();
                    let field_names: Vec<&str> =
                        table_decl.fields.keys().map(String::as_str).collect();
                    let actual_rows = select_where(
                        backend,
                        &space,
                        state_key,
                        Pred::In(vec![Json::String(key_col.clone()), Json::Array(key_vals)]),
                        &field_names,
                        key_col,
                    );
                    let actual_norm: Vec<Json> = actual_rows
                        .iter()
                        .map(|r| normalize_row_for_table(table_decl, r))
                        .collect();
                    let expected_norm: Vec<Json> = exp_rows
                        .iter()
                        .map(|r| {
                            let map: BTreeMap<String, Json> = r
                                .as_object()
                                .expect("expected row object")
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect();
                            normalize_row_for_table(table_decl, &map)
                        })
                        .collect();
                    assert_eq!(
                        actual_norm, expected_norm,
                        "{fixture_id} step {step_idx}: table {state_key} state mismatch"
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

    let all_portable_profiles: BTreeSet<String> = [
        PROFILE_TX_V2,
        PROFILE_SETS_V1,
        PROFILE_EMIT_V1,
        PROFILE_INSERT_V1,
        PROFILE_READ_V1,
        PROFILE_PATCH_V1,
        PROFILE_MERGE_V1,
    ]
    .into_iter()
    .map(String::from)
    .collect();

    let full_tx_action = ActionRequirements {
        profiles: all_portable_profiles,
        min_isolation: Some(IsolationLevel::ReadCommitted),
        required_evaluation: Some(EvaluationMode::InDatabase),
        min_predicate_protection: Some(PredicateProtection::MatchedRows),
        caller_key: CallerKeyPolicy::Required,
        required_capabilities: [CAP_TRANSACTIONAL_EMIT, CAP_ON_LIMIT_STEP, CAP_MERGE_RULES]
            .into_iter()
            .map(String::from)
            .collect(),
        uses_step: true,
        uses_emit: true,
        uses_late_sets: true,
    };
    check_admission(&pg, &full_tx_action)
        .expect("PostgreSQL admits matched-rows across all 7 portable profiles");
    check_admission(&turso, &full_tx_action)
        .expect("Turso admits matched-rows across all 7 portable profiles");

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

    // Extended profile validators (`insert/1`, `read/1`, `patch/1`, `merge/1`).
    validate_insert_effect(
        &json!({
            "id": "ins",
            "kind": "insert",
            "record": "entries",
            "on_conflict": "merge",
            "rows": [{"id": "e1", "week": "w1", "locked": false}]
        }),
        true,
        "/insert",
    )
    .expect("valid merge insert");
    assert_eq!(
        validate_insert_effect(
            &json!({
                "id": "ins",
                "kind": "insert",
                "record": "entries",
                "on_conflict": "merge",
                "rows": [{"id": "e1"}]
            }),
            false,
            "/insert",
        )
        .unwrap_err()
        .codes(),
        vec!["INSERT_MERGE_NOT_ALLOWED"]
    );

    validate_select_effect(
        &json!({
            "id": "sel",
            "kind": "select",
            "record": "entries",
            "where": {"eq": ["week", "w1"]},
            "fields": ["id", "locked"],
            "limit": 10
        }),
        &indexed,
        "/select",
    )
    .expect("valid indexed select");

    validate_read_effect(
        &json!({
            "id": "r1",
            "kind": "read",
            "name": "openEntries",
            "version": 1,
            "params": {"week": "w1"}
        }),
        "/read",
    )
    .expect("valid read effect");

    validate_patch_effect(
        &json!({
            "id": "p1",
            "kind": "patch",
            "record": "entries",
            "key": "e1",
            "field": "body",
            "ops": [
                {"set": "/status", "value": "done"},
                {"remove": "/tmp"},
                {"append": "/log", "value": "ok", "keep_last": 4}
            ]
        }),
        &indexed,
        "/patch",
    )
    .expect("valid patch effect");

    validate_merge_rule("text_set", "add_only", "/merge").expect("add_only on text_set");
    validate_merge_rule("int", "non_decreasing", "/merge").expect("non_decreasing on int");
    assert_eq!(
        validate_merge_rule("text", "non_decreasing", "/merge")
            .unwrap_err()
            .codes(),
        vec!["MERGE_RULE_INCOMPATIBLE"]
    );

    assert!(parse_issued_at_ms("2026-01-15T12:00:00Z", "/issued_at").is_ok());
    assert_eq!(
        parse_issued_at_ms("2026-01-15T12:00:00+02:00", "/issued_at")
            .unwrap_err()
            .codes(),
        vec!["TX2_TIMESTAMP_INVALID"]
    );
}

#[test]
fn fireweed_actions_extension_composes_with_portable_umf() {
    let mut backend = TursoBackend::open(false);
    let space = fresh_space("fireweed-actions-ext");

    let field = |ty, index| FieldDecl {
        ty,
        index,
        merge: None,
    };
    let schema = Schema {
        version: 1,
        request_retention: Duration(86_400_000),
        queues: BTreeMap::from([(
            "jobs".to_owned(),
            QueueDecl {
                max_attempts: fireweed_dsl::MaxAttempts::Count(5),
                retention: Duration(86_400_000),
                priority: fireweed_dsl::PriorityOrder::Asc,
                fields: BTreeMap::from([("kind".to_owned(), field(FieldType::Text, true))]),
            },
        )]),
        tables: BTreeMap::from([
            (
                "orders".to_owned(),
                TableDecl {
                    key: vec!["id".to_owned()],
                    sequenced: false,
                    expire_after_write: None,
                    fields: BTreeMap::from([
                        ("id".to_owned(), field(FieldType::Text, true)),
                        ("status".to_owned(), field(FieldType::Text, false)),
                    ]),
                },
            ),
            (
                OUTBOX_TABLE.to_owned(),
                TableDecl {
                    key: vec!["message_id".to_owned()],
                    sequenced: false,
                    expire_after_write: None,
                    fields: BTreeMap::from([
                        ("message_id".to_owned(), field(FieldType::Text, true)),
                        ("causation_id".to_owned(), field(FieldType::Text, false)),
                        ("channel".to_owned(), field(FieldType::Text, true)),
                        ("payload".to_owned(), field(FieldType::Json, false)),
                    ]),
                },
            ),
        ]),
        reads: Vec::new(),
    };
    fireweed_dsl::check::schema(&schema).expect("valid extension test schema");
    backend.apply_schema(&space, &schema);
    backend.set_now("2026-01-15T12:00:00Z");

    // Step 1: Compose portable UMF Insert (queue + table) with Fireweed Claim
    // under Durability::Tracked in one unified FireweedActionProgram.
    let enqueue_and_claim = FireweedActionProgram {
        id: "enqueueAndClaim".to_owned(),
        profiles: vec![
            PROFILE_TX_V2.to_owned(),
            PROFILE_INSERT_V1.to_owned(),
            fireweed_umf::ACTIONS_EXTENSION_ID.to_owned(),
        ],
        durability: Some(Durability::Tracked),
        effects: vec![
            FireweedEffect::Portable(ir::ActionEffect::Insert(ir::InsertEffect {
                id: "insert-order".to_owned(),
                record: "orders".to_owned(),
                rows: vec![BTreeMap::from([
                    ("id".to_owned(), json!({"input": "order_id"})),
                    ("status".to_owned(), json!("queued")),
                ])],
                on_conflict: ir::OnConflict::Reject,
            })),
            FireweedEffect::Portable(ir::ActionEffect::Insert(ir::InsertEffect {
                id: "enqueue-job".to_owned(),
                record: "jobs".to_owned(),
                rows: vec![BTreeMap::from([
                    ("key".to_owned(), json!({"input": "order_id"})),
                    ("kind".to_owned(), json!("fulfill")),
                ])],
                on_conflict: ir::OnConflict::Reject,
            })),
            FireweedEffect::Claim(Claim {
                from: "jobs".to_owned(),
                limit: 1,
                lease: Duration(30_000),
                worker: "worker-1".to_owned(),
                filter: Some(Pred::Eq(vec![json!("kind"), json!("fulfill")])),
                eligible_at: None,
            }),
        ],
    };
    // Verify JSON round-trip of FireweedActionProgram.
    let rt_prog = FireweedActionProgram::from_json(&enqueue_and_claim.to_json())
        .expect("FireweedActionProgram JSON round-trip");
    assert_eq!(rt_prog, enqueue_and_claim);

    let invoke_1 = ir::InvokeRequest {
        key: Some("FW-1".to_owned()),
        issued_at: Some("2026-01-15T12:00:00Z".to_owned()),
        inputs: BTreeMap::from([("order_id".to_owned(), json!("ord-1"))]),
        cursor: None,
    };
    let lowered_1 = lower_fireweed_action(&schema, &enqueue_and_claim, &invoke_1)
        .expect("lower enqueueAndClaim");
    assert_eq!(lowered_1.program.durability, Some(Durability::Tracked));

    let resp_1 = backend
        .execute(&space, &lowered_1.program)
        .expect("execute enqueueAndClaim");
    assert!(resp_1.committed_at_least(Durability::Tracked));
    let outcome_1 =
        decode_action_response(&lowered_1, &resp_1).expect("decode enqueueAndClaim response");
    let (job_id, job_token) = match outcome_1 {
        ActionOutcome::Committed {
            replayed, results, ..
        } => {
            assert!(!replayed);
            let claimed = results[2]["items"].as_array().expect("claimed items array");
            assert_eq!(claimed.len(), 1);
            (
                claimed[0]["id"].as_i64().expect("claimed id"),
                claimed[0]["token"]
                    .as_str()
                    .expect("claimed token")
                    .to_owned(),
            )
        }
        other => panic!("expected committed, got {other:?}"),
    };

    // Step 2: Compose portable UMF Set + Fireweed Settle + portable UMF Emit
    // (plus Pause/Resume check) atomically under Durability::Tracked.
    let fulfill_and_emit = FireweedActionProgram {
        id: "fulfillAndEmit".to_owned(),
        profiles: vec![
            PROFILE_TX_V2.to_owned(),
            PROFILE_SETS_V1.to_owned(),
            PROFILE_EMIT_V1.to_owned(),
            fireweed_umf::ACTIONS_EXTENSION_ID.to_owned(),
        ],
        durability: Some(Durability::Tracked),
        effects: vec![
            FireweedEffect::Portable(ir::ActionEffect::Set(ir::SetEffect {
                id: "mark-fulfilled".to_owned(),
                record: "orders".to_owned(),
                key: Some(json!({"input": "order_id"})),
                filter: None,
                limit: None,
                on_limit: ir::OnLimit::Reject,
                expect: Some(ir::ActionExpect {
                    on_unmet: ir::OnUnmet::Reject,
                    min: Some(1),
                    max: Some(1),
                }),
                values: BTreeMap::from([("status".to_owned(), json!("fulfilled"))]),
                override_merge: false,
            })),
            FireweedEffect::Settle(Settle {
                queue: "jobs".to_owned(),
                outcome: Outcome::Complete,
                items: vec![ItemRef {
                    id: json!({"input": "job_id"}),
                    token: json!({"input": "job_token"}),
                    version: None,
                    params: BTreeMap::new(),
                }],
                after: None,
                set: BTreeMap::new(),
                body: Vec::new(),
                require_all: true,
            }),
            FireweedEffect::Portable(ir::ActionEffect::Emit(ir::EmitEffect {
                id: "publish-fulfilled".to_owned(),
                channel: "order-events".to_owned(),
                payload: BTreeMap::from([
                    ("type".to_owned(), json!("order.fulfilled")),
                    ("order_id".to_owned(), json!({"input": "order_id"})),
                ]),
                headers: BTreeMap::new(),
                correlation_id: None,
            })),
            FireweedEffect::Pause(QueueRef {
                queue: "jobs".to_owned(),
            }),
            FireweedEffect::Resume(QueueRef {
                queue: "jobs".to_owned(),
            }),
        ],
    };

    let invoke_2 = ir::InvokeRequest {
        key: Some("FW-2".to_owned()),
        issued_at: Some("2026-01-15T12:00:01Z".to_owned()),
        inputs: BTreeMap::from([
            ("order_id".to_owned(), json!("ord-1")),
            ("job_id".to_owned(), json!(job_id)),
            ("job_token".to_owned(), json!(job_token)),
        ]),
        cursor: None,
    };
    let lowered_2 =
        lower_fireweed_action(&schema, &fulfill_and_emit, &invoke_2).expect("lower fulfillAndEmit");
    let resp_2 = backend
        .execute(&space, &lowered_2.program)
        .expect("execute fulfillAndEmit");
    assert!(resp_2.committed_at_least(Durability::Tracked));

    let msg_id = match decode_action_response(&lowered_2, &resp_2).expect("decode fulfillAndEmit") {
        ActionOutcome::Committed {
            replayed,
            emitted_message_ids,
            results,
            ..
        } => {
            assert!(!replayed);
            assert_eq!(results[0]["matched"], json!(1));
            assert_eq!(results[1]["items"][0]["status"], json!("ok"));
            assert_eq!(emitted_message_ids.len(), 1);
            emitted_message_ids[0].clone()
        }
        other => panic!("expected committed, got {other:?}"),
    };

    // Idempotent replay returns identical message_id and replayed == true.
    let resp_2_replay = backend
        .execute(&space, &lowered_2.program)
        .expect("replay fulfillAndEmit");
    match decode_action_response(&lowered_2, &resp_2_replay).expect("decode replay") {
        ActionOutcome::Committed {
            replayed,
            emitted_message_ids,
            ..
        } => {
            assert!(replayed);
            assert_eq!(emitted_message_ids, vec![msg_id.clone()]);
        }
        other => panic!("expected committed replay, got {other:?}"),
    }

    // Confirm atomic state across table, queue, and outbox.
    let orders = select_where(
        &mut backend,
        &space,
        "orders",
        Pred::Eq(vec![json!("id"), json!("ord-1")]),
        &["id", "status"],
        "id",
    );
    assert_eq!(orders[0]["status"], json!("fulfilled"));

    let jobs = select_where(
        &mut backend,
        &space,
        "jobs",
        Pred::Eq(vec![json!("key"), json!("ord-1")]),
        &["id", "state"],
        "id",
    );
    assert_eq!(jobs[0]["state"], json!("complete"));

    let outbox = select_where(
        &mut backend,
        &space,
        OUTBOX_TABLE,
        Pred::Eq(vec![json!("message_id"), json!(msg_id)]),
        &["message_id", "channel", "payload"],
        "message_id",
    );
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0]["channel"], json!("order-events"));
    assert_eq!(outbox[0]["payload"]["order_id"], json!("ord-1"));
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

#[test]
fn lower_action_refuses_limits_that_do_not_fit_u32() {
    let records = json!({
        "entries": {"key": ["id"], "fields": {"id": "text", "week": "text", "locked": "bool"}}
    });
    let schema = schema_from_records(
        &records,
        Some(&json!({"entries": ["week"]})),
        86_400_000,
        false,
    )
    .expect("schema from records");
    let inputs = serde_json::Map::new();
    let inv = fireweed_umf::actions::Invocation {
        caller_key: "k-1",
        issued_at: "2026-01-15T12:00:00Z",
        inputs: &inputs,
        cursor: None,
        durability: None,
    };
    let lower = |effect: Json| {
        fireweed_umf::actions::lower_action(&schema, &json!({"effects": [effect]}), &inv)
    };

    let bounded_delete = |limit: Json| {
        json!({"id": "e", "kind": "delete", "record": "entries",
               "where": {"eq": ["week", "w-1"]}, "limit": limit})
    };
    let bounded_set = |limit: Json| {
        json!({"id": "e", "kind": "set", "record": "entries",
               "where": {"eq": ["week", "w-1"]}, "values": {"locked": true}, "limit": limit})
    };

    // `limit` is a u32 bound. An `as u32` cast once ran 2^32 + 100 as a limit
    // of 100; a negative, fractional or string limit must not be dropped
    // either, or the statement runs with the default bound instead.
    for bad in [json!(4_294_967_396_u64), json!(-1), json!(2.5), json!("5")] {
        for effect in [bounded_delete(bad.clone()), bounded_set(bad.clone())] {
            let err = lower(effect).expect_err("out-of-range limit is refused");
            assert_eq!(err.codes(), vec!["UMF_ACTION"], "limit {bad}");
        }
    }

    let ok = lower(bounded_delete(json!(7))).expect("in-range delete limit lowers");
    match &ok.program.statements[0] {
        Statement::Delete(d) => assert_eq!(d.limit, Some(7)),
        other => panic!("expected delete, got {other:?}"),
    }
    let ok = lower(bounded_set(json!(9))).expect("in-range set limit lowers");
    match &ok.program.statements[0] {
        Statement::Update(u) => assert_eq!(u.limit, Some(9)),
        other => panic!("expected update, got {other:?}"),
    }
}

#[test]
fn claim_effect_json_uses_queue_not_from() {
    // The `fireweed.actions` (0.1.0) package schema requires a `queue`
    // property on claim effects under `additionalProperties: false`; `from`
    // is fireweed-dsl's internal field name and must never reach the wire.
    let effect = FireweedEffect::Claim(Claim {
        from: "jobs".to_owned(),
        limit: 5,
        lease: Duration(30_000),
        worker: "worker-1".to_owned(),
        filter: None,
        eligible_at: None,
    });
    let value = effect.to_json();
    assert_eq!(value["kind"], json!("claim"));
    assert_eq!(value["queue"], json!("jobs"), "claim JSON: {value}");
    assert!(
        value.get("from").is_none(),
        "claim JSON must not carry \"from\": {value}"
    );

    // The wire shape still round-trips back through `from_json`.
    assert_eq!(
        FireweedEffect::from_json(&value).expect("claim JSON round-trip"),
        effect
    );

    // And inside a composed program, every serialized claim carries `queue`.
    let program = FireweedActionProgram {
        id: "claimQueue".to_owned(),
        profiles: vec![PROFILE_TX_V2.to_owned()],
        durability: None,
        effects: vec![effect],
    };
    let program_json = program.to_json();
    let text = program_json.to_string();
    assert!(
        !text.contains("\"from\""),
        "program JSON leaks \"from\": {text}"
    );
}

// ------------------------------------------------------------- queue_policy

fn refuses_queue_policy(backend: &mut dyn TxBackend) {
    let records = json!({
        "entries": {"key": ["id"], "fields": {"id": "text", "week": "text"}}
    });
    let schema = schema_from_records(
        &records,
        Some(&json!({"entries": ["week"]})),
        86_400_000,
        false,
    )
    .expect("schema from records");
    let space = fresh_space("queue-policy");
    backend.apply_schema(&space, &schema);

    backend.set_now("2026-01-15T12:00:00Z");
    let mut invoke = ir::InvokeRequest {
        key: Some("seed".to_owned()),
        issued_at: Some("2026-01-15T12:00:00Z".to_owned()),
        inputs: BTreeMap::new(),
        cursor: None,
    };
    let seed = FireweedActionProgram::from_json(&json!({"id": "seed", "effects": [
        {"id": "i", "kind": "insert", "record": "entries",
         "rows": [{"id": "e1", "week": "w-1"}], "on_conflict": "reject"}
    ]}))
    .expect("seed program");
    let seed = lower_fireweed_action(&schema, &seed, &invoke).expect("lower seed");
    backend.execute(&space, &seed.program).expect("seed rows");

    let delete = json!({"id": "d", "kind": "delete", "record": "entries",
                        "where": {"eq": ["week", "w-1"]}, "limit": 10});
    let with = |base: &Json, name: &str, value: Json| {
        let mut out = base.clone();
        out[name] = value;
        out
    };

    let unsupported = Some("QUEUE_POLICY_UNSUPPORTED");
    let invalid = Some("QUEUE_POLICY_INVALID");
    let policies = [
        (json!({"kind": "queue_policy"}), unsupported),
        (json!({"kind": "queue_policy", "leased": "skip"}), None),
        (
            json!({"kind": "queue_policy", "leased": "preserve"}),
            invalid,
        ),
        (json!({"kind": "queue_policy", "leased": "break"}), invalid),
        (json!({"kind": "queue_policy", "leased": "any"}), None),
        (
            json!({"kind": "queue_policy", "step_by": "id"}),
            unsupported,
        ),
        (
            json!({"kind": "queue_policy", "step_by": "key"}),
            unsupported,
        ),
    ];

    let inputs = serde_json::Map::new();
    let invocation = fireweed_umf::actions::Invocation {
        caller_key: "k-1",
        issued_at: "2026-01-15T12:00:00Z",
        inputs: &inputs,
        cursor: None,
        durability: None,
    };

    invoke.key = Some("accepted".to_owned());

    for (policy, parse_error) in policies {
        let extensions = json!({"fireweed.actions": policy});
        let program = json!({"id": "p", "effects": [delete]});
        let programs = [
            with(&program, "queue_policy", policy.clone()),
            with(&program, "extensions", extensions.clone()),
            json!({"id": "p", "effects": [with(&delete, "queue_policy", policy.clone())]}),
            json!({"id": "p", "effects": [policy, delete]}),
        ];
        let typed_delete = with(&delete, "extensions", extensions.clone());
        let typed_program = json!({"id": "p", "effects": [typed_delete]});
        let parsed = FireweedActionProgram::from_json(&typed_program);
        match parse_error {
            Some(code) => {
                let err = parsed.expect_err("typed policy must be refused during parsing");
                assert_eq!(err.codes(), vec![code], "{typed_program}");
            }
            None => {
                let accepted = parsed.unwrap_or_else(|err| {
                    panic!(
                        "typed policy must parse before table validation: {typed_program}: {err}"
                    )
                });
                let err = lower_fireweed_action(&schema, &accepted, &invoke)
                    .expect_err("leased on a table is refused");
                assert_eq!(err.codes(), vec!["QUEUE_POLICY_INVALID"], "{typed_program}");
            }
        }
        for value in programs {
            match FireweedActionProgram::from_json(&value) {
                Err(e) => assert_eq!(e.codes(), vec!["QUEUE_POLICY_UNSUPPORTED"], "{value}"),
                Ok(accepted) => {
                    let lowered = lower_fireweed_action(&schema, &accepted, &invoke)
                        .expect("lower accepted program");
                    backend.execute(&space, &lowered.program).expect("execute");
                    panic!(
                        "{value} was accepted and run; {} rows left of 1",
                        count_table(backend, &space, "entries")
                    );
                }
            }
        }

        let action = json!({"effects": [delete]});
        for value in [
            with(&action, "queue_policy", policy.clone()),
            with(&action, "extensions", extensions.clone()),
            json!({"effects": [with(&delete, "queue_policy", policy.clone())]}),
            json!({"effects": [policy]}),
        ] {
            let err = fireweed_umf::actions::lower_action(&schema, &value, &invocation)
                .expect_err("queue_policy is refused by lower_action");
            assert_eq!(err.codes(), vec!["QUEUE_POLICY_UNSUPPORTED"], "{value}");
        }
        let typed_action = json!({"effects": [typed_delete]});
        let err = fireweed_umf::actions::lower_action(&schema, &typed_action, &invocation)
            .expect_err("queue_policy on a table delete is refused by lower_action");
        assert_eq!(
            err.codes(),
            vec![parse_error.unwrap_or("QUEUE_POLICY_INVALID")],
            "{typed_action}"
        );
    }
    assert_eq!(count_table(backend, &space, "entries"), 1);
}

#[test]
fn turso_refuses_queue_policy() {
    refuses_queue_policy(&mut TursoBackend::open(false));
}

#[test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
fn postgres_refuses_queue_policy() {
    refuses_queue_policy(&mut PgBackend::require());
}

// ------------------------------------------------------------ leased policy

fn queue_schema() -> fireweed_dsl::Schema {
    let field = |ty, index| FieldDecl {
        ty,
        index,
        merge: None,
    };
    Schema {
        version: 1,
        request_retention: Duration(86_400_000),
        queues: BTreeMap::from([(
            "jobs".to_owned(),
            QueueDecl {
                max_attempts: fireweed_dsl::MaxAttempts::Count(5),
                retention: Duration(86_400_000),
                priority: fireweed_dsl::PriorityOrder::Asc,
                fields: BTreeMap::from([("kind".to_owned(), field(FieldType::Text, true))]),
            },
        )]),
        tables: BTreeMap::new(),
        reads: Vec::new(),
    }
}

fn lower_effect(schema: &fireweed_dsl::Schema, effect: &Json) -> Result<Statement, Vec<String>> {
    let program = FireweedActionProgram::from_json(&json!({"id": "p", "effects": [effect]}))
        .map_err(|e| e.codes().into_iter().map(str::to_owned).collect::<Vec<_>>())?;
    let invoke = ir::InvokeRequest {
        key: Some("k".to_owned()),
        issued_at: Some("2026-01-15T12:00:00Z".to_owned()),
        inputs: BTreeMap::new(),
        cursor: None,
    };
    let lowered = lower_fireweed_action(schema, &program, &invoke)
        .map_err(|e| e.codes().into_iter().map(str::to_owned).collect::<Vec<_>>())?;
    Ok(lowered.program.statements[0].clone())
}

fn with_policy(effect: &Json, policy: Json) -> Json {
    let mut out = effect.clone();
    out["extensions"] = json!({"fireweed.actions": policy});
    out
}

#[test]
fn typed_leased_changes_the_lowered_statement() {
    let schema = queue_schema();
    let set = json!({"id": "s", "kind": "set", "record": "jobs",
                     "where": {"eq": ["kind", "a"]}, "values": {"kind": "b"}, "limit": 5});
    let delete = json!({"id": "d", "kind": "delete", "record": "jobs",
                        "where": {"eq": ["kind", "a"]}, "limit": 5});
    let policy = |leased: &str| json!({"kind": "queue_policy", "leased": leased});

    let leased_of_set = |effect: &Json| match lower_effect(&schema, effect).expect("lowers") {
        Statement::Update(u) => u.leased,
        other => panic!("{other:?}"),
    };
    assert_eq!(leased_of_set(&set), fireweed_dsl::LeasedPolicy::Skip);
    for (name, want) in [
        ("skip", fireweed_dsl::LeasedPolicy::Skip),
        ("preserve", fireweed_dsl::LeasedPolicy::Preserve),
        ("break", fireweed_dsl::LeasedPolicy::Break),
    ] {
        assert_eq!(leased_of_set(&with_policy(&set, policy(name))), want);
    }

    let leased_of_delete = |effect: &Json| match lower_effect(&schema, effect).expect("lowers") {
        Statement::Delete(d) => d.leased,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        leased_of_delete(&with_policy(&delete, policy("any"))),
        fireweed_dsl::DeleteLeasedPolicy::Any
    );
    assert_eq!(
        leased_of_delete(&with_policy(&delete, policy("skip"))),
        fireweed_dsl::DeleteLeasedPolicy::Skip
    );

    // The typed form survives a program round trip.
    let program = FireweedActionProgram::from_json(&json!({"id": "p", "effects": [
        with_policy(&delete, policy("skip"))
    ]}))
    .expect("program");
    let again = FireweedActionProgram::from_json(&program.to_json()).expect("round trip");
    assert_eq!(program, again);
}

#[test]
fn portable_delete_on_a_queue_must_state_leased() {
    let schema = queue_schema();
    let delete = json!({"id": "d", "kind": "delete", "record": "jobs",
                        "where": {"eq": ["kind", "a"]}, "limit": 5});
    assert_eq!(
        lower_effect(&schema, &delete).expect_err("refused"),
        vec!["QUEUE_POLICY_REQUIRED"]
    );
    // Through lower_action as well.
    let inputs = serde_json::Map::new();
    let invocation = fireweed_umf::actions::Invocation {
        caller_key: "k",
        issued_at: "2026-01-15T12:00:00Z",
        inputs: &inputs,
        cursor: None,
        durability: None,
    };
    let err =
        fireweed_umf::actions::lower_action(&schema, &json!({"effects": [delete]}), &invocation)
            .expect_err("refused");
    assert_eq!(err.codes(), vec!["QUEUE_POLICY_REQUIRED"]);
    let stated = json!({"effects": [with_policy(&delete, json!({"kind": "queue_policy", "leased": "any"}))]});
    fireweed_umf::actions::lower_action(&schema, &stated, &invocation)
        .expect("stated policy lowers");
}

#[test]
fn leased_outside_the_typed_place_is_refused() {
    let schema = queue_schema();
    let set = json!({"id": "s", "kind": "set", "record": "jobs",
                     "where": {"eq": ["kind", "a"]}, "values": {"kind": "b"}, "limit": 5});
    let delete = json!({"id": "d", "kind": "delete", "record": "jobs",
                        "where": {"eq": ["kind", "a"]}, "limit": 5});
    let policy = |leased: Json| json!({"kind": "queue_policy", "leased": leased});
    let ext = |payload: Json| json!({"fireweed.actions": payload});

    let mut cases: Vec<(&str, Json, &str)> = Vec::new();
    for (name, payload) in [
        (
            "misspelled namespace with a typed policy",
            policy(json!("preserve")),
        ),
        (
            "misspelled namespace without a policy kind",
            json!({"leased": "preserve"}),
        ),
        (
            "misspelled namespace without leased",
            json!({"kind": "queue_policy"}),
        ),
    ] {
        let mut effect = set.clone();
        effect["extensions"] = json!({"firewed.actions": payload});
        cases.push((name, effect, "QUEUE_POLICY_INVALID"));
    }
    for (effect, bad) in [(&set, "any"), (&delete, "preserve"), (&delete, "break")] {
        cases.push((
            "kind rejects value",
            with_policy(effect, policy(json!(bad))),
            "QUEUE_POLICY_INVALID",
        ));
    }
    for effect in [&set, &delete] {
        let mut bare = effect.clone();
        bare["leased"] = json!("skip");
        cases.push(("bare leased member", bare, "QUEUE_POLICY_INVALID"));
        let mut bare_ext = effect.clone();
        bare_ext["extensions"] = json!({"leased": "skip"});
        cases.push((
            "leased directly in extensions",
            bare_ext,
            "QUEUE_POLICY_INVALID",
        ));
        let mut qp = effect.clone();
        qp["extensions"] = json!({"queue_policy": policy(json!("skip"))});
        cases.push(("extensions.queue_policy", qp, "QUEUE_POLICY_INVALID"));
        let mut no_kind = effect.clone();
        no_kind["extensions"] = ext(json!({"leased": "skip"}));
        cases.push((
            "fireweed.actions without kind",
            no_kind,
            "QUEUE_POLICY_INVALID",
        ));
        let mut wrong_kind = effect.clone();
        wrong_kind["extensions"] = ext(json!({"kind": "claim", "leased": "skip"}));
        cases.push((
            "fireweed.actions with another kind",
            wrong_kind,
            "QUEUE_POLICY_INVALID",
        ));
        cases.push((
            "misspelled member",
            with_policy(effect, json!({"kind": "queue_policy", "leasd": "skip"})),
            "QUEUE_POLICY_INVALID",
        ));
        cases.push((
            "misspelled kind",
            with_policy(effect, json!({"kind": "queue_polcy", "leased": "skip"})),
            "QUEUE_POLICY_INVALID",
        ));
        cases.push((
            "misspelled value",
            with_policy(effect, policy(json!("Skip"))),
            "QUEUE_POLICY_INVALID",
        ));
        cases.push((
            "non-string value",
            with_policy(effect, policy(json!(true))),
            "QUEUE_POLICY_INVALID",
        ));
        let mut misspelled_ext = effect.clone();
        misspelled_ext["extensions"] = json!({"fireweed.action": policy(json!("skip"))});
        cases.push((
            "misspelled extension key",
            misspelled_ext,
            "QUEUE_POLICY_INVALID",
        ));
        cases.push((
            "step_by stays refused",
            with_policy(
                effect,
                json!({"kind": "queue_policy", "leased": "skip", "step_by": "id"}),
            ),
            "QUEUE_POLICY_UNSUPPORTED",
        ));
        cases.push((
            "policy without leased",
            with_policy(effect, json!({"kind": "queue_policy"})),
            "QUEUE_POLICY_UNSUPPORTED",
        ));
        let mut member = effect.clone();
        member["queue_policy"] = policy(json!("skip"));
        cases.push(("queue_policy member", member, "QUEUE_POLICY_UNSUPPORTED"));
    }
    let insert = json!({"id": "i", "kind": "insert", "record": "jobs",
                        "rows": [{"kind": "a"}], "on_conflict": "reject"});
    cases.push((
        "policy on an insert",
        with_policy(&insert, policy(json!("skip"))),
        "QUEUE_POLICY_INVALID",
    ));

    for (name, effect, code) in cases {
        assert_eq!(
            lower_effect(&schema, &effect).expect_err(name),
            vec![code],
            "{name}: {effect}"
        );
        let inputs = serde_json::Map::new();
        let invocation = fireweed_umf::actions::Invocation {
            caller_key: "k",
            issued_at: "2026-01-15T12:00:00Z",
            inputs: &inputs,
            cursor: None,
            durability: None,
        };
        let err = fireweed_umf::actions::lower_action(
            &schema,
            &json!({"effects": [effect]}),
            &invocation,
        )
        .expect_err(name);
        assert_eq!(err.codes(), vec![code], "lower_action {name}: {effect}");
    }
}

#[test]
fn misplaced_queue_policy_at_action_and_program_scope_is_refused() {
    let schema = queue_schema();
    let inputs = serde_json::Map::new();
    let invocation = fireweed_umf::actions::Invocation {
        caller_key: "k",
        issued_at: "2026-01-15T12:00:00Z",
        inputs: &inputs,
        cursor: None,
        durability: None,
    };
    let set = json!({"id": "s", "kind": "set", "record": "jobs",
                     "where": {"eq": ["kind", "a"]}, "values": {"kind": "b"}, "limit": 5});
    let program = json!({"id": "p", "effects": [set]});
    FireweedActionProgram::from_json(&program).expect("unadorned program parses");
    fireweed_umf::actions::lower_action(&schema, &program, &invocation)
        .expect("unadorned action lowers");

    for (key, value) in [
        ("leased", json!("preserve")),
        ("extensions", json!({"queue_policy": "preserve"})),
        (
            "extensions",
            json!({"queue_policy": {"kind": "queue_policy", "leased": "preserve"}}),
        ),
        (
            "extensions",
            json!({"firewed.actions": {"kind": "queue_policy", "leased": "preserve"}}),
        ),
    ] {
        let mut value_at_scope = program.clone();
        value_at_scope[key] = value;
        let err = FireweedActionProgram::from_json(&value_at_scope)
            .expect_err("misplaced queue policy must be refused while parsing the program");
        assert_eq!(
            err.codes(),
            vec!["QUEUE_POLICY_INVALID"],
            "{value_at_scope}"
        );
        let err = fireweed_umf::actions::lower_action(&schema, &value_at_scope, &invocation)
            .expect_err("misplaced queue policy must be refused while lowering the action");
        assert_eq!(
            err.codes(),
            vec!["QUEUE_POLICY_INVALID"],
            "{value_at_scope}"
        );
    }
}
