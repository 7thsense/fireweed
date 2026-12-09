//! Qualifies Fireweed's executors (`fireweed-turso`, `fireweed-turso` with
//! log shipping, and `fireweed-postgres`) against the canonical UMF
//! `umf.actions.tx/2` + `umf.actions.sets/1` + `umf.actions.emit/1` fixtures
//! (`CONTRACT-911`, `CONTRACT-912`, `CONTRACT-913`, API-010).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Once, OnceLock};
use std::time::Duration as StdDuration;

use fireweed_dsl::{
    Assert, Delete, DeleteLeasedPolicy, Duration, Error, Expect, FieldDecl, FieldType, Insert,
    LeasedPolicy, OnConflict, OnLimit, OnUnmet, OrderBy, Pred, Program, RejectReason, Response,
    Schema, Select, Statement, StatementResult, Status, TableDecl, Update,
};
use fireweed_turso::ship::{DirLogStore, Ownership, Shipping};
use fireweed_turso::{Config, Session, TursoExecutor};
use fireweed_umf::actions::{
    ActionRequirements, CAP_ON_LIMIT_STEP, CAP_TRANSACTIONAL_EMIT, CallerKeyPolicy, EvaluationMode,
    ExecutorCapabilities, IsolationLevel, PROFILE_EMIT_V1, PROFILE_SETS_V1, PROFILE_TX_V2,
    PredicateProtection, check_admission, derive_emit_causation_id, derive_emit_message_id,
    indexed_fields_for_table, parse_issued_at_ms, pg_capabilities, turso_capabilities,
    validate_sets_effect, validate_sets_where,
};
use fireweed_umf::{Names, export, load_value, resources};
use serde_json::{Map, Value as Json, json};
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
    fn from_env() -> Option<Self> {
        static NOTICED: Once = Once::new();
        let Ok(url) = std::env::var("FIREWEED_PG_TEST_URL") else {
            NOTICED.call_once(|| {
                eprintln!(
                    "FIREWEED_PG_TEST_URL is not set; skipping PostgreSQL actions-tx fixture tests"
                );
            });
            return None;
        };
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
        Some(Self { rt, client })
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

// ------------------------------------------------------------ fixture model

fn fixture_schema(retention_ms: i64) -> Schema {
    let field = |ty, index| FieldDecl {
        ty,
        index,
        merge: None,
    };
    let mut tables = BTreeMap::new();
    tables.insert(
        "weeks".to_owned(),
        TableDecl {
            key: vec!["ext_id".to_owned()],
            sequenced: false,
            expire_after_write: None,
            fields: BTreeMap::from([
                ("ext_id".to_owned(), field(FieldType::Text, true)),
                ("status".to_owned(), field(FieldType::Text, false)),
            ]),
        },
    );
    tables.insert(
        "entries".to_owned(),
        TableDecl {
            key: vec!["ext_id".to_owned()],
            sequenced: false,
            expire_after_write: None,
            fields: BTreeMap::from([
                ("ext_id".to_owned(), field(FieldType::Text, true)),
                ("week".to_owned(), field(FieldType::Text, true)),
                ("locked".to_owned(), field(FieldType::Bool, false)),
            ]),
        },
    );
    tables.insert(
        "outbox".to_owned(),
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
    );
    Schema {
        version: 1,
        request_retention: Duration(retention_ms),
        queues: BTreeMap::new(),
        tables,
        reads: Vec::new(),
    }
}

fn fixture_requirements(doc: &Json) -> ActionRequirements {
    let profiles: BTreeSet<String> = doc
        .get("profiles")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let required_capabilities: BTreeSet<String> = doc
        .get("required_capabilities")
        .and_then(Json::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let effects = doc["action"]["effects"]
        .as_array()
        .expect("action.effects array");
    let uses_step = effects
        .iter()
        .any(|e| e.get("on_limit").and_then(Json::as_str) == Some("step"));
    let uses_emit = effects
        .iter()
        .any(|e| e.get("kind").and_then(Json::as_str) == Some("emit"));
    let uses_late_sets = effects
        .iter()
        .enumerate()
        .any(|(i, e)| i > 0 && e.get("where").is_some());
    ActionRequirements {
        profiles,
        min_isolation: None,
        required_evaluation: None,
        min_predicate_protection: None,
        caller_key: CallerKeyPolicy::Required,
        required_capabilities,
        uses_step,
        uses_emit,
        uses_late_sets,
    }
}

fn resolve_expr(expr: &Json, inputs: &Map<String, Json>) -> Json {
    if let Some(obj) = expr.as_object() {
        if obj.len() == 1
            && let Some(name) = obj.get("input").and_then(Json::as_str)
        {
            return inputs
                .get(name)
                .unwrap_or_else(|| panic!("missing input {name:?}"))
                .clone();
        }
        return Json::Object(
            obj.iter()
                .map(|(k, v)| (k.clone(), resolve_expr(v, inputs)))
                .collect(),
        );
    }
    if let Some(arr) = expr.as_array() {
        return Json::Array(arr.iter().map(|v| resolve_expr(v, inputs)).collect());
    }
    expr.clone()
}

fn map_field_name(name: &str) -> String {
    if name == "id" {
        "ext_id".to_owned()
    } else {
        name.to_owned()
    }
}

fn lower_pred(pred: &Json, inputs: &Map<String, Json>) -> Pred {
    let obj = pred.as_object().expect("predicate object");
    assert_eq!(obj.len(), 1, "predicate must have one operator");
    let (op, arg) = obj.iter().next().unwrap();
    let binary = |pair: &Json| -> Vec<Json> {
        let arr = pair.as_array().expect("binary operator array");
        assert_eq!(arr.len(), 2);
        let field = map_field_name(arr[0].as_str().expect("field name"));
        let val = resolve_expr(&arr[1], inputs);
        vec![Json::String(field), val]
    };
    match op.as_str() {
        "and" => Pred::And(
            arg.as_array()
                .unwrap()
                .iter()
                .map(|p| lower_pred(p, inputs))
                .collect(),
        ),
        "or" => Pred::Or(
            arg.as_array()
                .unwrap()
                .iter()
                .map(|p| lower_pred(p, inputs))
                .collect(),
        ),
        "eq" => Pred::Eq(binary(arg)),
        "ne" => Pred::Ne(binary(arg)),
        "lt" => Pred::Lt(binary(arg)),
        "lte" => Pred::Le(binary(arg)),
        "gt" => Pred::Gt(binary(arg)),
        "gte" => Pred::Ge(binary(arg)),
        "in" => {
            let arr = arg.as_array().unwrap();
            let field = map_field_name(arr[0].as_str().unwrap());
            let vals: Vec<Json> = arr[1]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| resolve_expr(v, inputs))
                .collect();
            Pred::In(vec![Json::String(field), Json::Array(vals)])
        }
        "contains" => Pred::Contains(binary(arg)),
        other => panic!("unsupported fixture predicate operator {other:?}"),
    }
}

fn lower_expect(exp: &Json) -> Expect {
    Expect {
        on_unmet: OnUnmet::Reject,
        min: exp.get("min").and_then(Json::as_u64),
        max: exp.get("max").and_then(Json::as_u64),
    }
}

fn select_where(
    backend: &mut dyn TxBackend,
    space: &str,
    table: &str,
    filter: Pred,
    fields: &[&str],
) -> Vec<BTreeMap<String, Json>> {
    let mut cols: Vec<String> = fields.iter().map(|s| (*s).to_owned()).collect();
    if !cols.iter().any(|c| c == "id") {
        cols.insert(0, "id".to_owned());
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
                field: "id".to_owned(),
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

fn row_id_for_ext_id(backend: &mut dyn TxBackend, space: &str, table: &str, ext_id: &str) -> i64 {
    let rows = select_where(
        backend,
        space,
        table,
        Pred::Eq(vec![json!("ext_id"), json!(ext_id)]),
        &["id", "ext_id"],
    );
    rows.first()
        .and_then(|r| r.get("id").and_then(Json::as_i64))
        .unwrap_or_else(|| panic!("missing {table} row with ext_id={ext_id:?}"))
}

fn ext_id_for_row_id(backend: &mut dyn TxBackend, space: &str, table: &str, id: i64) -> String {
    let rows = select_where(
        backend,
        space,
        table,
        Pred::Eq(vec![json!("id"), json!(id)]),
        &["id", "ext_id"],
    );
    rows.first()
        .and_then(|r| r.get("ext_id").and_then(Json::as_str))
        .map(String::from)
        .unwrap_or_else(|| panic!("missing {table} row with id={id}"))
}

#[derive(Debug)]
struct NormalizedStep {
    matched: u64,
    more: bool,
    last: Option<String>,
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
    step: Option<NormalizedStep>,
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

    // 1. Validate executor capability admission via UMF tx_v2.
    let caps = backend.capabilities(retention_ms);
    let reqs = fixture_requirements(&doc);
    check_admission(&caps, &reqs)
        .unwrap_or_else(|e| panic!("{fixture_id}: admission refused: {e}"));

    // 2. Build the Fireweed schema, validate it, and confirm UMF space-document round-trip.
    let schema = fixture_schema(retention_ms);
    fireweed_dsl::check::schema(&schema).expect("fixture schema valid");
    let space_doc = export(&schema, &Names::default());
    load_value(umf(), space_doc).expect("fixture schema round-trips through fireweed-umf");

    // 3. Validate every sets/1 effect in the fixture against both fixture and Fireweed indexes.
    let effects = doc["action"]["effects"].as_array().expect("effects array");
    let fixture_indexed = doc["action"]["indexed_fields"]
        .as_object()
        .expect("indexed_fields");
    for (idx, eff) in effects.iter().enumerate() {
        let kind = eff["kind"].as_str().expect("effect kind");
        if matches!(kind, "set" | "delete" | "assert") {
            let record = eff["record"].as_str().expect("effect record");
            let declared: BTreeSet<String> = fixture_indexed
                .get(record)
                .and_then(Json::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            validate_sets_effect(eff, &declared, &format!("/action/effects/{idx}"))
                .unwrap_or_else(|e| panic!("{fixture_id}: sets/1 validation failed: {e}"));

            let fw_indexed = indexed_fields_for_table(&schema, record)
                .unwrap_or_else(|| panic!("{fixture_id}: missing Fireweed table {record}"));
            for f in &declared {
                let mapped = map_field_name(f);
                assert!(
                    fw_indexed.contains(&mapped),
                    "{fixture_id}: {record}.{mapped} must be indexed in Fireweed schema"
                );
            }
        }
    }

    // 4. Provision a fresh space, set initial clock, and load initial_state.
    let space = fresh_space(fixture_id);
    backend.apply_schema(&space, &schema);
    let mut current_now = doc["clock"].as_str().expect("clock").to_owned();
    backend.set_now(&current_now);

    let mut admin_seq = 0u64;
    let init = doc["initial_state"].as_object().expect("initial_state");
    for table in ["weeks", "entries"] {
        let Some(rows) = init.get(table).and_then(Json::as_array) else {
            continue;
        };
        if rows.is_empty() {
            continue;
        }
        // Sort by external id so Fireweed's integer row ids follow external key order.
        let mut sorted = rows.clone();
        sorted.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        let mapped_rows: Vec<BTreeMap<String, Json>> = sorted
            .iter()
            .map(|r| {
                r.as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (map_field_name(k), v.clone()))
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
                into: table.to_owned(),
                rows: mapped_rows,
                on_conflict: OnConflict::Reject,
            })],
        };
        let resp = backend.execute(&space, &prog).expect("seed initial_state");
        assert_eq!(resp.status, Status::Committed, "{fixture_id}: seed {table}");
    }

    // 5. Execute each fixture step.
    let mut captured_ids: BTreeMap<String, String> = BTreeMap::new();
    let effect_ids: Vec<String> = effects
        .iter()
        .map(|e| e["id"].as_str().unwrap().to_owned())
        .collect();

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
            let row: BTreeMap<String, Json> = entry
                .iter()
                .map(|(k, v)| (map_field_name(k), v.clone()))
                .collect();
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
            let cursor = invoke.get("cursor").and_then(Json::as_str);

            // Strict UTC RFC 3339 check from UMF CONTRACT-911.
            parse_issued_at_ms(issued_at, &format!("/steps/{step_idx}/invoke/issued_at"))
                .expect("fixture issued_at is valid UTC RFC 3339");

            let mut statements = Vec::with_capacity(effects.len());
            let mut emit_ord = 0usize;
            let mut first_emit_id: Option<String> = None;
            let mut step_stmt: Option<(usize, String)> = None;

            for (eidx, eff) in effects.iter().enumerate() {
                let kind = eff["kind"].as_str().unwrap();
                match kind {
                    "emit" => {
                        let channel = eff["channel"].as_str().unwrap().to_owned();
                        let payload = resolve_expr(&eff["payload"], inputs);
                        let msg_id = derive_emit_message_id(key, emit_ord);
                        let cause_id = derive_emit_causation_id(key);
                        emit_ord += 1;
                        if first_emit_id.is_none() {
                            first_emit_id = Some(msg_id.clone());
                        }
                        let row = BTreeMap::from([
                            ("message_id".to_owned(), Json::String(msg_id)),
                            ("causation_id".to_owned(), Json::String(cause_id)),
                            ("channel".to_owned(), Json::String(channel)),
                            ("payload".to_owned(), payload),
                        ]);
                        statements.push(Statement::Insert(Insert {
                            into: "outbox".to_owned(),
                            rows: vec![row],
                            on_conflict: OnConflict::Reject,
                        }));
                    }
                    "set" => {
                        let record = eff["record"].as_str().unwrap().to_owned();
                        let values = eff["values"].as_object().unwrap();
                        let set: BTreeMap<String, Json> = values
                            .iter()
                            .map(|(k, v)| (map_field_name(k), resolve_expr(v, inputs)))
                            .collect();
                        let keys = eff
                            .get("key")
                            .map(|k| vec![json!({"ext_id": resolve_expr(k, inputs)})]);
                        let mut filter = eff.get("where").map(|w| lower_pred(w, inputs));
                        let on_limit = match eff.get("on_limit").and_then(Json::as_str) {
                            Some("step") => {
                                step_stmt = Some((eidx, record.clone()));
                                if let Some(c) = cursor {
                                    let cid = row_id_for_ext_id(backend, &space, &record, c);
                                    let gt = Pred::Gt(vec![json!("id"), json!(cid)]);
                                    filter = Some(match filter {
                                        Some(f) => Pred::And(vec![f, gt]),
                                        None => gt,
                                    });
                                }
                                OnLimit::Step
                            }
                            _ => OnLimit::Reject,
                        };
                        let limit = eff.get("limit").and_then(Json::as_u64).map(|n| n as u32);
                        let expect = eff.get("expect").map(lower_expect);
                        statements.push(Statement::Update(Update {
                            target: record,
                            filter,
                            ids: None,
                            keys,
                            set,
                            body: Vec::new(),
                            leased: LeasedPolicy::Skip,
                            limit,
                            on_limit,
                            expect,
                            override_merge: false,
                        }));
                    }
                    "delete" => {
                        let record = eff["record"].as_str().unwrap().to_owned();
                        let keys = eff
                            .get("key")
                            .map(|k| vec![json!({"ext_id": resolve_expr(k, inputs)})]);
                        let filter = eff.get("where").map(|w| lower_pred(w, inputs));
                        let limit = eff.get("limit").and_then(Json::as_u64).map(|n| n as u32);
                        let expect = eff.get("expect").map(lower_expect);
                        statements.push(Statement::Delete(Delete {
                            target: record,
                            filter,
                            ids: None,
                            keys,
                            leased: DeleteLeasedPolicy::Any,
                            limit,
                            on_limit: OnLimit::Reject,
                            expect,
                        }));
                    }
                    "assert" => {
                        let record = eff["record"].as_str().unwrap().to_owned();
                        let keys = eff
                            .get("key")
                            .map(|k| vec![json!({"ext_id": resolve_expr(k, inputs)})]);
                        let filter = eff.get("where").map(|w| lower_pred(w, inputs));
                        let expect = lower_expect(&eff["expect"]);
                        statements.push(Statement::Assert(Assert {
                            target: record,
                            filter,
                            ids: None,
                            keys,
                            expect,
                        }));
                    }
                    other => panic!("{fixture_id}: unsupported effect kind {other:?}"),
                }
            }

            let prog = Program {
                request_id: Some(key.to_owned()),
                issued_at: Some(issued_at.to_owned()),
                durability: None,
                params: BTreeMap::new(),
                statements,
            };

            let normalized = match backend.execute(&space, &prog) {
                Err(Error::Invalid(msg)) => NormalizedResponse {
                    status: "error",
                    code: Some("invalid"),
                    detail: Some(msg),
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
                Ok(resp) => match resp.status {
                    Status::Rejected => {
                        let rej = resp.rejected.expect("rejected payload");
                        let code = match rej.reason {
                            RejectReason::ExpectUnmet => "expect_unmet",
                            RejectReason::LimitExceeded => "limit_exceeded",
                            RejectReason::KeyConflict => "key_conflict",
                            RejectReason::StaleLease => "stale_lease",
                            RejectReason::MergeViolation => "merge_violation",
                        };
                        NormalizedResponse {
                            status: "rejected",
                            code: Some(code),
                            detail: None,
                            effect: Some(effect_ids[rej.statement].clone()),
                            index: Some(rej.statement),
                            replayed: Some(resp.replayed),
                            message_id: None,
                            step: None,
                        }
                    }
                    Status::Committed => {
                        let step_out = step_stmt.map(|(sidx, table)| {
                            let StatementResult::Affected(aff) = resp
                                .statement_result(&prog, sidx)
                                .expect("decode step AffectedResult")
                            else {
                                panic!("expected AffectedResult for step statement");
                            };
                            let last = aff
                                .last
                                .map(|id| ext_id_for_row_id(backend, &space, &table, id));
                            NormalizedStep {
                                matched: aff.matched,
                                more: aff.more.unwrap_or(false),
                                last,
                            }
                        });
                        NormalizedResponse {
                            status: "committed",
                            code: None,
                            detail: None,
                            effect: None,
                            index: None,
                            replayed: Some(resp.replayed),
                            message_id: first_emit_id,
                            step: step_out,
                        }
                    }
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
                    assert_eq!(
                        actual.last.as_deref(),
                        exp_step.get("last").and_then(Json::as_str)
                    );
                }
            }

            if let Some(exp_state) = step.get("expect_state").and_then(Json::as_object) {
                if let Some(ws) = exp_state.get("week_status").and_then(Json::as_str) {
                    let weeks = select_where(
                        backend,
                        &space,
                        "weeks",
                        Pred::Eq(vec![json!("ext_id"), json!("week-1")]),
                        &["ext_id", "status"],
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
                        &["ext_id", "locked"],
                    );
                    let actual: Vec<&str> = entries
                        .iter()
                        .filter(|r| r.get("locked") == Some(&Json::Bool(true)))
                        .map(|r| r["ext_id"].as_str().unwrap())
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
                        "outbox",
                        outbox_filter(),
                        &["message_id", "channel"],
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
                        "outbox",
                        Pred::Eq(vec![json!("message_id"), json!(expected)]),
                        &["message_id", "channel"],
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
    let schema = fixture_schema(86_400_000);
    let indexed = indexed_fields_for_table(&schema, "entries").expect("entries table");
    assert!(indexed.contains("id"));
    assert!(indexed.contains("ext_id"));
    assert!(indexed.contains("week"));
    assert!(!indexed.contains("locked"));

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
fn postgres_qualifies_all_umf_actions_tx_v2_fixtures() {
    let Some(mut backend) = PgBackend::from_env() else {
        return;
    };
    for file in fixture_files() {
        run_fixture(&mut backend, &file);
    }
}
