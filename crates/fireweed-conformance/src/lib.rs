//! The shared conformance suite (API-008 §Conformance): every executor runs the
//! same programs and must agree. An executor implements [`Harness`] and [`Conn`]
//! and expands [`suite!`]; a `None` maker skips every case.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use fireweed_dsl::{
    Applied, Durability, Error, Executor, Program, QueueAddress, Response, Result, Retired, Schema,
    from_yaml,
};
use serde_json::Value;

pub use fireweed_dsl::Swept;

#[cfg(feature = "accept")]
pub mod accept;
pub mod cases;
pub mod interface;
pub mod lists;
pub mod scope;
pub mod site;

/// An executor under test: makes connections.
pub trait Harness: Send + Sync + 'static {
    type Conn: Conn;
    fn connect(&self) -> Self::Conn;
    /// The durability a `durable` write — or an omitted one — reaches on this arm.
    fn expected_durable(&self) -> Durability {
        Durability::Durable
    }
}

/// A connection to an executor, with its own clock and single-threaded runtime.
pub trait Conn: Send + 'static {
    type Executor: Executor;
    fn executor(&self) -> (&tokio::runtime::Runtime, &Self::Executor);

    fn apply_schema(
        &mut self,
        tenant: &str,
        space: &str,
        schema: &Schema,
        expected: Option<i64>,
    ) -> Result<Applied> {
        let (rt, e) = self.executor();
        rt.block_on(e.apply_schema(tenant, space, schema, expected))
    }
    fn get_schema(&mut self, tenant: &str, space: &str) -> Result<Option<Schema>> {
        let (rt, e) = self.executor();
        rt.block_on(e.get_schema(tenant, space))
    }
    fn execute(&mut self, tenant: &str, space: &str, p: &Program) -> Result<Response> {
        let (rt, e) = self.executor();
        rt.block_on(e.execute(tenant, space, p))
    }
    fn execute_batch(
        &mut self,
        tenant: &str,
        space: &str,
        programs: &[Program],
    ) -> Result<Vec<Result<Response>>> {
        let (rt, e) = self.executor();
        rt.block_on(e.execute_batch(tenant, space, programs))
    }
    fn sweep(&mut self, tenant: &str, space: &str, batch: u32) -> Result<Swept> {
        let (rt, e) = self.executor();
        rt.block_on(e.sweep(tenant, space, batch))
    }
    fn retire(
        &mut self,
        tenant: &str,
        space: &str,
        kind: &str,
        value: &Value,
        batch: u32,
    ) -> Result<Retired> {
        let (rt, e) = self.executor();
        rt.block_on(e.retire(tenant, space, kind, value, batch))
    }
    fn next_due(&mut self, queues: &[QueueAddress]) -> Result<Vec<Result<Option<String>>>> {
        let (rt, e) = self.executor();
        rt.block_on(e.next_due(queues))
    }
    fn list_spaces(&mut self) -> Result<Vec<fireweed_dsl::SpaceAddress>> {
        let (rt, e) = self.executor();
        rt.block_on(e.list_spaces())
    }
    /// The database clock, as RFC 3339.
    fn now(&mut self) -> String;
    /// Fixes the request time for this connection (`None`: the clock).
    fn set_now(&mut self, at: Option<&str>);
    /// A request's stored record, as JSON text.
    fn stored_response(&mut self, tenant: &str, space: &str, request_id: &str) -> Option<String>;
    /// Statements so far that read queue `work` whole without an index.
    fn table_scans(&mut self, tenant: &str, space: &str) -> i64;
    /// Index entries read from queue `work` so far, if the backend counts them.
    fn index_reads(&mut self, _tenant: &str, _space: &str) -> Option<i64> {
        None
    }
    /// Refresh planner statistics for queue `work`.
    fn analyze(&mut self, _tenant: &str, _space: &str) {}
}

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime")
}

pub const TENANT: &str = "t";

pub fn space(tag: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{tag}-{}-{nanos}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    )
}

pub const SCHEMA: &str = r#"
version: 1
queues:
  work:
    max_attempts: 2
    fields:
      campaign: {type: text, index: true}
      awaits:   {type: text_set, index: true}
      step:     {type: int}
      email:    {type: text}
      entity:   {type: text, index: true}
      score:    {type: float}
tables:
  slots:
    key: [contact, hour]
    expire_after_write: 7d
    fields:
      contact: {type: text}
      hour:    {type: timestamp}
      count:   {type: int, merge: non_decreasing}
  supp:
    key: [address]
    fields:
      address: {type: text}
      reasons: {type: text_set, merge: add_only}
  timeline:
    sequenced: true
    fields:
      instance: {type: int, index: true}
      event:    {type: text}
reads:
  - name: awaiting
    version: 1
    params: {wait: text}
    select:
      from: work
      where: {contains: [awaits, {param: wait}]}
      fields: [id, key]
      order_by: [{field: id}]
      limit: 100
"#;

/// A connection and a new space with [`SCHEMA`].
pub fn setup<E: Harness>(e: &E, tag: &str) -> (E::Conn, String) {
    let mut c = e.connect();
    let sp = space(tag);
    let s: Schema = from_yaml(SCHEMA).unwrap();
    c.apply_schema(TENANT, &sp, &s, None).unwrap();
    (c, sp)
}

pub fn run<C: Conn>(c: &mut C, sp: &str, doc: &str) -> Response {
    try_run(c, sp, doc).unwrap_or_else(|e| panic!("{e}\n{doc}"))
}

pub fn try_run<C: Conn>(c: &mut C, sp: &str, doc: &str) -> std::result::Result<Response, Error> {
    let p = program(c, sp, doc);
    c.execute(TENANT, sp, &p)
}

/// Parses a program. A request id without `issued_at` is stamped with the database
/// clock's time, remembered per id: the caller's retry rule (API-008 §Request ids).
pub fn program<C: Conn>(c: &mut C, sp: &str, doc: &str) -> Program {
    static ISSUED: Mutex<BTreeMap<(String, String), String>> = Mutex::new(BTreeMap::new());
    let mut p: Program = from_yaml(doc).unwrap();
    if let (Some(rid), None) = (&p.request_id, &p.issued_at) {
        let k = (sp.to_owned(), rid.clone());
        let known = ISSUED.lock().unwrap().get(&k).cloned();
        let at = match known {
            Some(at) => at,
            None => {
                let at = c.now();
                ISSUED.lock().unwrap().insert(k, at.clone());
                at
            }
        };
        p.issued_at = Some(at);
    }
    p
}

pub fn rows(r: &Response, i: usize) -> Vec<Value> {
    r.results[i].as_array().cloned().unwrap_or_default()
}

/// One `#[test]` per conformance case. `$make` is an `Option<E>` of a [`Harness`]
/// `E`; `None` skips every case.
#[macro_export]
macro_rules! suite {
    ($(#[$meta:meta])+ $make:expr) => {
        $crate::suite!(@list [$(#[$meta])+] $make);
    };
    ($make:expr) => {
        $crate::suite!(@list [] $make);
    };
    (@list [$($meta:tt)*] $make:expr) => {
        $crate::suite!(@cases [$($meta)*] $make;
            schema_changes_only_add,
            next_due_names_the_time_a_claim_succeeds,
            next_due_skips_what_cannot_be_claimed,
            next_due_answers_many_queues_and_missing_spaces,
            enqueue_claim_settle,
            concurrent_claims_never_lease_an_item_twice,
            lease_expiry_reclaims_then_fails_at_max_attempts,
            replay_conflict_and_recorded_rejection,
            counters_merge_rules_and_steps,
            sequenced_ids_body_patches_and_reads,
            programs_that_break_the_rules_are_refused,
            statements_use_indexes_not_table_scans,
            claims_read_few_index_entries,
            lease_writes_read_only_their_items,
            update_reschedules_unleased_items,
            update_retires_lapsed_leases,
            replayed_claims_reread_their_items,
            unmet_expectations_can_report_instead_of_rejecting,
            guards_look_up_other_objects_in_the_space,
            negation_includes_null_comparisons,
            counts_read_an_index,
            expired_requests_are_refused_not_rerun,
            timestamps_are_rfc3339,
            versions_never_repeat_after_reinsert,
            batch_programs_are_independent,
            values_round_trip_by_type,
            order_by_rejects_non_columns_and_text_sets,
            order_by_places_nulls_consistently,
            aggregates_and_percentiles,
            body_paths_and_patches,
            body_timestamp_paths_are_exact,
            body_timestamp_paths_follow_literal_grammar,
            invalid_body_timestamps_cannot_match_claims,
            null_patches_keep_the_body,
            patches_apply_in_order,
            patches_index_arrays,
            pointer_keys_are_literal,
            sweep_deletes_what_retention_expired,
            retire_removes_a_finished_run_and_nothing_else,
            retire_refuses_unfinished_work_and_unknown_types,
            retire_moves_only_the_revision_of_what_it_removed,
            retire_never_takes_the_audience_of_work_still_open,
            retire_never_takes_the_audience_a_new_item_was_based_on,
            retire_never_takes_rows_another_type_still_needs,
            retire_never_takes_the_audience_of_a_queue_that_just_joined_its_type,
            a_program_after_a_retire_never_reads_what_it_removed,
            sweep_caps_a_batch_above_the_limit,
            priority_desc_and_eligible_at,
            fenced_renew_updates_only_under_a_live_lease,
            renew_patches_fenced_and_version_checked,
            per_item_params_for_settle_and_renew,
            optional_request_id_and_lost_response_replay,
            read_only_durability_and_statement_result,
            durability_levels_and_fire_and_forget,
            delete_stepped_and_skip_leased,
            contract_limits_and_schema_refusals,
            request_id_issued_at_conflict_future_and_concurrent_replay,
            leased_break_unlimited_attempts_and_multi_call_sweep,
            suppression_propagation_converges_out_of_order,
            keyed_table_user_id_and_key_ordered_stepping,
            table_json_column_patches,
            empty_selections_match_no_rows,
            empty_ids_are_refused,
            page_seeks_after_a_key_in_a_total_order,
            page_reports_the_space_revision_of_its_read,
            page_refuses_orders_no_index_serves,
            page_takes_no_offset,
            page_cost_does_not_grow_with_depth,
            page_seeks_a_unique_key_prefix_and_an_equality_prefix,
            page_unservable_orders_are_refused_before_other_errors,
            page_revision_changes_when_a_write_commits_between_pages,
            the_revision_moves_with_any_committed_write_statement,
            a_tables_revision_ignores_queue_and_other_table_writes,
            a_table_without_a_counter_is_written_but_not_paged,
            a_new_schema_version_cannot_change_whether_a_table_has_a_counter,
            a_page_notices_its_table_changing_also_when_it_looks_into_an_uncounted_one,
            queue_work_on_another_connection_does_not_stale_a_table_walk,
            two_connection_paging_detects_commits_and_removals_not_rollbacks,
            page_in_a_writing_program_reports_the_pending_revision,
            a_batch_moves_the_revision_once_and_last,
            page_refuses_a_where_that_turns_on_the_clock,
            page_order_is_judged_before_every_other_fault,
            spaces_are_listed_once_with_any_tenant_and_id,
            a_refused_schema_makes_no_space,
            range_pages_read_exactly_the_rows_inside_in_id_order,
            a_range_field_update_advances_the_next_pages_revision,
            range_pages_refuse_other_columns_and_unindexed_filters,
            range_pages_of_a_composite_key_restart_after_writes,
            a_long_key_and_a_long_indexed_field_fit_one_row,
            a_range_on_the_first_key_field_pages_in_key_order,
            a_range_on_the_row_id_pages_in_id_order,
            site_examples_run_as_their_pages_describe,
            site_create_queue,
            site_enqueue_once,
            site_schedule,
            site_long_work,
            site_retries,
            site_filtered_claim,
            site_operate,
            site_schema_change,
            site_batch_dispatch
        );
    };
    (@cases $meta:tt $make:expr; $($name:ident),* $(,)?) => {
        $(
            $crate::suite!(@one $meta $make; $name);
        )*
    };
    (@one [$($meta:tt)*] $make:expr; $name:ident) => {
        #[test]
        $($meta)*
        fn $name() {
            let Some(e) = $make else { return };
            $crate::cases::$name(&e);
        }
    };
}
