//! Hand-written DDL and request SQL for the two layouts.
//!
//! Templates are shared by both layouts:
//! - `{T.name}` is a table of the space: `s<id>.name` in layout A,
//!   `b.name` in layout B.
//! - `[[ ... ]]` is text that exists only in layout B (the space id column,
//!   its key prefix and its predicate).
//! - `:name` is a parameter. The renderer numbers parameters in order of
//!   first appearance, so the same template yields correct positional SQL
//!   in both layouts.

use postgres::types::Type;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub enum Layout {
    A,
    B,
}

impl Layout {
    pub fn parse(s: &str) -> Layout {
        match s {
            "a" | "A" => Layout::A,
            "b" | "B" => Layout::B,
            _ => panic!("layout must be a or b"),
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Layout::A => "a",
            Layout::B => "b",
        }
    }
}

pub struct Rendered {
    pub sql: String,
    pub names: Vec<String>,
}

pub fn render(tpl: &str, layout: Layout, space: i32) -> Rendered {
    // 1. B-only fragments.
    let mut s = String::with_capacity(tpl.len() + 64);
    let mut rest = tpl;
    while let Some(i) = rest.find("[[") {
        s.push_str(&rest[..i]);
        let j = rest[i..].find("]]").expect("unclosed [[") + i;
        if layout == Layout::B {
            s.push_str(&rest[i + 2..j]);
        }
        rest = &rest[j + 2..];
    }
    s.push_str(rest);
    // 2. Table names.
    let mut t = String::with_capacity(s.len() + 64);
    let mut rest = s.as_str();
    while let Some(i) = rest.find("{T.") {
        t.push_str(&rest[..i]);
        let j = rest[i..].find('}').unwrap() + i;
        let table = &rest[i + 3..j];
        match layout {
            Layout::A => t.push_str(&format!("s{space}.{table}")),
            Layout::B => t.push_str(&format!("b.{table}")),
        }
        rest = &rest[j + 1..];
    }
    t.push_str(rest);
    // 3. Parameters.
    let bytes = t.as_bytes();
    let mut out = String::with_capacity(t.len());
    let mut names: Vec<String> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        let prev = if i > 0 { bytes[i - 1] } else { b' ' };
        let next = if i + 1 < bytes.len() {
            bytes[i + 1]
        } else {
            b' '
        };
        if c == b':' && prev != b':' && next != b':' && next.is_ascii_lowercase() {
            let mut j = i + 1;
            while j < bytes.len()
                && (bytes[j].is_ascii_lowercase() || bytes[j] == b'_' || bytes[j].is_ascii_digit())
            {
                j += 1;
            }
            let name = &t[i + 1..j];
            let pos = match names.iter().position(|n| n == name) {
                Some(p) => p,
                None => {
                    names.push(name.to_string());
                    names.len() - 1
                }
            };
            out.push_str(&format!("${}", pos + 1));
            i = j;
        } else {
            out.push(c as char);
            i += 1;
        }
    }
    Rendered { sql: out, names }
}

/// Parameter types, by name, for the unprepared (`query_typed`) path.
pub fn param_type(name: &str) -> Type {
    match name {
        "sid" | "n" | "kind" | "q_i" => Type::INT4,
        "t" | "id" | "tok" | "base" | "c" | "cut" | "lease" | "wait" | "now" | "live" | "done"
        | "eff" | "tl" | "req" | "idem" => Type::INT8,
        "ids" => Type::INT8_ARRAY,
        "keys" => Type::TEXT_ARRAY,
        _ => Type::TEXT,
    }
}

/// The schema-wide objects of layout B (created once per schema version)
/// or of one space in layout A. Index choices follow ADR-025 §6 and the
/// API-006 system-field table: unique item key, a claim index that leads
/// with due time, a terminal-time index for key retention, and a per-value
/// index on the multi-valued await field.
pub const SPACE_DDL: &str = r#"
CREATE TABLE {T.queue_state} ([[space_id int NOT NULL,]]
  queue text COLLATE "C" NOT NULL, paused bool NOT NULL DEFAULT false,
  PRIMARY KEY ([[space_id,]] queue));
CREATE TABLE {T.seq_counter} ([[space_id int NOT NULL,]]
  tbl text COLLATE "C" NOT NULL, last bigint NOT NULL,
  PRIMARY KEY ([[space_id,]] tbl));
CREATE TABLE {T.instances} ([[space_id int NOT NULL,]]
  fw_item_id bigint GENERATED ALWAYS AS IDENTITY,
  fw_key text COLLATE "C" NOT NULL,
  fw_state int NOT NULL,
  fw_priority bigint NOT NULL,
  fw_not_before bigint NOT NULL,
  fw_due_at bigint NOT NULL,
  fw_lease_token bigint, fw_lease_expires_at bigint, fw_worker_id text COLLATE "C",
  fw_attempt_count int NOT NULL DEFAULT 0, fw_item_version bigint NOT NULL DEFAULT 1,
  fw_created_at bigint NOT NULL, fw_updated_at bigint NOT NULL, fw_terminal_at bigint,
  stage int NOT NULL DEFAULT 0,
  await_keys text[] COLLATE "C" NOT NULL DEFAULT '{}',
  body jsonb NOT NULL,
  PRIMARY KEY ([[space_id,]] fw_item_id));
CREATE UNIQUE INDEX instances_key ON {T.instances} ([[space_id,]] fw_key);
CREATE INDEX instances_claim ON {T.instances} ([[space_id,]] fw_due_at, fw_priority, fw_item_id) WHERE fw_state IN (0, 1);
CREATE INDEX instances_terminal ON {T.instances} ([[space_id,]] fw_terminal_at) WHERE fw_terminal_at IS NOT NULL;
-- GIN cannot lead with the space id the way a B-tree does. Layout B keeps
-- the GIN index on the await keys alone; the keys carry the space id. The
-- btree_gin (space_id, await_keys) form is an ablation (ablate.sh btreegin).
-- fastupdate is off: with a pending list, a GIN scan under SERIALIZABLE
-- takes a predicate lock on the whole index.
CREATE INDEX instances_await ON {T.instances} USING gin (await_keys) WITH (fastupdate = off);
CREATE TABLE {T.effects} ([[space_id int NOT NULL,]]
  fw_item_id bigint GENERATED ALWAYS AS IDENTITY,
  fw_key text COLLATE "C" NOT NULL,
  fw_state int NOT NULL,
  fw_priority bigint NOT NULL,
  fw_not_before bigint NOT NULL,
  fw_due_at bigint NOT NULL,
  fw_lease_token bigint, fw_lease_expires_at bigint, fw_worker_id text COLLATE "C",
  fw_attempt_count int NOT NULL DEFAULT 0, fw_item_version bigint NOT NULL DEFAULT 1,
  fw_created_at bigint NOT NULL, fw_updated_at bigint NOT NULL, fw_terminal_at bigint,
  instance_id bigint NOT NULL, await_key text COLLATE "C" NOT NULL,
  body jsonb NOT NULL,
  PRIMARY KEY ([[space_id,]] fw_item_id));
CREATE UNIQUE INDEX effects_key ON {T.effects} ([[space_id,]] fw_key);
CREATE INDEX effects_claim ON {T.effects} ([[space_id,]] fw_due_at, fw_priority, fw_item_id) WHERE fw_state IN (0, 1);
CREATE INDEX effects_terminal ON {T.effects} ([[space_id,]] fw_terminal_at) WHERE fw_terminal_at IS NOT NULL;
CREATE TABLE {T.timeline} ([[space_id int NOT NULL,]]
  seq bigint NOT NULL, instance_id bigint NOT NULL, kind int NOT NULL, at bigint NOT NULL,
  data jsonb NOT NULL, fw_row_version bigint NOT NULL DEFAULT 1, fw_created_at bigint NOT NULL,
  PRIMARY KEY ([[space_id,]] seq));
CREATE TABLE {T.requests} ([[space_id int NOT NULL,]]
  request_id text COLLATE "C" NOT NULL, recorded_at bigint NOT NULL, data jsonb NOT NULL,
  PRIMARY KEY ([[space_id,]] request_id));
CREATE INDEX requests_recorded ON {T.requests} ([[space_id,]] recorded_at);
CREATE TABLE {T.idem} ([[space_id int NOT NULL,]]
  key text COLLATE "C" NOT NULL, result jsonb NOT NULL, expires_at bigint NOT NULL,
  fw_row_version bigint NOT NULL DEFAULT 1, fw_created_at bigint NOT NULL, fw_updated_at bigint NOT NULL,
  PRIMARY KEY ([[space_id,]] key));
CREATE INDEX idem_expires ON {T.idem} ([[space_id,]] expires_at);
CREATE TABLE {T.enrolment} ([[space_id int NOT NULL,]]
  subject text COLLATE "C" NOT NULL, rule text COLLATE "C" NOT NULL,
  last_enrolled_at bigint NOT NULL, last_ended_at bigint,
  fw_row_version bigint NOT NULL DEFAULT 1, fw_created_at bigint NOT NULL, fw_updated_at bigint NOT NULL,
  PRIMARY KEY ([[space_id,]] subject));
"#;

/// The tables of one space, in the order a retire deletes them.
pub const TABLES: &[&str] = &[
    "instances",
    "effects",
    "timeline",
    "requests",
    "idem",
    "enrolment",
    "seq_counter",
    "queue_state",
];

/// Registers a space (both layouts) and creates its control rows.
pub const SPACE_ROWS: &str = r#"
INSERT INTO {T.queue_state} ([[space_id,]] queue) VALUES ([[:sid,]] 'instances'), ([[:sid,]] 'effects');
"#;

pub const SEQ_ROW: &str =
    "INSERT INTO {T.seq_counter} ([[space_id,]] tbl, last) VALUES ([[:sid,]] 'timeline', :tl)";

/// Seed statements for one space. `:now` is the run's start time in ms.
/// Live instances are due over the first minute; terminal items and
/// request records are spread over the retention window (5 min) so that
/// retention starts deleting at once.
pub const SEED: &[&str] = &[
    // live instances, stage 0, due over 60 s
    r#"INSERT INTO {T.instances} ([[space_id,]] fw_key, fw_state, fw_priority, fw_not_before, fw_due_at,
        fw_created_at, fw_updated_at, stage, body)
      SELECT [[:sid,]] 'seed-' || g, 0, 0, :now + (g * 60000 / :live), :now + (g * 60000 / :live), :now, :now, 0,
        jsonb_build_object('subject', 'seed-' || g, 'pad', repeat(md5(g::text), 19))
      FROM generate_series(1, :live) g"#,
    // terminal instances
    r#"INSERT INTO {T.instances} ([[space_id,]] fw_key, fw_state, fw_priority, fw_not_before, fw_due_at,
        fw_created_at, fw_updated_at, fw_terminal_at, stage, fw_item_version, fw_attempt_count, body)
      SELECT [[:sid,]] 'done-' || g, 2, 0, :now - 600000, :now - 600000, :now - 600000,
        :now - 300000 + (g * 300000 / :done), :now - 300000 + (g * 300000 / :done), 3, 7, 3,
        jsonb_build_object('subject', 'done-' || g, 'pad', repeat(md5(g::text), 19), 's1', 'x', 's2', 'y', 's3', 'z')
      FROM generate_series(1, :done) g"#,
    // terminal effects
    r#"INSERT INTO {T.effects} ([[space_id,]] fw_key, fw_state, fw_priority, fw_not_before, fw_due_at,
        fw_created_at, fw_updated_at, fw_terminal_at, instance_id, await_key, body)
      SELECT [[:sid,]] 'eff-done-' || g, 2, 0, :now - 600000, :now - 600000, :now - 600000,
        :now - 300000 + (g * 300000 / :eff), :now - 300000 + (g * 300000 / :eff), g, 'await-done-' || g,
        jsonb_build_object('intent', repeat(md5(g::text), 31), 'receipt', 'ok')
      FROM generate_series(1, :eff) g"#,
    // timeline: four rows per terminal recipient, one per live
    r#"INSERT INTO {T.timeline} ([[space_id,]] seq, instance_id, kind, at, data, fw_created_at)
      SELECT [[:sid,]] g, g, g % 4, :now - 600000 + g, jsonb_build_object('kind', g % 4, 'item', g, 'pad', md5(g::text)), :now
      FROM generate_series(1, :tl) g"#,
    // request records over the retention window
    r#"INSERT INTO {T.requests} ([[space_id,]] request_id, recorded_at, data)
      SELECT [[:sid,]] 'seed-req-' || g, :now - 300000 + (g * 300000 / :req), jsonb_build_object('outcome', 'committed', 'v', g)
      FROM generate_series(1, :req) g"#,
    // handler idempotency rows expiring over the next 5 min
    r#"INSERT INTO {T.idem} ([[space_id,]] key, result, expires_at, fw_created_at, fw_updated_at)
      SELECT [[:sid,]] 'idem-seed-' || g, jsonb_build_object('ok', true), :now + (g * 300000 / :idem), :now, :now
      FROM generate_series(1, :idem) g"#,
    // enrolment history: one per seeded recipient
    r#"INSERT INTO {T.enrolment} ([[space_id,]] subject, rule, last_enrolled_at, last_ended_at, fw_created_at, fw_updated_at)
      SELECT [[:sid,]] 'seed-' || g, 'never', :now - 1000, NULL, :now, :now FROM generate_series(1, :live) g
      UNION ALL
      SELECT [[:sid,]] 'done-' || g, 'never', :now - 600000, :now - 300000 + (g * 300000 / :done), :now, :now FROM generate_series(1, :done) g"#,
];

// ---- request SQL -------------------------------------------------------

/// API-006 §PostgreSQL rule 1: a verb locks its queue-state row FOR SHARE.
pub const LOCK_QS: &str =
    "SELECT paused FROM {T.queue_state} WHERE [[space_id = :sid AND]] queue = :q FOR SHARE";

/// Claim: UPDATE … FROM (SELECT … FOR UPDATE SKIP LOCKED) … RETURNING, over
/// the claim index that leads with due time. A leased item's due time is
/// its lease expiry, so an expired lease is claimable again.
pub const CLAIM_INSTANCES: &str = r#"
UPDATE {T.instances} i SET fw_state = 1, fw_lease_token = i.fw_item_version + 1,
  fw_lease_expires_at = :t + :lease, fw_due_at = :t + :lease, fw_worker_id = :w,
  fw_attempt_count = i.fw_attempt_count + 1, fw_item_version = i.fw_item_version + 1, fw_updated_at = :t
FROM (SELECT fw_item_id FROM {T.instances}
      WHERE [[space_id = :sid AND]] fw_state IN (0, 1) AND fw_due_at <= :t
      ORDER BY [[space_id,]] fw_due_at, fw_priority, fw_item_id LIMIT :n
      FOR UPDATE SKIP LOCKED) c
WHERE [[i.space_id = :sid AND]] i.fw_item_id = c.fw_item_id
RETURNING i.fw_item_id, i.fw_lease_token, i.stage, i.fw_key"#;

pub const CLAIM_EFFECTS: &str = r#"
UPDATE {T.effects} i SET fw_state = 1, fw_lease_token = i.fw_item_version + 1,
  fw_lease_expires_at = :t + :lease, fw_due_at = :t + :lease, fw_worker_id = :w,
  fw_attempt_count = i.fw_attempt_count + 1, fw_item_version = i.fw_item_version + 1, fw_updated_at = :t
FROM (SELECT fw_item_id FROM {T.effects}
      WHERE [[space_id = :sid AND]] fw_state IN (0, 1) AND fw_due_at <= :t
      ORDER BY [[space_id,]] fw_due_at, fw_priority, fw_item_id LIMIT :n
      FOR UPDATE SKIP LOCKED) c
WHERE [[i.space_id = :sid AND]] i.fw_item_id = c.fw_item_id
RETURNING i.fw_item_id, i.fw_lease_token, i.await_key"#;

/// Transition 1: start. Requeue the instance to wait for its effect's
/// receipt, set an await key, patch the body.
pub const I_START: &str = r#"
UPDATE {T.instances} SET stage = 1, fw_state = 0, fw_lease_token = NULL, fw_lease_expires_at = NULL,
  fw_worker_id = NULL, fw_not_before = :t + :wait, fw_due_at = :t + :wait, await_keys = ARRAY[:k::text],
  body = jsonb_set(body, '{s1}', to_jsonb(:v::text)), fw_item_version = fw_item_version + 1, fw_updated_at = :t
WHERE [[space_id = :sid AND]] fw_item_id = :id AND fw_lease_token = :tok"#;

/// Transition 2: receipt seen. Clear the await key, due at once.
pub const I_MID: &str = r#"
UPDATE {T.instances} SET stage = 2, fw_state = 0, fw_lease_token = NULL, fw_lease_expires_at = NULL,
  fw_worker_id = NULL, fw_not_before = :t, fw_due_at = :t, await_keys = '{}',
  body = jsonb_set(body, '{s2}', to_jsonb(:v::text)), fw_item_version = fw_item_version + 1, fw_updated_at = :t
WHERE [[space_id = :sid AND]] fw_item_id = :id AND fw_lease_token = :tok"#;

/// Transition 3: complete.
pub const I_DONE: &str = r#"
UPDATE {T.instances} SET stage = 3, fw_state = 2, fw_lease_token = NULL, fw_lease_expires_at = NULL,
  fw_worker_id = NULL, fw_terminal_at = :t,
  body = jsonb_set(body, '{s3}', to_jsonb(:v::text)), fw_item_version = fw_item_version + 1, fw_updated_at = :t
WHERE [[space_id = :sid AND]] fw_item_id = :id AND fw_lease_token = :tok"#;

/// The enrolment's end (Snorri inventory item 11): a guarded Mutate that
/// commits as a no-op when stale.
pub const ENR_END: &str = r#"
UPDATE {T.enrolment} SET last_ended_at = :t, fw_row_version = fw_row_version + 1, fw_updated_at = :t
WHERE [[space_id = :sid AND]] subject = :subj AND (last_ended_at IS NULL OR last_ended_at < :t)
  AND last_enrolled_at <= :t"#;

/// The send intent, written in the start transition's group.
pub const E_ENQ: &str = r#"
INSERT INTO {T.effects} ([[space_id,]] fw_key, fw_state, fw_priority, fw_not_before, fw_due_at,
  fw_created_at, fw_updated_at, instance_id, await_key, body)
VALUES ([[:sid,]] :key, 0, 0, :t, :t, :t, :t, :id, :k, jsonb_build_object('intent', :v::text))"#;

/// Finalize the effect with its receipt.
pub const E_DONE: &str = r#"
UPDATE {T.effects} SET fw_state = 2, fw_terminal_at = :t, fw_lease_token = NULL, fw_lease_expires_at = NULL,
  fw_worker_id = NULL, body = body || jsonb_build_object('receipt', :v::text),
  fw_item_version = fw_item_version + 1, fw_updated_at = :t
WHERE [[space_id = :sid AND]] fw_item_id = :id AND fw_lease_token = :tok"#;

/// Route the receipt to the waiting instance through its await key
/// (a declared read with Contains, then a wake).
pub const WAKE: &str = r#"
UPDATE {T.instances} SET fw_not_before = :t, fw_due_at = :t, fw_item_version = fw_item_version + 1, fw_updated_at = :t
WHERE [[space_id = :sid AND]] await_keys @> ARRAY[:k::text] AND fw_state = 0 AND stage = 1"#;

pub const IDEM_PUT: &str = r#"
INSERT INTO {T.idem} ([[space_id,]] key, result, expires_at, fw_created_at, fw_updated_at)
VALUES ([[:sid,]] :key, jsonb_build_object('ok', true), :t + 300000, :t, :t) ON CONFLICT DO NOTHING"#;

/// Sequenced-table key: per-table counter in the same transaction (API-006
/// §PostgreSQL rule 8).
pub const SEQ_NEXT: &str =
    "UPDATE {T.seq_counter} SET last = last + :c WHERE [[space_id = :sid AND]] tbl = 'timeline' RETURNING last";

pub const TL_INS: &str = r#"
INSERT INTO {T.timeline} ([[space_id,]] seq, instance_id, kind, at, data, fw_created_at)
SELECT [[:sid,]] :base + x.o, x.id, :kind, :t, jsonb_build_object('kind', :kind, 'item', x.id, 'pad', md5(x.id::text)), :t
FROM unnest(:ids::int8[]) WITH ORDINALITY AS x(id, o)"#;

pub const REQ_INS: &str = r#"
INSERT INTO {T.requests} ([[space_id,]] request_id, recorded_at, data)
VALUES ([[:sid,]] :rid, :t, jsonb_build_object('outcome', 'committed', 'r', :rid))"#;

/// Admission (PutRows with RowConflict::Reject on the enrolment record, then
/// enqueue in the run's space).
pub const ENR_PUT: &str = r#"
INSERT INTO {T.enrolment} ([[space_id,]] subject, rule, last_enrolled_at, fw_created_at, fw_updated_at)
SELECT [[:sid,]] s, 'never', :t, :t, :t FROM unnest(:keys::text[]) s ON CONFLICT DO NOTHING"#;

pub const I_INS: &str = r#"
INSERT INTO {T.instances} ([[space_id,]] fw_key, fw_state, fw_priority, fw_not_before, fw_due_at,
  fw_created_at, fw_updated_at, stage, body)
SELECT [[:sid,]] s, 0, 0, :t, :t, :t, :t, 0, jsonb_build_object('subject', s, 'pad', :pad::text)
FROM unnest(:keys::text[]) s RETURNING fw_item_id"#;

/// Key retention and record expiry, in batches.
pub const RET_INSTANCES: &str = r#"
DELETE FROM {T.instances} WHERE [[space_id = :sid AND]] fw_item_id IN (
  SELECT fw_item_id FROM {T.instances} WHERE [[space_id = :sid AND]] fw_terminal_at IS NOT NULL AND fw_terminal_at < :cut LIMIT 500)"#;
pub const RET_EFFECTS: &str = r#"
DELETE FROM {T.effects} WHERE [[space_id = :sid AND]] fw_item_id IN (
  SELECT fw_item_id FROM {T.effects} WHERE [[space_id = :sid AND]] fw_terminal_at IS NOT NULL AND fw_terminal_at < :cut LIMIT 500)"#;
pub const RET_REQUESTS: &str = r#"
DELETE FROM {T.requests} WHERE [[space_id = :sid AND]] request_id IN (
  SELECT request_id FROM {T.requests} WHERE [[space_id = :sid AND]] recorded_at < :cut LIMIT 500)"#;
pub const RET_IDEM: &str = r#"
DELETE FROM {T.idem} WHERE [[space_id = :sid AND]] key IN (
  SELECT key FROM {T.idem} WHERE [[space_id = :sid AND]] expires_at < :t LIMIT 500)"#;

/// Statement ids for the per-connection statement cache.
pub const STMTS: &[&str] = &[
    LOCK_QS,
    CLAIM_INSTANCES,
    CLAIM_EFFECTS,
    I_START,
    I_MID,
    I_DONE,
    ENR_END,
    E_ENQ,
    E_DONE,
    WAKE,
    IDEM_PUT,
    SEQ_NEXT,
    TL_INS,
    REQ_INS,
    ENR_PUT,
    I_INS,
    RET_INSTANCES,
    RET_EFFECTS,
    RET_REQUESTS,
    RET_IDEM,
];

pub fn stmt_id(tpl: &str) -> usize {
    STMTS
        .iter()
        .position(|s| *s == tpl)
        .expect("unknown statement")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn renders_both_layouts() {
        let a = render(LOCK_QS, Layout::A, 7);
        assert_eq!(
            a.sql,
            "SELECT paused FROM s7.queue_state WHERE  queue = $1 FOR SHARE"
        );
        assert_eq!(a.names, vec!["q"]);
        let b = render(LOCK_QS, Layout::B, 7);
        assert_eq!(
            b.sql,
            "SELECT paused FROM b.queue_state WHERE space_id = $1 AND queue = $2 FOR SHARE"
        );
        assert_eq!(b.names, vec!["sid", "q"]);
        let c = render("x = :v::text", Layout::A, 1);
        assert_eq!(c.sql, "x = $1::text");
    }
}
