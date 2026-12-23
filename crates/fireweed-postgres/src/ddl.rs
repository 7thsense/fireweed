//! DDL: the catalog, and the tables and indexes a space schema needs
//! (API-008 §The PostgreSQL executor).
//!
//! Queue and table DDL is written as UMF's `umf.tables` compiler renders the
//! same objects (API-009), so the two produce identical catalogs: text columns
//! use `COLLATE "C"`, and partial-index predicates use UMF's spelling.

use fireweed_dsl::{FieldDecl, FieldType, QueueDecl, Schema, TableDecl};

/// The catalog revision carried inside [`catalog`]'s `fireweed.json_set`
/// body. Bump it whenever any catalog function body changes:
/// `apply_schema` reads the tag back from `pg_proc.prosrc`, so a database
/// whose installed bodies predate the bump gets its catalog reinstalled by
/// the next `apply_schema`. Unlike a separate marker function, an older build
/// reinstalling its own bodies drops the tag along the way, so the next
/// fixed-build apply notices the stale catalog instead of skipping the
/// upgrade.
pub(crate) const CATALOG_REVISION: &str = "fireweed-catalog-revision-2";

/// The SHA-256 of [`catalog`]'s SQL, recorded beside [`CATALOG_REVISION`].
/// A test pins it (no database needed): any change to the catalog SQL must
/// come with a revision bump so installed catalogs are reinstalled, and an
/// updated digest here. See `catalog_sql_hash_pins_the_revision`.
#[cfg(test)]
pub(crate) const CATALOG_SQL_SHA256: &str =
    "086ba3406fa817e73eef42be2fe7bcb217415e2fcfadb5ae4fbc2989dffb9cbb";

/// The catalog up to the opening of `fireweed.json_set`'s body; [`catalog`]
/// splices the revision tag in right after it.
const CATALOG_HEAD: &str = r#"
CREATE SCHEMA IF NOT EXISTS fireweed;
CREATE TABLE IF NOT EXISTS fireweed.spaces (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant text NOT NULL,
  space text NOT NULL,
  version bigint NOT NULL,
  schema_doc jsonb NOT NULL,
  -- Request records issued before the horizon may be gone, so requests
  -- issued before it are refused (API-008 §Request ids).
  horizon timestamptz,
  UNIQUE (tenant, space));
DO $$ BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'fireweed' AND table_name = 'spaces' AND column_name = 'horizon'
  ) THEN
    ALTER TABLE fireweed.spaces ADD COLUMN horizon timestamptz;
  END IF;
END $$;
CREATE OR REPLACE FUNCTION fireweed.open_space(p_tenant text, p_space text, p_request text, p_fingerprint text,
  p_issued timestamptz,
  OUT space_id bigint, OUT schema_doc text, OUT fingerprint text, OUT response text, OUT fresh boolean,
  OUT expired boolean)
LANGUAGE plpgsql AS $$
DECLARE retention bigint; hz timestamptz;
BEGIN
  expired := false;
  SELECT s.id, s.schema_doc::text, (s.schema_doc->>'request_retention')::bigint, s.horizon
    INTO space_id, schema_doc, retention, hz
    FROM fireweed.spaces s WHERE s.tenant = p_tenant AND s.space = p_space;
  IF NOT FOUND OR p_request IS NULL THEN
    fresh := true;
    RETURN;
  END IF;
  IF p_issued > fireweed.now() + interval '5 minutes' THEN
    RAISE EXCEPTION 'issued_at is more than 5 minutes ahead of the clock' USING ERRCODE = '22023';
  END IF;
  IF p_issued < greatest(hz, fireweed.now() - retention * interval '1 millisecond') THEN
    expired := true;
    RETURN;
  END IF;
  -- Record the request. An existing record, or a concurrent first run once
  -- it commits, means replay. A record is never taken over.
  EXECUTE format('INSERT INTO %I.fw_requests (request_id, fingerprint, response, issued_at)
      VALUES ($1, $2, NULL, $3) ON CONFLICT (request_id) DO NOTHING RETURNING true', 'fws_' || space_id)
    INTO fresh USING p_request, p_fingerprint, p_issued;
  IF fresh THEN
    -- A sweep may have advanced the horizon and removed this id's record
    -- after the check above; the horizon commits with the removal.
    SELECT s.horizon INTO hz FROM fireweed.spaces s WHERE s.id = space_id;
    IF p_issued < hz THEN
      expired := true;
    END IF;
    RETURN;
  END IF;
  IF fresh IS NULL THEN
    fresh := false;
    EXECUTE format('SELECT fingerprint, response::text FROM %I.fw_requests WHERE request_id = $1', 'fws_' || space_id)
      INTO fingerprint, response USING p_request;
  END IF;
END $$;
CREATE OR REPLACE FUNCTION fireweed.now() RETURNS timestamptz LANGUAGE sql STABLE AS
$$ SELECT coalesce(nullif(current_setting('fireweed.now', true), '')::timestamptz, now()) $$;
CREATE OR REPLACE FUNCTION fireweed.text_set(j jsonb) RETURNS text[] LANGUAGE sql IMMUTABLE AS
$$ SELECT CASE WHEN j IS NULL OR jsonb_typeof(j) = 'null' THEN NULL
  ELSE coalesce((SELECT array_agg(DISTINCT x COLLATE "C" ORDER BY x COLLATE "C") FROM jsonb_array_elements_text(j) x), '{}') END $$;
CREATE OR REPLACE FUNCTION fireweed.json_check_index(seg text, alen int) RETURNS void LANGUAGE plpgsql IMMUTABLE AS $$
-- Refuses a path segment that cannot address a slot of an array parent:
-- jsonb_set would otherwise append placeholders or drop the value below.
BEGIN
  IF seg IS NULL OR seg !~ '^(0|[1-9][0-9]*)$' THEN
    RAISE EXCEPTION 'fireweed.json_set: % is not an array index', coalesce(seg, '(null)') USING ERRCODE = '22023';
  END IF;
  IF seg::numeric > alen THEN
    RAISE EXCEPTION 'fireweed.json_set: array index % is past the end of an array with % elements', seg, alen USING ERRCODE = '22023';
  END IF;
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_set(j jsonb, p text[], v jsonb) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $$
"#;

/// The catalog from `fireweed.json_set`'s declarations onward.
const CATALOG_TAIL: &str = r#"DECLARE i int; n int; cont jsonb; seg text;
BEGIN
  j := coalesce(j, '{}'::jsonb);
  n := coalesce(array_length(p, 1), 0);
  IF n = 0 THEN
    RETURN v;
  END IF;
  FOR i IN 1 .. n - 1 LOOP
    -- An array parent holds exactly the elements a path may address: a
    -- segment past its end would push jsonb_set into appending placeholders
    -- and losing the value below, so refuse the path instead.
    cont := j #> p[1:i-1];
    IF jsonb_typeof(cont) = 'array' THEN
      PERFORM fireweed.json_check_index(p[i], jsonb_array_length(cont));
    END IF;
    -- A parent that is already an object or an array is kept as it is, so a
    -- path can reach through an array element without destroying the array.
    IF coalesce(jsonb_typeof(j #> p[1:i]), '') NOT IN ('object', 'array') THEN
      j := jsonb_set(j, p[1:i], '{}'::jsonb, true);
    END IF;
  END LOOP;
  -- Indices run from 0: the index equal to the length appends at the next
  -- slot, like jsonb_set(create_missing); further out the value cannot be
  -- stored, so the path raises rather than landing somewhere surprising.
  cont := j #> p[1:n-1];
  IF jsonb_typeof(cont) = 'array' THEN
    PERFORM fireweed.json_check_index(p[n], jsonb_array_length(cont));
  END IF;
  RETURN jsonb_set(j, p, v, true);
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_append(j jsonb, p text[], v jsonb, keep int) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
  SELECT fireweed.json_set(j, p, CASE WHEN keep IS NULL THEN a
    ELSE jsonb_path_query_array(a, '$[$from to last]', jsonb_build_object('from', greatest(jsonb_array_length(a) - keep, 0))) END)
  FROM (SELECT CASE WHEN jsonb_typeof(j #> p) = 'array' THEN j #> p ELSE '[]'::jsonb END || jsonb_build_array(v) AS a) x
$$;
"#;

/// Objects shared by every space. Idempotent; run under the catalog lock.
pub fn catalog() -> String {
    format!(
        "{CATALOG_HEAD}-- {CATALOG_REVISION}: catalog revision; apply_schema reinstalls the catalog whenever the\n-- installed json_set body lacks this tag.\n{CATALOG_TAIL}"
    )
}

pub fn schema_name(space_id: i64) -> String {
    format!("fws_{space_id}")
}

pub fn queue_table(schema: &str, name: &str) -> String {
    format!("\"{schema}\".\"q_{name}\"")
}

pub fn table_table(schema: &str, name: &str) -> String {
    format!("\"{schema}\".\"t_{name}\"")
}

pub fn column_type(t: FieldType) -> &'static str {
    match t {
        FieldType::Text => "text COLLATE \"C\"",
        FieldType::Int => "bigint",
        FieldType::Float => "double precision",
        FieldType::Bool => "boolean",
        FieldType::Timestamp => "timestamptz",
        FieldType::Json => "jsonb",
        FieldType::TextSet => "text[] COLLATE \"C\"",
    }
}

/// A field's index. A btree index carries `id`, so a selection on the field
/// steps through it in id order (API-008 §update).
fn index(table: &str, field: &str, f: &FieldDecl) -> String {
    if f.ty == FieldType::TextSet {
        format!("CREATE INDEX ON {table} USING gin (\"f_{field}\");\n")
    } else {
        format!("CREATE INDEX ON {table} (\"f_{field}\", id);\n")
    }
}

fn queue(schema: &str, name: &str, q: &QueueDecl) -> String {
    let t = queue_table(schema, name);
    let desc = if q.priority == fireweed_dsl::PriorityOrder::Desc {
        " DESC"
    } else {
        ""
    };
    let mut cols = String::new();
    for (f, d) in &q.fields {
        cols.push_str(&format!(",\n  \"f_{f}\" {}", column_type(d.ty)));
    }
    let mut sql = format!(
        "CREATE TABLE {t} (
  id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  key text COLLATE \"C\",
  state text COLLATE \"C\" NOT NULL,
  priority bigint NOT NULL,
  due_at timestamptz NOT NULL,
  attempts bigint NOT NULL,
  version bigint NOT NULL,
  lease_owner text COLLATE \"C\",
  lease_token text COLLATE \"C\",
  created_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL,
  finished_at timestamptz,
  body jsonb{cols})
  WITH (fillfactor = 80);
CREATE UNIQUE INDEX ON {t} (key);
CREATE INDEX ON {t} (due_at, priority{desc}, id)
  WHERE state IN ('pending'::text COLLATE \"C\", 'leased'::text COLLATE \"C\");
CREATE INDEX ON {t} (finished_at) WHERE NOT (finished_at IS NULL);
CREATE INDEX ON {t} (state, due_at, attempts);
"
    );
    for (f, d) in q.fields.iter().filter(|(_, d)| d.index) {
        sql.push_str(&index(&t, f, d));
    }
    sql
}

fn table(schema: &str, name: &str, d: &TableDecl) -> String {
    let t = table_table(schema, name);
    let mut cols = String::new();
    for (f, fd) in &d.fields {
        let not_null = if d.key.contains(f) { " NOT NULL" } else { "" };
        cols.push_str(&format!(",\n  \"f_{f}\" {}{not_null}", column_type(fd.ty)));
    }
    let mut sql = format!(
        "CREATE TABLE {t} (
  id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
  version bigint NOT NULL,
  created_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL,
  expires_at timestamptz{cols});
CREATE INDEX ON {t} (expires_at) WHERE NOT (expires_at IS NULL);
"
    );
    if !d.key.is_empty() {
        let key: Vec<String> = d.key.iter().map(|k| format!("\"f_{k}\"")).collect();
        sql.push_str(&format!(
            "CREATE UNIQUE INDEX ON {t} ({});\n",
            key.join(", ")
        ));
    }
    if d.sequenced {
        sql.push_str(&format!(
            "INSERT INTO \"{schema}\".fw_sequences (tbl, last) VALUES ('{name}', 0);\n"
        ));
    }
    for (f, fd) in d
        .fields
        .iter()
        .filter(|(f, fd)| fd.index && d.key.first() != Some(*f))
    {
        sql.push_str(&index(&t, f, fd));
    }
    sql
}

/// DDL for the revision counters of `s`: the `fw_revision` table if it is
/// missing, and a row at 0 for each queue and table that has none. A page's
/// revision is the sum of the rows of the objects it reads, and a committing
/// transaction moves the row of each object it writes (API-008 §Seek paging).
pub fn revision(schema: &str, s: &Schema) -> String {
    let mut sql = revision_table(schema);
    sql.push_str(&revision_rows(schema, s).unwrap_or_default());
    sql
}

/// DDL for the `fw_revision` table, if it is missing.
pub fn revision_table(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS \"{schema}\".fw_revision (obj text COLLATE \"C\" PRIMARY KEY, n bigint NOT NULL);\n"
    )
}

/// The statement that seeds a counter at 0 for each object of `s` that has
/// none; none if `s` has no object.
pub fn revision_rows(schema: &str, s: &Schema) -> Option<String> {
    let names: Vec<String> = s
        .queues
        .keys()
        .chain(s.tables.keys())
        .map(|n| format!("('{}', 0)", n.replace('\'', "''")))
        .collect();
    (!names.is_empty()).then(|| {
        format!(
            "INSERT INTO \"{schema}\".fw_revision (obj, n) VALUES {} ON CONFLICT DO NOTHING;\n",
            names.join(", ")
        )
    })
}

/// DDL for a new space.
pub fn create(schema: &str, s: &Schema) -> String {
    let revision_table = revision(schema, s);
    let mut sql = format!(
        "CREATE SCHEMA \"{schema}\";
CREATE TABLE \"{schema}\".fw_requests (
  request_id text COLLATE \"C\" PRIMARY KEY,
  fingerprint text NOT NULL,
  response jsonb,
  issued_at timestamptz NOT NULL);
CREATE INDEX ON \"{schema}\".fw_requests (issued_at);
CREATE SEQUENCE \"{schema}\".fw_versions;
{revision_table}
CREATE TABLE \"{schema}\".fw_queue_state (queue text PRIMARY KEY, paused boolean NOT NULL);
CREATE TABLE \"{schema}\".fw_sequences (tbl text PRIMARY KEY, last bigint NOT NULL);
"
    );
    for (n, q) in &s.queues {
        sql.push_str(&queue(schema, n, q));
    }
    for (n, t) in &s.tables {
        sql.push_str(&table(schema, n, t));
    }
    sql
}

/// DDL that takes a space from `old` to `new`, which only adds (checked by
/// `fireweed_dsl::check::change`).
pub fn change(schema: &str, old: &Schema, new: &Schema) -> String {
    // A space made before the revision counters gets them on its next change.
    let mut sql = revision(schema, new);
    for (n, q) in &new.queues {
        match old.queues.get(n) {
            None => sql.push_str(&queue(schema, n, q)),
            Some(o) => sql.push_str(&fields(&queue_table(schema, n), &o.fields, &q.fields)),
        }
    }
    for (n, t) in &new.tables {
        match old.tables.get(n) {
            None => sql.push_str(&table(schema, n, t)),
            Some(o) => sql.push_str(&fields(&table_table(schema, n), &o.fields, &t.fields)),
        }
    }
    sql
}

fn fields(
    t: &str,
    old: &std::collections::BTreeMap<String, FieldDecl>,
    new: &std::collections::BTreeMap<String, FieldDecl>,
) -> String {
    // New fields on an existing object are unindexed (checked), so adding one
    // is a catalog-only ALTER that doesn't rewrite or scan the table.
    new.iter()
        .filter(|(f, _)| !old.contains_key(*f))
        .map(|(f, d)| {
            format!(
                "ALTER TABLE {t} ADD COLUMN \"f_{f}\" {};\n",
                column_type(d.ty)
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The catalog SQL is pinned by the digest recorded beside the revision:
    /// when [`catalog`] changes without [`CATALOG_REVISION`] being bumped,
    /// databases that already have the old bodies would keep them forever,
    /// because apply_schema reads the tag back from pg_proc.prosrc and skips
    /// the reinstall. Needs no database.
    #[test]
    fn catalog_sql_hash_pins_the_revision() {
        use sha2::Digest;
        let sql = catalog();
        let digest: String = sha2::Sha256::digest(sql.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(
            digest, CATALOG_SQL_SHA256,
            "the catalog SQL changed but CATALOG_REVISION did not: \
             bump CATALOG_REVISION in ddl.rs and set CATALOG_SQL_SHA256 to \
             the new digest ({digest})"
        );
    }
}
