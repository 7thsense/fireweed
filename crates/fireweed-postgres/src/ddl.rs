use fireweed_dsl::{FieldDecl, FieldType, QueueDecl, Schema, TableDecl};

pub(crate) const CATALOG_REVISION: i64 = 4;

const CATALOG: &str = r#"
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
CREATE OR REPLACE FUNCTION fireweed.json_index(seg text) RETURNS int LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE WHEN seg IS NULL OR seg !~ '^(0|[1-9][0-9]*)$' THEN NULL
    WHEN length(seg) > 9 THEN 2147483647 ELSE seg::int END $$;
CREATE OR REPLACE FUNCTION fireweed.json_get(j jsonb, p text[]) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE i int; cur jsonb := j; idx int;
BEGIN
  FOR i IN 1 .. coalesce(array_length(p, 1), 0) LOOP
    IF jsonb_typeof(cur) = 'array' THEN
      idx := fireweed.json_index(p[i]);
      IF idx IS NULL THEN
        RETURN NULL;
      END IF;
      cur := cur -> idx;
    ELSIF jsonb_typeof(cur) = 'object' THEN
      cur := cur -> p[i];
    ELSE
      RETURN NULL;
    END IF;
  END LOOP;
  RETURN cur;
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_remove(j jsonb, p text[]) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE i int; cur jsonb;
BEGIN
  j := coalesce(j, '{}'::jsonb);
  cur := j;
  FOR i IN 1 .. coalesce(array_length(p, 1), 0) LOOP
    IF jsonb_typeof(cur) = 'array' THEN
      IF fireweed.json_index(p[i]) IS NULL THEN
        RAISE EXCEPTION 'fireweed.json_remove: % is not an array index', coalesce(p[i], '(null)') USING ERRCODE = '22023';
      END IF;
      cur := cur -> fireweed.json_index(p[i]);
    ELSIF jsonb_typeof(cur) = 'object' THEN
      cur := cur -> p[i];
    ELSE
      RETURN j;
    END IF;
    IF cur IS NULL THEN
      RETURN j;
    END IF;
  END LOOP;
  RETURN j #- p;
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_set(j jsonb, p text[], v jsonb) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE i int; n int; cur jsonb; seg text; idx int; alen int; np text[] := '{}';
BEGIN
  j := coalesce(j, '{}'::jsonb);
  n := coalesce(array_length(p, 1), 0);
  IF n = 0 THEN
    RETURN v;
  END IF;
  IF jsonb_typeof(j) NOT IN ('object', 'array') THEN
    j := '{}'::jsonb;
  END IF;
  cur := j;
  FOR i IN 1 .. n LOOP
    seg := p[i];
    IF jsonb_typeof(cur) = 'array' THEN
      idx := fireweed.json_index(seg);
      IF idx IS NULL THEN
        RAISE EXCEPTION 'fireweed.json_set: % is not an array index', coalesce(seg, '(null)') USING ERRCODE = '22023';
      END IF;
      alen := jsonb_array_length(cur);
      IF i < n AND idx > alen THEN
        RETURN j;
      END IF;
      seg := least(idx, alen)::text;
    END IF;
    np := np || seg;
    IF i = n THEN
      RETURN jsonb_set(j, np, v, true);
    END IF;
    cur := j #> np;
    IF coalesce(jsonb_typeof(cur), '') NOT IN ('object', 'array') THEN
      j := jsonb_set(j, np, '{}'::jsonb, true);
      cur := '{}'::jsonb;
    END IF;
  END LOOP;
  RETURN j;
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_append(j jsonb, p text[], v jsonb, keep int) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
  SELECT fireweed.json_set(j, p, CASE WHEN keep IS NULL THEN a
    ELSE jsonb_path_query_array(a, '$[$from to last]', jsonb_build_object('from', greatest(jsonb_array_length(a) - keep, 0))) END)
  FROM (SELECT CASE WHEN jsonb_typeof(fireweed.json_get(j, p)) = 'array' THEN fireweed.json_get(j, p) ELSE '[]'::jsonb END || jsonb_build_array(v) AS a) x
$$;
"#;

const JSON_SET_DIGEST: &str =
    "pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(s.prosrc, 'UTF8')), 'hex')";

pub(crate) fn installed_revision() -> String {
    format!(
        "coalesce((SELECT coalesce(
    pg_catalog.substring(s.prosrc, 'fireweed-catalog-revision-([0-9]+)')::bigint,
    CASE WHEN pg_catalog.strpos(r.prosrc, {JSON_SET_DIGEST}) > 0
      THEN pg_catalog.substring(r.prosrc, '[0-9]+')::bigint END)
  FROM pg_catalog.pg_proc s LEFT JOIN pg_catalog.pg_proc r
    ON r.oid = pg_catalog.to_regprocedure('fireweed.catalog_revision()')
  WHERE s.oid = pg_catalog.to_regprocedure('fireweed.json_set(jsonb,text[],jsonb)')), 0)"
    )
}

pub fn catalog() -> String {
    format!(
        "{CATALOG}DO $do$ BEGIN
  EXECUTE (SELECT pg_catalog.format('CREATE OR REPLACE FUNCTION fireweed.catalog_revision() RETURNS bigint LANGUAGE sql IMMUTABLE AS %L',
      'SELECT revision FROM (VALUES ({CATALOG_REVISION}::bigint, ''' || {JSON_SET_DIGEST} || ''')) c (revision, json_set)')
    FROM pg_catalog.pg_proc s
    WHERE s.oid = 'fireweed.json_set(jsonb,text[],jsonb)'::pg_catalog.regprocedure);
END $do$;
"
    )
}

pub fn catalog_functions() -> Vec<&'static str> {
    CATALOG
        .split("CREATE OR REPLACE FUNCTION fireweed.")
        .skip(1)
        .filter_map(|f| f.split('(').next())
        .chain(["catalog_revision"])
        .collect()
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

pub fn revision(schema: &str, s: &Schema) -> String {
    let mut sql = revision_table(schema);
    sql.push_str(&revision_rows(schema, s).unwrap_or_default());
    sql
}

pub fn revision_table(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS \"{schema}\".fw_revision (obj text COLLATE \"C\" PRIMARY KEY, n bigint NOT NULL);\n"
    )
}

pub fn revision_rows(schema: &str, s: &Schema) -> Option<String> {
    let names: Vec<String> = s
        .tables
        .iter()
        .filter(|(_, t)| !t.no_revision)
        .map(|(n, _)| format!("('{}', 0)", n.replace('\'', "''")))
        .collect();
    (!names.is_empty()).then(|| {
        format!(
            "INSERT INTO \"{schema}\".fw_revision (obj, n) VALUES {} ON CONFLICT DO NOTHING;\n",
            names.join(", ")
        )
    })
}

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

pub fn change(schema: &str, old: &Schema, new: &Schema) -> String {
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
