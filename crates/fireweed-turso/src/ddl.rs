use fireweed_dsl::{FieldDecl, FieldType, PriorityOrder, QueueDecl, Schema, TableDecl};

pub const CATALOG: &[&str] = &[
    "CREATE TABLE fw_space (id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, space TEXT NOT NULL, \
     version INTEGER NOT NULL, schema_doc TEXT NOT NULL, horizon INTEGER)",
    "CREATE TABLE fw_requests (request_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, \
     response TEXT, issued_at INTEGER NOT NULL)",
    "CREATE INDEX fw_requests_issued ON fw_requests (issued_at)",
    "CREATE TABLE fw_queue_state (queue TEXT PRIMARY KEY, paused INTEGER NOT NULL)",
    "CREATE TABLE fw_sequences (tbl TEXT PRIMARY KEY, last INTEGER NOT NULL)",
    "CREATE TABLE fw_counters (name TEXT PRIMARY KEY, last INTEGER NOT NULL)",
];

pub fn queue_table(name: &str) -> String {
    format!("q_{name}")
}

pub fn table_table(name: &str) -> String {
    format!("t_{name}")
}

pub fn set_table(object_table: &str, field: &str) -> String {
    format!("x_{object_table}_{field}")
}

pub fn field_index(object_table: &str, field: &str) -> String {
    format!("{object_table}_f_{field}")
}

/// The dots keep the name apart from every other index: no table or field name holds one.
pub fn field_key_index(object_table: &str, field: &str) -> String {
    format!("{object_table}.fk.{field}")
}

pub fn claim_index(queue: &str) -> String {
    format!("{}_due", queue_table(queue))
}

pub fn done_index(queue: &str) -> String {
    format!("{}_done", queue_table(queue))
}

fn queue_indexes(name: &str, q: &QueueDecl) -> Vec<String> {
    let t = queue_table(name);
    let desc = if q.priority == PriorityOrder::Desc {
        " DESC"
    } else {
        ""
    };
    vec![
        format!(
            "CREATE INDEX \"{}\" ON \"{t}\" (due_at, priority{desc}, id) \
             WHERE state IN ('pending', 'leased')",
            claim_index(name)
        ),
        format!(
            "CREATE INDEX \"{}\" ON \"{t}\" (finished_at) WHERE finished_at IS NOT NULL",
            done_index(name)
        ),
    ]
}

pub fn layout_upgrade(name: &str, q: &QueueDecl) -> (String, Vec<String>) {
    let t = queue_table(name);
    let mut out: Vec<String> = queue_indexes(name, q)
        .into_iter()
        .map(|s| s.replacen("CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ", 1))
        .collect();
    out.push(format!("DROP INDEX IF EXISTS \"{t}_claim\""));
    out.push(format!("DROP INDEX IF EXISTS \"{t}_fin\""));
    (claim_index(name), out)
}

pub fn column_type(t: FieldType) -> &'static str {
    match t {
        FieldType::Text | FieldType::Json | FieldType::TextSet => "TEXT",
        FieldType::Int | FieldType::Bool | FieldType::Timestamp => "INTEGER",
        FieldType::Float => "REAL",
    }
}

fn index(t: &str, field: &str, f: &FieldDecl, out: &mut Vec<String>) {
    if f.ty == FieldType::TextSet {
        out.push(format!(
            "CREATE TABLE \"{x}\" (value TEXT NOT NULL, id INTEGER NOT NULL, PRIMARY KEY (value, id))",
            x = set_table(t, field)
        ));
        out.push(format!(
            "CREATE INDEX \"{x}_id\" ON \"{x}\" (id)",
            x = set_table(t, field)
        ));
    } else {
        out.push(format!(
            "CREATE INDEX \"{}\" ON \"{t}\" (\"f_{field}\", id)",
            field_index(t, field)
        ));
    }
}

fn queue(name: &str, q: &QueueDecl, out: &mut Vec<String>) {
    let t = queue_table(name);
    let cols: String = q
        .fields
        .iter()
        .map(|(f, d)| format!(", \"f_{f}\" {}", column_type(d.ty)))
        .collect();
    out.push(format!(
        "CREATE TABLE \"{t}\" (id INTEGER PRIMARY KEY, key TEXT, state TEXT NOT NULL, \
         priority INTEGER NOT NULL, due_at INTEGER NOT NULL, \
         attempts INTEGER NOT NULL, version INTEGER NOT NULL, lease_owner TEXT, lease_token TEXT, \
         created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, finished_at INTEGER, body TEXT{cols})"
    ));
    out.push(format!("CREATE UNIQUE INDEX \"{t}_key\" ON \"{t}\" (key)"));
    out.extend(queue_indexes(name, q));
    out.push(format!(
        "CREATE INDEX \"{t}_state\" ON \"{t}\" (state, due_at, attempts)"
    ));
    for (f, d) in q.fields.iter().filter(|(_, d)| d.index) {
        index(&t, f, d, out);
    }
}

fn table(name: &str, d: &TableDecl, out: &mut Vec<String>) {
    let t = table_table(name);
    let cols: String = d
        .fields
        .iter()
        .map(|(f, fd)| {
            let not_null = if d.key.contains(f) { " NOT NULL" } else { "" };
            format!(", \"f_{f}\" {}{not_null}", column_type(fd.ty))
        })
        .collect();
    out.push(format!(
        "CREATE TABLE \"{t}\" (id INTEGER PRIMARY KEY, version INTEGER NOT NULL, \
         created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, expires_at INTEGER{cols})"
    ));
    out.push(format!("CREATE INDEX \"{t}_exp\" ON \"{t}\" (expires_at)"));
    if !d.key.is_empty() {
        let key: Vec<String> = d.key.iter().map(|k| format!("\"f_{k}\"")).collect();
        out.push(format!(
            "CREATE UNIQUE INDEX \"{t}_key\" ON \"{t}\" ({})",
            key.join(", ")
        ));
    }
    if d.sequenced {
        out.push(format!(
            "INSERT INTO fw_sequences (tbl, last) VALUES ('{name}', 0)"
        ));
    }
    out.extend(field_key_indexes(&t, d).into_iter().map(|(_, s)| s));
    for (f, fd) in d
        .fields
        .iter()
        .filter(|(f, fd)| fd.index && (d.key.first() != Some(*f) || fd.ty == FieldType::TextSet))
    {
        index(&t, f, fd, out);
    }
}

pub fn create(s: &Schema) -> Vec<String> {
    let mut out = vec![];
    for (n, q) in &s.queues {
        queue(n, q, &mut out);
    }
    for (n, t) in &s.tables {
        table(n, t, &mut out);
    }
    out
}

pub fn change(old: &Schema, new: &Schema) -> Vec<String> {
    let mut out = vec![];
    for (n, q) in &new.queues {
        match old.queues.get(n) {
            None => queue(n, q, &mut out),
            Some(o) => fields(&queue_table(n), &o.fields, &q.fields, &mut out),
        }
    }
    for (n, t) in &new.tables {
        match old.tables.get(n) {
            None => table(n, t, &mut out),
            Some(o) => fields(&table_table(n), &o.fields, &t.fields, &mut out),
        }
    }
    out
}

fn fields(
    t: &str,
    old: &std::collections::BTreeMap<String, FieldDecl>,
    new: &std::collections::BTreeMap<String, FieldDecl>,
    out: &mut Vec<String>,
) {
    for (f, d) in new.iter().filter(|(f, _)| !old.contains_key(*f)) {
        out.push(format!(
            "ALTER TABLE \"{t}\" ADD COLUMN \"f_{f}\" {}",
            column_type(d.ty)
        ));
    }
}

/// The `(field, key fields)` indexes of a keyed table, by index name.
pub fn field_key_indexes(t: &str, d: &TableDecl) -> Vec<(String, String)> {
    let key = (!d.key.is_empty()).then(|| d.key.iter().map(|k| format!("f_{k}")).collect());
    d.fields
        .iter()
        .filter(|(_, fd)| fd.index && fd.ty != FieldType::TextSet)
        .filter_map(|(f, _)| {
            let tail = fireweed_dsl::check::keyed_tail(f, &key)?;
            let cols: Vec<String> = std::iter::once(format!("f_{f}")).chain(tail).collect();
            let name = field_key_index(t, f);
            let sql = format!(
                "CREATE INDEX IF NOT EXISTS \"{name}\" ON \"{t}\" ({})",
                cols.iter()
                    .map(|c| format!("\"{c}\""))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            Some((name, sql))
        })
        .collect()
}
