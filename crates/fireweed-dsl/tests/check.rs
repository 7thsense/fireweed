//! The checker on its own, with no database: each rule's refusal, by its
//! message, and the forms just inside each rule.

use fireweed_dsl::check::{self, RStatement, Resolved};
use fireweed_dsl::{Error, Program, Schema, from_yaml};
use serde_json::{Value, json};

const SCHEMA: &str = r#"
version: 3
request_retention: 1d
queues:
  work:
    retention: 7d
    fields:
      campaign: {type: text, index: true}
      tags:     {type: text_set, index: true}
      step:     {type: int}
      score:    {type: float}
      live:     {type: bool}
      meta:     {type: json}
      at:       {type: timestamp}
tables:
  slots:
    key: [contact, hour]
    fields:
      contact: {type: text}
      hour:    {type: timestamp}
      count:   {type: int, merge: non_decreasing}
      note:    {type: text}
  seen:
    key: [id_hash]
    expire_after_write: 1d
    fields:
      id_hash: {type: text}
  log:
    sequenced: true
    fields:
      n: {type: int, index: true}
reads:
  - name: by_campaign
    version: 1
    params: {c: text, since: timestamp}
    select:
      from: work
      where: {and: [{eq: [campaign, {param: c}]}, {ge: [at, {param: since}]}]}
      fields: [id]
      limit: 10
"#;

fn schema() -> Schema {
    from_yaml(SCHEMA).unwrap()
}

/// A program of one statement, with a request id.
fn program(statement: &str) -> Program {
    from_yaml(&format!(
        "request_id: r\nissued_at: 2030-01-01T00:00:00Z\nparams: {{s: x, n: 1, list: [a, b], t: \"2030-01-01T01:00:00+01:00\"}}\nstatements:\n  - {statement}\n"
    ))
    .unwrap_or_else(|e| panic!("{e}\n{statement}"))
}

fn resolve(statement: &str) -> Result<Resolved, Error> {
    check::resolve(&schema(), &program(statement))
}

fn accept(statement: &str) -> RStatement {
    let mut r = resolve(statement).unwrap_or_else(|e| panic!("{e}\n{statement}"));
    r.statements.remove(0)
}

/// Each case is refused with a message containing its second part.
#[track_caller]
fn refused<T: std::fmt::Debug>(cases: &[(&str, &str)], check: impl Fn(&str) -> Result<T, Error>) {
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(doc, want)| match check(doc) {
            Err(Error::Invalid(m)) if m.contains(want) => None,
            other => Some(format!("{doc}\n  wanted {want:?}\n  got    {other:?}")),
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A select over `work` with this `where`.
fn filtered(pred: &str) -> String {
    format!("select: {{from: work, where: {pred}, fields: [id], limit: 1}}")
}

// ------------------------------------------------------------------ schemas

#[test]
fn schemas_that_break_a_rule_are_refused() {
    check::schema(&schema()).unwrap();
    let read = |r: &str| format!("{{version: 1, queues: {{q: {{}}}}, reads: [{r}]}}");
    let twice = read(
        "{name: r, version: 1, select: {from: q, where: {eq: [id, 1]}, fields: [id], limit: 1}}, \
         {name: r, version: 1, select: {from: q, where: {eq: [id, 1]}, fields: [id], limit: 1}}",
    );
    let bad_name = read(
        "{name: R, version: 1, select: {from: q, where: {eq: [id, 1]}, fields: [id], limit: 1}}",
    );
    let bad_select = read(
        "{name: r, version: 1, select: {from: q, where: {eq: [nope, 1]}, fields: [id], limit: 1}}",
    );
    let long = format!("{{version: 1, queues: {{{}: {{}}}}}}", "a".repeat(49));
    refused(
        &[
            ("{version: 0}", "schema version starts at 1"),
            ("{version: 1, queues: {Work: {}}}", "object name \"Work\""),
            ("{version: 1, queues: {1a: {}}}", "object name \"1a\""),
            ("{version: 1, queues: {\"\": {}}}", "object name \"\""),
            (&long, "object name"),
            (
                "{version: 1, queues: {a: {}}, tables: {a: {sequenced: true}}}",
                "\"a\" is both a queue and a table",
            ),
            (
                "{version: 1, queues: {q: {fields: {n: {type: int, merge: non_decreasing}}}}}",
                "queue q: merge rules are for table fields",
            ),
            (
                "{version: 1, tables: {t: {sequenced: true, key: [a], fields: {a: {type: int}}}}}",
                "table t: a sequenced table has no key",
            ),
            (
                "{version: 1, tables: {t: {}}}",
                "table t: a key is required",
            ),
            (
                "{version: 1, tables: {t: {key: [a]}}}",
                "table t: key field a is not declared",
            ),
            (
                "{version: 1, tables: {t: {key: [a], fields: {a: {type: json}}}}}",
                "table t: key field a",
            ),
            (
                "{version: 1, tables: {t: {key: [a], fields: {a: {type: text_set}}}}}",
                "table t: key field a",
            ),
            (
                "{version: 1, tables: {t: {key: [a, a], fields: {a: {type: int}}}}}",
                "table t: key field a",
            ),
            (
                "{version: 1, queues: {q: {fields: {Bad: {type: int}}}}}",
                "q: field name \"Bad\"",
            ),
            (
                "{version: 1, queues: {q: {fields: {state: {type: text}}}}}",
                "q: field name \"state\"",
            ),
            (
                "{version: 1, tables: {t: {sequenced: true, fields: {a: {type: text, merge: add_only}}}}}",
                "t.a: merge rule doesn't fit its type",
            ),
            (
                "{version: 1, tables: {t: {sequenced: true, fields: {a: {type: text, merge: non_decreasing}}}}}",
                "t.a: merge rule doesn't fit its type",
            ),
            (
                "{version: 1, queues: {q: {fields: {a: {type: json, index: true}}}}}",
                "q.a: a json field can't be indexed",
            ),
            (&twice, "read r version 1"),
            (&bad_name, "read R version 1"),
            (&bad_select, "read r: invalid: q has no field \"nope\""),
        ],
        |doc| check::schema(&from_yaml(doc)?),
    );
}

#[test]
fn a_schema_change_only_adds() {
    // Each change is an edit of SCHEMA's text with the version raised.
    let change = |from: &str, to: &str| {
        assert!(SCHEMA.contains(from), "{from}");
        let new = SCHEMA
            .replacen("version: 3", "version: 4", 1)
            .replacen(from, to, 1);
        check::change(&schema(), &from_yaml(&new).unwrap())
    };
    for (from, to) in [
        ("request_retention: 1d", "request_retention: 2d"),
        ("retention: 7d", "retention: 8d"),
        ("  work:", "  more: {}\n  work:"),
        ("  log:", "  more: {sequenced: true}\n  log:"),
        ("      step: ", "      extra: {type: int}\n      step: "),
    ] {
        change(from, to).unwrap_or_else(|e| panic!("{from} -> {to}: {e}"));
    }
    let same = check::change(&schema(), &schema()).unwrap_err();
    assert!(
        same.to_string().contains("needs a higher version"),
        "{same}"
    );
    for (from, to, want) in [
        (
            "request_retention: 1d",
            "request_retention: 1h",
            "request_retention can't shrink",
        ),
        ("  work:", "  gone:", "queue work removed"),
        (
            "retention: 7d",
            "retention: 6d",
            "queue work: only retention may change, and only grow",
        ),
        (
            "retention: 7d",
            "max_attempts: 3",
            "queue work: only retention may change",
        ),
        (
            "retention: 7d",
            "priority: desc",
            "queue work: only retention may change",
        ),
        ("  log:", "  gone:", "table log removed"),
        (
            "key: [contact, hour]",
            "key: [contact]",
            "table slots: key, sequencing and expiry can't change",
        ),
        (
            "key: [contact, hour]",
            "key: [contact, hour]\n    expire_after_write: 1d",
            "table slots: key, sequencing and expiry can't change",
        ),
        (
            "step:     {type: int}",
            "step:     {type: float}",
            "work.step: an existing field can't change",
        ),
        (
            "step:     {type: int}",
            "pace:     {type: int}",
            "work.step: an existing field can't change",
        ),
        (
            "      step: ",
            "      extra: {type: int, index: true}\n      step: ",
            "work.extra: a new field on an existing object can't be indexed",
        ),
        (
            "limit: 10",
            "limit: 11",
            "read by_campaign version 1 changed or removed",
        ),
    ] {
        match change(from, to) {
            Err(Error::Invalid(m)) if m.contains(want) => {}
            other => panic!("{from} -> {to}: wanted {want:?}, got {other:?}"),
        }
    }
}

// ----------------------------------------------------------------- programs

#[test]
fn a_program_has_a_request_and_a_bounded_size() {
    let s = schema();
    let pause = "{pause: {queue: work}}";
    let read = "{select: {from: work, where: {eq: [id, 1]}, fields: [id], limit: 1}}";
    let many = |st: &str, n: usize| format!("{{statements: [{}]}}", vec![st; n].join(", "));
    let huge = format!(
        "{{params: {{x: \"{}\"}}, statements: [{read}]}}",
        "x".repeat(check::MAX_PROGRAM_BYTES)
    );
    refused(
        &[
            (&huge, "program larger than 8 MiB"),
            (&many(read, 0), "a program has 1 to 64 statements"),
            (&many(read, 65), "a program has 1 to 64 statements"),
            (&many(pause, 1), "a program that writes needs a request_id"),
            (
                &format!(
                    "{{request_id: \"\", issued_at: 2030-01-01T00:00:00Z, statements: [{pause}]}}"
                ),
                "request_id can't be empty",
            ),
            (
                &format!("{{request_id: r, statements: [{pause}]}}"),
                "a request_id needs issued_at",
            ),
            (
                &format!("{{request_id: r, issued_at: now, statements: [{pause}]}}"),
                "issued_at \"now\" is not an RFC 3339 time",
            ),
            (
                &format!("{{issued_at: 2030-01-01, statements: [{read}]}}"),
                "issued_at \"2030-01-01\" is not an RFC 3339 time",
            ),
            // Errors name the statement, counting from 0.
            (
                &format!(
                    "{{statements: [{read}, {{select: {{from: nope, fields: [id], limit: 1}}}}]}}"
                ),
                "statement 1: no queue or table \"nope\"",
            ),
            (
                "{request_id: r, issued_at: 2030-01-01T00:00:00Z, statements: [{insert: {into: log, rows: [{n: 1}]}}, {pause: {queue: work}}]}",
                "statement 1: writes after an insert into a sequenced table",
            ),
        ],
        |doc| check::resolve(&s, &from_yaml(doc)?),
    );
    check::resolve(&s, &from_yaml(&many(read, 64)).unwrap()).unwrap();
    // After a sequenced insert, another one and a read are fine.
    let p = format!(
        "{{request_id: r, issued_at: 2030-01-01T00:00:00Z, statements: [{i}, {i}, {read}]}}",
        i = "{insert: {into: log, rows: [{n: 1}]}}"
    );
    check::resolve(&s, &from_yaml(&p).unwrap()).unwrap();
}

#[test]
fn a_request_carries_its_issued_at_and_fingerprint() {
    let at = |t: &str| {
        check::request(
            &from_yaml(&format!(
                "{{request_id: r, issued_at: \"{t}\", statements: [{{pause: {{queue: work}}}}]}}"
            ))
            .unwrap(),
        )
    };
    let utc = at("1970-01-01T00:00:01Z").unwrap();
    assert_eq!(utc.issued_at, Some(1_000_000));
    assert_eq!(utc, at("1970-01-01T00:00:01Z").unwrap());
    // The fingerprint is of the program as sent, so a retry resends it
    // unchanged (API-008 §Transactions).
    let offset = at("1970-01-01T01:00:01+01:00").unwrap();
    assert_eq!(offset.issued_at, utc.issued_at);
    assert_ne!(offset.fingerprint, utc.fingerprint);
    assert!(matches!(at("now"), Err(Error::Invalid(_))));
    let p = from_yaml("{request_id: r, statements: []}").unwrap();
    assert!(matches!(check::request(&p), Err(Error::Invalid(_))));
    let p = from_yaml("{statements: []}").unwrap();
    assert_eq!(check::request(&p).unwrap().issued_at, None);
}

// ------------------------------------------------- operands and predicates

#[test]
fn operands_and_predicates_are_checked() {
    let many = format!("{{in: [campaign, [{}]]}}", vec!["a"; 1001].join(", "));
    let cases = [
        ("{eq: [campaign]}", "expected two operands"),
        ("{eq: [nope, a]}", "work has no field \"nope\""),
        ("{eq: [campaign, {param: gone}]}", "no param \"gone\""),
        ("{eq: [campaign, {param: 1}]}", "param names are strings"),
        (
            "{eq: [campaign, {field: campaign, x: 1}]}",
            "{field: …} takes no other keys",
        ),
        ("{eq: [campaign, {field: 1}]}", "field names are strings"),
        (
            "{eq: [at, {now: {}, x: 1}]}",
            "{now: …} takes no other keys",
        ),
        ("{eq: [at, {now: -5x}]}", "offset \"-5x\""),
        ("{eq: [at, {now: 5x}]}", "offset \"5x\""),
        ("{eq: [at, {now: 5}]}", "now takes {} or an offset"),
        ("{eq: [{path: /a}, 1]}", "a path needs a type"),
        ("{eq: [{path: /a, type: no}, 1]}", "unknown variant `no`"),
        (
            "{eq: [{path: /a, type: int, x: 1}, 1]}",
            "{path, type} takes no other keys",
        ),
        (
            "{eq: [{path: 1, type: int}, 1]}",
            "a path is a string like /a/b",
        ),
        (
            "{eq: [{path: a, type: int}, 1]}",
            "path \"a\" starts with /",
        ),
        ("{eq: [{path: /a//b, type: int}, 1]}", "path \"/a//b\""),
        ("{eq: [1, 2]}", "a comparison needs a column, path or now"),
        ("{eq: [campaign, {field: step}]}", "comparing Text with Int"),
        ("{lt: [live, true]}", "Bool values have no order"),
        ("{ge: [meta, {value: {}}]}", "Json values have no order"),
        ("{gt: [tags, [a]]}", "TextSet values have no order"),
        ("{in: [[a], [a]]}", "in: the first operand is a column"),
        (
            "{in: [campaign, {param: s}]}",
            "in: the param must be an array",
        ),
        (
            "{in: [campaign, a]}",
            "in: the second operand is a list or a {param}",
        ),
        (&many, "in: at most 1000 values"),
        ("{in: [campaign, [{field: step}]]}", "is not a Text"),
        (
            "{contains: [[a], a]}",
            "contains: the first operand is a column",
        ),
        ("{contains: [campaign, a]}", "contains needs a text_set"),
        ("{is_null: 1}", "is_null takes a column"),
        ("{not_null: 1}", "not_null takes a column"),
        (
            "{exists: {in: slots, match: {}}}",
            "exists needs at least one match",
        ),
        (
            "{exists: {in: slots, match: {note: a}}}",
            "exists in slots: match an indexed field",
        ),
        (
            "{exists: {in: nope, match: {a: 1}}}",
            "no queue or table \"nope\"",
        ),
    ];
    refused(&cases, |pred| resolve(&filtered(pred)));
    // A path reads a queue item's body; a table has none.
    refused(
        &[(
            "select: {from: slots, where: {eq: [{path: /a, type: int}, 1]}, fields: [id], limit: 1}",
            "paths read a queue item's body",
        )],
        resolve,
    );
    for pred in [
        "{in: [campaign, {param: list}]}",
        "{contains: [tags, a]}",
        "{and: [{eq: [id, 1]}, {is_null: step}, {not_null: step}]}",
        "{and: [{eq: [id, 1]}, {or: [{lt: [score, 1]}, {not: {ge: [at, {now: -5m}]}}]}]}",
        "{and: [{eq: [id, 1]}, {le: [at, {now: {}}]}, {gt: [at, {now: 5m}]}]}",
        "{and: [{eq: [id, 1]}, {ne: [{path: /a~1b/c, type: text}, x]}]}",
        "{and: [{eq: [id, 1]}, {exists: {in: slots, match: {contact: {field: campaign}}, where: {gt: [count, 1]}}}]}",
    ] {
        accept(&filtered(pred));
    }
}

#[test]
fn literals_have_their_fields_type() {
    let set =
        |field: &str, v: &str| format!("update: {{target: work, ids: [1], set: {{{field}: {v}}}}}");
    for (field, v, want) in [
        ("campaign", "1", "1 is not a Text"),
        ("campaign", "\"a\\0\"", "is not a Text"),
        ("step", "1.5", "1.5 is not a Int"),
        ("step", "9223372036854775808", "is not a Int"),
        ("step", "a", "\"a\" is not a Int"),
        ("score", "a", "\"a\" is not a Float"),
        ("live", "1", "1 is not a Bool"),
        ("tags", "a", "\"a\" is not a TextSet"),
        ("tags", "[1]", "[1] is not a TextSet"),
        ("at", "5", "5 is not a Timestamp"),
        ("at", "tomorrow", "\"tomorrow\" is not an RFC 3339 time"),
        ("at", "2030-01-01", "\"2030-01-01\" is not an RFC 3339 time"),
    ] {
        refused(&[(&set(field, v), want)], resolve);
    }
    for field in ["campaign", "step", "score", "live", "tags", "at", "meta"] {
        accept(&set(field, "null"));
    }
    for (field, v) in [
        ("step", "9223372036854775807"),
        ("score", "1"),
        ("meta", "{value: {param: 1}}"),
    ] {
        accept(&set(field, v));
    }
}

/// Every timestamp a program can carry reaches the executor in one form.
#[test]
fn timestamps_resolve_to_utc() {
    let utc = "2030-01-01T00:00:00.123456+00:00";
    let given = "\"2030-01-01T01:00:00.1234569+01:00\"";
    for st in [
        filtered(&format!(
            "{{and: [{{eq: [id, 1]}}, {{eq: [at, {given}]}}]}}"
        )),
        filtered(&format!(
            "{{and: [{{eq: [id, 1]}}, {{in: [at, [{given}]]}}]}}"
        )),
        format!("update: {{target: work, ids: [1], set: {{at: {given}}}}}"),
        format!("update: {{target: work, ids: [1], set: {{due_at: {given}}}}}"),
        format!("delete: {{target: slots, keys: [{{contact: c, hour: {given}}}]}}"),
        format!("insert: {{into: slots, rows: [{{contact: c, hour: {given}}}]}}"),
        format!("insert: {{into: work, rows: [{{due: {given}}}]}}"),
        format!("insert: {{into: work, rows: [{{at: {given}}}]}}"),
        format!("claim: {{from: work, limit: 1, lease: 1s, worker: w, eligible_at: {given}}}"),
        format!("read: {{name: by_campaign, version: 1, params: {{c: a, since: {given}}}}}"),
    ] {
        let r = format!("{:?}", accept(&st));
        assert!(r.contains(utc) && !r.contains("01:00:00.1"), "{st}\n{r}");
    }
    // A param too. Text that looks like a time stays as written.
    let r = format!(
        "{:?}",
        accept("insert: {into: work, rows: [{due: {param: t}, campaign: {param: t}}]}")
    );
    assert!(r.contains("2030-01-01T00:00:00+00:00"), "{r}");
    assert!(r.contains("2030-01-01T01:00:00+01:00"), "{r}");
}

// --------------------------------------------------------------- statements

#[test]
fn inserts_are_checked() {
    let rows = |n: usize| {
        format!(
            "insert: {{into: work, rows: [{}]}}",
            vec!["{}"; n].join(", ")
        )
    };
    refused(
        &[
            (&rows(0), "1 to 1000 rows"),
            (&rows(1001), "1 to 1000 rows"),
            (
                "insert: {into: work, rows: [{}], on_conflict: update}",
                "on_conflict: update is for tables",
            ),
            (
                "insert: {into: work, rows: [{}], on_conflict: merge}",
                "on_conflict: merge is for tables",
            ),
            (
                "insert: {into: work, rows: [{key: a}, {key: a}]}",
                "a key appears twice in one insert",
            ),
            (
                "insert: {into: work, rows: [{step: {field: step}}]}",
                "insert values are literals or params",
            ),
            (
                "insert: {into: work, rows: [{after: soon}]}",
                "not a duration",
            ),
            (
                "insert: {into: work, rows: [{after: -1}]}",
                "a duration can't be negative",
            ),
            (
                "insert: {into: work, rows: [{state: pending}]}",
                "state can't be set on insert",
            ),
            (
                "insert: {into: work, rows: [{due: \"2030-01-01T00:00:00Z\", after: 1s}]}",
                "give due or after, not both",
            ),
            (
                "insert: {into: work, rows: [{due: tomorrow}]}",
                "\"tomorrow\" is not an RFC 3339 time",
            ),
            (
                "insert: {into: log, rows: [{id: 1}]}",
                "id is a system column",
            ),
            (
                "insert: {into: log, rows: [{n: {field: n}}]}",
                "insert values are literals or params",
            ),
            (
                "insert: {into: slots, rows: [{contact: a}]}",
                "key field hour is required",
            ),
            (
                "insert: {into: slots, rows: [{contact: null, hour: \"2030-01-01T00:00:00Z\"}]}",
                "key field contact is required",
            ),
            (
                "insert: {into: log, rows: [{n: 1}], on_conflict: reject}",
                "a sequenced table has no conflicts",
            ),
            // One instant, written two ways, is one key.
            (
                "insert: {into: slots, rows: [{contact: a, hour: \"2030-01-01T00:00:00Z\"}, {contact: a, hour: \"2030-01-01T01:00:00+01:00\"}]}",
                "a key appears twice in one insert",
            ),
            (
                "insert: {into: slots, on_conflict: update, rows: [{contact: a, hour: \"2030-01-01T00:00:00Z\"}, {contact: b, hour: \"2030-01-01T00:00:00Z\", count: 1}]}",
                "with on_conflict: update, every row gives the same fields",
            ),
            (
                "insert: {into: slots, on_conflict: merge, rows: [{contact: a, hour: \"2030-01-01T00:00:00Z\"}, {contact: b, hour: \"2030-01-01T00:00:00Z\", count: 1}]}",
                "with on_conflict: merge, every row gives the same fields",
            ),
        ],
        resolve,
    );
    accept(&rows(1000));
    accept(
        "insert: {into: work, rows: [{key: a, priority: 2, after: 5m, body: {x: 1}, step: {param: n}}, {}]}",
    );
}

#[test]
fn claims_settles_and_renewals_are_checked() {
    let claim = |rest: &str| format!("claim: {{from: work, worker: w, {rest}}}");
    let items = |n: usize| {
        (1..=n)
            .map(|i| format!("{{id: {i}, token: t}}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    refused(
        &[
            (
                "claim: {from: log, worker: w, limit: 1, lease: 1s}",
                "log is not a queue",
            ),
            (&claim("limit: 1, lease: 0"), "a lease is longer than 0"),
            (&claim("limit: 0, lease: 1s"), "limit is 1 to 1000"),
            (&claim("limit: 1001, lease: 1s"), "limit is 1 to 1000"),
            (
                &claim("limit: 1, lease: 1s, where: {eq: [step, 1]}"),
                "a claim's where needs an access term",
            ),
            (
                &claim("limit: 1, lease: 1s, where: {exists: {in: slots, match: {contact: a}}}"),
                "a claim's where needs an access term",
            ),
            (
                &claim("limit: 1, lease: 1s, eligible_at: soon"),
                "\"soon\" is not an RFC 3339 time",
            ),
            (
                "settle: {queue: work, outcome: complete, items: [{id: 1, token: t}], after: 1s}",
                "after is for retry and release",
            ),
            (
                "settle: {queue: work, outcome: fail, items: [{id: 1, token: t}], after: 1s}",
                "after is for retry and release",
            ),
            (
                "settle: {queue: work, outcome: complete, items: []}",
                "1 to 1000 items",
            ),
            (
                &format!(
                    "settle: {{queue: work, outcome: complete, items: [{}]}}",
                    items(1001)
                ),
                "1 to 1000 items",
            ),
            (
                "settle: {queue: work, outcome: complete, items: [{id: {field: id}, token: t}]}",
                "an item id is a literal or a param",
            ),
            (
                "settle: {queue: work, outcome: complete, items: [{id: 1, token: {field: campaign}}]}",
                "a token is a literal or a param",
            ),
            // Only an update moves an item's schedule.
            (
                "settle: {queue: work, outcome: retry, items: [{id: 1, token: t}], set: {due_at: {now: {}}}}",
                "due_at is a system column",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: t}], lease: 0}",
                "a lease is longer than 0",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: t}]}",
                "a renew needs lease, set or body",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: t}, {id: 1, token: t2}], lease: 1s}",
                "duplicate item id 1",
            ),
            (
                "settle: {queue: work, outcome: complete, items: [{id: 1, token: t}, {id: 1, token: t2}]}",
                "duplicate item id 1",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: t, version: nope}], lease: 1s}",
                "\"nope\" is not a Int",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: t, params: {n: 1}}], set: {step: {param: n}}}",
                "item param \"n\" is also a program param",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: t, params: {a: 1}}, {id: 2, token: t2, params: {b: 1}}], set: {step: {param: a}}}",
                "every item must carry the same param names",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: t, params: {v: 1}}, {id: 2, token: t2, params: {v: bad}}], set: {step: {param: v}}}",
                "\"bad\" is not a Int",
            ),
            ("pause: {queue: slots}", "slots is not a queue"),
            ("resume: {queue: nope}", "no queue or table \"nope\""),
        ],
        resolve,
    );
    accept(&claim("limit: 1000, lease: 1s, where: {eq: [campaign, a]}"));
    // Excluding a few items needs no access term of its own.
    accept(&claim(
        "limit: 1, lease: 1s, where: {and: [{not: {exists: {in: slots, match: {contact: {field: campaign}}}}}]}",
    ));
    accept(&format!(
        "settle: {{queue: work, outcome: retry, after: 1s, items: [{}]}}",
        items(1000)
    ));
    accept(
        "settle: {queue: work, outcome: release, after: 1s, items: [{id: {param: n}, token: {param: s}, version: {param: n}, params: {d: \"a\"}}], set: {campaign: {param: d}}, body: [{set: /d, value: {param: d}}]}",
    );
    accept("renew: {queue: work, items: [{id: 1, token: t}], lease: 1s}");
    accept(
        "renew: {queue: work, items: [{id: 1, token: t, version: 3, params: {d: \"x\", k: 2}}, {id: 2, token: t2, params: {d: \"y\", k: 5}}], set: {campaign: {param: d}, step: {add: [{field: step}, {param: k}]}}, body: [{append: /log, value: {param: d}}]}",
    );
}

#[test]
fn d72_optional_request_id_and_symmetric_delete_are_checked() {
    let s = schema();
    let ok = |doc: &str| {
        let p: Program = from_yaml(doc).unwrap();
        let req = check::request(&p).unwrap();
        assert_eq!(req.fingerprint, None);
        check::resolve(&s, &p).unwrap();
    };
    // D72: claim, settle, and lease-only renew may omit request_id.
    ok("{statements: [{claim: {from: work, limit: 10, lease: 30s, worker: w}}]}");
    ok("{statements: [{settle: {queue: work, outcome: complete, items: [{id: 1, token: t}]}}]}");
    ok("{statements: [{renew: {queue: work, items: [{id: 1, token: t}], lease: 30s}}]}");
    ok(
        "{statements: [{claim: {from: work, limit: 1, lease: 30s, worker: w}}, {select: {from: work, where: {eq: [id, 1]}, fields: [id], limit: 1}}]}",
    );

    // Any other write without request_id is refused.
    refused(
        &[
            (
                "{statements: [{renew: {queue: work, items: [{id: 1, token: t}], lease: 30s, set: {step: 1}}}]}",
                "a program that writes needs a request_id",
            ),
            (
                "{statements: [{renew: {queue: work, items: [{id: 1, token: t}], body: [{set: /a, value: 1}]}}]}",
                "a program that writes needs a request_id",
            ),
            (
                "{statements: [{insert: {into: work, rows: [{key: a}]}}]}",
                "a program that writes needs a request_id",
            ),
            (
                "{statements: [{delete: {target: work, ids: [1]}}]}",
                "a program that writes needs a request_id",
            ),
            (
                "{statements: [{update: {target: work, ids: [1], set: {n: 1}}}]}",
                "a program that writes needs a request_id",
            ),
        ],
        |doc| check::resolve(&s, &from_yaml(doc)?),
    );

    // Symmetric delete: leased and on_limit: step.
    refused(
        &[
            (
                "delete: {target: slots, keys: [{contact: c, hour: 2030-01-01T00:00:00Z}], leased: skip}",
                "leased is for queues",
            ),
            (
                "delete: {target: work, where: {eq: [campaign, a]}, limit: 10, on_limit: step, expect: {min: 1}}",
                "a stepped delete has no expect",
            ),
        ],
        resolve,
    );
    accept(
        "delete: {target: work, where: {eq: [campaign, a]}, leased: skip, limit: 10, on_limit: step}",
    );

    // step_by: key requires on_limit: step and a keyed table.
    refused(
        &[
            (
                "update: {target: slots, where: {eq: [contact, a]}, set: {count: 1}, step_by: key}",
                "step_by: key requires on_limit: step",
            ),
            (
                "update: {target: work, where: {eq: [campaign, a]}, set: {step: 1}, on_limit: step, step_by: key}",
                "step_by: key is for keyed tables",
            ),
            (
                "delete: {target: log, where: {eq: [n, 1]}, on_limit: step, step_by: key}",
                "step_by: key is for keyed tables",
            ),
            (
                "delete: {target: slots, where: {eq: [contact, a]}, step_by: key}",
                "step_by: key requires on_limit: step",
            ),
        ],
        resolve,
    );
    accept(
        "update: {target: slots, where: {eq: [contact, a]}, set: {count: 1}, limit: 10, on_limit: step, step_by: key}",
    );
    accept(
        "delete: {target: slots, where: {eq: [contact, a]}, limit: 10, on_limit: step, step_by: key}",
    );

    // Keyed tables may declare a user field named `id`, while sequenced tables still reserve it.
    let keyed_id: Schema = from_yaml(
        "version: 1\ntables:\n  entries:\n    key: [id]\n    fields:\n      id: {type: text}\n      week: {type: text, index: true}\n      locked: {type: bool}\n",
    )
    .unwrap();
    check::schema(&keyed_id).unwrap();
    let prog = from_yaml(
        "request_id: r1\nissued_at: 2030-01-01T00:00:00Z\nstatements:\n  - insert: {into: entries, rows: [{id: e1, week: w1, locked: false}]}\n  - update: {target: entries, where: {and: [{eq: [week, w1]}, {gt: [id, e0]}]}, set: {locked: true}, limit: 2, on_limit: step, step_by: key}\n  - select: {from: entries, where: {eq: [id, e1]}, fields: [id, locked], limit: 1}\n",
    )
    .unwrap();
    check::resolve(&keyed_id, &prog).unwrap();

    let seq_id: Schema = from_yaml(
        "version: 1\ntables:\n  seq_bad:\n    sequenced: true\n    fields:\n      id: {type: text}\n",
    )
    .unwrap();
    assert!(matches!(check::schema(&seq_id), Err(Error::Invalid(_))));
}

#[test]
fn response_durability_and_typed_statement_results() {
    use fireweed_dsl::*;
    use serde_json::json;

    let read_prog: Program = from_yaml(
        "{statements: [{select: {from: work, where: {eq: [id, 1]}, fields: [id], limit: 1}}]}",
    )
    .unwrap();
    let read_resp = Response {
        request_id: None,
        status: Status::Committed,
        rejected: None,
        results: vec![json!([{"id": 1}])],
        durability: None,
        replayed: false,
    };
    assert!(!read_resp.committed_at_least(Durability::FireAndForget));
    assert!(!read_resp.committed_at_least(Durability::Tracked));
    assert!(!read_resp.committed_at_least(Durability::Durable));
    assert_eq!(
        read_resp.statement_result(&read_prog, 0).unwrap(),
        StatementResult::Rows(vec![std::collections::BTreeMap::from([(
            "id".into(),
            json!(1)
        )])])
    );

    let write_prog: Program = from_yaml(
        r#"
request_id: r1
issued_at: 2030-01-01T00:00:00Z
statements:
  - insert: {into: work, rows: [{key: a}]}
  - claim: {from: work, limit: 1, lease: 30s, worker: w}
  - renew: {queue: work, items: [{id: 1, token: t1}, {id: 2, token: t2}], lease: 30s}
  - settle: {queue: work, outcome: complete, items: [{id: 1, token: t1}]}
  - update: {target: work, ids: [1], set: {n: 1}}
  - pause: {queue: work}
"#,
    )
    .unwrap();
    let tracked = Response {
        request_id: Some("r1".into()),
        status: Status::Committed,
        rejected: None,
        results: vec![
            json!([{"id": 1, "key": "a", "status": "inserted"}]),
            json!([{"id": 1, "key": "a", "token": "t1", "attempts": 1, "priority": 0, "version": 2, "body": null, "campaign": "c"}]),
            json!([{"id": 1, "status": "ok", "version": 3}, {"id": 2, "status": "stale"}]),
            json!([{"id": 1, "status": "ok"}]),
            json!({"matched": 1}),
            json!({}),
        ],
        durability: Some(Durability::Tracked),
        replayed: false,
    };
    assert!(tracked.committed_at_least(Durability::FireAndForget));
    assert!(tracked.committed_at_least(Durability::Tracked));
    assert!(!tracked.committed_at_least(Durability::Durable));

    assert!(matches!(
        tracked.statement_result(&write_prog, 0).unwrap(),
        StatementResult::Insert(v) if v.len() == 1 && v[0].status == InsertStatus::Inserted
    ));
    assert!(matches!(
        tracked.statement_result(&write_prog, 1).unwrap(),
        StatementResult::Claim(v) if v.len() == 1 && v[0].snapshot.as_ref().unwrap().version == 2
    ));
    assert_eq!(
        tracked.statement_result(&write_prog, 2).unwrap(),
        StatementResult::LeaseItems(vec![
            LeaseItemResult {
                id: 1,
                status: LeaseStatus::Applied,
                version: Some(3),
            },
            LeaseItemResult {
                id: 2,
                status: LeaseStatus::Stale,
                version: None,
            },
        ])
    );
    assert_eq!(
        tracked.statement_result(&write_prog, 3).unwrap(),
        StatementResult::LeaseItems(vec![LeaseItemResult {
            id: 1,
            status: LeaseStatus::Applied,
            version: None,
        }])
    );
    assert_eq!(
        tracked.statement_result(&write_prog, 4).unwrap(),
        StatementResult::Affected(AffectedResult {
            matched: 1,
            met: None,
            more: None,
            last: None,
            last_key: None,
        })
    );
    assert_eq!(
        tracked.statement_result(&write_prog, 5).unwrap(),
        StatementResult::Empty
    );

    // Replayed claim with deleted item decodes snapshot: None; fresh claim refuses missing snapshot.
    let mut replay_deleted = tracked.clone();
    replay_deleted.replayed = true;
    replay_deleted.results[1] = json!([{"id": 1, "token": "t1"}]);
    assert_eq!(
        replay_deleted.statement_result(&write_prog, 1).unwrap(),
        StatementResult::Claim(vec![ClaimItem {
            id: 1,
            token: "t1".into(),
            snapshot: None,
        }])
    );
    let mut fresh_deleted = replay_deleted.clone();
    fresh_deleted.replayed = false;
    assert!(fresh_deleted.statement_result(&write_prog, 1).is_err());

    // Rejected response refuses committed_at_least and statement_result.
    let rejected = Response {
        request_id: Some("r1".into()),
        status: Status::Rejected,
        rejected: Some(Rejection {
            statement: 0,
            reason: RejectReason::KeyConflict,
        }),
        results: vec![],
        durability: Some(Durability::Durable),
        replayed: false,
    };
    assert!(!rejected.committed_at_least(Durability::FireAndForget));
    assert!(rejected.statement_result(&write_prog, 0).is_err());
}

#[test]
fn null_ids_and_tokens_are_refused() {
    refused(
        &[
            (
                "renew: {queue: work, items: [{id: null, token: t}], lease: 1s}",
                "an item id is a literal or a param",
            ),
            (
                "renew: {queue: work, items: [{id: 1, token: null}], lease: 1s}",
                "a token is a literal or a param",
            ),
            (
                "delete: {target: work, ids: [null]}",
                "ids are literals or params",
            ),
            (
                "delete: {target: work, keys: [null]}",
                "queue keys are strings",
            ),
        ],
        resolve,
    );
}

#[test]
fn updates_deletes_and_asserts_are_checked() {
    let set = |set: &str| format!("update: {{target: work, ids: [1], set: {{{set}}}}}");
    refused(
        &[
            (
                "update: {target: log, ids: [1], set: {n: 1}}",
                "rows of a sequenced table are never updated",
            ),
            (
                "update: {target: slots, ids: [1], set: {count: 1}, leased: break}",
                "leased is for queues",
            ),
            (
                "update: {target: work, ids: [1]}",
                "an update sets or patches at least one field",
            ),
            (
                "update: {target: work, ids: [1], set: {step: 1}, on_limit: step, expect: {min: 1}}",
                "a stepped update has no expect",
            ),
            (
                "update: {target: slots, ids: [1], body: [{remove: /a}]}",
                "slots is not a queue",
            ),
            (
                "update: {target: work, ids: [1], body: [{remove: a}]}",
                "path \"a\" starts with /",
            ),
            (&set("version: 1"), "version is a system column"),
            (
                &set("state: {field: campaign}"),
                "state is set to a literal",
            ),
            (
                &set("state: leased"),
                "state is set to pending, complete or failed",
            ),
            // A preserved lease keeps its schedule.
            (
                "update: {target: work, ids: [1], set: {due_at: {now: {}}}, leased: preserve}",
                "due_at is a system column",
            ),
            (
                &set("step: {add: [{field: step}]}"),
                "expected two operands",
            ),
            (&set("step: {add: 1}"), "expected two operands"),
            (&set("campaign: {add: [a, b]}"), "add needs a number"),
            (
                &set("at: {sub: [{field: at}, {field: at}]}"),
                "sub needs a number",
            ),
            (
                &set("step: {set_add: [a]}"),
                "set_add needs a text_set field",
            ),
            (
                &set("step: {set_remove: [a]}"),
                "set_remove needs a text_set field",
            ),
            (
                "update: {target: work, ids: [1], set: {step: 1}, limit: 0}",
                "limit is 1 to 10000",
            ),
            (
                "update: {target: work, ids: [1], set: {step: 1}, limit: 10001}",
                "limit is 1 to 10000",
            ),
            (
                "delete: {target: work, ids: [1], limit: 10001}",
                "limit is 1 to 10000",
            ),
            (
                "delete: {target: work}",
                "select rows with where, ids or keys",
            ),
            (
                "delete: {target: work, where: {eq: [step, 1]}}",
                "where needs a condition on an indexed column",
            ),
            (
                "delete: {target: work, ids: [{field: id}]}",
                "ids are literals or params",
            ),
            (
                "delete: {target: work, keys: [{field: key}]}",
                "queue keys are strings",
            ),
            (
                "delete: {target: slots, keys: [a]}",
                "a table key is an object of key fields",
            ),
            (
                "delete: {target: slots, keys: [{contact: a}]}",
                "a table key names every key field",
            ),
            (
                "delete: {target: slots, keys: [{contact: a, note: b}]}",
                "key field hour missing",
            ),
            (
                "assert: {target: work, ids: [1], expect: {}}",
                "expect needs min or max",
            ),
        ],
        resolve,
    );
    for st in [
        "update: {target: work, ids: [1], set: {step: {add: [{field: step}, 1]}, score: {sub: [{field: score}, 0.5]}}, limit: 10000}",
        "update: {target: work, ids: [1], set: {campaign: {coalesce: [{field: campaign}, a]}, tags: {set_add: [a]}}}",
        "update: {target: work, keys: [a], set: {tags: {set_remove: [a]}, state: pending, due_at: {now: 5m}, priority: 1}, leased: break}",
        "update: {target: work, ids: [1], body: [{set: /a, value: 1}, {remove: /b}, {append: /c, value: 1, keep_last: 3}, {replace: {value: {}}}]}",
        // An id or key bounds the rows, so where needs no access term.
        "delete: {target: work, ids: [1], where: {eq: [step, 1]}}",
        "assert: {target: slots, where: {eq: [contact, a]}, expect: {max: 0}}",
    ] {
        accept(st);
    }
}

#[test]
fn update_column_patches_are_checked() {
    let s: Schema = from_yaml(
        r#"
version: 1
queues:
  work:
    fields:
      step: {type: int}
      meta: {type: json}
tables:
  profiles:
    key: [user_id]
    fields:
      user_id: {type: text}
      label:   {type: text}
      prefs:   {type: json}
      extra:   {type: json}
  log:
    sequenced: true
    fields:
      payload: {type: json}
"#,
    )
    .unwrap();
    check::schema(&s).unwrap();
    let check_stmt = |stmt: &str| {
        let p: Program = from_yaml(&format!(
            "request_id: r\nissued_at: 2030-01-01T00:00:00Z\nstatements:\n  - {stmt}\n"
        ))?;
        check::resolve(&s, &p)
    };

    // Valid table and queue column patches.
    for st in [
        "update: {target: profiles, keys: [{user_id: u1}], patches: {prefs: [{set: /theme, value: dark}, {set: /notify/email, value: false}, {append: /tags, value: v2, keep_last: 2}, {remove: /legacy}, {replace: {value: {theme: light}}}]}}",
        "update: {target: profiles, keys: [{user_id: u1}], set: {label: hi}, patches: {prefs: [{set: /a, value: 1}], extra: [{set: /b, value: 2}]}}",
        "update: {target: work, ids: [1], patches: {meta: [{set: /k, value: 1}]}}",
        "update: {target: work, ids: [1], patches: {body: [{set: /k, value: 1}]}}",
        "update: {target: work, ids: [1], body: [{set: /a, value: 1}], patches: {meta: [{set: /k, value: 2}]}}",
    ] {
        check_stmt(st).unwrap_or_else(|e| panic!("{e}\n{st}"));
    }

    // Invalid column patches.
    refused(
        &[
            (
                "update: {target: profiles, keys: [{user_id: u1}], patches: {label: [{set: /a, value: 1}]}}",
                "label is not a json field",
            ),
            (
                "update: {target: profiles, keys: [{user_id: u1}], patches: {user_id: [{set: /a, value: 1}]}}",
                "user_id is not a json field",
            ),
            (
                "update: {target: profiles, keys: [{user_id: u1}], patches: {version: [{set: /a, value: 1}]}}",
                "version is a system column",
            ),
            (
                "update: {target: profiles, keys: [{user_id: u1}], patches: {nope: [{set: /a, value: 1}]}}",
                "profiles has no field \"nope\"",
            ),
            (
                "update: {target: profiles, keys: [{user_id: u1}], set: {prefs: {value: {}}}, patches: {prefs: [{set: /a, value: 1}]}}",
                "prefs cannot be both set and patched",
            ),
            (
                "update: {target: work, ids: [1], body: [{set: /a, value: 1}], patches: {body: [{set: /b, value: 2}]}}",
                "body cannot be patched in both body and patches",
            ),
            (
                "update: {target: profiles, keys: [{user_id: u1}], patches: {prefs: []}}",
                "patch list cannot be empty",
            ),
            (
                "update: {target: log, ids: [1], patches: {payload: [{set: /a, value: 1}]}}",
                "rows of a sequenced table are never updated",
            ),
            (
                "update: {target: profiles, keys: [{user_id: u1}], patches: {prefs: [{remove: a}]}}",
                "path \"a\" starts with /",
            ),
            (
                "update: {target: profiles, keys: [{user_id: u1}], patches: {prefs: [{set: /a, value: {path: /x, type: json}}]}}",
                "paths read a queue item's body",
            ),
        ],
        check_stmt,
    );
}

#[test]
fn selects_and_reads_are_checked() {
    let agg = |a: &str| {
        format!("select: {{from: work, where: {{eq: [id, 1]}}, aggregate: {{a: {a}}}, limit: 1}}")
    };
    let select = |rest: &str| format!("select: {{from: work, where: {{eq: [id, 1]}}, {rest}}}");
    let read = |name: &str, v: u32, params: &str| {
        format!("read: {{name: {name}, version: {v}, params: {{{params}}}}}")
    };
    let since = "since: \"2030-01-01T00:00:00Z\"";
    refused(
        &[
            (&select("limit: 1"), "select has fields or aggregate"),
            (
                &select("fields: [id], aggregate: {n: count}, limit: 1"),
                "select has fields or aggregate",
            ),
            (
                &select("fields: [id], group_by: [id], limit: 1"),
                "group_by goes with aggregate",
            ),
            (
                &select("aggregate: {N: count}, limit: 1"),
                "aggregate name \"N\"",
            ),
            (
                &select("fields: [id], order_by: [{field: due_at}], limit: 1"),
                "order_by due_at is not in the output",
            ),
            (&select("fields: [id], limit: 0"), "limit is 1 to 10000"),
            (&select("fields: [id], limit: 10001"), "limit is 1 to 10000"),
            (&agg("total"), "aggregate \"total\""),
            (&agg("{sum: step, max: step}"), "aggregate {"),
            (&agg("{median: step}"), "aggregate median"),
            (&agg("{sum: campaign}"), "sum needs a number or time"),
            (&agg("{sum: at}"), "sum needs a number"),
            (&agg("{avg: at}"), "avg needs a number"),
            (&agg("{percentile: step}"), "expected two operands"),
            (&agg("{percentile: [step, 1.5]}"), "percentile is 0 to 1"),
            (&read("nope", 1, ""), "no read nope version 1"),
            (&read("by_campaign", 2, ""), "no read by_campaign version 2"),
            (
                &read("by_campaign", 1, &format!("c: a, {since}, x: 1")),
                "read by_campaign: no param x",
            ),
            (
                &read("by_campaign", 1, since),
                "read by_campaign: param c missing",
            ),
            (
                &read("by_campaign", 1, &format!("c: 1, {since}")),
                "1 is not a Text",
            ),
            (
                &read("by_campaign", 1, "c: a, since: yesterday"),
                "\"yesterday\" is not an RFC 3339 time",
            ),
        ],
        resolve,
    );
    for a in [
        "count",
        "{min: at}",
        "{max: step}",
        "{avg: score}",
        "{percentile: [step, 0.95]}",
    ] {
        accept(&agg(a));
    }
    accept(&select(
        "fields: [id, due_at], order_by: [{field: due_at, desc: true}], limit: 10000",
    ));
    accept(&read("by_campaign", 1, &format!("c: a, {since}")));
}

/// A whole json or text_set field has no order the backends share (API-008
/// §select), so sorting by one is refused on a direct select and on a stored
/// read checked at schema apply.
#[test]
fn sorting_whole_json_and_text_set_fields_is_refused() {
    let want = "cannot sort";
    let select = |rest: &str| format!("select: {{from: work, where: {{eq: [id, 1]}}, {rest}}}");
    refused(
        &[
            (
                &select("fields: [meta], order_by: [{field: meta}], limit: 1"),
                want,
            ),
            (
                &select("fields: [tags], order_by: [{field: tags}], limit: 1"),
                want,
            ),
            (
                &select(
                    "aggregate: {n: count}, group_by: [meta], order_by: [{field: meta}], limit: 1",
                ),
                want,
            ),
        ],
        resolve,
    );
    let bad_read = "{name: r, version: 1, select: {from: q, where: {eq: [id, 1]}, \
                      fields: [meta], order_by: [{field: meta}], limit: 1}}";
    refused(
        &[(
            &format!(
                "{{version: 1, queues: {{q: {{fields: {{meta: {{type: json}}}}}}}}, \
                     reads: [{bad_read}]}}"
            ),
            "read r: invalid: order_by meta cannot sort",
        )],
        |doc| check::schema(&from_yaml(doc)?),
    );
}

/// A select needs an access term, or an aggregate one index can answer
/// (API-008 §Index rule).
#[test]
fn selects_are_bounded_by_an_index() {
    let want = "where needs a condition on an indexed column, or the aggregate must read only";
    let on = |from: &str, rest: &str| format!("select: {{from: {from}, {rest}, limit: 1}}");
    for (from, rest) in [
        ("work", "fields: [id]"),
        ("work", "where: {ge: [id, 0]}, fields: [id]"),
        (
            "work",
            "where: {eq: [campaign, {field: campaign}]}, fields: [id]",
        ),
        (
            "work",
            "where: {or: [{eq: [id, 1]}, {eq: [id, 2]}]}, fields: [id]",
        ),
        ("work", "where: {not: {eq: [id, 1]}}, fields: [id]"),
        ("work", "aggregate: {n: {sum: step}}"),
        ("work", "aggregate: {n: count}, group_by: [campaign, state]"),
        (
            "work",
            "where: {eq: [{path: /a, type: int}, 1]}, aggregate: {n: count}",
        ),
        (
            "work",
            "where: {not: {exists: {in: slots, match: {contact: a}}}}, aggregate: {n: count}",
        ),
        ("work", "aggregate: {n: {percentile: [score, 0.5]}}"),
        // Every read of an expiring table also tests expires_at.
        ("seen", "aggregate: {n: count}"),
        // Only a table key's first field leads an index.
        (
            "slots",
            "where: {eq: [hour, \"2030-01-01T00:00:00Z\"]}, fields: [id]",
        ),
    ] {
        refused(&[(&on(from, rest), want)], resolve);
    }
    for (from, rest) in [
        ("work", "where: {eq: [1, {field: id}]}, fields: [id]"),
        ("work", "where: {eq: [key, a]}, fields: [id]"),
        (
            "work",
            "where: {and: [{eq: [step, 1]}, {and: [{eq: [campaign, a]}]}]}, fields: [id]",
        ),
        ("work", "aggregate: {n: count}"),
        ("work", "aggregate: {n: count}, group_by: [state]"),
        ("work", "aggregate: {n: count}, group_by: [campaign]"),
        ("slots", "where: {eq: [contact, a]}, fields: [id]"),
        ("slots", "aggregate: {n: count}, group_by: [contact, hour]"),
        ("work", "where: {ge: [id, 5]}, aggregate: {n: count}"),
        (
            "work",
            "where: {or: [{in: [state, [pending, leased]]}, {is_null: due_at}]}, aggregate: {n: count}",
        ),
        ("log", "aggregate: {top: {max: n}}"),
    ] {
        accept(&on(from, rest));
    }
}

// ---------------------------------------------------------------- documents

#[test]
fn yaml_and_json_read_the_same() {
    let yaml = r#"
request_id: r
issued_at: 2030-01-01T00:00:00Z
params: {n: 1}
statements:
  - claim:
      from: work
      limit: 10
      lease: 30s
      worker: w
      where: {eq: [campaign, a]}
  - update: {target: work, ids: [{param: n}], set: {step: null}, body: [{append: /a, value: {x: 1.5}}]}
"#;
    let json = json!({
        "request_id": "r",
        "issued_at": "2030-01-01T00:00:00Z",
        "params": {"n": 1},
        "statements": [
            {"claim": {"from": "work", "limit": 10, "lease": 30_000, "worker": "w",
                       "where": {"eq": ["campaign", "a"]}}},
            {"update": {"target": "work", "ids": [{"param": "n"}], "set": {"step": null},
                        "body": [{"append": "/a", "value": {"x": 1.5}}]}},
        ],
    });
    let from_text: Program = from_yaml(yaml).unwrap();
    assert_eq!(from_text, from_yaml(&json.to_string()).unwrap());
    assert_eq!(from_text, serde_json::from_value(json).unwrap());
    // What is written out reads back, with the same fingerprint.
    let again: Program = from_yaml(&serde_json::to_string(&from_text).unwrap()).unwrap();
    assert_eq!(
        check::request(&from_text).unwrap(),
        check::request(&again).unwrap()
    );
    let s = schema();
    let written: Value = serde_json::to_value(&s).unwrap();
    assert_eq!(s, from_yaml(&written.to_string()).unwrap());
}

#[test]
fn malformed_documents_are_refused() {
    let one = |st: &str| format!("{{statements: [{st}]}}");
    refused(
        &[
            ("{statements: [", ""),
            ("{}", "missing field `statements`"),
            ("{statements: [], extra: 1}", "unknown field `extra`"),
            (&one("{vacuum: {}}"), "unknown variant `vacuum`"),
            (&one("{pause: {queue: a}, resume: {queue: a}}"), ""),
            (&one("{pause: {queue: a, x: 1}}"), "unknown field `x`"),
            (
                &one("{claim: {from: a, limit: 1, lease: 1s}}"),
                "missing field `worker`",
            ),
            (
                &one("{claim: {from: a, limit: -1, lease: 1s, worker: w}}"),
                "invalid value",
            ),
            (
                &one("{claim: {from: a, limit: 1, lease: 1w, worker: w}}"),
                "not a duration: \"1w\"",
            ),
            (
                &one("{claim: {from: a, limit: 1, lease: \"30\", worker: w}}"),
                "not a duration: \"30\"",
            ),
            (
                &one("{claim: {from: a, limit: 1, lease: -1, worker: w}}"),
                "can't be negative",
            ),
            (
                &one("{claim: {from: a, limit: 1, lease: 9223372036854775807d, worker: w}}"),
                "not a duration",
            ),
            (
                &one("{delete: {target: a, where: {like: [a, b]}}}"),
                "unknown variant `like`",
            ),
        ],
        from_yaml::<Program>,
    );
    refused(
        &[
            (
                "{version: 1, queues: {q: {max_attempts: 0}}}",
                "max_attempts is a positive integer",
            ),
            (
                "{version: 1, queues: {q: {max_attempts: some}}}",
                "max_attempts is a positive integer",
            ),
            (
                "{version: 1, queues: {q: {fields: {a: {type: date}}}}}",
                "unknown variant `date`",
            ),
        ],
        from_yaml::<Schema>,
    );
}
