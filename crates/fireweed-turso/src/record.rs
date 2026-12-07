//! The stored form of a request record's response.
//!
//! A response carries three things a replay already knows (the request id,
//! the durability the caller asks for, and that it is a replay), and its
//! results repeat the same keys and values per item. The record keeps the
//! status, the rejection and the results, with a result that is a list of
//! like objects written column by column: an id column that counts up is
//! its first value, and a column that repeats is its runs. A record without
//! a `v` field is the earlier form, a whole response, and still reads.

use fireweed_dsl::{Durability, Rejection, Response, Status};
use serde_json::{Map, Value, json};

const VERSION: u64 = 2;

/// The text to store for `resp`, whose claim results are already compact.
pub fn encode(resp: &Response) -> String {
    let mut rec = Map::new();
    rec.insert("v".into(), json!(VERSION));
    rec.insert(
        "status".into(),
        serde_json::to_value(resp.status).expect("statuses serialize"),
    );
    if let Some(r) = &resp.rejected {
        rec.insert(
            "rejected".into(),
            serde_json::to_value(r).expect("rejections serialize"),
        );
    }
    rec.insert(
        "results".into(),
        Value::Array(resp.results.iter().map(pack).collect()),
    );
    Value::Object(rec).to_string()
}

/// The response a record holds, as a replay returns it.
pub fn decode(
    text: &str,
    request_id: Option<String>,
    durability: Option<Durability>,
) -> Result<Response, String> {
    let mut v: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    if v.get("v").and_then(Value::as_u64) != Some(VERSION) {
        let mut resp: Response = serde_json::from_value(v).map_err(|e| e.to_string())?;
        resp.durability = durability;
        return Ok(resp);
    }
    let status: Status = serde_json::from_value(v["status"].take()).map_err(|e| e.to_string())?;
    let rejected: Option<Rejection> = match v["rejected"].take() {
        Value::Null => None,
        r => Some(serde_json::from_value(r).map_err(|e| e.to_string())?),
    };
    let Value::Array(packed) = v["results"].take() else {
        return Err("results are not a list".into());
    };
    let results = packed.into_iter().map(unpack).collect::<Option<Vec<_>>>();
    Ok(Response {
        request_id,
        status,
        rejected,
        results: results.ok_or("a packed result is malformed")?,
        durability,
        replayed: false,
    })
}

fn scalar(v: &Value) -> bool {
    !matches!(v, Value::Array(_) | Value::Object(_))
}

/// One result: a list of objects with the same keys and scalar values
/// becomes columns; any other object is wrapped so it cannot be mistaken
/// for columns; anything else is kept as it is.
fn pack(res: &Value) -> Value {
    match res {
        Value::Array(rows) if rows.len() >= 2 => columns(rows).unwrap_or_else(|| res.clone()),
        Value::Object(_) => json!({"o": res}),
        _ => res.clone(),
    }
}

fn columns(rows: &[Value]) -> Option<Value> {
    let first = rows[0].as_object()?;
    let keys: Vec<&String> = first.keys().collect();
    for r in rows {
        let o = r.as_object()?;
        if o.len() != keys.len() || !o.keys().zip(&keys).all(|(a, b)| a == *b) {
            return None;
        }
        if !o.values().all(scalar) {
            return None;
        }
    }
    let cols: Vec<Value> = keys
        .iter()
        .map(|k| column(rows.iter().map(|r| &r[k.as_str()]).collect()))
        .collect();
    Some(json!({"k": keys, "n": rows.len(), "c": cols}))
}

/// `{"s": first}` for integers counting up by one, `{"r": [[value, count]..]}`
/// for a column with few runs, else `{"v": [..]}`.
fn column(vals: Vec<&Value>) -> Value {
    if let Some(first) = vals[0].as_i64()
        && vals
            .iter()
            .enumerate()
            .all(|(i, v)| v.as_i64() == first.checked_add(i as i64))
    {
        return json!({"s": first});
    }
    let mut runs: Vec<(&Value, usize)> = vec![];
    for v in &vals {
        match runs.last_mut() {
            Some((p, n)) if p == v => *n += 1,
            _ => runs.push((v, 1)),
        }
    }
    if runs.len() * 3 <= vals.len() {
        return json!({"r": runs.iter().map(|(v, n)| json!([v, n])).collect::<Vec<_>>()});
    }
    json!({"v": vals})
}

fn unpack(p: Value) -> Option<Value> {
    let Value::Object(mut o) = p else {
        return Some(p);
    };
    if let Some(v) = o.remove("o") {
        return Some(v);
    }
    let keys = o.remove("k")?;
    let n = o.remove("n")?.as_u64()? as usize;
    let Value::Array(cols) = o.remove("c")? else {
        return None;
    };
    let Value::Array(keys) = keys else {
        return None;
    };
    let cols: Vec<Vec<Value>> = cols
        .into_iter()
        .map(|c| expand(c, n))
        .collect::<Option<_>>()?;
    let mut rows = Vec::with_capacity(n);
    for i in 0..n {
        let mut m = Map::new();
        for (k, c) in keys.iter().zip(&cols) {
            m.insert(k.as_str()?.to_owned(), c.get(i)?.clone());
        }
        rows.push(Value::Object(m));
    }
    Some(Value::Array(rows))
}

fn expand(c: Value, n: usize) -> Option<Vec<Value>> {
    let Value::Object(mut c) = c else { return None };
    if let Some(s) = c.remove("s") {
        let s = s.as_i64()?;
        return Some((0..n as i64).map(|i| json!(s + i)).collect());
    }
    if let Some(Value::Array(runs)) = c.remove("r") {
        let mut out = Vec::with_capacity(n);
        for r in runs {
            let r = r.as_array()?;
            out.extend(std::iter::repeat_n(r[0].clone(), r[1].as_u64()? as usize));
        }
        return Some(out);
    }
    match c.remove("v")? {
        Value::Array(v) => Some(v),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resp(results: Vec<Value>) -> Response {
        Response {
            request_id: Some("r".into()),
            status: Status::Committed,
            rejected: None,
            results,
            durability: Some(Durability::Durable),
            replayed: false,
        }
    }

    #[test]
    fn records_round_trip() {
        let results = vec![
            json!([{"id": 5, "status": "inserted"}, {"id": 6, "status": "inserted"}]),
            json!([{"id": 9, "token": "aa"}, {"id": 4, "token": "bb"}, {"id": 7, "token": "cc"}]),
            json!([{"id": 1, "status": "ok"}, {"id": 2, "status": "ok"}, {"id": 3, "status": "stale"}]),
            json!([{"a": 1}, {"b": 2}]),
            json!([{"a": {"x": 1}}, {"a": {"x": 2}}]),
            json!([{"id": 1}]),
            json!([]),
            json!({"o": 1, "k": 2}),
            json!({"rows": [1, 2]}),
            json!(3),
            Value::Null,
        ];
        let r = resp(results);
        let text = encode(&r);
        let back = decode(&text, r.request_id.clone(), Some(Durability::Durable)).unwrap();
        assert_eq!(back, r);
    }

    #[test]
    fn the_earlier_form_still_reads() {
        let r = resp(vec![json!([{"id": 1, "status": "ok"}])]);
        let old = serde_json::to_string(&r).unwrap();
        assert_eq!(
            decode(&old, r.request_id.clone(), Some(Durability::Durable)).unwrap(),
            r
        );
    }

    #[test]
    fn a_fill_record_is_small() {
        let rows: Vec<Value> = (0..1000)
            .map(|i| json!({"id": 100 + i, "key": format!("k{i}"), "status": "inserted"}))
            .collect();
        let text = encode(&resp(vec![Value::Array(rows)]));
        assert!(text.len() < 16_000, "{}", text.len());
    }
}
