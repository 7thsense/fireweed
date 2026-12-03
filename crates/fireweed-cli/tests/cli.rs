//! Runs the `fireweed` command on Turso: requests in, responses out.

use std::io::Write;
use std::process::{Command, Stdio};

use serde_json::{Value, json};

#[test]
fn runs_requests_from_stdin() {
    let dir = std::env::temp_dir().join(format!("fireweed-cli-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.yaml");
    std::fs::write(
        &config,
        format!("backend: turso\ndir: {}\n", dir.join("db").display()),
    )
    .unwrap();

    let requests = [
        json!({"id": 1, "op": "apply_schema", "space": "s",
               "schema": {"version": 1, "queues": {"work": {"fields": {}}}}}),
        json!({"id": 2, "op": "nope", "space": "s"}),
        // Another tenant's space of the same name has no schema, whether
        // this runs before or after request 1.
        json!({"id": 3, "op": "get_schema", "tenant": "other", "space": "s"}),
    ];
    let mut child = Command::new(env!("CARGO_BIN_EXE_fireweed"))
        .args(["--config", config.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    for r in &requests {
        writeln!(stdin, "{r}").unwrap();
    }
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());

    let mut got: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    got.sort_by_key(|v| v["id"].as_i64());
    assert_eq!(got[0]["ok"], json!({"version": 1, "changed": true}));
    assert!(got[1]["error"].as_str().unwrap().starts_with("bad request"));
    assert_eq!(got[2]["ok"], Value::Null, "{}", got[2]);
    let _ = std::fs::remove_dir_all(&dir);
}
