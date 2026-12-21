//! End-to-end checks of the command's stdin handling: earlier lines are
//! answered, then a line over the limit fails the run instead of being read
//! whole.

use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

/// Mirrors `MAX_LINE_BYTES` in the binary; the limit is not exported.
const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Removes the scratch directory when the test ends, pass or fail.
struct TempDir(std::path::PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn serve_answers_earlier_lines_then_fails_on_an_oversized_one() {
    let dir = TempDir(std::env::temp_dir().join(format!(
        "fireweed-cli-serve-line-limit-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )));
    std::fs::create_dir_all(&dir.0).unwrap();
    let config_path = dir.0.join("config.yaml");
    std::fs::write(
        &config_path,
        format!("backend: turso\ndir: {}\n", dir.0.display()),
    )
    .unwrap();

    // Many cheap schema requests, then a line one byte past the limit, which
    // must fail the run only after every earlier request is answered. Their
    // responses overflow the stdout pipe, which is read late, so a run that
    // did not drain its writer would lose some of them.
    const REQUESTS: i64 = 3000;
    let mut input: Vec<u8> = Vec::new();
    for id in 1..=REQUESTS {
        let space = if id % 2 == 0 { "two" } else { "one" };
        input.extend_from_slice(
            format!(
                r#"{{"id": {id}, "op": "apply_schema", "space": "{space}", "schema": {{"version": 1}}}}"#
            )
            .as_bytes(),
        );
        input.push(b'\n');
    }
    input.extend_from_slice(&vec![b'q'; MAX_LINE_BYTES + 1]);
    input.push(b'\n');

    let mut child = Command::new(env!("CARGO_BIN_EXE_fireweed"))
        .args(["--config", config_path.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();

    // Feed stdin, read both pipes, and wait, all at once: the oversized line
    // ends the run before its rest is consumed, so the writer may see a broken
    // pipe, which is fine.
    let writer = thread::spawn(move || {
        let _ = stdin.write_all(&input);
        let _ = stdin.flush();
    });
    let out_reader = thread::spawn(move || {
        thread::sleep(Duration::from_secs(3));
        let mut stdout = stdout;
        let mut s = String::new();
        stdout.read_to_string(&mut s).unwrap();
        s
    });
    let err_reader = thread::spawn(move || {
        let mut stderr = stderr;
        let mut s = String::new();
        stderr.read_to_string(&mut s).unwrap();
        s
    });
    writer.join().unwrap();
    let out = out_reader.join().unwrap();
    let err = err_reader.join().unwrap();
    let status = child.wait().unwrap();

    assert_eq!(status.code(), Some(1));
    // Every earlier line was answered; the oversized line was not.
    let responses: Vec<serde_json::Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(responses.len() as i64, REQUESTS);
    let mut ids = std::collections::BTreeSet::new();
    for v in &responses {
        let id = v["id"].as_i64().unwrap();
        assert!((1..=REQUESTS).contains(&id), "unexpected response id {id}");
        assert!(ids.insert(id), "response id {id} answered twice");
        assert!(v.get("ok").is_some(), "response {v} carries an error");
        assert!(v.get("error").is_none(), "response {v} carries an error");
    }
    // The run failed on the oversized line, reporting where.
    assert!(err.contains("reading stdin"), "stderr: {err}");
    assert!(err.contains("exceeds"), "stderr: {err}");
}
