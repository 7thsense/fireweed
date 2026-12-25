use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

struct Cli {
    child: Child,
    dir: PathBuf,
}

impl Drop for Cli {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Cli {
    fn start() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "fireweed-cli-line-limit-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let config = dir.join("config.yaml");
        std::fs::write(
            &config,
            format!("backend: turso\ndir: {}\n", dir.join("db").display()),
        )
        .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_fireweed"))
            .args(["--config", config.to_str().unwrap()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self { child, dir }
    }

    fn stdin(&mut self) -> ChildStdin {
        self.child.stdin.take().unwrap()
    }

    fn exit_within(&mut self, limit: Duration) -> Option<ExitStatus> {
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return Some(status);
            }
            if start.elapsed() > limit {
                return None;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

fn read_all(mut from: impl Read + Send + 'static) -> JoinHandle<String> {
    thread::spawn(move || {
        let mut text = String::new();
        from.read_to_string(&mut text).unwrap();
        text
    })
}

fn responses(stdout: &str) -> Vec<Value> {
    stdout
        .lines()
        .map(|l| serde_json::from_str(l).expect("a whole JSON response"))
        .collect()
}

#[test]
fn a_slow_reader_gets_every_earlier_response_before_an_oversized_line_fails_the_run() {
    const REQUESTS: usize = 4;
    let ids: BTreeSet<String> = (0..REQUESTS)
        .map(|i| format!("{i}-{}", "i".repeat(1024 * 1024)))
        .collect();
    let mut input = Vec::new();
    for (i, id) in ids.iter().enumerate() {
        let request = json!({"id": id, "op": "apply_schema", "space": format!("s{i}"),
                             "schema": {"version": 1}});
        writeln!(input, "{request}").unwrap();
    }
    input.resize(input.len() + MAX_LINE_BYTES + 1, b'q');

    let mut cli = Cli::start();
    let mut stdin = cli.stdin();
    let stderr = read_all(cli.child.stderr.take().unwrap());
    stdin.write_all(&input).unwrap();
    drop(stdin);
    let exited_with_stdout_full = cli.exit_within(Duration::from_secs(10));
    let stdout = read_all(cli.child.stdout.take().unwrap()).join().unwrap();
    assert!(
        exited_with_stdout_full.is_none(),
        "the command exited with responses still unread"
    );
    let status = cli.child.wait().unwrap();
    let stderr = stderr.join().unwrap();

    assert_eq!(status.code(), Some(1), "stderr: {stderr}");
    assert!(stderr.contains("exceeds"), "stderr: {stderr}");
    let responses = responses(&stdout);
    assert_eq!(responses.len(), REQUESTS);
    let answered: BTreeSet<String> = responses
        .iter()
        .map(|v| {
            assert_eq!(v["ok"]["version"], 1, "error: {}", v["error"]);
            v["id"].as_str().unwrap().to_owned()
        })
        .collect();
    assert!(answered == ids, "every request is answered once");
}

fn request_line_of(bytes: usize) -> Vec<u8> {
    let mut line = br#"{"id": 1, "op": "get_schema", "space": "s"}"#.to_vec();
    line.resize(bytes, b' ');
    line
}

fn run(parts: &[&[u8]]) -> (Option<i32>, String, String) {
    let mut cli = Cli::start();
    let mut stdin = cli.stdin();
    let stdout = read_all(cli.child.stdout.take().unwrap());
    let stderr = read_all(cli.child.stderr.take().unwrap());
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            cli.exit_within(Duration::from_secs(2));
        }
        if stdin.write_all(part).is_err() {
            break;
        }
    }
    drop(stdin);
    let status = cli.child.wait().unwrap();
    (
        status.code(),
        stdout.join().unwrap(),
        stderr.join().unwrap(),
    )
}

fn assert_answered(parts: &[&[u8]]) {
    let (code, stdout, stderr) = run(parts);
    assert_eq!(code, Some(0), "stderr: {stderr}");
    let responses = responses(&stdout);
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0]["id"], 1);
    assert!(responses[0].get("ok").is_some(), "{}", responses[0]);
}

fn assert_refused_as_too_long(parts: &[&[u8]]) {
    let (code, stdout, stderr) = run(parts);
    assert_eq!(code, Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("exceeds the 16777216 byte limit"),
        "{stderr}"
    );
    assert_eq!(stdout, "");
}

#[test]
fn a_line_at_the_limit_is_answered() {
    assert_answered(&[&request_line_of(MAX_LINE_BYTES), b"\n"]);
}

#[test]
fn a_line_above_the_limit_is_refused() {
    let mut line = request_line_of(MAX_LINE_BYTES + 1);
    line.extend_from_slice(b"\n{\"id\": 2, \"op\": \"get_schema\", \"space\": \"s\"}\n");
    assert_refused_as_too_long(&[&line]);
}

#[test]
fn the_ending_of_a_crlf_line_does_not_count_against_the_limit() {
    let mut line = request_line_of(MAX_LINE_BYTES);
    line.extend_from_slice(b"\r\n");
    assert_answered(&[&line]);
}

#[test]
fn a_crlf_ending_that_arrives_in_two_writes_does_not_count_against_the_limit() {
    let mut line = request_line_of(MAX_LINE_BYTES);
    line.push(b'\r');
    assert_answered(&[&line, b"\n"]);
}

#[test]
fn an_unterminated_final_line_at_the_limit_is_answered() {
    assert_answered(&[&request_line_of(MAX_LINE_BYTES)]);
}

#[test]
fn an_unterminated_final_line_above_the_limit_is_refused() {
    assert_refused_as_too_long(&[&request_line_of(MAX_LINE_BYTES + 1)]);
}

#[test]
fn a_carriage_return_without_a_newline_counts_against_the_limit() {
    let mut line = request_line_of(MAX_LINE_BYTES);
    line.push(b'\r');
    assert_refused_as_too_long(&[&line]);
}

#[test]
fn an_oversized_line_is_refused_while_its_sender_keeps_the_input_open() {
    let mut cli = Cli::start();
    let mut stdin = cli.stdin();
    let stderr = read_all(cli.child.stderr.take().unwrap());
    let _ = stdin.write_all(&request_line_of(MAX_LINE_BYTES + 1));
    let status = cli.exit_within(Duration::from_secs(120));
    drop(stdin);
    let status = status.expect("the command waits for the rest of an oversized line");
    assert_eq!(status.code(), Some(1));
    let stderr = stderr.join().unwrap();
    assert!(stderr.contains("exceeds"), "stderr: {stderr}");
}

#[test]
fn a_line_that_is_not_utf8_fails_the_run() {
    let (code, stdout, stderr) = run(&[b"valid prefix \xff\xfe suffix\n"]);
    assert_eq!(code, Some(1), "stderr: {stderr}");
    assert!(stderr.contains("utf-8"), "stderr: {stderr}");
    assert_eq!(stdout, "");
}
