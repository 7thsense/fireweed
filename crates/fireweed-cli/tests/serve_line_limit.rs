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
