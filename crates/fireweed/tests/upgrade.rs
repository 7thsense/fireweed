#![cfg(feature = "postgres")]

use std::path::{Path, PathBuf};
use std::process::Command;

use fireweed::{PostgresConfig, upgrade_postgres_revision};
use fireweed_dsl::{Program, Schema, from_yaml};
use tokio_postgres::NoTls;

fn bin_dir() -> PathBuf {
    let home = std::env::var("HOME").expect("HOME");
    PathBuf::from(home).join(".theseus/postgresql/18.7.0/bin")
}

fn run(bin: &str, args: &[&str]) {
    let out = Command::new(bin_dir().join(bin))
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("{bin}: {e}"));
    assert!(
        out.status.success(),
        "{bin} {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let data = self.0.join("data");
        let _ = Command::new(bin_dir().join("pg_ctl"))
            .args(["-D", data.to_str().unwrap(), "-m", "immediate", "stop"])
            .output();
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn start(dir: &Path, port: u16) {
    let data = dir.join("data");
    let sock = dir.join("sock");
    std::fs::create_dir_all(&sock).unwrap();
    run(
        "initdb",
        &[
            "-D",
            data.to_str().unwrap(),
            "-U",
            "postgres",
            "-A",
            "trust",
        ],
    );
    let opts = format!(
        "-c listen_addresses= -c unix_socket_directories={} -c port={port}",
        sock.display()
    );
    run(
        "pg_ctl",
        &[
            "-D",
            data.to_str().unwrap(),
            "-o",
            &opts,
            "-l",
            dir.join("log").to_str().unwrap(),
            "-w",
            "start",
        ],
    );
}

fn local_install() -> bool {
    bin_dir().join("initdb").exists()
}

fn database_url(url: &str, dbname: &str) -> String {
    for scheme in ["postgres://", "postgresql://"] {
        if let Some(rest) = url.strip_prefix(scheme) {
            let (rest, query) = match rest.split_once('?') {
                Some((r, q)) => (r, Some(q)),
                None => (rest, None),
            };
            let authority = rest.split('/').next().unwrap();
            let mut out = format!("{scheme}{authority}/{dbname}");
            if let Some(q) = query {
                out.push('?');
                out.push_str(q);
            }
            return out;
        }
    }
    format!("{url} dbname={dbname}")
}

async fn admin(url: &str) -> tokio_postgres::Client {
    let cfg: tokio_postgres::Config = url.parse().unwrap();
    let (client, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    client
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn upgrade_postgres_revision_restores_paging_and_is_idempotent() {
    if let Ok(server) = std::env::var("FIREWEED_PG_TEST_URL") {
        let name = format!(
            "fw_upgrade_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let control = admin(&server).await;
        control
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
        let config = PostgresConfig {
            url: database_url(&server, &name),
            max_idle: None,
            max_spaces: None,
            tls: None,
        };
        let outcome = tokio::spawn(upgrade_scenario(config)).await;
        control
            .batch_execute(&format!("DROP DATABASE {name} WITH (FORCE)"))
            .await
            .unwrap();
        outcome.unwrap();
        return;
    }
    assert!(
        local_install(),
        "set FIREWEED_PG_TEST_URL or install PostgreSQL 18.7.0 under ~/.theseus"
    );
    let dir = std::env::temp_dir().join(format!("fw-upgrade-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let scratch = Scratch(dir.clone());
    let port = 20000 + (std::process::id() % 20000) as u16;
    start(&dir, port);
    let url = format!(
        "host={} port={port} user=postgres dbname=postgres",
        dir.join("sock").display()
    );
    let config = PostgresConfig {
        url,
        max_idle: None,
        max_spaces: None,
        tls: None,
    };
    upgrade_scenario(config).await;
    drop(scratch);
}

async fn upgrade_scenario(config: PostgresConfig) {
    let cfg: tokio_postgres::Config = config.url.parse().unwrap();
    let (mut c, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    let schema: Schema = from_yaml(
        "version: 1\ntables:\n  jobs:\n    key: [key]\n    fields:\n      key: {type: text}\n      rank: {type: int, index: true}\n",
    )
    .unwrap();
    fireweed_postgres::apply_schema(&mut c, "t", "s", &schema, None)
        .await
        .unwrap();
    let id: i64 = c
        .query_one(
            "SELECT id FROM fireweed.spaces WHERE tenant = 't' AND space = 's'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    c.batch_execute(&format!("DELETE FROM fws_{id}.fw_revision"))
        .await
        .unwrap();
    let page: Program = from_yaml(
        "statements:\n  - page: {from: jobs, fields: [id, rank], order_by: [{field: rank}], limit: 10}\n",
    )
    .unwrap();

    let refused = fireweed_postgres::execute(&mut c, "t", "s", &page)
        .await
        .expect_err("a space without counters must refuse to page");
    assert!(
        refused.to_string().contains("upgrade_revision"),
        "{refused}"
    );

    let first = upgrade_postgres_revision(&config, "t", "s", &schema, &[])
        .await
        .unwrap();
    assert!(first.spaces >= 1 && first.created >= 1, "{first:?}");
    let paged = fireweed_postgres::execute(&mut c, "t", "s", &page)
        .await
        .unwrap();
    assert_eq!(paged.results[0]["revision"].as_i64(), Some(0));

    let second = upgrade_postgres_revision(&config, "t", "s", &schema, &[])
        .await
        .unwrap();
    assert_eq!(second.created, 0, "{second:?}");
    assert!(second.spaces >= 1, "{second:?}");
    drop(c);
}
