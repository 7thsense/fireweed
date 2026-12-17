use super::*;

fn unavailable(result: Result<impl std::fmt::Debug, Error>, expected: &str) {
    assert_eq!(result.unwrap_err(), Error::Unavailable(expected.into()));
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn blocked_statement_reports_fireweed_statement_limit() {
    let Fixture {
        url,
        mut c,
        sp,
        table,
        ..
    } = Fixture::new("statement-timeout").await;
    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    tx.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        .await
        .unwrap();
    let program = insert("sentinel-blocked-key");
    let (result, mut events) = record(execute(&mut c, TENANT, &sp, &program)).await;
    unavailable(
        result,
        "57014: canceling statement due to statement timeout",
    );
    assert_execute(&mut events, "error");
    assert_eq!(events, [canceled("statement_timeout", 5000)]);
    c.batch_execute("SET lock_timeout = '50ms'").await.unwrap();
    let (result, mut events) = record(execute(&mut c, TENANT, &sp, &program)).await;
    unavailable(result, "55P03: canceling statement due to lock timeout");
    assert_execute(&mut events, "error");
    assert_eq!(events, [canceled("lock_timeout", 0)]);
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn sweep_body_reports_fireweed_statement_limit() {
    let Fixture { url, mut c, sp, .. } = Fixture::new("sweep-timeout").await;
    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    tx.query_one(
        "SELECT id FROM fireweed.spaces WHERE tenant = $1 AND space = $2 FOR UPDATE",
        &[&TENANT, &sp],
    )
    .await
    .unwrap();
    let (result, events) = record(sweep(&mut c, TENANT, &sp, 10)).await;
    unavailable(
        result,
        "57014: canceling statement due to statement timeout",
    );
    assert_eq!(events, [canceled("statement_timeout", 5000)]);
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn blocked_schema_reports_the_server_timer() {
    let Fixture { url, mut c, sp, .. } = Fixture::new("schema-lock-timeout").await;
    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    tx.query_one(
        "SELECT id FROM fireweed.spaces WHERE tenant = $1 AND space = $2 FOR UPDATE",
        &[&TENANT, &sp],
    )
    .await
    .unwrap();
    let mut schema: Schema = from_yaml(SCHEMA).unwrap();
    schema.version += 1;
    let (result, events) = record(apply_schema(&mut c, TENANT, &sp, &schema, Some(1))).await;
    let reason = match result.unwrap_err() {
        Error::Unavailable(message)
            if message == "57014: canceling statement due to statement timeout" =>
        {
            "statement_timeout"
        }
        Error::Unavailable(message)
            if message == "55P03: canceling statement due to lock timeout" =>
        {
            "lock_timeout"
        }
        error => panic!("unexpected schema error: {error}"),
    };
    assert_eq!(events, [canceled(reason, 5000)]);
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn manual_cancel_reports_unknown_cause() {
    let Fixture {
        url,
        mut c,
        sp,
        table,
        ..
    } = Fixture::new("manual-cancel").await;
    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    tx.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        .await
        .unwrap();
    let probe = connect(&url).await;
    let pid: i32 = c
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let cancel = c.cancel_token();
    let cancel_blocked = async {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let blocked: bool = probe
                    .query_one("SELECT cardinality(pg_blocking_pids($1)) > 0", &[&pid])
                    .await
                    .unwrap()
                    .get(0);
                if blocked {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("insert must reach the held table lock");
        cancel.cancel_query(NoTls).await.unwrap();
    };
    let program = insert("sentinel-blocked-key");
    let ((result, mut events), ()) = tokio::join!(
        record(execute(&mut c, TENANT, &sp, &program)),
        cancel_blocked,
    );
    unavailable(result, "57014: canceling statement due to user request");
    assert_execute(&mut events, "error");
    assert_eq!(events, [canceled("cancel_cause_unknown", 0)]);
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn nowait_55p03_remains_silent() {
    let Fixture {
        url,
        mut c,
        sp,
        schema,
        table,
    } = Fixture::new("nowait").await;
    execute(&mut c, TENANT, &sp, &insert("sentinel-lock-key"))
        .await
        .unwrap();
    c.batch_execute(&format!(
        r#"
        CREATE FUNCTION {schema}.lock_nowait() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM 1 FROM {table} WHERE key = 'sentinel-lock-key' FOR UPDATE NOWAIT;
            RETURN NEW;
        END $$;
        CREATE TRIGGER lock_nowait BEFORE INSERT ON {table}
            FOR EACH ROW EXECUTE FUNCTION {schema}.lock_nowait();
        "#
    ))
    .await
    .unwrap();
    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    tx.query_one(
        &format!("SELECT id FROM {table} WHERE key = 'sentinel-lock-key' FOR UPDATE"),
        &[],
    )
    .await
    .unwrap();
    let program = insert("sentinel-blocked-key");
    let (result, mut events) = record(execute(&mut c, TENANT, &sp, &program)).await;
    unavailable(
        result,
        "55P03: could not obtain lock on row in relation \"q_work\"",
    );
    assert_execute(&mut events, "error");
    assert!(events.is_empty());
    tx.rollback().await.unwrap();
}
