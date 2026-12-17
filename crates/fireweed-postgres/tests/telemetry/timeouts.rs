use super::*;

fn unavailable(result: Result<impl std::fmt::Debug, Error>, sqlstate: &str) -> String {
    let Error::Unavailable(diagnostic) = result.unwrap_err() else {
        panic!("expected PostgreSQL diagnostic for {sqlstate}");
    };
    let (code, message) = diagnostic.split_once(": ").unwrap();
    assert_eq!(code, sqlstate, "{diagnostic}");
    message.to_owned()
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn blocked_statement_and_session_lock_timeouts_have_unknown_causes() {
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
    blocked_statement_diagnostics(&mut c, &sp).await;
    tx.rollback().await.unwrap();
}

async fn blocked_statement_diagnostics(c: &mut Client, sp: &str) -> [String; 2] {
    let program = insert("sentinel-blocked-key");
    let mut messages = Vec::new();
    for (lock_timeout, sqlstate) in [("0", "57014"), ("50ms", "55P03")] {
        c.query_one(
            "SELECT set_config('lock_timeout', $1, false)",
            &[&lock_timeout],
        )
        .await
        .unwrap();
        let (result, mut events) = record(execute(c, TENANT, sp, &program)).await;
        messages.push(unavailable(result, sqlstate));
        assert_execute(&mut events, "error");
        assert_eq!(events, [canceled("cancel_cause_unknown", 0)]);
    }
    messages.try_into().unwrap()
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL and an installed non-English PostgreSQL locale"]
async fn timeouts_have_the_same_telemetry_with_translated_diagnostics() {
    let Fixture {
        url,
        mut c,
        sp,
        table,
        ..
    } = Fixture::new("localized-timeouts").await;
    let mut localized = connect(&url).await;
    let locales = localized
        .query(
            "SELECT DISTINCT collcollate FROM pg_catalog.pg_collation
             WHERE collprovider = 'c' AND collcollate ~ '^(de|es|fr|it|ja|ko|pl|pt|ru|sv|tr|uk|zh)[_.]'
             ORDER BY collcollate",
            &[],
        )
        .await
        .unwrap();
    let mut selected = None;
    for row in locales {
        let locale: String = row.get(0);
        match localized
            .query_one("SELECT set_config('lc_messages', $1, false)", &[&locale])
            .await
        {
            Ok(_) => {
                selected = Some(locale);
                break;
            }
            Err(e)
                if e.code() == Some(&tokio_postgres::error::SqlState::INVALID_PARAMETER_VALUE) =>
            {
                continue;
            }
            Err(e)
                if e.code() == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE) =>
            {
                eprintln!("skipped: PostgreSQL test role cannot set lc_messages");
                return;
            }
            Err(e) => panic!("setting lc_messages to {locale}: {e}"),
        }
    }
    let Some(locale) = selected else {
        eprintln!(
            "skipped: PostgreSQL has no usable non-English libc locale with a message catalog"
        );
        return;
    };
    c.batch_execute("SET lc_messages = 'C'").await.unwrap();

    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    tx.batch_execute(&format!("LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
        .await
        .unwrap();
    let english = blocked_statement_diagnostics(&mut c, &sp).await;
    let translated = blocked_statement_diagnostics(&mut localized, &sp).await;
    for (english, translated) in english.into_iter().zip(translated) {
        assert_ne!(
            english, translated,
            "expected a translated diagnostic in {locale}"
        );
    }
    lock_catalog_row(&tx, &sp).await;
    let english = blocked_schema_diagnostic(&mut c, &sp).await;
    let translated = blocked_schema_diagnostic(&mut localized, &sp).await;
    assert_ne!(
        english, translated,
        "expected a translated catalog lock timeout diagnostic in {locale}"
    );
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn sweep_statement_timeout_has_unknown_cause() {
    let Fixture { url, mut c, sp, .. } = Fixture::new("sweep-timeout").await;
    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    lock_catalog_row(&tx, &sp).await;
    let (result, events) = record(sweep(&mut c, TENANT, &sp, 10)).await;
    unavailable(result, "57014");
    assert_eq!(events, [canceled("cancel_cause_unknown", 0)]);
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn blocked_schema_reports_lock_timeout() {
    let Fixture { url, mut c, sp, .. } = Fixture::new("schema-lock-timeout").await;
    let mut blocker = connect(&url).await;
    let tx = blocker.transaction().await.unwrap();
    lock_catalog_row(&tx, &sp).await;
    blocked_schema_diagnostic(&mut c, &sp).await;
    tx.rollback().await.unwrap();
}

async fn lock_catalog_row(tx: &tokio_postgres::Transaction<'_>, sp: &str) {
    tx.query_one(
        "SELECT id FROM fireweed.spaces WHERE tenant = $1 AND space = $2 FOR UPDATE",
        &[&TENANT, &sp],
    )
    .await
    .unwrap();
}

async fn blocked_schema_diagnostic(c: &mut Client, sp: &str) -> String {
    let mut schema: Schema = from_yaml(SCHEMA).unwrap();
    schema.version += 1;
    let (result, events) = record(apply_schema(c, TENANT, sp, &schema, Some(1))).await;
    let message = unavailable(result, "55P03");
    eprintln!("blocked apply_schema catalog lookup observed SQLSTATE 55P03: {message}");
    assert_eq!(events, [canceled("lock_timeout", 4_000)]);
    message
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
    unavailable(result, "57014");
    assert_execute(&mut events, "error");
    assert_eq!(events, [canceled("cancel_cause_unknown", 0)]);
    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn nowait_55p03_has_unknown_cause() {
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
    unavailable(result, "55P03");
    assert_execute(&mut events, "error");
    assert_eq!(events, [canceled("cancel_cause_unknown", 0)]);
    tx.rollback().await.unwrap();
}
