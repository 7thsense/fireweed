use super::*;

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn request_claim_and_deferred_trigger_attribute_load_and_commit() {
    let Fixture {
        mut c,
        sp,
        schema,
        table,
        ..
    } = Fixture::new("retry-phases").await;
    c.batch_execute(&format!(
        r#"
        CREATE SEQUENCE {schema}.claim_attempt;
        CREATE FUNCTION {schema}.fail_claim() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('{schema}.claim_attempt') = 1 THEN
                RAISE EXCEPTION 'sentinel-load-error' USING ERRCODE = '40001';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER fail_claim BEFORE INSERT ON {schema}.fw_requests
            FOR EACH ROW EXECUTE FUNCTION {schema}.fail_claim();
        CREATE SEQUENCE {schema}.commit_attempt;
        CREATE FUNCTION {schema}.fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('{schema}.commit_attempt') = 1 THEN
                RAISE EXCEPTION 'sentinel-commit-error' USING ERRCODE = '40P01';
            END IF;
            RETURN NEW;
        END $$;
        CREATE CONSTRAINT TRIGGER fail_commit AFTER INSERT ON {table}
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {schema}.fail_commit();
        "#
    ))
    .await
    .unwrap();
    let program = insert("sentinel-key");
    let (result, mut events) = record(execute(&mut c, TENANT, &sp, &program)).await;
    assert_eq!(result.unwrap().status, Status::Committed);
    assert_execute(&mut events, "committed");
    assert_eq!(
        events,
        [
            retry("execute", "load", "40001", 2),
            retry("execute", "commit", "40P01", 3),
        ]
    );
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn batch_recovers_savepoints_and_discards_item_retries_on_failed_commit() {
    let Fixture {
        mut c,
        sp,
        schema,
        table,
        ..
    } = Fixture::new("batch-retry-commit").await;
    c.batch_execute(&format!(
        r#"
        CREATE SEQUENCE {schema}.item_attempt;
        CREATE SEQUENCE {schema}.commit_attempt;
        CREATE FUNCTION {schema}.fail_item() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.key = 'sentinel-exhaust' OR
               (NEW.key = 'sentinel-retry' AND nextval('{schema}.item_attempt') <= 2) THEN
                RAISE EXCEPTION 'sentinel-item-error' USING ERRCODE = '40P01';
            END IF;
            RETURN NEW;
        END $$;
        CREATE FUNCTION {schema}.fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.key = 'sentinel-commit' AND nextval('{schema}.commit_attempt') = 1 THEN
                RAISE EXCEPTION 'sentinel-commit-error' USING ERRCODE = '40001';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER fail_item BEFORE INSERT ON {table}
            FOR EACH ROW EXECUTE FUNCTION {schema}.fail_item();
        CREATE CONSTRAINT TRIGGER fail_commit AFTER INSERT ON {table}
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {schema}.fail_commit();
        "#
    ))
    .await
    .unwrap();
    let programs = [
        insert("sentinel-retry"),
        insert("sentinel-commit"),
        insert("sentinel-exhaust"),
    ];
    let (result, mut events) = record(execute_batch(&mut c, TENANT, &sp, &programs)).await;
    let items = result.unwrap();
    assert_eq!(items[0].as_ref().unwrap().status, Status::Committed);
    assert_eq!(items[1].as_ref().unwrap().status, Status::Committed);
    assert_eq!(items[2], Err(Error::Contention));
    let keys: Vec<String> = c
        .query(&format!("SELECT key FROM {table} ORDER BY key"), &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(keys, ["sentinel-commit", "sentinel-retry"]);
    assert_batch(&mut events, "ok", 3, 1);
    assert_eq!(
        events,
        [
            retry("execute_batch", "commit", "40001", 2),
            retry("execute_batch", "program", "40P01", 3),
            retry("execute_batch", "program", "40P01", 3),
            retry("execute_batch", "program", "40P01", 4),
            retry("execute_batch", "program", "40P01", 5),
        ]
    );
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn batch_savepoint_cleanup_error_aborts_whole_batch() {
    let Fixture {
        url,
        mut c,
        sp,
        schema,
        table,
    } = Fixture::new("batch-cleanup").await;
    c.batch_execute(&format!(
        r#"
        CREATE FUNCTION {schema}.end_session() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            CASE NEW.key
                WHEN 'sentinel-retry' THEN
                    RAISE EXCEPTION 'sentinel-item-error' USING ERRCODE = '40001';
                WHEN 'sentinel-disconnect' THEN
                    PERFORM pg_terminate_backend(pg_backend_pid());
                    RETURN NEW;
                ELSE
                    RETURN NEW;
            END CASE;
        END $$;
        CREATE TRIGGER end_session BEFORE INSERT ON {table}
            FOR EACH ROW EXECUTE FUNCTION {schema}.end_session();
        "#
    ))
    .await
    .unwrap();
    let programs = [
        insert("sentinel-rolled-back"),
        insert("sentinel-retry"),
        insert("sentinel-disconnect"),
    ];
    let (result, mut events) = record(execute_batch(&mut c, TENANT, &sp, &programs)).await;
    assert_eq!(result, Err(Error::Unavailable("connection closed".into())));
    assert_batch(&mut events, "error", 3, 0);
    assert!(events.is_empty());
    let probe = connect(&url).await;
    let rows: i64 = probe
        .query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(rows, 0);
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn catalog_lookup_retries_the_whole_batch_and_schema_trigger_has_unknown_cause() {
    // The fixtures replace catalog objects, so keep them away from the
    // catalog used by other tests and run the assertions after dropping it.
    let url = Pg::require().url;
    let admin = connect(&url).await;
    let db = space("telemetry-catalog");
    admin
        .batch_execute(&format!("CREATE DATABASE \"{db}\""))
        .await
        .unwrap();
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    let (mut c, conn) = config.dbname(&db).connect(NoTls).await.unwrap();
    let conn = tokio::spawn(conn);
    let schema: Schema = from_yaml(SCHEMA).unwrap();
    apply_schema(&mut c, TENANT, "first", &schema, None)
        .await
        .unwrap();
    // A trigger can raise 55P03 during a schema write even with a Fireweed
    // lock timeout configured. Use timeout-shaped text to guard against matching it.
    c.batch_execute(
        "CREATE FUNCTION fireweed.fail_schema() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           RAISE EXCEPTION 'canceling statement due to lock timeout' USING ERRCODE = '55P03';
         END $$;
         CREATE TRIGGER fail_schema BEFORE INSERT ON fireweed.spaces
           FOR EACH ROW EXECUTE FUNCTION fireweed.fail_schema();",
    )
    .await
    .unwrap();
    let (schema_result, schema_events) =
        record(apply_schema(&mut c, TENANT, "second", &schema, None)).await;

    c.batch_execute(
        "ALTER TABLE fireweed.spaces RENAME TO source_spaces;
         CREATE SEQUENCE fireweed.load_attempt;
         CREATE FUNCTION fireweed.fail_lookup(doc jsonb) RETURNS jsonb LANGUAGE plpgsql AS $$
         BEGIN
           IF nextval('fireweed.load_attempt') = 1 THEN
             RAISE EXCEPTION 'sentinel-load-error' USING ERRCODE = '40001';
           END IF;
           RETURN doc;
         END $$;
         CREATE VIEW fireweed.spaces AS SELECT id, tenant, space,
           fireweed.fail_lookup(schema_doc) AS schema_doc FROM fireweed.source_spaces;",
    )
    .await
    .unwrap();
    // Unrecorded reads reuse the loaded schema and skip open_space.
    let programs = [from_yaml(
        "statements:\n  - select: {from: work, where: {eq: [key, sentinel-key]}, fields: [key], limit: 1}\n"
    ).unwrap()];
    let (batch, mut events) = record(execute_batch(&mut c, TENANT, "first", &programs)).await;

    drop(c);
    conn.await.unwrap().unwrap();
    admin
        .batch_execute(&format!("DROP DATABASE \"{db}\""))
        .await
        .unwrap();
    assert_eq!(
        schema_result,
        Err(Error::Unavailable(
            "55P03: canceling statement due to lock timeout".into()
        ))
    );
    assert_eq!(schema_events, [canceled("cancel_cause_unknown", 0)]);
    assert_eq!(
        batch.unwrap()[0].as_ref().unwrap().status,
        Status::Committed
    );
    assert_batch(&mut events, "ok", 1, 0);
    assert_eq!(events, [retry("execute_batch", "load", "40001", 2)]);
}
