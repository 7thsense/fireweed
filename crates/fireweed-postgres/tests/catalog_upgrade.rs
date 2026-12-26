use fireweed_conformance::scope::{open, options};
use fireweed_conformance::{SCHEMA, TENANT, space};
use fireweed_dsl::{Error, Executor, Opened, Program, Response, Result, Schema, Status, from_yaml};
use fireweed_postgres::{
    PgExecutor, RevisionUpgrade, apply_schema, execute, execute_batch, upgrade_revision,
};
use serde_json::json;
use tokio_postgres::{Client, Config, NoTls};

const REVISION_2: &str = r#"
DROP FUNCTION IF EXISTS fireweed.catalog_revision();
DROP FUNCTION fireweed.json_get(jsonb, text[]);
DROP FUNCTION fireweed.json_remove(jsonb, text[]);
DROP FUNCTION fireweed.json_index(text);
CREATE OR REPLACE FUNCTION fireweed.json_check_index(seg text, alen int) RETURNS void LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF seg IS NULL OR seg !~ '^(0|[1-9][0-9]*)$' THEN
    RAISE EXCEPTION 'fireweed.json_set: % is not an array index', coalesce(seg, '(null)') USING ERRCODE = '22023';
  END IF;
  IF seg::numeric > alen THEN
    RAISE EXCEPTION 'fireweed.json_set: array index % is past the end of an array with % elements', seg, alen USING ERRCODE = '22023';
  END IF;
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_set(j jsonb, p text[], v jsonb) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $$
-- fireweed-catalog-revision-2: catalog revision; apply_schema reinstalls the catalog whenever the
-- installed json_set body lacks this tag.
DECLARE i int; n int; cont jsonb; seg text;
BEGIN
  j := coalesce(j, '{}'::jsonb);
  n := coalesce(array_length(p, 1), 0);
  IF n = 0 THEN
    RETURN v;
  END IF;
  FOR i IN 1 .. n - 1 LOOP
    cont := j #> p[1:i-1];
    IF jsonb_typeof(cont) = 'array' THEN
      PERFORM fireweed.json_check_index(p[i], jsonb_array_length(cont));
    END IF;
    IF coalesce(jsonb_typeof(j #> p[1:i]), '') NOT IN ('object', 'array') THEN
      j := jsonb_set(j, p[1:i], '{}'::jsonb, true);
    END IF;
  END LOOP;
  cont := j #> p[1:n-1];
  IF jsonb_typeof(cont) = 'array' THEN
    PERFORM fireweed.json_check_index(p[n], jsonb_array_length(cont));
  END IF;
  RETURN jsonb_set(j, p, v, true);
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_append(j jsonb, p text[], v jsonb, keep int) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
  SELECT fireweed.json_set(j, p, CASE WHEN keep IS NULL THEN a
    ELSE jsonb_path_query_array(a, '$[$from to last]', jsonb_build_object('from', greatest(jsonb_array_length(a) - keep, 0))) END)
  FROM (SELECT CASE WHEN jsonb_typeof(j #> p) = 'array' THEN j #> p ELSE '[]'::jsonb END || jsonb_build_array(v) AS a) x
$$;
"#;

const REVISION_0: &str = r#"
CREATE OR REPLACE FUNCTION fireweed.json_set(j jsonb, p text[], v jsonb) RETURNS jsonb LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE i int;
BEGIN
  j := coalesce(j, '{}'::jsonb);
  FOR i IN 1 .. coalesce(array_length(p, 1), 0) - 1 LOOP
    IF jsonb_typeof(j #> p[1:i]) IS DISTINCT FROM 'object' THEN
      j := jsonb_set(j, p[1:i], '{}'::jsonb, true);
    END IF;
  END LOOP;
  RETURN jsonb_set(j, p, v, true);
END $$;
CREATE OR REPLACE FUNCTION fireweed.json_append(j jsonb, p text[], v jsonb, keep int) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
  SELECT fireweed.json_set(j, p, CASE WHEN keep IS NULL THEN a
    ELSE jsonb_path_query_array(a, '$[$from to last]', jsonb_build_object('from', greatest(jsonb_array_length(a) - keep, 0))) END)
  FROM (SELECT CASE WHEN jsonb_typeof(j #> p) = 'array' THEN j #> p ELSE '[]'::jsonb END || jsonb_build_array(v) AS a) x
$$;
"#;

const READ: &str = "statements:\n  - select: {from: work, where: {and: [{eq: [key, a]}, {eq: [{path: /items/1, type: text}, beta]}]}, fields: [body], limit: 1}\n";
const BODY: &str =
    "statements:\n  - select: {from: work, where: {eq: [key, a]}, fields: [body], limit: 1}\n";

struct Db {
    admin: Client,
    config: Config,
    name: String,
    role: Option<String>,
}

impl Db {
    async fn create() -> Db {
        let url = std::env::var("FIREWEED_PG_TEST_URL")
            .expect("FIREWEED_PG_TEST_URL must be set to run ignored PostgreSQL tests");
        let mut config: Config = url.parse().unwrap();
        let admin = connect(&config).await;
        let name = space("catalog");
        admin
            .batch_execute(&format!("CREATE DATABASE \"{name}\""))
            .await
            .unwrap();
        config.dbname(&name);
        Db {
            admin,
            config,
            name,
            role: None,
        }
    }

    async fn at_revision_2() -> (Db, Client) {
        let db = Db::create().await;
        let mut c = connect(&db.config).await;
        let schema: Schema = from_yaml(SCHEMA).unwrap();
        apply_schema(&mut c, "t", "s", &schema, None).await.unwrap();
        let insert = write(
            &c,
            "r0",
            "insert: {into: work, rows: [{key: a, body: {items: [alpha, beta]}}]}",
        )
        .await;
        run(&mut c, &insert).await.unwrap();
        c.batch_execute(REVISION_2).await.unwrap();
        (db, c)
    }

    async fn login_role(&mut self) -> (String, Config) {
        let role = space("runtime");
        let password: String = self
            .admin
            .query_one("SELECT gen_random_uuid()::text", &[])
            .await
            .unwrap()
            .get(0);
        self.admin
            .batch_execute(&format!(
                "CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}'"
            ))
            .await
            .unwrap();
        self.role = Some(role.clone());
        let mut config = self.config.clone();
        config.user(&role).password(&password);
        (role, config)
    }

    async fn drop(self) {
        self.admin
            .batch_execute(&format!("DROP DATABASE \"{}\" WITH (FORCE)", self.name))
            .await
            .unwrap();
        if let Some(role) = self.role {
            self.admin
                .batch_execute(&format!("DROP ROLE \"{role}\""))
                .await
                .unwrap();
        }
    }
}

async fn connect(config: &Config) -> Client {
    let (c, conn) = config.connect(NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

async fn run(c: &mut Client, program: &str) -> Result<Response> {
    let p: Program = from_yaml(program).unwrap();
    execute(c, "t", "s", &p).await
}

async fn write(c: &Client, id: &str, statement: &str) -> String {
    let at: String = c
        .query_one("SELECT to_json(now()) #>> '{}'", &[])
        .await
        .unwrap()
        .get(0);
    format!("request_id: {id}\nissued_at: \"{at}\"\nstatements:\n  - {statement}\n")
}

async fn items(c: &mut Client) -> serde_json::Value {
    run(c, BODY).await.unwrap().results[0][0]["body"]["items"].clone()
}

fn outdated<T: std::fmt::Debug>(r: Result<T>) -> i64 {
    outdated_at(2, r)
}

fn outdated_at<T: std::fmt::Debug>(revision: i64, r: Result<T>) -> i64 {
    let e = r.expect_err("an older catalog must be refused");
    let Error::CatalogOutdated { installed, needed } = e else {
        panic!("{e:?}");
    };
    assert_eq!(installed, revision);
    let text = e.to_string();
    assert!(
        text.contains(&format!("revision {revision}"))
            && text.contains(&needed.to_string())
            && text.contains("upgrade_revision"),
        "{text}"
    );
    assert!(!e.is_retryable());
    needed
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn an_older_catalog_is_refused_until_the_upgrade_call_installs_the_new_one() {
    let (db, mut c) = Db::at_revision_2().await;
    let set = write(
        &c,
        "r1",
        "update: {target: work, keys: [a], body: [{set: /items/9, value: gamma}]}",
    )
    .await;

    outdated(run(&mut c, READ).await);
    let needed = outdated(run(&mut c, &set).await);
    let future = "request_id: r3\nissued_at: \"2999-01-01T00:00:00Z\"\nstatements:\n  - update: {target: work, keys: [a], body: [{set: /items/0, value: late}]}\n";
    outdated(run(&mut c, future).await);
    let batch: Vec<Program> = [READ, &set].map(|p| from_yaml(p).unwrap()).into();
    outdated(execute_batch(&mut c, "t", "s", &batch).await);
    for p in &batch {
        outdated(execute(&mut c, "t", "absent", p).await);
    }
    outdated(execute_batch(&mut c, "t", "absent", &batch).await);

    let done = upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap();
    assert_eq!(done.catalog_revision, needed);
    for p in &batch {
        let absent = execute(&mut c, "t", "absent", p).await;
        assert_eq!(absent, Err(Error::SpaceNotFound));
    }
    let absent = execute_batch(&mut c, "t", "absent", &batch).await;
    assert_eq!(absent, Err(Error::SpaceNotFound));
    let read = run(&mut c, READ).await.unwrap();
    assert_eq!(
        read.results[0],
        json!([{"body": {"items": ["alpha", "beta"]}}])
    );

    let late = run(&mut c, future).await;
    assert!(matches!(late, Err(Error::Invalid(_))), "{late:?}");
    let r = run(&mut c, &set).await.unwrap();
    assert!(r.status == Status::Committed && !r.replayed, "{r:?}");
    assert_eq!(items(&mut c).await, json!(["alpha", "beta", "gamma"]));
    let append = write(
        &c,
        "r2",
        "update: {target: work, keys: [a], body: [{append: /items/9, value: delta}]}",
    )
    .await;
    run(&mut c, &append).await.unwrap();
    assert_eq!(
        items(&mut c).await,
        json!(["alpha", "beta", "gamma", ["delta"]])
    );

    let again = upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap();
    assert_eq!(
        again,
        RevisionUpgrade {
            spaces: 1,
            catalog_revision: needed,
            ..Default::default()
        }
    );
    assert_eq!(
        items(&mut c).await,
        json!(["alpha", "beta", "gamma", ["delta"]])
    );
    db.drop().await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_scope_on_an_older_catalog_is_refused_until_the_upgrade_call() {
    let (db, mut c) = Db::at_revision_2().await;
    let e = PgExecutor::new(db.config.clone());
    let set: Program = from_yaml(
        "statements:\n  - update: {target: work, keys: [a], body: [{set: /items/9, value: gamma}]}\n",
    )
    .unwrap();
    let first = options("m/1");
    let mut future = options("m/2");
    future.issued_at = "2999-01-01T00:00:00Z".into();

    outdated(e.retire(TENANT, "s", "unknown", &json!("a"), 100).await);
    outdated(e.open_scope(TENANT, "s", &first).await);
    outdated(e.open_scope(TENANT, "s", &future).await);
    outdated(e.open_scope(TENANT, "absent", &first).await);

    upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap();
    let absent = e.open_scope(TENANT, "absent", &first).await;
    assert!(matches!(absent, Err(Error::SpaceNotFound)), "{absent:?}");
    let late = e.open_scope(TENANT, "s", &future).await;
    assert!(matches!(late, Err(Error::Invalid(_))), "{late:?}");
    assert_eq!(items(&mut c).await, json!(["alpha", "beta"]));
    let mut other = first.clone();
    other.digest = "digest-2".into();
    let unused = open(&e, "s", &other).await;
    unused.rollback().await.unwrap();

    let mut s = open(&e, "s", &first).await;
    let read = s.execute(&from_yaml(READ).unwrap()).await.unwrap();
    assert_eq!(
        read.results[0],
        json!([{"body": {"items": ["alpha", "beta"]}}])
    );
    s.execute(&set).await.unwrap();
    s.commit(json!("done")).await.unwrap();
    assert_eq!(items(&mut c).await, json!(["alpha", "beta", "gamma"]));

    c.batch_execute(REVISION_0).await.unwrap();
    outdated_at(0, e.open_scope(TENANT, "s", &first).await);
    outdated_at(0, e.open_scope(TENANT, "s", &options("m/3")).await);
    upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap();
    let again = e.open_scope(TENANT, "s", &first).await.unwrap();
    assert!(
        matches!(&again, Opened::Stored { answer, .. } if *answer == json!("done")),
        "{again:?}"
    );
    db.drop().await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_role_that_may_not_replace_the_catalog_changes_nothing() {
    let (mut db, mut c) = Db::at_revision_2().await;
    let (role, config) = db.login_role().await;
    db.admin
        .batch_execute(&format!(
            "GRANT CREATE ON DATABASE \"{}\" TO \"{role}\"",
            db.name
        ))
        .await
        .unwrap();
    let mut limited = connect(&config).await;

    let e = upgrade_revision(&mut limited, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Error::PermissionDenied(m) if m.contains("USAGE on the schema fireweed")),
        "{e:?}"
    );
    outdated(run(&mut c, READ).await);

    c.batch_execute(&format!(
        "GRANT USAGE, CREATE ON SCHEMA fireweed TO \"{role}\"; \
         GRANT SELECT ON fireweed.spaces TO \"{role}\""
    ))
    .await
    .unwrap();

    let e = upgrade_revision(&mut limited, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Error::PermissionDenied(m) if m.contains("ownership") && m.contains("owner of")),
        "{e:?}"
    );
    outdated(run(&mut c, READ).await);

    upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap();
    assert_eq!(items(&mut c).await, json!(["alpha", "beta"]));
    db.drop().await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn an_older_build_that_puts_its_catalog_back_is_noticed() {
    let (db, mut c) = Db::at_revision_2().await;
    upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap();
    let tagged = REVISION_2.find("CREATE OR REPLACE").unwrap();
    c.batch_execute(&REVISION_2[tagged..]).await.unwrap();
    outdated(run(&mut c, READ).await);

    let schema: Schema = from_yaml(SCHEMA).unwrap();
    let applied = apply_schema(&mut c, "t", "s", &schema, None).await.unwrap();
    assert!(!applied.changed, "{applied:?}");
    let read = run(&mut c, READ).await.unwrap();
    assert_eq!(
        read.results[0],
        json!([{"body": {"items": ["alpha", "beta"]}}])
    );
    db.drop().await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_build_from_before_revisions_that_puts_its_catalog_back_is_noticed() {
    let (db, mut c) = Db::at_revision_2().await;
    let needed = upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap()
        .catalog_revision;
    let set = write(
        &c,
        "r1",
        "update: {target: work, keys: [a], body: [{set: /items/9, value: gamma}]}",
    )
    .await;

    c.batch_execute(REVISION_0).await.unwrap();
    outdated_at(0, run(&mut c, READ).await);
    outdated_at(0, run(&mut c, &set).await);
    let batch: Vec<Program> = [READ, &set].map(|p| from_yaml(p).unwrap()).into();
    outdated_at(0, execute_batch(&mut c, "t", "s", &batch).await);

    let done = upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[])
        .await
        .unwrap();
    assert_eq!(done.catalog_revision, needed);
    let r = run(&mut c, &set).await.unwrap();
    assert!(r.status == Status::Committed && !r.replayed, "{r:?}");
    assert_eq!(items(&mut c).await, json!(["alpha", "beta", "gamma"]));

    c.batch_execute(REVISION_0).await.unwrap();
    outdated_at(0, run(&mut c, READ).await);
    let schema: Schema = from_yaml(SCHEMA).unwrap();
    apply_schema(&mut c, "t", "s", &schema, None).await.unwrap();
    assert_eq!(items(&mut c).await, json!(["alpha", "beta", "gamma"]));
    db.drop().await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn a_runtime_role_runs_body_path_programs_after_the_upgrade_without_public_execute() {
    let (mut db, mut c) = Db::at_revision_2().await;
    let (role, config) = db.login_role().await;
    let schema: String = c
        .query_one("SELECT 'fws_' || id FROM fireweed.spaces", &[])
        .await
        .unwrap()
        .get(0);
    c.batch_execute(&format!(
        "ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC; \
         REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA fireweed FROM PUBLIC; \
         GRANT USAGE ON SCHEMA fireweed, {schema} TO \"{role}\"; \
         GRANT SELECT ON fireweed.spaces TO \"{role}\"; \
         GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA fireweed TO \"{role}\"; \
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO \"{role}\"; \
         GRANT USAGE ON ALL SEQUENCES IN SCHEMA {schema} TO \"{role}\""
    ))
    .await
    .unwrap();
    let mut runtime = connect(&config).await;
    outdated(run(&mut runtime, READ).await);

    upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[&role])
        .await
        .unwrap();
    let read = run(&mut runtime, READ).await.unwrap();
    assert_eq!(
        read.results[0],
        json!([{"body": {"items": ["alpha", "beta"]}}])
    );
    for (id, patch) in [
        ("r1", "{set: /items/9, value: gamma}"),
        ("r2", "{append: /tags, value: new}"),
        ("r3", "{remove: /items/0}"),
    ] {
        let statement = format!("update: {{target: work, keys: [a], body: [{patch}]}}");
        let program = write(&runtime, id, &statement).await;
        let r = run(&mut runtime, &program).await.unwrap();
        assert_eq!(r.status, Status::Committed, "{r:?}");
    }
    assert_eq!(
        run(&mut runtime, BODY).await.unwrap().results[0][0]["body"],
        json!({"items": ["beta", "gamma"], "tags": ["new"]})
    );
    drop(runtime);
    db.drop().await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn the_upgrade_call_refuses_an_unknown_space_and_keeps_a_newer_catalog() {
    let db = Db::create().await;
    let mut c = connect(&db.config).await;
    assert_eq!(
        upgrade_revision(&mut c, "t", "s", &from_yaml(SCHEMA).unwrap(), &[]).await,
        Err(Error::SpaceNotFound)
    );
    let schema: Schema = from_yaml(SCHEMA).unwrap();
    apply_schema(&mut c, "t", "s", &schema, None).await.unwrap();
    let first = upgrade_revision(&mut c, "t", "s", &schema, &[])
        .await
        .unwrap();
    assert!(first.catalog_revision > 2, "{first:?}");

    c.batch_execute(&format!(
        "DO $do$ BEGIN EXECUTE replace(pg_get_functiondef('fireweed.catalog_revision()'::regprocedure), \
         '{}::bigint', '1000::bigint'); END $do$",
        first.catalog_revision
    ))
    .await
    .unwrap();
    apply_schema(&mut c, "t", "s", &schema, None).await.unwrap();
    let newer = upgrade_revision(&mut c, "t", "s", &schema, &[])
        .await
        .unwrap();
    assert_eq!(newer.catalog_revision, 1000);
    assert_eq!(run(&mut c, READ).await.unwrap().status, Status::Committed);
    db.drop().await;
}

#[tokio::test]
#[ignore = "requires FIREWEED_PG_TEST_URL"]
async fn an_older_catalog_and_a_table_without_a_counter_upgrade_together() {
    let (db, mut c) = Db::at_revision_2().await;
    let mut schema: Schema = from_yaml(SCHEMA).unwrap();
    schema.tables.get_mut("supp").unwrap().no_revision = true;
    let e = PgExecutor::new(db.config.clone());
    let o = options("m/uncounted");
    outdated(e.open_scope(TENANT, "s", &o).await);
    upgrade_revision(&mut c, "t", "s", &schema, &[])
        .await
        .unwrap();

    let mut scope = open(&e, "s", &o).await;
    let p = from_yaml("statements:\n  - insert: {into: supp, rows: [{address: a}]}\n  - update: {target: work, keys: [a], body: [{set: /items/9, value: gamma}]}\n").unwrap();
    assert_eq!(scope.execute(&p).await.unwrap().status, Status::Committed);
    scope.commit(json!(1)).await.unwrap();
    assert_eq!(items(&mut c).await, json!(["alpha", "beta", "gamma"]));
    let read = run(
        &mut c,
        "statements:\n  - select: {from: supp, where: {eq: [address, a]}, fields: [address], limit: 10}\n",
    )
    .await
    .unwrap();
    assert_eq!(read.results[0], json!([{"address": "a"}]));
    let page = run(&mut c, "statements:\n  - page: {from: supp, fields: [address], order_by: [{field: address}], limit: 10}\n").await;
    assert!(matches!(page, Err(Error::NoRevision(_))), "{page:?}");
    db.drop().await;
}
