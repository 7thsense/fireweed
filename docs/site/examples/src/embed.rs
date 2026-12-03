use std::sync::Arc;

use fireweed_dsl::{Executor, Program, Schema, from_yaml};
use fireweed_postgres::PgExecutor;
use fireweed_turso::{Config, TursoExecutor};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The host picks the executor; the rest of the code sees only `Executor`.
    let engine: Arc<dyn Executor> = match std::env::var("DATABASE_URL") {
        // PostgreSQL 18.
        Ok(url) => Arc::new(PgExecutor::new(url.parse()?)),
        // Turso: one database per space under ./fireweed-data. Set
        // `Config::shipping` to ship each space's log to S3 (feature `s3`).
        Err(_) => Arc::new(TursoExecutor::open(Config::new("fireweed-data"))?),
    };

    // Create the space, apply a newer version, or leave it as it is.
    let schema: Schema = from_yaml(&std::fs::read_to_string("schema.yaml")?)?;
    let current = engine.get_schema("acme", "campaign-c7").await?;
    engine
        .apply_schema("acme", "campaign-c7", &schema, current.map(|s| s.version))
        .await?;

    // Run one program as one transaction.
    let program: Program = from_yaml(&std::fs::read_to_string("program.yaml")?)?;
    let response = engine.execute("acme", "campaign-c7", &program).await?;
    println!("{}", serde_json::to_string_pretty(&response)?);
    Ok(())
}
