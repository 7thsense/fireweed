use std::sync::Arc;

use fireweed_dsl::{Executor, Program, Schema, from_yaml};
use fireweed_dsl_postgres::PgExecutor;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The host picks the backend; the rest of the code sees only `Executor`.
    let url = std::env::var("DATABASE_URL")?;
    let engine: Arc<dyn Executor> = Arc::new(PgExecutor::new(url.parse()?));

    // Create the space, or leave it as it is if the schema is unchanged.
    let schema: Schema = from_yaml(&std::fs::read_to_string("schema.yaml")?)?;
    engine
        .apply_schema("acme", "campaign-c7", &schema, None)
        .await?;

    // Run one program as one transaction.
    let program: Program = from_yaml(&std::fs::read_to_string("program.yaml")?)?;
    let response = engine.execute("acme", "campaign-c7", &program).await?;
    println!("{}", serde_json::to_string_pretty(&response)?);
    Ok(())
}
