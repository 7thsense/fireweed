use fireweed::{Config, open};
use fireweed_dsl::{Durability, Program, Schema, StatementResult, from_yaml};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // One YAML config selects the executor (Turso + optional S3 log, or PostgreSQL 18).
    // Application code holds only `Arc<dyn Executor>`.
    let cfg = match std::env::var("DATABASE_URL") {
        Ok(url) => Config::from_yaml(&format!("backend: postgres\nurl: {url}\n"))?,
        Err(_) => Config::from_yaml("backend: turso\ndir: fireweed-data\n")?,
    };
    let backend = open(&cfg)?;
    let engine = backend.executor();

    // Create the space, apply an additive schema update, or leave it unchanged.
    let schema: Schema = from_yaml(&std::fs::read_to_string("schema.yaml")?)?;
    let current = engine.get_schema("acme", "campaign-c7").await?;
    engine
        .apply_schema("acme", "campaign-c7", &schema, current.map(|s| s.version))
        .await?;

    // Run one program as one atomic transaction.
    let program: Program = from_yaml(&std::fs::read_to_string("program.yaml")?)?;
    let response = engine.execute("acme", "campaign-c7", &program).await?;

    // Check commit durability and decode typed statement results without changing the wire JSON.
    if response.committed_at_least(Durability::Tracked) {
        match response.statement_result(&program, 0)? {
            StatementResult::Claim(items) => println!("claimed {} item(s)", items.len()),
            StatementResult::LeaseItems(items) => println!("updated {} lease(s)", items.len()),
            other => println!("{other:?}"),
        }
    }
    backend.close()?;
    Ok(())
}
