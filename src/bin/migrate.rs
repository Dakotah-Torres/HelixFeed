//! migrate: applies everything in `migrations/` that the database doesn't have yet.
//! Run it by hand before deploying code that needs a schema change. No other program
//! touches the schema.

use helix_feed::config::{Config, CONFIG_FILE};
use helix_feed::db;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::load(CONFIG_FILE)?;
    let pool = db::connect(&config.database, "migrate", 1).await?;

    db::MIGRATOR.run(&pool).await?;
    println!("migrate: schema is up to date");
    Ok(())
}
