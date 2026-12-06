//! partitions: creates upcoming raw day partitions and drops finished ones.
//! Runs daily from a systemd timer. See `helix_feed::partitions` for the rules.
//!
//!   partitions                       do it
//!   partitions --dry-run             print what it would do, change nothing
//!   partitions --today 2026-12-10    pretend it's another day (testing)

use anyhow::{bail, Context};
use chrono::{NaiveDate, Utc};
use helix_feed::config::{Config, CONFIG_FILE};
use helix_feed::{db, partitions};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    let mut dry_run = false;
    let mut today = Utc::now().date_naive();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dry-run" => dry_run = true,
            "--today" => {
                let value = args
                    .next()
                    .context("--today needs a date, like 2026-12-10")?;
                today = NaiveDate::parse_from_str(&value, "%Y-%m-%d")
                    .with_context(|| format!("--today {value} isn't a YYYY-MM-DD date"))?;
            }
            other => bail!("unknown argument {other}"),
        }
    }

    let config = Config::load(CONFIG_FILE)?;
    let pool = db::connect(&config.database, "partitions", 2).await?;

    let report = partitions::run(&pool, &config.partitions, today, dry_run).await?;
    report.print();

    // A failed unit shows up in `systemctl --failed`, so this can't go unnoticed.
    if report.default_has_rows {
        bail!("{} is not empty", partitions::DEFAULT_PARTITION);
    }
    Ok(())
}
