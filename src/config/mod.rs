//! `helix_config.yml`, shared by every program. Each program reads only its own section.
//! Secrets never live in this file: they come from environment variables
//! (`~/secrets/helixfeed.env` on quant-node).

use anyhow::{bail, Context};
use serde::Deserialize;
use std::path::Path;

/// Every program opens this file from its working directory.
pub const CONFIG_FILE: &str = "helix_config.yml";

/// Postgres password for `database.user`.
pub const DB_PASSWORD_ENV: &str = "HELIX_DB_PASSWORD";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub database: DatabaseConfig,
    pub partitions: PartitionsConfig,
    pub helixfeed: HelixfeedConfig,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    pub host: String,
    pub port: u16,
    pub name: String,
    pub user: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionsConfig {
    /// How many days past today to create raw partitions for.
    pub days_ahead: u32,
    /// Days a raw partition stays after it's normalized, derived and archived.
    pub raw_retention_days: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HelixfeedConfig {
    /// Messages each pipeline holds in memory while Postgres is slow or down. When it's
    /// full, the pipeline stops reading its socket until the writer catches up.
    pub buffer_messages: usize,
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Config> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config file {}", path.display()))?;
        let config: Config = serde_yaml::from_str(&text)
            .with_context(|| format!("parsing config file {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        let db = &self.database;
        if db.host.is_empty() || db.name.is_empty() || db.user.is_empty() {
            bail!("database.host, database.name and database.user must all be set");
        }
        if self.partitions.days_ahead == 0 {
            bail!("partitions.days_ahead must be at least 1, or tomorrow's rows land in the default partition");
        }
        if self.helixfeed.buffer_messages == 0 {
            bail!("helixfeed.buffer_messages must be at least 1");
        }
        Ok(())
    }
}
