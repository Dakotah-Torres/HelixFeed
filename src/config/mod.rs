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
    /// Leave the section out to not collect from Kraken.
    pub kraken: Option<KrakenConfig>,
    /// Leave the section out to not collect from Coinbase.
    pub coinbase: Option<CoinbaseConfig>,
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
    /// Where `/metrics` is served for Prometheus. `""` turns it off. docs/v2/monitoring.md
    #[serde(default = "default_metrics_listen")]
    pub metrics_listen: String,
}

fn default_metrics_listen() -> String {
    "127.0.0.1:9400".to_string()
}

/// docs/v2/providers/kraken.md, "Config".
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KrakenConfig {
    pub instruments: Vec<InstrumentConfig>,
    pub book_depth: u32,
    pub level3_depth: u32,
    pub stale_timeout_secs: u64,
}

/// docs/v2/providers/coinbase.md, "Config".
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoinbaseConfig {
    pub instruments: Vec<InstrumentConfig>,
    /// How often to poll the REST product endpoint for funding and open interest.
    pub rest_poll_secs: u64,
    pub stale_timeout_secs: u64,
}

/// One instrument to collect: the venue's symbol and our canonical name for it. Must
/// match a row in the `instruments` table, which says how to convert its quantities.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstrumentConfig {
    pub symbol: String,
    pub instrument: String,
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
        if let Some(kraken) = &self.kraken {
            if kraken.instruments.is_empty() {
                bail!(
                    "kraken.instruments is empty; leave out the kraken section to turn Kraken off"
                );
            }
            // The only depths Kraken accepts for each channel.
            if ![10, 25, 100, 500, 1000].contains(&kraken.book_depth) {
                bail!("kraken.book_depth must be one of 10, 25, 100, 500, 1000");
            }
            if ![10, 100, 1000].contains(&kraken.level3_depth) {
                bail!("kraken.level3_depth must be one of 10, 100, 1000");
            }
            if kraken.stale_timeout_secs == 0 {
                bail!("kraken.stale_timeout_secs must be at least 1");
            }
        }
        if let Some(coinbase) = &self.coinbase {
            if coinbase.instruments.is_empty() {
                bail!("coinbase.instruments is empty; leave out the coinbase section to turn Coinbase off");
            }
            if coinbase.rest_poll_secs == 0 || coinbase.stale_timeout_secs == 0 {
                bail!("coinbase.rest_poll_secs and coinbase.stale_timeout_secs must be at least 1");
            }
        }
        Ok(())
    }
}
