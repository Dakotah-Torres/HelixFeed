//! helixfeed: the always-on collector. Receives every message from every venue and
//! stores it verbatim in `raw_messages`. Nothing else: see `helix_feed::collector`.
//!
//! Logs go to stderr (journald under systemd). `RUST_LOG=debug` for more detail.

use helix_feed::collector;
use helix_feed::config::{Config, CONFIG_FILE};
use helix_feed::db;
use tokio::signal::unix::{signal, SignalKind};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_target(false)
        .init();

    let config = Config::load(CONFIG_FILE)?;
    collector::metrics::install(&config.helixfeed.metrics_listen);
    let providers = collector::providers(&config)?;
    let feeds: usize = providers
        .iter()
        .map(|p| p.ws_feeds().len() + p.rest_feeds().len())
        .sum();
    // One connection per writer, plus a couple for session ids.
    let pool = db::connect(&config.database, "helixfeed", feeds as u32 + 2).await?;

    // systemd stops services with SIGTERM; Ctrl-C sends SIGINT.
    let mut sigterm = signal(SignalKind::terminate())?;
    let stop = async move {
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    };

    collector::run(pool, &config.helixfeed, providers, stop).await
}
