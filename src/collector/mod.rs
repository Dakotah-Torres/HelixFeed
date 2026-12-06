//! The `helixfeed` daemon's only job: receive every message and store it verbatim.
//! docs/v2/collector.md has the diagrams.
//!
//!   feed.rs     what a venue implements (the plug-in interface)
//!   session.rs  one WebSocket pipeline: connect, subscribe, read, reconnect
//!   poll.rs     one REST pipeline: call an endpoint on a fixed interval
//!   writer.rs   one per pipeline: batches rows into Postgres, never drops one
//!   metrics.rs  live counters for Prometheus, and the /metrics listener
//!   kraken/     the Kraken venue (one folder per venue)
//!   coinbase/   the Coinbase venue

pub mod coinbase;
pub mod feed;
pub mod kraken;
pub mod metrics;
pub mod poll;
pub mod session;
pub mod writer;

use crate::config::{Config, HelixfeedConfig};
use chrono::{DateTime, NaiveDate};
use feed::Provider;
use sqlx::PgPool;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tracing::{error, info};

/// How long shutdown waits for writers to flush before giving up on what's left.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(30);

/// Every venue with a section in the config. Adding a venue means one more `if` here.
pub fn providers(config: &Config) -> anyhow::Result<Vec<Box<dyn Provider>>> {
    let mut providers: Vec<Box<dyn Provider>> = Vec::new();
    if let Some(kraken) = &config.kraken {
        providers.push(Box::new(kraken::Kraken::new(kraken.clone())?));
    }
    if let Some(coinbase) = &config.coinbase {
        providers.push(Box::new(coinbase::Coinbase::new(coinbase.clone())?));
    }
    Ok(providers)
}

/// Starts a pipeline and a writer for every feed, then runs until `stop` resolves
/// (SIGTERM / Ctrl-C). Returns an error if a pipeline died on its own, so systemd
/// restarts the daemon.
pub async fn run(
    pool: PgPool,
    config: &HelixfeedConfig,
    providers: Vec<Box<dyn Provider>>,
    stop: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut pipelines = JoinSet::new();
    let mut writers = JoinSet::new();

    for provider in &providers {
        for feed in provider.ws_feeds() {
            let name = format!("{}/{}/{}", feed.venue(), feed.channel(), feed.instrument());
            let metrics = pipeline_metrics(feed.venue(), feed.channel(), feed.instrument(), config);
            let (tx, rx) = mpsc::channel(config.buffer_messages);
            writers.spawn(writer::run(pool.clone(), rx, name.clone(), metrics.clone()));
            pipelines.spawn(session::run(
                feed,
                pool.clone(),
                tx,
                shutdown_rx.clone(),
                metrics,
            ));
            info!("{name}: started");
        }
        for feed in provider.rest_feeds() {
            let name = format!("{}/{}/{}", feed.venue(), feed.channel(), feed.instrument());
            let metrics = pipeline_metrics(feed.venue(), feed.channel(), feed.instrument(), config);
            let (tx, rx) = mpsc::channel(config.buffer_messages);
            writers.spawn(writer::run(pool.clone(), rx, name.clone(), metrics.clone()));
            pipelines.spawn(poll::run(
                feed,
                pool.clone(),
                tx,
                shutdown_rx.clone(),
                metrics,
            ));
            info!("{name}: started");
        }
    }
    if pipelines.is_empty() {
        anyhow::bail!("no feeds configured");
    }

    // Pipelines loop forever, so one finishing before shutdown is a bug or a dead writer.
    let died = tokio::select! {
        _ = stop => {
            info!("shutdown requested");
            None
        }
        Some(result) = pipelines.join_next() => Some(match result {
            Ok(Ok(())) => anyhow::anyhow!("a pipeline stopped on its own"),
            Ok(Err(e)) => e.context("a pipeline failed"),
            Err(e) => anyhow::anyhow!("a pipeline panicked: {e}"),
        }),
    };
    if let Some(e) = &died {
        error!("{e:#}");
    }

    // Order matters: pipelines stop and drop their senders first, then each writer
    // drains its channel and exits. That's what makes shutdown lose nothing.
    let _ = shutdown_tx.send(true);
    while pipelines.join_next().await.is_some() {}

    let flushed = tokio::time::timeout(FLUSH_TIMEOUT, async {
        while writers.join_next().await.is_some() {}
    })
    .await;
    if flushed.is_err() {
        error!(
            "{} writers still not flushed after {FLUSH_TIMEOUT:?}; their queued rows are lost",
            writers.len()
        );
    }

    match died {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// One set of handles per pipeline, shared by its session (or poller) and its writer.
fn pipeline_metrics(
    venue: &'static str,
    channel: &str,
    instrument: &str,
    config: &HelixfeedConfig,
) -> metrics::PipelineMetrics {
    metrics::PipelineMetrics::new(venue, channel, instrument, config.buffer_messages)
}

/// One id per connection attempt (or poller start). Retries while Postgres is down: without an id there's
/// nothing to stamp on the rows. Returns `None` if shutdown is requested meanwhile.
pub(crate) async fn next_session_id(
    pool: &PgPool,
    name: &str,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<i64> {
    let mut backoff = Backoff::new();
    loop {
        match sqlx::query_scalar::<_, i64>("SELECT nextval('session_id_seq')")
            .fetch_one(pool)
            .await
        {
            Ok(id) => return Some(id),
            Err(e) => {
                let wait = backoff.wait();
                error!("{name}: can't get a session id, retrying in {wait:?}: {e}");
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = shutdown.changed() => return None,
                }
            }
        }
    }
}

/// Nanoseconds since the Unix epoch, our clock. Every `*_ns` column we fill uses this.
pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is before 1970")
        .as_nanos() as i64
}

/// The UTC day a nanosecond timestamp falls on: the `raw_messages` partition key.
pub fn day_of(ns: i64) -> NaiveDate {
    DateTime::from_timestamp_nanos(ns).date_naive()
}

/// Reconnect and retry waits: 1 s, doubling to 30 s, forever.
pub struct Backoff {
    next: Duration,
}

impl Backoff {
    const FIRST: Duration = Duration::from_secs(1);
    const MAX: Duration = Duration::from_secs(30);

    pub fn new() -> Backoff {
        Backoff { next: Self::FIRST }
    }

    pub fn wait(&mut self) -> Duration {
        let wait = self.next;
        self.next = (self.next * 2).min(Self::MAX);
        wait
    }

    pub fn reset(&mut self) {
        self.next = Self::FIRST;
    }
}

impl Default for Backoff {
    fn default() -> Backoff {
        Backoff::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_boundary_is_utc_midnight() {
        let midnight = 1_764_547_200_000_000_000; // 2025-12-01T00:00:00Z
        assert_eq!(day_of(midnight - 1).to_string(), "2025-11-30");
        assert_eq!(day_of(midnight).to_string(), "2025-12-01");
    }

    #[test]
    fn backoff_doubles_to_max_and_resets() {
        let mut b = Backoff::new();
        let waits: Vec<u64> = (0..7).map(|_| b.wait().as_secs()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
        b.reset();
        assert_eq!(b.wait().as_secs(), 1);
    }
}
