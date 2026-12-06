//! The pipeline loop for one `RestFeed`: call the endpoint every `interval` and store
//! each response body verbatim. One session id covers the poller's whole run, since
//! there's no connection to lose. Failed polls are recorded and the next one is tried
//! on schedule.

use super::feed::RestFeed;
use super::metrics::PipelineMetrics;
use super::writer::{EventRow, RawRow, Row, SessionEvent};
use super::{next_session_id, now_ns};
use anyhow::Context;
use sqlx::PgPool;
use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

/// Runs one poller until `shutdown` flips to true. Returns early only if its writer is
/// gone, which means the writer task panicked.
pub async fn run(
    feed: Box<dyn RestFeed>,
    pool: PgPool,
    tx: mpsc::Sender<Row>,
    mut shutdown: watch::Receiver<bool>,
    metrics: PipelineMetrics,
) -> anyhow::Result<()> {
    let poller = Poller {
        name: format!("{}/{}/{}", feed.venue(), feed.channel(), feed.instrument()),
        metrics,
        feed,
        tx,
    };
    let Some(session_id) = next_session_id(&pool, &poller.name, &mut shutdown).await else {
        return Ok(());
    };
    let detail = format!(
        "polling {} every {:?}",
        poller.feed.url(),
        poller.feed.interval()
    );
    info!("{}: session {session_id} {detail}", poller.name);
    poller
        .event(session_id, SessionEvent::Connected, Some(detail))
        .await?;

    poller.metrics.connected(true);

    // The first tick fires immediately. If a poll runs long, the next one waits a full
    // interval instead of firing twice to catch up.
    let mut ticker = tokio::time::interval(poller.feed.interval());
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = shutdown.changed() => break,
        }
        let result = tokio::select! {
            result = poller.feed.poll() => result,
            _ = shutdown.changed() => break,
        };
        let recv_ns = now_ns();

        match result {
            Ok(response) => {
                poller.metrics.message(response.body.len(), recv_ns);
                // Stored even when it's an HTTP error: the error body is evidence too.
                poller
                    .send(Row::Raw(RawRow {
                        recv_ns,
                        session_id,
                        venue: poller.feed.venue(),
                        source: "rest",
                        channel: Some(poller.feed.channel().to_string()),
                        instrument: Some(poller.feed.instrument().to_string()),
                        payload: response.body,
                    }))
                    .await?;
                if !(200..300).contains(&response.status) {
                    let detail = format!("HTTP {}", response.status);
                    warn!("{}: poll failed: {detail}", poller.name);
                    poller
                        .event(session_id, SessionEvent::PollError, Some(detail))
                        .await?;
                }
            }
            Err(e) => {
                warn!("{}: poll failed: {e:#}", poller.name);
                poller
                    .event(session_id, SessionEvent::PollError, Some(format!("{e:#}")))
                    .await?;
            }
        }
    }

    poller.metrics.connected(false);
    poller
        .event(
            session_id,
            SessionEvent::Disconnected,
            Some("shutdown".to_string()),
        )
        .await?;
    info!("{}: stopped", poller.name);
    Ok(())
}

struct Poller {
    feed: Box<dyn RestFeed>,
    tx: mpsc::Sender<Row>,
    /// `venue/channel/instrument`, used in every log line.
    name: String,
    metrics: PipelineMetrics,
}

impl Poller {
    async fn event(
        &self,
        session_id: i64,
        event: SessionEvent,
        detail: Option<String>,
    ) -> anyhow::Result<()> {
        self.metrics.event(event);
        self.send(Row::Event(EventRow {
            session_id,
            ts_ns: now_ns(),
            venue: self.feed.venue(),
            source: "rest",
            channel: Some(self.feed.channel().to_string()),
            instrument: Some(self.feed.instrument().to_string()),
            event,
            detail,
        }))
        .await
    }

    /// One row a minute never fills the buffer, so a plain send is enough here.
    async fn send(&self, row: Row) -> anyhow::Result<()> {
        self.tx.send(row).await.context("writer is gone")
    }
}
