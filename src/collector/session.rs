//! The pipeline loop for one `WsFeed`: connect, subscribe, hand every frame to the writer,
//! and reconnect when anything goes wrong. It never gives up, because exchanges don't
//! replay what we missed. Every connection attempt is one session with its own id.

use super::feed::{Ack, WsFeed};
use super::metrics::PipelineMetrics;
use super::writer::{EventRow, RawRow, Row, SessionEvent};
use super::{next_session_id, now_ns, Backoff};
use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use sqlx::PgPool;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

/// How long the TCP + TLS + WebSocket handshake may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// A session that lasted this long counts as healthy, so the next reconnect starts the
/// backoff over at 1 s instead of carrying on from where it was.
const HEALTHY_SESSION: Duration = Duration::from_secs(60);

/// Runs one pipeline until `shutdown` flips to true. Returns early only if its writer is
/// gone, which means the writer task panicked.
pub async fn run(
    feed: Box<dyn WsFeed>,
    pool: PgPool,
    tx: mpsc::Sender<Row>,
    mut shutdown: watch::Receiver<bool>,
    metrics: PipelineMetrics,
) -> anyhow::Result<()> {
    let name = format!("{}/{}/{}", feed.venue(), feed.channel(), feed.instrument());
    let pipe = Pipe {
        metrics,
        feed,
        tx,
        name,
        paused: AtomicBool::new(false),
    };
    let mut backoff = Backoff::new();

    while !*shutdown.borrow() {
        let Some(session_id) = next_session_id(&pool, &pipe.name, &mut shutdown).await else {
            break;
        };
        let started = Instant::now();
        let ended = pipe.session(session_id, &mut shutdown).await?;
        pipe.metrics.connected(false);

        if let Some(why) = ended.disconnected {
            if *shutdown.borrow() {
                info!("{}: session {session_id} ended: {why}", pipe.name);
            } else {
                warn!("{}: session {session_id} ended: {why}", pipe.name);
            }
            pipe.event(session_id, SessionEvent::Disconnected, Some(why))
                .await?;
        }
        if *shutdown.borrow() {
            break;
        }

        if started.elapsed() >= HEALTHY_SESSION {
            backoff.reset();
        }
        let wait = backoff.wait();
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = shutdown.changed() => break,
        }
    }
    info!("{}: stopped", pipe.name);
    Ok(())
}

/// How a session ended. `disconnected` is the `detail` for the closing `disconnected`
/// event, or `None` if the session never got as far as connecting (token failure).
struct Ended {
    disconnected: Option<String>,
}

impl Ended {
    fn because(why: impl Into<String>) -> Ended {
        Ended {
            disconnected: Some(why.into()),
        }
    }
}

struct Pipe {
    feed: Box<dyn WsFeed>,
    tx: mpsc::Sender<Row>,
    /// `venue/channel/instrument`, used in every log line.
    name: String,
    /// True while the write buffer is full, so that's logged once, not once per message.
    paused: AtomicBool,
    metrics: PipelineMetrics,
}

impl Pipe {
    /// One connection, start to finish. `Err` only means the writer is gone.
    async fn session(
        &self,
        session_id: i64,
        shutdown: &mut watch::Receiver<bool>,
    ) -> anyhow::Result<Ended> {
        let feed = &*self.feed;
        self.event(
            session_id,
            SessionEvent::Connecting,
            Some(feed.url().to_string()),
        )
        .await?;

        let subscribe = match feed.subscribe_frames().await {
            Ok(frames) => frames,
            Err(e) => {
                warn!("{}: session {session_id}: {e:#}", self.name);
                self.event(session_id, SessionEvent::TokenError, Some(format!("{e:#}")))
                    .await?;
                return Ok(Ended { disconnected: None });
            }
        };

        let mut ws = match tokio::time::timeout(
            CONNECT_TIMEOUT,
            tokio_tungstenite::connect_async(feed.url()),
        )
        .await
        {
            Ok(Ok((ws, _response))) => ws,
            Ok(Err(e)) => return Ok(Ended::because(format!("connect failed: {e}"))),
            Err(_) => {
                return Ok(Ended::because(format!(
                    "connect timed out after {CONNECT_TIMEOUT:?}"
                )))
            }
        };
        info!("{}: session {session_id} connected", self.name);
        self.event(session_id, SessionEvent::Connected, None)
            .await?;

        for frame in subscribe {
            if let Err(e) = ws.send(Message::text(frame)).await {
                return Ok(Ended::because(format!("sending subscribe failed: {e}")));
            }
        }

        loop {
            let next = tokio::select! {
                next = tokio::time::timeout(feed.stale_timeout(), ws.next()) => next,
                _ = shutdown.changed() => {
                    let _ = ws.close(None).await;
                    return Ok(Ended::because("shutdown"));
                }
            };
            let recv_ns = now_ns();

            let text = match next {
                Err(_) => {
                    let detail = format!("no frame for {:?}", feed.stale_timeout());
                    self.event(session_id, SessionEvent::StaleTimeout, Some(detail.clone()))
                        .await?;
                    return Ok(Ended::because(detail));
                }
                Ok(None) => return Ok(Ended::because("stream ended")),
                Ok(Some(Err(e))) => return Ok(Ended::because(format!("read error: {e}"))),
                Ok(Some(Ok(message))) => match message {
                    Message::Text(text) => text.to_string(),
                    // Neither venue sends binary; if one ever does, keep it rather than lose it.
                    Message::Binary(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
                    Message::Close(frame) => {
                        let why = match frame {
                            Some(f) => format!("closed by server: {} {}", f.code, f.reason),
                            None => "closed by server".to_string(),
                        };
                        return Ok(Ended::because(why));
                    }
                    // tungstenite answers pings itself. Control frames aren't data, so
                    // they don't count against the stale timeout either.
                    Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                },
            };

            self.metrics.message(text.len(), recv_ns);
            let label = feed.classify(&text);
            let rejected = match &label.ack {
                Some(Ack::Subscribed) => {
                    info!("{}: session {session_id} subscribed", self.name);
                    self.metrics.connected(true);
                    self.event(session_id, SessionEvent::Subscribed, None)
                        .await?;
                    None
                }
                Some(Ack::Rejected(why)) => {
                    error!(
                        "{}: session {session_id} subscribe rejected: {why}",
                        self.name
                    );
                    self.event(session_id, SessionEvent::SubscribeError, Some(why.clone()))
                        .await?;
                    Some(why.clone())
                }
                None => None,
            };

            // Every frame goes to raw, the rejection included.
            self.send(Row::Raw(RawRow {
                recv_ns,
                session_id,
                venue: feed.venue(),
                source: "ws",
                channel: label.channel,
                instrument: label
                    .about_instrument
                    .then(|| feed.instrument().to_string()),
                payload: text,
            }))
            .await?;

            if let Some(why) = rejected {
                let _ = ws.close(None).await;
                return Ok(Ended::because(format!("subscribe rejected: {why}")));
            }
        }
    }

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
            source: "ws",
            channel: Some(self.feed.channel().to_string()),
            instrument: Some(self.feed.instrument().to_string()),
            event,
            detail,
        }))
        .await
    }

    /// Hands a row to the writer. If the writer's buffer is full (Postgres slow or down),
    /// this waits, which stops reading the socket. That's logged, because a long wait
    /// ends in a stale timeout or the exchange dropping us.
    async fn send(&self, row: Row) -> anyhow::Result<()> {
        self.metrics
            .buffer_used(self.tx.max_capacity() - self.tx.capacity());
        match self.tx.try_send(row) {
            Ok(()) => {
                if self.paused.swap(false, Ordering::Relaxed) {
                    info!(
                        "{}: write buffer has room again, reading resumed",
                        self.name
                    );
                }
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(row)) => {
                if !self.paused.swap(true, Ordering::Relaxed) {
                    warn!(
                        "{}: write buffer full, reading paused until Postgres catches up",
                        self.name
                    );
                }
                self.tx.send(row).await.context("writer is gone")
            }
            Err(mpsc::error::TrySendError::Closed(_)) => anyhow::bail!("writer is gone"),
        }
    }
}
