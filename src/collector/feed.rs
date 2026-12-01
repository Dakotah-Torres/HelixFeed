//! What a venue plugs into the collector. A venue module (Kraken, Coinbase) implements
//! `Provider`, `WsFeed` and, if it polls, `RestFeed`; everything else (sessions, reconnects, storage) is the core's
//! job and never changes when a venue is added. docs/v2/collector.md has the picture.

use async_trait::async_trait;
use std::time::Duration;

/// One venue. The daemon holds these as `Vec<Box<dyn Provider>>`
/// (docs/provider-pattern.md explains why it's dynamic dispatch).
pub trait Provider: Send + Sync {
    /// `kraken` / `coinbase`, as written to `raw_messages.venue`.
    fn venue(&self) -> &'static str;

    /// Every pipeline this venue wants, one per (channel, instrument).
    /// Each one gets its own connection, session ids and writer.
    fn ws_feeds(&self) -> Vec<Box<dyn WsFeed>>;

    /// Every REST poller this venue wants, one per (endpoint, instrument).
    fn rest_feeds(&self) -> Vec<Box<dyn RestFeed>> {
        Vec::new()
    }
}

/// One WebSocket pipeline: one connection, one channel, one instrument.
#[async_trait]
pub trait WsFeed: Send + Sync {
    fn venue(&self) -> &'static str;

    /// The channel this pipeline subscribes to (`book`, `level2`, ...), as written to
    /// `session_events.channel`.
    fn channel(&self) -> &str;

    /// Canonical name, e.g. `BTC-PERP`.
    fn instrument(&self) -> &str;

    fn url(&self) -> &str;

    /// No text frame for this long means the connection is dead.
    fn stale_timeout(&self) -> Duration;

    /// The frames to send right after connecting. Called on every connect, so this is
    /// where a feed fetches a fresh auth token. An error is recorded as `token_error`.
    async fn subscribe_frames(&self) -> anyhow::Result<Vec<String>>;

    /// Look at a frame just enough to label it. Never parse the market data itself:
    /// that's `normalize`'s job, and a parsing bug here would lose data.
    fn classify(&self, frame: &str) -> Frame;
}

/// What `classify` found out about one frame.
#[derive(Debug, Default)]
pub struct Frame {
    /// The frame's channel (`book`, `status`, `heartbeat`, ...). `None` if it can't tell.
    pub channel: Option<String>,
    /// True if the frame is about this feed's instrument. False for status and
    /// heartbeats, so their `instrument` column stays NULL.
    pub about_instrument: bool,
    /// Set when the frame answers our subscribe request.
    pub ack: Option<Ack>,
}

#[derive(Debug)]
pub enum Ack {
    Subscribed,
    /// The venue said no. The text goes to `session_events.detail`.
    Rejected(String),
}

/// One REST poller: one endpoint, one instrument, called on a fixed interval.
#[async_trait]
pub trait RestFeed: Send + Sync {
    fn venue(&self) -> &'static str;

    /// What to call the responses in `raw_messages.channel`, e.g. `product`.
    fn channel(&self) -> &str;

    /// Canonical name, e.g. `BTC-PERP`.
    fn instrument(&self) -> &str;

    /// For logs and `session_events`.
    fn url(&self) -> &str;

    fn interval(&self) -> Duration;

    /// One request. `Err` means no response at all (network, timeout). Any response,
    /// an HTTP error included, comes back as `Ok` so its body still goes to raw.
    async fn poll(&self) -> anyhow::Result<Response>;
}

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub body: String,
}
