//! Kraken futures over the Unified WebSocket. Everything Kraken-specific in the daemon
//! lives in this folder. docs/v2/providers/kraken.md has the facts behind every choice.
//!
//!   mod.rs    the Provider: which pipelines exist, their subscribe requests, and
//!             `classify`, which labels frames for the core
//!   token.rs  the auth token level3 needs

mod token;

use super::feed::{Ack, Frame, Provider, WsFeed};
use crate::config::KrakenConfig;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use token::TokenSource;

const PUBLIC_URL: &str = "wss://uws.kraken.com/v2/public";
/// level3 is refused on the public endpoint, despite the docs (verified 2026-12-01).
const PRIVATE_URL: &str = "wss://uws.kraken.com/v2/private";

/// The channels collected for every instrument. level3 goes last so a missing key
/// shows up after the public feeds are already running.
const CHANNELS: [Channel; 4] = [
    Channel::Trade,
    Channel::Book,
    Channel::Ticker,
    Channel::Level3,
];

#[derive(Debug, Clone, Copy)]
enum Channel {
    Trade,
    Book,
    Ticker,
    Level3,
}

impl Channel {
    fn as_str(self) -> &'static str {
        match self {
            Channel::Trade => "trade",
            Channel::Book => "book",
            Channel::Ticker => "ticker",
            Channel::Level3 => "level3",
        }
    }
}

pub struct Kraken {
    config: KrakenConfig,
    tokens: Arc<TokenSource>,
}

impl Kraken {
    pub fn new(config: KrakenConfig) -> anyhow::Result<Kraken> {
        let tokens = Arc::new(TokenSource::from_env()?);
        Ok(Kraken { config, tokens })
    }
}

impl Provider for Kraken {
    fn venue(&self) -> &'static str {
        "kraken"
    }

    fn ws_feeds(&self) -> Vec<Box<dyn WsFeed>> {
        let mut feeds: Vec<Box<dyn WsFeed>> = Vec::new();
        for channel in CHANNELS {
            for inst in &self.config.instruments {
                feeds.push(Box::new(KrakenFeed {
                    channel,
                    symbol: inst.symbol.clone(),
                    instrument: inst.instrument.clone(),
                    depth: match channel {
                        Channel::Book => Some(self.config.book_depth),
                        Channel::Level3 => Some(self.config.level3_depth),
                        Channel::Trade | Channel::Ticker => None,
                    },
                    stale_timeout: Duration::from_secs(self.config.stale_timeout_secs),
                    tokens: self.tokens.clone(),
                }));
            }
        }
        feeds
    }
}

/// One (channel, symbol) pipeline.
struct KrakenFeed {
    channel: Channel,
    /// Kraken's name, `PF_XBTUSD`.
    symbol: String,
    /// Canonical name, `BTC-PERP`.
    instrument: String,
    depth: Option<u32>,
    stale_timeout: Duration,
    tokens: Arc<TokenSource>,
}

#[async_trait]
impl WsFeed for KrakenFeed {
    fn venue(&self) -> &'static str {
        "kraken"
    }

    fn channel(&self) -> &str {
        self.channel.as_str()
    }

    fn instrument(&self) -> &str {
        &self.instrument
    }

    fn url(&self) -> &str {
        match self.channel {
            Channel::Level3 => PRIVATE_URL,
            _ => PUBLIC_URL,
        }
    }

    fn stale_timeout(&self) -> Duration {
        self.stale_timeout
    }

    async fn subscribe_frames(&self) -> anyhow::Result<Vec<String>> {
        let mut params = json!({
            "channel": self.channel.as_str(),
            "asset_class": "derivatives",
            "symbol": [self.symbol],
            "snapshot": true,
        });
        if let Some(depth) = self.depth {
            params["depth"] = json!(depth);
        }
        if let Channel::Level3 = self.channel {
            params["token"] = json!(self.tokens.fetch().await?);
        }
        let request = json!({ "method": "subscribe", "params": params, "req_id": 1 });
        Ok(vec![request.to_string()])
    }

    fn classify(&self, frame: &str) -> Frame {
        classify(frame, self.channel.as_str())
    }
}

/// The few top-level fields that say what a frame is. serde skips everything else
/// without building it, and the market data is never looked at.
#[derive(Deserialize)]
struct Peek {
    channel: Option<String>,
    method: Option<String>,
    success: Option<bool>,
    error: Option<String>,
}

/// Data:      `{"channel":"book","type":"update","data":[...]}`
/// Status:    `{"channel":"status",...}`, `{"channel":"heartbeat"}`: not about the instrument
/// Ack:       `{"method":"subscribe","success":true,"result":{...}}`
/// Rejection: `{"method":"subscribe","success":false,"error":"Unknown symbol: PF_NOPE"}`
fn classify(frame: &str, our_channel: &str) -> Frame {
    let Ok(peek) = serde_json::from_str::<Peek>(frame) else {
        return Frame::default();
    };

    if let Some(method) = peek.method {
        // Acks carry no `channel` field; they're about our subscription.
        let ack = (method == "subscribe").then(|| match peek.success {
            Some(true) => Ack::Subscribed,
            _ => Ack::Rejected(peek.error.unwrap_or_else(|| "success: false".to_string())),
        });
        return Frame {
            channel: Some(our_channel.to_string()),
            about_instrument: true,
            ack,
        };
    }

    let about_instrument = matches!(
        peek.channel.as_deref(),
        Some("trade" | "book" | "ticker" | "level3")
    );
    Frame {
        channel: peek.channel,
        about_instrument,
        ack: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_frame_is_about_the_instrument() {
        let f = classify(
            r#"{"channel":"trade","type":"update","data":[{"symbol":"PF_XBTUSD","price":60487}]}"#,
            "trade",
        );
        assert_eq!(f.channel.as_deref(), Some("trade"));
        assert!(f.about_instrument);
        assert!(f.ack.is_none());
    }

    #[test]
    fn status_and_heartbeat_are_not() {
        for frame in [
            r#"{"channel":"status","type":"update","data":[{}]}"#,
            r#"{"channel":"heartbeat"}"#,
        ] {
            let f = classify(frame, "book");
            assert!(!f.about_instrument, "{frame}");
            assert!(f.ack.is_none());
        }
    }

    #[test]
    fn acks() {
        let ok = classify(
            r#"{"method":"subscribe","req_id":1,"result":{"channel":"book","symbol":"PF_XBTUSD"},"success":true}"#,
            "book",
        );
        assert!(matches!(ok.ack, Some(Ack::Subscribed)));
        assert_eq!(ok.channel.as_deref(), Some("book"));

        let no = classify(
            r#"{"method":"subscribe","req_id":1,"success":false,"error":"Unknown symbol: PF_NOPE"}"#,
            "book",
        );
        match no.ack {
            Some(Ack::Rejected(why)) => assert_eq!(why, "Unknown symbol: PF_NOPE"),
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    #[test]
    fn junk_is_stored_unlabelled() {
        let f = classify("not json", "book");
        assert!(f.channel.is_none() && !f.about_instrument && f.ack.is_none());
    }
}
