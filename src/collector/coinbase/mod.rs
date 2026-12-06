//! Coinbase US perpetual-style futures (CDE): `level2` and `market_trades` over the
//! Advanced Trade WebSocket, plus funding from the REST product endpoint. Everything
//! Coinbase-specific in the daemon lives in this file. docs/v2/providers/coinbase.md
//! has the facts behind every choice.

use super::feed::{Ack, Frame, Provider, Response, RestFeed, WsFeed};
use crate::config::CoinbaseConfig;
use anyhow::Context;
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::time::Duration;

const WS_URL: &str = "wss://advanced-trade-ws.coinbase.com";
const PRODUCT_URL: &str = "https://api.coinbase.com/api/v3/brokerage/market/products";

/// Channel names as used in a subscribe request. Data comes back as `l2_data` and
/// `market_trades`.
const CHANNELS: [&str; 2] = ["level2", "market_trades"];

pub struct Coinbase {
    config: CoinbaseConfig,
    client: reqwest::Client,
}

impl Coinbase {
    pub fn new(config: CoinbaseConfig) -> anyhow::Result<Coinbase> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Coinbase { config, client })
    }
}

impl Provider for Coinbase {
    fn venue(&self) -> &'static str {
        "coinbase"
    }

    fn ws_feeds(&self) -> Vec<Box<dyn WsFeed>> {
        let mut feeds: Vec<Box<dyn WsFeed>> = Vec::new();
        for channel in CHANNELS {
            for inst in &self.config.instruments {
                feeds.push(Box::new(CoinbaseFeed {
                    channel,
                    symbol: inst.symbol.clone(),
                    instrument: inst.instrument.clone(),
                    stale_timeout: Duration::from_secs(self.config.stale_timeout_secs),
                }));
            }
        }
        feeds
    }

    fn rest_feeds(&self) -> Vec<Box<dyn RestFeed>> {
        self.config
            .instruments
            .iter()
            .map(|inst| {
                Box::new(ProductPoller {
                    url: format!("{PRODUCT_URL}/{}", inst.symbol),
                    instrument: inst.instrument.clone(),
                    interval: Duration::from_secs(self.config.rest_poll_secs),
                    client: self.client.clone(),
                }) as Box<dyn RestFeed>
            })
            .collect()
    }
}

/// One (channel, product) WebSocket pipeline.
struct CoinbaseFeed {
    channel: &'static str,
    /// Coinbase's name, `BIP-20DEC30-CDE`.
    symbol: String,
    /// Canonical name, `BTC-PERP`.
    instrument: String,
    stale_timeout: Duration,
}

#[async_trait]
impl WsFeed for CoinbaseFeed {
    fn venue(&self) -> &'static str {
        "coinbase"
    }

    fn channel(&self) -> &str {
        self.channel
    }

    fn instrument(&self) -> &str {
        &self.instrument
    }

    fn url(&self) -> &str {
        WS_URL
    }

    fn stale_timeout(&self) -> Duration {
        self.stale_timeout
    }

    /// Our channel first, then `heartbeats` (it keeps a quiet subscription open and
    /// drives the stale timeout). The order matters: Coinbase answers each subscribe
    /// with its own `subscriptions` reply, and `classify` relies on the first one being
    /// the answer for our channel.
    async fn subscribe_frames(&self) -> anyhow::Result<Vec<String>> {
        Ok(vec![
            json!({ "type": "subscribe", "channel": self.channel, "product_ids": [self.symbol] })
                .to_string(),
            json!({ "type": "subscribe", "channel": "heartbeats" }).to_string(),
        ])
    }

    fn classify(&self, frame: &str) -> Frame {
        classify(frame, self.channel, &self.symbol)
    }
}

/// The top-level fields that say what a frame is. Market data is never looked at.
#[derive(Deserialize)]
struct Peek {
    channel: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    message: Option<String>,
}

/// Only parsed for `subscriptions` frames, which are small.
#[derive(Deserialize)]
struct SubscriptionsReply {
    events: Vec<SubscriptionsEvent>,
}

#[derive(Deserialize)]
struct SubscriptionsEvent {
    subscriptions: HashMap<String, Vec<String>>,
}

/// Data:     `{"channel":"l2_data",...}`, `{"channel":"market_trades",...}`
/// Control:  `{"channel":"heartbeats",...}`, not about the instrument
/// Error:    `{"type":"error","message":"..."}`
/// Replies (live 2026-12-01), one per subscribe, in the order the subscribes were sent:
///   1. `{"subscriptions":{"level2":["BIP-20DEC30-CDE"]}}`, or `{"subscriptions":{}}` for
///      a bad product: Coinbase sends no error, it just leaves the product out
///   2. `{"subscriptions":{"heartbeats":["heartbeats"],"level2":[...]}}`
///
/// Reply 1 is the verdict. Reply 2 always lists `heartbeats`, which is how it's skipped.
fn classify(frame: &str, our_channel: &str, symbol: &str) -> Frame {
    let Ok(peek) = serde_json::from_str::<Peek>(frame) else {
        return Frame::default();
    };

    if peek.kind.as_deref() == Some("error") {
        return Frame {
            channel: Some(our_channel.to_string()),
            about_instrument: true,
            ack: Some(Ack::Rejected(
                peek.message.unwrap_or_else(|| "type: error".to_string()),
            )),
        };
    }

    match peek.channel.as_deref() {
        Some("subscriptions") => {
            let subscriptions = serde_json::from_str::<SubscriptionsReply>(frame)
                .ok()
                .and_then(|reply| reply.events.into_iter().next())
                .map(|event| event.subscriptions)
                .unwrap_or_default();
            let ack = if subscriptions.contains_key("heartbeats") {
                None
            } else if subscriptions
                .get(our_channel)
                .is_some_and(|products| products.iter().any(|p| p == symbol))
            {
                Some(Ack::Subscribed)
            } else {
                Some(Ack::Rejected(format!(
                    "{symbol} is missing from the {our_channel} subscriptions reply"
                )))
            };
            Frame {
                channel: peek.channel,
                about_instrument: ack.is_some(),
                ack,
            }
        }
        Some("l2_data" | "market_trades") => Frame {
            channel: peek.channel,
            about_instrument: true,
            ack: None,
        },
        _ => Frame {
            channel: peek.channel,
            about_instrument: false,
            ack: None,
        },
    }
}

/// Funding, open interest and index price for one product, every `rest_poll_secs`.
struct ProductPoller {
    url: String,
    instrument: String,
    interval: Duration,
    client: reqwest::Client,
}

#[async_trait]
impl RestFeed for ProductPoller {
    fn venue(&self) -> &'static str {
        "coinbase"
    }

    fn channel(&self) -> &str {
        "product"
    }

    fn instrument(&self) -> &str {
        &self.instrument
    }

    fn url(&self) -> &str {
        &self.url
    }

    fn interval(&self) -> Duration {
        self.interval
    }

    async fn poll(&self) -> anyhow::Result<Response> {
        let response = self
            .client
            .get(&self.url)
            .send()
            .await
            .context("request failed")?;
        let status = response.status().as_u16();
        let body = response.text().await.context("reading the body failed")?;
        Ok(Response { status, body })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BIP: &str = "BIP-20DEC30-CDE";

    #[test]
    fn first_reply_with_our_product_is_subscribed() {
        let f = classify(
            r#"{"channel":"subscriptions","sequence_num":1,"events":[{"subscriptions":{"level2":["BIP-20DEC30-CDE"]}}]}"#,
            "level2",
            BIP,
        );
        assert!(matches!(f.ack, Some(Ack::Subscribed)));
        assert!(f.about_instrument);
    }

    #[test]
    fn first_reply_without_our_product_is_rejected() {
        let f = classify(
            r#"{"channel":"subscriptions","sequence_num":0,"events":[{"subscriptions":{}}]}"#,
            "level2",
            BIP,
        );
        assert!(matches!(f.ack, Some(Ack::Rejected(_))));
    }

    #[test]
    fn heartbeats_reply_is_not_a_verdict() {
        let f = classify(
            r#"{"channel":"subscriptions","events":[{"subscriptions":{"heartbeats":["heartbeats"],"level2":["BIP-20DEC30-CDE"]}}]}"#,
            "level2",
            BIP,
        );
        assert!(f.ack.is_none());
        assert!(!f.about_instrument);
        assert_eq!(f.channel.as_deref(), Some("subscriptions"));
    }

    #[test]
    fn data_and_heartbeats() {
        let l2 = classify(
            r#"{"channel":"l2_data","sequence_num":11,"events":[]}"#,
            "level2",
            BIP,
        );
        assert!(l2.about_instrument && l2.ack.is_none());
        assert_eq!(l2.channel.as_deref(), Some("l2_data"));

        let hb = classify(
            r#"{"channel":"heartbeats","sequence_num":20,"events":[]}"#,
            "level2",
            BIP,
        );
        assert!(!hb.about_instrument && hb.ack.is_none());
    }

    #[test]
    fn error_frame_is_a_rejection() {
        let f = classify(
            r#"{"type":"error","message":"failure to subscribe"}"#,
            "market_trades",
            BIP,
        );
        match f.ack {
            Some(Ack::Rejected(why)) => assert_eq!(why, "failure to subscribe"),
            other => panic!("expected a rejection, got {other:?}"),
        }
    }
}
