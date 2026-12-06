//! Live counters for Prometheus, served at `helixfeed.metrics_listen` as `/metrics`.
//! Every metric name is spelled in this file only: pipelines call `PipelineMetrics`
//! methods and never touch the `metrics` crate. docs/v2/monitoring.md says what each
//! metric means.

use metrics::{counter, gauge, Counter, Gauge};
use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;
use tracing::{error, info};

/// Starts the `/metrics` listener. `""` turns it off. A failure is logged and collection
/// carries on: monitoring must never stop the daemon. Without a listener every metric
/// call below is a no-op.
pub fn install(listen: &str) {
    if listen.is_empty() {
        info!("metrics: off (helixfeed.metrics_listen is empty)");
        return;
    }
    let addr: SocketAddr = match listen.parse() {
        Ok(addr) => addr,
        Err(e) => {
            error!("metrics: off, {listen:?} isn't an address: {e}");
            return;
        }
    };
    match PrometheusBuilder::new().with_http_listener(addr).install() {
        Ok(()) => info!("metrics: serving http://{addr}/metrics"),
        Err(e) => error!("metrics: off, couldn't start the listener on {addr}: {e}"),
    }
}

/// One pipeline's metrics. The handles are made once, when the pipeline starts, so
/// recording a message is a single atomic add instead of a registry lookup.
pub struct PipelineMetrics {
    /// `helixfeed_bytes_total`: payload bytes received.
    bytes: Counter,
    /// `helixfeed_messages_total`: messages received, heartbeats and acks included.
    messages: Counter,
    /// `helixfeed_last_message_timestamp_seconds`: when the last message arrived (Unix seconds).
    last_message: Gauge,
}

impl PipelineMetrics {
    pub fn new(venue: &'static str, channel: &str, instrument: &str) -> PipelineMetrics {
        // Every metric gets the same three labels, so Prometheus keeps one series per
        // pipeline and the dashboards can filter or group by any of them.
        let labels = [
            ("venue", venue.to_string()),
            ("channel", channel.to_string()),
            ("instrument", instrument.to_string()),
        ];
        PipelineMetrics {
            bytes: counter!("helixfeed_bytes_total", &labels),
            messages: counter!("helixfeed_messages_total", &labels),
            last_message: gauge!("helixfeed_last_message_timestamp_seconds", &labels),
        }
    }

    /// Call once for every message received, right after it's read.
    pub fn message(&self, bytes: usize, recv_ns: i64) {
        self.bytes.increment(bytes as u64);
        self.messages.increment(1);
        self.last_message.set(recv_ns as f64 / 1e9);
    }
}
