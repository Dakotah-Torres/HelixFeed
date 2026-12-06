//! Live counters for Prometheus, served at `helixfeed.metrics_listen` as `/metrics`.
//! Every metric name is spelled in this file only: pipelines call `PipelineMetrics`
//! methods and never touch the `metrics` crate. docs/v2/monitoring.md says what each
//! metric means.

use super::writer::SessionEvent;
use metrics::{counter, gauge, histogram, Counter, Gauge, Histogram};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use std::net::SocketAddr;
use std::time::Duration;
use tracing::{error, info};

const WRITE_BATCH_SECONDS: &str = "helixfeed_write_batch_seconds";
const WRITE_BATCH_ROWS: &str = "helixfeed_write_batch_rows";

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
    // Buckets make the two histograms real Prometheus histograms (summable across
    // pipelines) instead of summaries. Each value is a bucket's upper bound.
    let installed = PrometheusBuilder::new()
        .with_http_listener(addr)
        .set_buckets_for_metric(
            Matcher::Full(WRITE_BATCH_SECONDS.to_string()),
            &[
                0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0,
            ],
        )
        .and_then(|b| {
            b.set_buckets_for_metric(
                Matcher::Full(WRITE_BATCH_ROWS.to_string()),
                &[
                    1.0, 5.0, 10.0, 50.0, 100.0, 250.0, 500.0, 750.0, 999.0, 1000.0,
                ],
            )
        })
        .and_then(|b| b.install());
    match installed {
        Ok(()) => info!("metrics: serving http://{addr}/metrics"),
        Err(e) => {
            error!("metrics: off, couldn't start the listener on {addr}: {e}");
            return;
        }
    }

    // A constant 1 whose labels say which build is running. Pairs with CI deploys.
    gauge!(
        "helixfeed_build_info",
        "version" => env!("CARGO_PKG_VERSION"),
        "git_sha" => env!("HELIXFEED_GIT_SHA"),
    )
    .set(1.0);
}

/// One pipeline's metrics. The handles are made once, when the pipeline starts, so
/// recording a message is a single atomic add instead of a registry lookup. Cloning
/// shares the same handles, so the pipeline and its writer each get a copy.
#[derive(Clone)]
pub struct PipelineMetrics {
    /// `helixfeed_bytes_total`: payload bytes received.
    bytes: Counter,
    /// `helixfeed_messages_total`: messages received, heartbeats and acks included.
    messages: Counter,
    /// `helixfeed_last_message_timestamp_seconds`: when the last message arrived (Unix seconds).
    last_message: Gauge,
    /// `helixfeed_connected`: 1 while subscribed (WebSocket) or running (REST), else 0.
    connected: Gauge,
    /// `helixfeed_session_events_total`, one counter per event, in `SessionEvent::ALL` order.
    events: Vec<Counter>,
    /// `helixfeed_buffer_used`: rows waiting in the channel for the writer.
    buffer_used: Gauge,
    /// `helixfeed_rows_written_total`: raw and session-event rows committed.
    rows_written: Counter,
    /// `helixfeed_write_batch_seconds`: time per successful INSERT transaction.
    batch_seconds: Histogram,
    /// `helixfeed_write_batch_rows`: rows per batch.
    batch_rows: Histogram,
    /// `helixfeed_write_retries_total`: failed batch inserts, each one retried.
    retries: Counter,
}

impl PipelineMetrics {
    pub fn new(
        venue: &'static str,
        channel: &str,
        instrument: &str,
        buffer_capacity: usize,
    ) -> PipelineMetrics {
        // Every metric gets the same three labels, so Prometheus keeps one series per
        // pipeline and the dashboards can filter or group by any of them.
        let labels = [
            ("venue", venue.to_string()),
            ("channel", channel.to_string()),
            ("instrument", instrument.to_string()),
        ];

        // Registered up front, so each event shows as 0 from the start. A counter that
        // first appears at 1 hides its first increase from `increase()` and alerts.
        let events = SessionEvent::ALL
            .iter()
            .map(|event| {
                let mut with_event = labels.to_vec();
                with_event.push(("event", event.as_str().to_string()));
                counter!("helixfeed_session_events_total", &with_event)
            })
            .collect();

        gauge!("helixfeed_buffer_capacity", &labels).set(buffer_capacity as f64);

        PipelineMetrics {
            bytes: counter!("helixfeed_bytes_total", &labels),
            messages: counter!("helixfeed_messages_total", &labels),
            last_message: gauge!("helixfeed_last_message_timestamp_seconds", &labels),
            connected: gauge!("helixfeed_connected", &labels),
            events,
            buffer_used: gauge!("helixfeed_buffer_used", &labels),
            rows_written: counter!("helixfeed_rows_written_total", &labels),
            batch_seconds: histogram!(WRITE_BATCH_SECONDS, &labels),
            batch_rows: histogram!(WRITE_BATCH_ROWS, &labels),
            retries: counter!("helixfeed_write_retries_total", &labels),
        }
    }

    /// Call once for every message received, right after it's read.
    pub fn message(&self, bytes: usize, recv_ns: i64) {
        self.bytes.increment(bytes as u64);
        self.messages.increment(1);
        self.last_message.set(recv_ns as f64 / 1e9);
    }

    pub fn connected(&self, up: bool) {
        self.connected.set(if up { 1.0 } else { 0.0 });
    }

    /// Call for every row written to `session_events`.
    pub fn event(&self, event: SessionEvent) {
        // An event missing from `ALL` just isn't counted: a metric must never panic a
        // pipeline. The test in writer.rs keeps `ALL` complete.
        if let Some(i) = SessionEvent::ALL.iter().position(|e| *e == event) {
            self.events[i].increment(1);
        }
    }

    pub fn buffer_used(&self, rows: usize) {
        self.buffer_used.set(rows as f64);
    }

    /// Call after a batch commits.
    pub fn batch_written(&self, rows: usize, took: Duration) {
        self.rows_written.increment(rows as u64);
        self.batch_rows.record(rows as f64);
        self.batch_seconds.record(took.as_secs_f64());
    }

    /// Call when a batch insert fails and is about to be retried.
    pub fn write_retry(&self) {
        self.retries.increment(1);
    }
}
