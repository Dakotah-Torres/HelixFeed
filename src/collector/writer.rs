//! The writer: one per pipeline. Takes rows off the pipeline's channel and inserts them
//! in batches. It never drops a row: if Postgres fails, it retries the same batch until
//! it works, and the pipeline's channel holds new rows in memory meanwhile.

use super::metrics::PipelineMetrics;
use super::{day_of, Backoff};
use anyhow::Context;
use sqlx::PgPool;
use std::time::Instant;
use tokio::sync::mpsc;
use tracing::{info, warn};

/// Most rows per insert. Big enough to keep up with an L3 burst, small enough that one
/// insert stays quick.
const MAX_BATCH: usize = 1000;

/// What a pipeline hands its writer.
#[derive(Debug)]
pub enum Row {
    Raw(RawRow),
    Event(EventRow),
}

/// One `raw_messages` row. `day` is worked out from `recv_ns` at insert time.
#[derive(Debug)]
pub struct RawRow {
    pub recv_ns: i64,
    pub session_id: i64,
    pub venue: &'static str,
    pub source: &'static str,
    pub channel: Option<String>,
    pub instrument: Option<String>,
    pub payload: String,
}

/// One `session_events` row.
#[derive(Debug)]
pub struct EventRow {
    pub session_id: i64,
    pub ts_ns: i64,
    pub venue: &'static str,
    pub source: &'static str,
    pub channel: Option<String>,
    pub instrument: Option<String>,
    pub event: SessionEvent,
    pub detail: Option<String>,
}

/// Must match the CHECK on `session_events.event` in the migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionEvent {
    Connecting,
    Connected,
    Subscribed,
    SubscribeError,
    StaleTimeout,
    Disconnected,
    TokenError,
    PollError,
}

impl SessionEvent {
    pub const ALL: [SessionEvent; 8] = [
        SessionEvent::Connecting,
        SessionEvent::Connected,
        SessionEvent::Subscribed,
        SessionEvent::SubscribeError,
        SessionEvent::StaleTimeout,
        SessionEvent::Disconnected,
        SessionEvent::TokenError,
        SessionEvent::PollError,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            SessionEvent::Connecting => "connecting",
            SessionEvent::Connected => "connected",
            SessionEvent::Subscribed => "subscribed",
            SessionEvent::SubscribeError => "subscribe_error",
            SessionEvent::StaleTimeout => "stale_timeout",
            SessionEvent::Disconnected => "disconnected",
            SessionEvent::TokenError => "token_error",
            SessionEvent::PollError => "poll_error",
        }
    }
}

/// Runs until every sender for `rx` is dropped (the pipeline stopped) and the channel is
/// empty, so a clean shutdown flushes everything.
pub async fn run(
    pool: PgPool,
    mut rx: mpsc::Receiver<Row>,
    name: String,
    metrics: PipelineMetrics,
) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    let mut written: u64 = 0;

    // recv() waits for the first row; try_recv() then takes whatever else is already
    // queued. Quiet feed: tiny batches, no waiting. Busy feed: full batches.
    while let Some(row) = rx.recv().await {
        batch.push(row);
        while batch.len() < MAX_BATCH {
            match rx.try_recv() {
                Ok(row) => batch.push(row),
                Err(_) => break,
            }
        }

        let rows = batch.len();
        let columns = Columns::from_rows(batch.drain(..));
        let mut backoff = Backoff::new();
        loop {
            let started = Instant::now();
            match insert(&pool, &columns).await {
                Ok(()) => {
                    metrics.batch_written(rows, started.elapsed());
                    break;
                }
                Err(e) => {
                    metrics.write_retry();
                    let wait = backoff.wait();
                    warn!(
                        "{name}: insert of {rows} rows failed, retrying in {wait:?} ({} more queued): {e:#}",
                        rx.len()
                    );
                    tokio::time::sleep(wait).await;
                }
            }
        }
        written += rows as u64;
    }
    info!("{name}: writer done, {written} rows written");
}

/// One transaction per batch, so a batch is either fully stored or not at all, and a
/// retry can't duplicate rows.
async fn insert(pool: &PgPool, columns: &Columns) -> anyhow::Result<()> {
    let (raw, events) = (&columns.raw, &columns.events);
    let mut tx = pool.begin().await.context("begin")?;
    if !raw.day.is_empty() {
        // One statement for the whole batch: each column goes in as one array, and
        // UNNEST turns the arrays back into rows. `ORDER BY i` keeps arrival order, so
        // `seq` follows the order messages were received.
        sqlx::query(
            "INSERT INTO raw_messages
                 (day, recv_ns, session_id, venue, source, channel, instrument, payload)
             SELECT day, recv_ns, session_id, venue, source, channel, instrument, payload
             FROM UNNEST($1::date[], $2::int8[], $3::int8[], $4::text[], $5::text[],
                         $6::text[], $7::text[], $8::text[])
                  WITH ORDINALITY
                  AS t(day, recv_ns, session_id, venue, source, channel, instrument, payload, i)
             ORDER BY i",
        )
        .bind(&raw.day)
        .bind(&raw.recv_ns)
        .bind(&raw.session_id)
        .bind(&raw.venue)
        .bind(&raw.source)
        .bind(&raw.channel)
        .bind(&raw.instrument)
        .bind(&raw.payload)
        .execute(&mut *tx)
        .await
        .context("inserting raw_messages")?;
    }
    if !events.session_id.is_empty() {
        sqlx::query(
            "INSERT INTO session_events
                 (session_id, ts_ns, venue, source, channel, instrument, event, detail)
             SELECT * FROM UNNEST($1::int8[], $2::int8[], $3::text[], $4::text[],
                                  $5::text[], $6::text[], $7::text[], $8::text[])",
        )
        .bind(&events.session_id)
        .bind(&events.ts_ns)
        .bind(&events.venue)
        .bind(&events.source)
        .bind(&events.channel)
        .bind(&events.instrument)
        .bind(&events.event)
        .bind(&events.detail)
        .execute(&mut *tx)
        .await
        .context("inserting session_events")?;
    }
    tx.commit().await.context("commit")?;
    Ok(())
}

/// A batch turned inside out: one Vec per column, ready to bind as arrays. Built once
/// per batch, so a retry doesn't copy every payload again.
#[derive(Default)]
struct Columns {
    raw: RawColumns,
    events: EventColumns,
}

impl Columns {
    fn from_rows(rows: impl Iterator<Item = Row>) -> Columns {
        let mut columns = Columns::default();
        for row in rows {
            match row {
                Row::Raw(r) => columns.raw.push(r),
                Row::Event(e) => columns.events.push(e),
            }
        }
        columns
    }
}

#[derive(Default)]
struct RawColumns {
    day: Vec<chrono::NaiveDate>,
    recv_ns: Vec<i64>,
    session_id: Vec<i64>,
    venue: Vec<&'static str>,
    source: Vec<&'static str>,
    channel: Vec<Option<String>>,
    instrument: Vec<Option<String>>,
    payload: Vec<String>,
}

impl RawColumns {
    fn push(&mut self, r: RawRow) {
        self.day.push(day_of(r.recv_ns));
        self.recv_ns.push(r.recv_ns);
        self.session_id.push(r.session_id);
        self.venue.push(r.venue);
        self.source.push(r.source);
        self.channel.push(r.channel);
        self.instrument.push(r.instrument);
        self.payload.push(r.payload);
    }
}

#[derive(Default)]
struct EventColumns {
    session_id: Vec<i64>,
    ts_ns: Vec<i64>,
    venue: Vec<&'static str>,
    source: Vec<&'static str>,
    channel: Vec<Option<String>>,
    instrument: Vec<Option<String>>,
    event: Vec<&'static str>,
    detail: Vec<Option<String>>,
}

impl EventColumns {
    fn push(&mut self, e: EventRow) {
        self.session_id.push(e.session_id);
        self.ts_ns.push(e.ts_ns);
        self.venue.push(e.venue);
        self.source.push(e.source);
        self.channel.push(e.channel);
        self.instrument.push(e.instrument);
        self.event.push(e.event.as_str());
        self.detail.push(e.detail);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ALL` feeds the per-event metrics. The match has no `_` arm, so a new variant
    /// stops this from compiling: that's the reminder to add it to `ALL` as well.
    #[test]
    fn all_lists_every_event() {
        for event in SessionEvent::ALL {
            match event {
                SessionEvent::Connecting
                | SessionEvent::Connected
                | SessionEvent::Subscribed
                | SessionEvent::SubscribeError
                | SessionEvent::StaleTimeout
                | SessionEvent::Disconnected
                | SessionEvent::TokenError
                | SessionEvent::PollError => {}
            }
        }
        let names: std::collections::HashSet<_> =
            SessionEvent::ALL.iter().map(|e| e.as_str()).collect();
        assert_eq!(names.len(), SessionEvent::ALL.len(), "duplicate in ALL");
    }
}
