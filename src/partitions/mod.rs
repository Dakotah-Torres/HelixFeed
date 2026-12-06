//! partitions: keeps `raw_messages`' daily partitions in step with the calendar.
//!
//! - Creates a partition for today and each of the next `days_ahead` days.
//! - Drops a day only when it's past `raw_retention_days` **and** every venue in it has
//!   `ok` for every step in `REQUIRED_STEPS` in `day_status`.
//! - Reports whether `raw_messages_default` has rows (it never should).
//!
//! It never deletes rows. Dropping a whole partition gives its space back immediately,
//! which `DELETE` doesn't (that's what bloated v1's raw table).

use anyhow::Context;
use chrono::{Days, NaiveDate};
use sqlx::postgres::{PgConnection, PgPool};
use sqlx::AssertSqlSafe;

pub const PARENT_TABLE: &str = "raw_messages";
pub const DEFAULT_PARTITION: &str = "raw_messages_default";
const PARTITION_PREFIX: &str = "raw_messages_";

/// Every step that must be `ok` for a venue before its raw day can be dropped.
pub const REQUIRED_STEPS: [&str; 3] = ["normalize", "derive", "archive"];

/// Creating or dropping a partition briefly locks `raw_messages`. If an insert holds the
/// table longer than this, give up and let the next run retry, instead of making every
/// later insert queue up behind us.
const SET_DDL_LOCK_TIMEOUT: &str = "SET lock_timeout = '5s'";

pub fn partition_name(day: NaiveDate) -> String {
    format!("{PARTITION_PREFIX}{}", day.format("%Y%m%d"))
}

/// `raw_messages_20261201` → 2026-12-01. Anything else (like the default partition) → None.
pub fn parse_partition_name(name: &str) -> Option<NaiveDate> {
    let digits = name.strip_prefix(PARTITION_PREFIX)?;
    NaiveDate::parse_from_str(digits, "%Y%m%d").ok()
}

/// Today through today + `days_ahead`, minus the days that already exist.
pub fn days_to_create(today: NaiveDate, days_ahead: u32, existing: &[NaiveDate]) -> Vec<NaiveDate> {
    (0..=u64::from(days_ahead))
        .map(|offset| today + Days::new(offset))
        .filter(|day| !existing.contains(day))
        .collect()
}

/// Existing days older than the retention window: with 7 days, on 2026-12-10 that's
/// 2026-12-02 and earlier (2026-12-02 closed on 12-03, a full 7 days ago).
pub fn past_retention(
    today: NaiveDate,
    retention_days: u32,
    existing: &[NaiveDate],
) -> Vec<NaiveDate> {
    let cutoff = today - Days::new(u64::from(retention_days));
    let mut days: Vec<NaiveDate> = existing
        .iter()
        .copied()
        .filter(|day| *day < cutoff)
        .collect();
    days.sort();
    days
}

/// What one run did (or, with `dry_run`, would do).
#[derive(Debug)]
pub struct Report {
    pub dry_run: bool,
    pub created: Vec<NaiveDate>,
    pub dropped: Vec<NaiveDate>,
    /// Past retention but kept, with the `venue/step` pairs still missing.
    pub waiting: Vec<(NaiveDate, Vec<String>)>,
    pub default_has_rows: bool,
}

impl Report {
    pub fn print(&self) {
        let (create, drop) = if self.dry_run {
            ("would create", "would drop")
        } else {
            ("created", "dropped")
        };
        for day in &self.created {
            println!("partitions: {create} {}", partition_name(*day));
        }
        for day in &self.dropped {
            println!("partitions: {drop} {}", partition_name(*day));
        }
        for (day, missing) in &self.waiting {
            println!(
                "partitions: keeping {} past retention, waiting on {}",
                partition_name(*day),
                missing.join(", ")
            );
        }
        if self.default_has_rows {
            println!("partitions: WARNING {DEFAULT_PARTITION} has rows, so some day had no partition when data arrived");
        }
        if self.created.is_empty()
            && self.dropped.is_empty()
            && self.waiting.is_empty()
            && !self.default_has_rows
        {
            println!("partitions: nothing to do");
        }
    }
}

pub async fn run(
    pool: &PgPool,
    config: &crate::config::PartitionsConfig,
    today: NaiveDate,
    dry_run: bool,
) -> anyhow::Result<Report> {
    let existing = existing_days(pool).await?;
    let created = days_to_create(today, config.days_ahead, &existing);

    let mut dropped = Vec::new();
    let mut waiting = Vec::new();
    for day in past_retention(today, config.raw_retention_days, &existing) {
        let missing = missing_steps(pool, day).await?;
        if missing.is_empty() {
            dropped.push(day);
        } else {
            waiting.push((day, missing));
        }
    }

    if !dry_run {
        // One connection for all DDL, so the lock timeout applies to every statement.
        let mut conn = pool.acquire().await?;
        sqlx::query(SET_DDL_LOCK_TIMEOUT)
            .execute(&mut *conn)
            .await?;
        for day in &created {
            create_partition(&mut conn, *day).await?;
        }
        for day in &dropped {
            drop_partition(&mut conn, *day).await?;
        }
    }

    let default_has_rows = default_has_rows(pool).await?;

    Ok(Report {
        dry_run,
        created,
        dropped,
        waiting,
        default_has_rows,
    })
}

/// Days that currently have a partition, read from Postgres's own catalog.
async fn existing_days(pool: &PgPool) -> anyhow::Result<Vec<NaiveDate>> {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT c.relname::text
         FROM pg_inherits i
         JOIN pg_class c ON c.oid = i.inhrelid
         WHERE i.inhparent = $1::regclass",
    )
    .bind(PARENT_TABLE)
    .fetch_all(pool)
    .await
    .context("listing raw_messages partitions")?;

    Ok(names
        .iter()
        .filter_map(|name| parse_partition_name(name))
        .collect())
}

/// `venue/step` pairs that aren't `ok` yet for `day`. The venues are whichever ones
/// actually have rows in that day's partition. An empty partition has nothing missing.
async fn missing_steps(pool: &PgPool, day: NaiveDate) -> anyhow::Result<Vec<String>> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT v.venue, s.step
         FROM (SELECT DISTINCT venue FROM raw_messages WHERE day = $1) v
         CROSS JOIN unnest($2::text[]) AS s(step)
         WHERE NOT EXISTS (
             SELECT 1 FROM day_status d
             WHERE d.day = $1 AND d.venue = v.venue AND d.step = s.step AND d.status = 'ok'
         )
         ORDER BY v.venue, s.step",
    )
    .bind(day)
    .bind(&REQUIRED_STEPS[..])
    .fetch_all(pool)
    .await
    .with_context(|| format!("checking day_status for {day}"))?;

    Ok(rows
        .into_iter()
        .map(|(venue, step)| format!("{venue}/{step}"))
        .collect())
}

async fn create_partition(conn: &mut PgConnection, day: NaiveDate) -> anyhow::Result<()> {
    // DDL can't take bind parameters. The name and bounds come from a NaiveDate,
    // never from outside input, so formatting them in is safe (hence AssertSqlSafe).
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {name} PARTITION OF {PARENT_TABLE}
         FOR VALUES FROM ('{day}') TO ('{next}')",
        name = partition_name(day),
        next = day + Days::new(1),
    );
    sqlx::query(AssertSqlSafe(sql))
        .execute(&mut *conn)
        .await
        .with_context(|| format!("creating {}", partition_name(day)))?;
    Ok(())
}

async fn drop_partition(conn: &mut PgConnection, day: NaiveDate) -> anyhow::Result<()> {
    let sql = format!("DROP TABLE IF EXISTS {}", partition_name(day));
    sqlx::query(AssertSqlSafe(sql))
        .execute(&mut *conn)
        .await
        .with_context(|| format!("dropping {}", partition_name(day)))?;
    Ok(())
}

async fn default_has_rows(pool: &PgPool) -> anyhow::Result<bool> {
    let has_rows: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM raw_messages_default)")
        .fetch_one(pool)
        .await
        .context("checking the default partition")?;
    Ok(has_rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    #[test]
    fn partition_names_round_trip() {
        assert_eq!(partition_name(d("2026-12-01")), "raw_messages_20261201");
        assert_eq!(
            parse_partition_name("raw_messages_20261201"),
            Some(d("2026-12-01"))
        );
        assert_eq!(parse_partition_name(DEFAULT_PARTITION), None);
        assert_eq!(parse_partition_name("raw_messages_2026120"), None);
    }

    #[test]
    fn creates_today_and_days_ahead_that_are_missing() {
        let existing = [d("2026-12-01"), d("2026-12-02")];
        assert_eq!(
            days_to_create(d("2026-12-01"), 3, &existing),
            vec![d("2026-12-03"), d("2026-12-04")]
        );
    }

    #[test]
    fn crosses_month_and_year_boundaries() {
        assert_eq!(
            days_to_create(d("2026-12-30"), 2, &[]),
            vec![d("2026-12-30"), d("2026-12-31"), d("2027-01-01")]
        );
    }

    #[test]
    fn retention_keeps_the_last_n_full_days() {
        let existing = [
            d("2026-12-01"),
            d("2026-12-02"),
            d("2026-12-03"),
            d("2026-12-10"),
        ];
        assert_eq!(
            past_retention(d("2026-12-10"), 7, &existing),
            vec![d("2026-12-01"), d("2026-12-02")]
        );
    }
}
