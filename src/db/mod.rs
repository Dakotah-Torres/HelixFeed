//! Postgres access shared by every program: the connection pool and the migrations.
//! Table-specific code lives with the program that owns the table.

use crate::config::{DatabaseConfig, DB_PASSWORD_ENV};
use anyhow::Context;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};

/// Everything in `migrations/`, compiled into the binary.
pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// `program` becomes the connection's `application_name`, so
/// `SELECT application_name, state, query FROM pg_stat_activity` shows which
/// program holds which connection.
pub async fn connect(
    config: &DatabaseConfig,
    program: &str,
    max_connections: u32,
) -> anyhow::Result<PgPool> {
    let password = std::env::var(DB_PASSWORD_ENV)
        .with_context(|| format!("{DB_PASSWORD_ENV} is not set"))?;

    let options = PgConnectOptions::new()
        .host(&config.host)
        .port(config.port)
        .database(&config.name)
        .username(&config.user)
        .password(&password)
        .application_name(program);

    PgPoolOptions::new()
        .max_connections(max_connections)
        .connect_with(options)
        .await
        .with_context(|| {
            format!(
                "connecting to postgres {}@{}:{}/{}",
                config.user, config.host, config.port, config.name
            )
        })
}
