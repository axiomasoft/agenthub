//! Transactional PostgreSQL repositories for AgentHub.
pub mod accounts;
pub mod api_accounts;
pub mod auth_sessions;
pub mod catalog;
pub mod clients;
pub mod error;
pub mod jobs;
pub mod lease;
pub mod outbox;
pub mod presets;
pub mod quotas;
pub mod retention;
pub mod uploaded_files;
pub mod ws_tickets;

pub use error::DbError;
use sqlx::{PgPool, Postgres, Transaction, migrate::Migrator};
pub static MIGRATOR: Migrator = sqlx::migrate!("../../migrations");

type Tx<'a> = Transaction<'a, Postgres>;
async fn begin(pool: &PgPool) -> Result<Tx<'_>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL lock_timeout = '2s'")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}
