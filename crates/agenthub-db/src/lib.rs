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

/// Commits `tx` when `result` is `Ok` and otherwise awaits its rollback.
///
/// Dropping a sqlx `Transaction` only queues ROLLBACK for the connection's next
/// use, so its row locks outlive the error. Lease acquisition walks candidates
/// with `FOR UPDATE SKIP LOCKED`, and such a stale lock reads as a phantom
/// `LeaseConflict`: a spurious `PoolBusy` or an avoidable paid HTTP fallback.
async fn settle<T>(tx: Tx<'_>, result: Result<T, DbError>) -> Result<T, DbError> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            // The caller needs the domain error. If ROLLBACK itself fails, sqlx keeps
            // the transaction open and Drop queues the rollback as before.
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

fn dedicated_listener_options(app_pool: &PgPool) -> sqlx::postgres::PgConnectOptions {
    (*app_pool.connect_options()).clone()
}

/// Dedicated PostgreSQL LISTEN/NOTIFY connection isolated from the application pool.
pub struct DedicatedPgListener {
    listener: sqlx::postgres::PgListener,
    pool: PgPool,
}

impl DedicatedPgListener {
    /// Connect using a dedicated 1-connection pool cloned from `app_pool` options so listeners
    /// never consume slots from the application pool.
    pub async fn connect(app_pool: &PgPool, channel: &str) -> Result<Self, sqlx::Error> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect_with(dedicated_listener_options(app_pool))
            .await?;
        let mut listener = match sqlx::postgres::PgListener::connect_with(&pool).await {
            Ok(listener) => listener,
            Err(err) => {
                pool.close().await;
                return Err(err);
            }
        };
        if let Err(err) = listener.listen(channel).await {
            drop(listener);
            pool.close().await;
            return Err(err);
        }
        Ok(Self { listener, pool })
    }

    pub async fn try_recv(
        &mut self,
    ) -> Result<Option<sqlx::postgres::PgNotification>, sqlx::Error> {
        self.listener.try_recv().await
    }

    pub async fn close(self) {
        drop(self.listener);
        self.pool.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[tokio::test]
    async fn embedded_migrations_match_the_ordered_sql_files() -> TestResult {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../migrations");
        let disk = Migrator::new(dir.as_path()).await?;
        let files = std::fs::read_dir(dir)?
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "sql"))
            .count();
        assert_eq!(files, disk.iter().len(), "SQL file ignored by sqlx");
        assert_eq!(files, MIGRATOR.iter().len(), "stale embedded migrations");
        assert!(
            MIGRATOR
                .iter()
                .any(|m| m.version == 8 && m.description == "cli account concurrency")
        );
        for (index, (embedded, source)) in MIGRATOR.iter().zip(disk.iter()).enumerate() {
            assert_eq!(
                embedded.version,
                index as i64 + 1,
                "duplicate or missing migration"
            );
            assert_eq!(embedded.version, source.version);
            assert_eq!(embedded.description, source.description);
            assert_eq!(
                embedded.checksum, source.checksum,
                "migration {}",
                source.version
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn dedicated_listener_uses_separate_options_without_borrowing_from_app_pool() -> TestResult
    {
        let app_pool = PgPoolOptions::new().max_connections(2).connect_lazy(
            "postgres://postgres:postgres@127.0.0.1:5432/agenthub?application_name=app",
        )?;
        let listener_opts = dedicated_listener_options(&app_pool);
        assert_eq!(listener_opts.get_application_name(), Some("app"));
        let listener_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(listener_opts);
        assert_eq!(app_pool.options().get_max_connections(), 2);
        assert_eq!(listener_pool.options().get_max_connections(), 1);
        assert_eq!(app_pool.size(), 0);
        listener_pool.close().await;
        app_pool.close().await;
        Ok(())
    }
}
