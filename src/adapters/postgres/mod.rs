mod journal;
pub(crate) use journal::{Claim, Journal};

use crate::config::Storage;
use anyhow::{Context, Result, ensure};
use sqlx::{Connection, PgConnection, Row};
use std::time::Duration;
use tokio::time::timeout;

const LOCK_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct AccountLock {
    session: Option<PgConnection>,
    key: i64,
    pub pid: i32,
}

impl AccountLock {
    pub async fn acquire(storage: &Storage, identity: &str) -> Result<Self> {
        timeout(LOCK_TIMEOUT, async {
            let mut session = PgConnection::connect_with(&storage.connection_options()?)
                .await
                .context("cannot connect to PostgreSQL for account lock")?;
            let key: i64 = sqlx::query_scalar("SELECT hashtextextended($1, 0)")
                .bind(identity)
                .fetch_one(&mut session)
                .await?;
            let row =
                sqlx::query("SELECT pg_backend_pid() AS pid, pg_try_advisory_lock($1) AS acquired")
                    .bind(key)
                    .fetch_one(&mut session)
                    .await?;
            ensure!(
                row.get::<bool, _>("acquired"),
                "another runtime owns this broker account"
            );
            Ok(Self {
                session: Some(session),
                key,
                pid: row.get("pid"),
            })
        })
        .await
        .context("account lock timed out")?
    }

    pub async fn check(&mut self) -> Result<()> {
        let session = self.session.as_mut().context("account lock was lost")?;
        // pg_locks splits the signed 64-bit advisory key into two unsigned OIDs.
        let query = sqlx::query_scalar::<_, bool>(
            "SELECT pg_backend_pid() = $1 AND EXISTS (
                SELECT 1 FROM pg_catalog.pg_locks WHERE pid = $1 AND locktype = 'advisory'
                AND granted AND mode = 'ExclusiveLock' AND objsubid = 1
                AND classid::bigint = (($2::bigint >> 32) & 4294967295)
                AND objid::bigint = ($2::bigint & 4294967295))",
        );
        if matches!(
            timeout(
                LOCK_TIMEOUT,
                query.bind(self.pid).bind(self.key).fetch_one(session)
            )
            .await,
            Ok(Ok(true))
        ) {
            return Ok(());
        }
        self.session.take();
        anyhow::bail!("account lock was lost");
    }

    pub async fn release(mut self) -> Result<()> {
        if let Some(mut session) = self.session.take() {
            let released = timeout(
                LOCK_TIMEOUT,
                sqlx::query_scalar::<_, bool>("SELECT pg_advisory_unlock($1)")
                    .bind(self.key)
                    .fetch_one(&mut session),
            )
            .await
            .context("releasing account lock timed out")??;
            ensure!(released, "account lock was lost before shutdown");
            timeout(LOCK_TIMEOUT, session.close())
                .await
                .context("closing account lock timed out")??;
        }
        Ok(())
    }
}

async fn migrate(storage: &Storage) -> Result<PgConnection> {
    let mut db = PgConnection::connect_with(&storage.connection_options()?)
        .await
        .context("cannot connect to the order database")?;
    initialize_schema(&mut db, storage).await?;
    Ok(db)
}

pub async fn initialize_schema(db: &mut PgConnection, storage: &Storage) -> Result<()> {
    let mut tx = db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('order-schema:' || $1, 0))")
        .bind(storage.schema())
        .execute(&mut *tx)
        .await?;
    // Storage validates the identifier, including PostgreSQL's 63-byte limit.
    let schema = storage.schema();
    sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
        .execute(&mut *tx)
        .await?;
    sqlx::query(&format!("SET search_path TO \"{schema}\""))
        .execute(&mut *tx)
        .await?;
    let compatible: bool = sqlx::query_scalar(
        "SELECT current_schema()::text = $1 AND (to_regclass('_sqlx_migrations') IS NOT NULL
         OR NOT EXISTS (SELECT 1 FROM pg_class WHERE relnamespace = current_schema()::regnamespace))")
        .bind(schema).fetch_one(&mut *tx).await?;
    ensure!(
        compatible,
        "expected an empty or previously migrated order schema"
    );
    tx.commit().await?;
    sqlx::migrate!()
        .run(&mut *db)
        .await
        .context("order schema migration failed")?;
    Ok(())
}
