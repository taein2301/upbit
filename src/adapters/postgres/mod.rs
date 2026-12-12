mod journal;
pub(crate) mod registration;
pub(crate) use journal::{Claim, Journal};

use crate::config::Storage;
use anyhow::{Context, Result, ensure};
use sqlx::{Connection, PgConnection};
use std::time::Duration;
use tokio::time::timeout;

const LOCK_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct AccountLock {
    session: Option<PgConnection>,
    keys: Vec<i64>,
    pub pid: i32,
}

impl AccountLock {
    pub async fn acquire(storage: &Storage, scopes: &[String]) -> Result<Self> {
        timeout(LOCK_TIMEOUT, async {
            let mut session = PgConnection::connect_with(&storage.connection_options()?)
                .await
                .context("cannot connect to PostgreSQL for account lock")?;
            let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut session)
                .await?;
            let mut lock = Self {
                session: Some(session),
                keys: Vec::new(),
                pid,
            };
            lock.extend(scopes).await?;
            Ok(lock)
        })
        .await
        .context("account lock timed out")?
    }

    pub async fn extend(&mut self, scopes: &[String]) -> Result<()> {
        let session = self.session.as_mut().context("account lock was lost")?;
        let rows: Vec<(i64, bool)> = timeout(
            LOCK_TIMEOUT,
            sqlx::query_as(
                "SELECT key, pg_try_advisory_lock(key) FROM (
                SELECT DISTINCT hashtextextended('runtime:live:' || scope, 0) AS key
                FROM unnest($1::text[]) AS scopes(scope) ORDER BY key
             ) ids WHERE NOT (key = ANY($2::bigint[]))",
            )
            .bind(scopes)
            .bind(&self.keys)
            .fetch_all(session),
        )
        .await
        .context("account lock timed out")??;
        ensure!(
            rows.iter().all(|(_, acquired)| *acquired),
            "another runtime owns this broker account"
        );
        self.keys.extend(rows.into_iter().map(|(key, _)| key));
        ensure!(!self.keys.is_empty(), "missing account lock identities");
        Ok(())
    }

    pub async fn check(&mut self) -> Result<()> {
        let session = self.session.as_mut().context("account lock was lost")?;
        // pg_locks splits the signed 64-bit advisory key into two unsigned OIDs.
        let query = sqlx::query_scalar::<_, bool>(
            "SELECT pg_backend_pid() = $1 AND NOT EXISTS (
                SELECT FROM unnest($2::bigint[]) AS keys(key)
                WHERE NOT EXISTS (SELECT FROM pg_catalog.pg_locks WHERE pid = $1 AND locktype = 'advisory'
                AND granted AND mode = 'ExclusiveLock' AND objsubid = 1
                AND classid::bigint = ((key >> 32) & 4294967295)
                AND objid::bigint = (key & 4294967295)))",
        );
        if matches!(
            timeout(
                LOCK_TIMEOUT,
                query.bind(self.pid).bind(&self.keys).fetch_one(session)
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
            timeout(
                LOCK_TIMEOUT,
                sqlx::query("SELECT pg_advisory_unlock_all()").execute(&mut session),
            )
            .await
            .context("releasing account lock timed out")??;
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
    // An upgrade must not initialize an empty journal alongside its pre-rename ledger.
    let old_journal: bool = sqlx::query_scalar(
        "SELECT to_regclass('order_intents') IS NULL AND EXISTS (
           SELECT FROM pg_namespace n JOIN pg_class c ON c.relnamespace = n.oid
           WHERE n.nspname::text = $1 || '_prod' AND c.relname = 'order_intents'
             AND c.relkind = 'r')",
    )
    .bind(schema)
    .fetch_one(&mut *tx)
    .await?;
    ensure!(
        !old_journal,
        "existing order journal in {schema}_prod; migrate it before starting with schema {schema}"
    );
    tx.commit().await?;
    sqlx::migrate!()
        .run(&mut *db)
        .await
        .context("order schema migration failed")?;
    Ok(())
}
