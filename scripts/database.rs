//! Database and role creation shared by standalone initialization and clone provisioning.
use anyhow::{Context, Result, ensure};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use std::env;
use trading_runtime::config::Storage;

fn maintenance_options(target: &PgConnectOptions) -> Result<PgConnectOptions> {
    match env::var("DB_ADMIN_URL") {
        Ok(url) => {
            let admin: PgConnectOptions = url
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid DB_ADMIN_URL"))?;
            ensure!(
                admin.get_host() == target.get_host()
                    && admin.get_port() == target.get_port()
                    && admin.get_socket() == target.get_socket(),
                "DB_ADMIN_URL must use the same PostgreSQL host and port as the project"
            );
            Ok(admin)
        }
        Err(env::VarError::NotPresent) => Ok(target.clone().database("postgres")),
        Err(_) => anyhow::bail!("invalid DB_ADMIN_URL"),
    }
}

async fn ensure_login(db: &mut PgConnection, storage: &Storage, role: &str) -> Result<()> {
    let mut tx = db.begin().await?;
    // Several projects may use the same login even when their databases differ.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('create-role:' || $1, 0))")
        .bind(role)
        .execute(&mut *tx)
        .await?;
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=$1)")
        .bind(role)
        .fetch_one(&mut *tx)
        .await?;
    if !exists {
        let password = storage.configured_password()?.unwrap_or_default();
        sqlx::query("SET LOCAL password_encryption = 'scram-sha-256'")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "SELECT set_config('init_db.role', $1, true), set_config('init_db.password', $2, true)",
        )
        .bind(role)
        .bind(password)
        .execute(&mut *tx)
        .await?;
        // Keep the password out of the SQL sent by the client and its error output.
        let create = sqlx::query(
            "DO $$ BEGIN
                EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L',
                    current_setting('init_db.role'), NULLIF(current_setting('init_db.password'), ''));
             EXCEPTION WHEN duplicate_object OR unique_violation THEN
                IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=current_setting('init_db.role'))
                THEN RAISE; END IF;
             END $$"
        ).execute(&mut *tx).await;
        ensure!(
            create.is_ok(),
            "could not create project login; check the administrator's CREATEROLE permission and the configured role name"
        );
    }
    tx.commit().await?;
    Ok(())
}

pub async fn connect_or_create(storage: &Storage) -> Result<PgConnection> {
    let target = storage.connection_options()?;
    let name = target.get_database().unwrap_or(target.get_username());
    ensure!(
        !name.is_empty() && name.len() <= 63,
        "invalid PostgreSQL database name"
    );
    ensure!(
        !target.get_username().is_empty() && target.get_username().len() <= 63,
        "invalid PostgreSQL role name"
    );
    match PgConnection::connect_with(&target).await {
        Ok(existing) => return Ok(existing),
        Err(error) => match error.as_database_error().and_then(|e| e.code()).as_deref() {
            Some("3D000") => (),
            Some("28000" | "28P01") if env::var_os("DB_ADMIN_URL").is_some() => (),
            Some("28000" | "28P01") => return Err(error).context(
                "check the project DB credentials; supply DB_ADMIN_URL to create a missing login",
            ),
            _ => return Err(error).context("cannot connect to the project database"),
        },
    }
    let mut db = PgConnection::connect_with(&maintenance_options(&target)?).await
        .context("cannot connect to the maintenance database; set DB_ADMIN_URL to an administrator connection")?;
    ensure_login(&mut db, storage, target.get_username()).await?;
    // Verify the configured login before creating an owned database.
    match PgConnection::connect_with(&target).await {
        Ok(existing) => return Ok(existing),
        Err(error)
            if error.as_database_error().and_then(|e| e.code()).as_deref() == Some("3D000") => {}
        Err(error) => {
            return Err(error).context("cannot authenticate or connect as the project login");
        }
    }
    // CREATE DATABASE must run outside a transaction. This connection owns the lock.
    sqlx::query("SELECT pg_advisory_lock(hashtextextended('create-database:' || $1, 0))")
        .bind(name)
        .execute(&mut db)
        .await?;
    let create: Option<String> = sqlx::query_scalar(
        "SELECT format('CREATE DATABASE %I OWNER %I', $1::text, $2::text)
         WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = $1)",
    )
    .bind(name)
    .bind(target.get_username())
    .fetch_optional(&mut db)
    .await?;
    if let Some(sql) = create
        && let Err(error) = sqlx::query(&sql).execute(&mut db).await
    {
        // Initializers using different maintenance databases cannot share an advisory lock.
        let state = error.as_database_error().and_then(|e| e.code());
        if !matches!(state.as_deref(), Some("42P04" | "23505")) {
            return Err(error).context("could not create project database");
        }
    }
    db.close().await?;
    PgConnection::connect_with(&target)
        .await
        .context("cannot connect to the newly prepared project database")
}
