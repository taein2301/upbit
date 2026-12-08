//! Prepare the order schema without starting the trading service.
mod database;

use anyhow::{Context, Result};
use std::{env, path::PathBuf};
use trading_runtime::{adapters::initialize_schema, config::Storage};

#[tokio::main]
async fn main() -> Result<()> {
    let path = PathBuf::from(
        env::args_os()
            .nth(1)
            .context("expected a config.yaml path")?,
    );
    let storage = Storage::from_config(&path)?;
    let mut db = database::connect_or_create(&storage).await?;
    initialize_schema(&mut db, &storage).await?;
    let name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&mut db)
        .await?;
    println!("Ready: {name} / {}", storage.schema());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_role_uses_the_same_uri_password_as_the_database_login() -> Result<()> {
        for (uri, expected) in [
            ("postgresql://app@localhost/store", None),
            (
                "postgresql://app:a%40b%2F%25@localhost/store",
                Some("a@b/%"),
            ),
            (
                "postgresql://app:old@localhost/store?password=n%2Bew",
                Some("n+ew"),
            ),
        ] {
            let storage = Storage::new(uri.into(), "store".into())?;
            assert_eq!(storage.configured_password()?.as_deref(), expected);
        }
        Ok(())
    }
}
