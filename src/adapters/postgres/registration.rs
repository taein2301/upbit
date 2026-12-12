use super::migrate;
use crate::config::Config;
use anyhow::{Context, Result, ensure};
use sqlx::{Connection, PgConnection};

/// Look up the account to select before requesting the authenticated broker identity.
pub(crate) async fn selected_account(config: &Config) -> Result<Option<String>> {
    let mut db = migrate(&config.storage).await?;
    let history: Vec<(String, bool)> = sqlx::query_as(
        "SELECT account_scope, registered FROM broker_account_registration ORDER BY registered DESC",
    )
    .fetch_all(&mut db)
    .await?;
    let explicit = config.broker.selected_account();
    let prefix = format!("{}:{}:", config.broker.adapter, config.broker.environment);
    if let Some((scope, true)) = history.first() {
        let registered = scope
            .strip_prefix(&prefix)
            .context("registered account belongs to another broker or environment")?;
        ensure!(
            explicit.is_none_or(|key| key == registered),
            "configured account differs from the registered account"
        );
        return Ok(Some(registered.to_owned()));
    }
    if !history.is_empty() {
        let key = explicit
            .context("multiple historical accounts: select one using broker.account_key")?;
        ensure!(
            history
                .iter()
                .any(|(scope, _)| scope.strip_prefix(&prefix) == Some(key)),
            "selected account has no history in this schema"
        );
    }
    Ok(explicit.map(str::to_owned))
}

/// Keep the journal namespace across credential changes. Account-wide key membership
/// is sufficient for mutual exclusion, but an order proves access to this specific pocket.
pub(crate) async fn bind_upbit_account(
    db: &mut PgConnection,
    credential: &str,
    expected: Option<&str>,
    broker: &impl crate::application::Broker,
) -> Result<(String, Option<String>)> {
    const PREFIX: &str = "upbit:production:";
    let mut tx = db.begin().await?;
    sqlx::query("LOCK TABLE broker_account_registration IN EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    let rows: Vec<(String, bool, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT account_scope, registered, verified_pocket, verified_access_key FROM broker_account_registration",
    )
    .fetch_all(&mut *tx)
    .await?;
    let row = rows.iter().find(|r| r.1).or_else(|| {
        rows.iter()
            .find(|r| expected.is_some() && r.0.strip_prefix(PREFIX) == expected)
    });
    ensure!(
        row.is_some() || rows.is_empty(),
        "multiple historical accounts: select broker.account_key"
    );
    let (journal_key, mut pocket, known_key) = match row {
        Some((scope, _, pocket, key)) => (
            scope
                .strip_prefix(PREFIX)
                .context("registered account belongs to another broker or environment")?,
            pocket.clone(),
            key.as_deref(),
        ),
        None => (expected.unwrap_or(credential), None, None),
    };
    let scope = format!("{PREFIX}{journal_key}");
    ensure!(
        expected.is_none_or(|key| key == journal_key
            || key == credential
            || Some(key) == pocket.as_deref()),
        "configured account differs from the registered Upbit journal"
    );
    if credential != journal_key && known_key != Some(credential) {
        let order: Option<(String, String)> = sqlx::query_as(
            "SELECT client_order_id, broker_order_id FROM order_intents WHERE account_key=$1 AND outcome='accepted'
             ORDER BY created_at DESC, client_order_id LIMIT 1"
        ).bind(&scope).fetch_optional(&mut *tx).await?;
        pocket = verify_rotated_key(broker, journal_key, pocket, order).await?;
    }
    sqlx::query("INSERT INTO broker_account_registration(account_scope,registered,verified_pocket,verified_access_key)
        VALUES($1,true,$2,$3) ON CONFLICT(account_scope) DO UPDATE SET
        registered=true, verified_pocket=EXCLUDED.verified_pocket, verified_access_key=EXCLUDED.verified_access_key")
        .bind(&scope).bind(&pocket).bind(credential).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok((scope, pocket))
}

async fn verify_rotated_key(
    broker: &impl crate::application::Broker,
    journal_key: &str,
    pocket: Option<String>,
    order: Option<(String, String)>,
) -> Result<Option<String>> {
    let timeout = std::time::Duration::from_secs(5);
    if let Some((client, id)) = order {
        let found = tokio::time::timeout(timeout, broker.lookup(&client))
            .await
            .context("기존 업비트 주문 확인 시간 초과")??;
        ensure!(
            found.as_deref() == Some(id.as_str()),
            "현재 키로 기존 장부의 업비트 주문을 확인할 수 없습니다"
        );
        return Ok(pocket);
    }
    let verified = tokio::time::timeout(timeout, broker.legacy_pocket_key())
        .await
        .context("기존 업비트 포켓 확인 시간 초과")?
        .context("확인 가능한 기존 주문이 없습니다. 장부를 등록한 업비트 키로 기동하세요")?;
    ensure!(
        verified == pocket.as_deref().unwrap_or(journal_key),
        "authenticated pocket differs from the registered Upbit journal"
    );
    Ok(Some(verified))
}

/// Serialize competing first starts, including starts authenticated to different accounts.
pub(crate) async fn register_account(db: &mut PgConnection, scope: &str) -> Result<()> {
    let mut tx = db.begin().await?;
    sqlx::query("LOCK TABLE broker_account_registration IN EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await?;
    let registered: Option<String> = sqlx::query_scalar(
        "SELECT account_scope FROM broker_account_registration WHERE registered",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let matches = if let Some(registered) = registered {
        registered == scope
    } else {
        let result = sqlx::query(
            "INSERT INTO broker_account_registration (account_scope, registered)
             SELECT $1, true WHERE NOT EXISTS (SELECT FROM broker_account_registration)
                OR EXISTS (SELECT FROM broker_account_registration WHERE account_scope = $1)
             ON CONFLICT (account_scope) DO UPDATE SET registered = true",
        )
        .bind(scope)
        .execute(&mut *tx)
        .await?;
        result.rows_affected() == 1
    };
    tx.commit().await?;
    ensure!(
        matches,
        "authenticated account differs from the registered account or account history"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{INTEGRATION_DATABASE_URL, Storage};
    use std::time::{SystemTime, UNIX_EPOCH};

    struct Evidence {
        order: Option<&'static str>,
        pocket: Option<&'static str>,
    }

    impl crate::application::Broker for Evidence {
        async fn lookup(&self, client: &str) -> Result<Option<String>> {
            assert_eq!(client, "journal-client");
            Ok(self.order.map(str::to_owned))
        }
        async fn legacy_pocket_key(&self) -> Result<String> {
            self.pocket
                .map(str::to_owned)
                .context("no pocket permission")
        }
        async fn account_identity(&self) -> Result<crate::application::Identity> {
            unreachable!()
        }
        async fn submit(
            &self,
            _: &crate::domain::OrderIntent,
        ) -> Result<crate::application::SubmitOutcome> {
            unreachable!()
        }
        async fn fetch(&self, _: &str) -> Result<crate::domain::OrderUpdate> {
            unreachable!()
        }
        async fn cancel(&self, _: &str) -> Result<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn rotated_key_must_prove_the_same_order_or_the_recorded_pocket() -> Result<()> {
        let order = || Some(("journal-client".into(), "journal-order".into()));
        let same = Evidence {
            order: Some("journal-order"),
            pocket: None,
        };
        assert_eq!(
            verify_rotated_key(&same, "old-key", None, order()).await?,
            None
        );
        let wrong = Evidence {
            order: Some("other-order"),
            pocket: Some("other-pocket"),
        };
        assert!(
            verify_rotated_key(&wrong, "old-key", None, order())
                .await
                .is_err()
        );
        assert!(
            verify_rotated_key(&wrong, "old-key", Some("pocket".into()), None)
                .await
                .is_err()
        );
        let empty = Evidence {
            order: None,
            pocket: None,
        };
        assert!(
            verify_rotated_key(&empty, "old-key", None, order())
                .await
                .is_err()
        );
        assert!(
            verify_rotated_key(&empty, "old-key", None, None)
                .await
                .is_err()
        );
        let legacy = Evidence {
            order: None,
            pocket: Some("pocket"),
        };
        assert_eq!(
            verify_rotated_key(&legacy, "pocket", None, None).await?,
            Some("pocket".into())
        );
        Ok(())
    }

    #[tokio::test]
    async fn registered_journal_survives_rotation_only_after_broker_proof() -> Result<()> {
        let schema = format!(
            "key_registration_{}",
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        );
        let storage = Storage::new(std::env::var(INTEGRATION_DATABASE_URL)?, schema.clone())?;
        let mut db = migrate(&storage).await?;
        let legacy = "upbit:production:old-key";
        register_account(&mut db, legacy).await?;
        let no_proof = Evidence {
            order: None,
            pocket: None,
        };
        assert!(
            bind_upbit_account(&mut db, "new-key", None, &no_proof)
                .await
                .is_err()
        );
        assert_eq!(
            bind_upbit_account(&mut db, "old-key", None, &no_proof)
                .await?
                .0,
            legacy
        );
        sqlx::query("INSERT INTO order_intents(account_key,client_order_id,symbol,side,kind,quantity,limit_price,currency,outcome,broker_order_id)
                     VALUES($1,'journal-client','KRW-BTC','BUY','LIMIT',1,10000,'KRW','accepted','journal-order')")
            .bind(legacy).execute(&mut db).await?;
        let wrong_order = Evidence {
            order: Some("another-order"),
            pocket: None,
        };
        assert!(
            bind_upbit_account(&mut db, "new-key", None, &wrong_order)
                .await
                .is_err()
        );
        let same_order = Evidence {
            order: Some("journal-order"),
            pocket: None,
        };
        assert_eq!(
            bind_upbit_account(&mut db, "new-key", None, &same_order)
                .await?
                .0,
            legacy
        );
        assert_eq!(
            bind_upbit_account(&mut db, "new-key", Some("old-key"), &no_proof)
                .await?
                .0,
            legacy
        );
        assert!(
            bind_upbit_account(&mut db, "new-key", Some("unrelated"), &same_order)
                .await
                .is_err()
        );
        // A previous release could have registered only its main-pocket hash, with no orders.
        sqlx::query("UPDATE broker_account_registration SET account_scope='upbit:production:pocket', verified_pocket='pocket', verified_access_key=NULL")
            .execute(&mut db).await?;
        assert!(
            bind_upbit_account(&mut db, "rotated", None, &no_proof)
                .await
                .is_err()
        );
        let same_pocket = Evidence {
            order: None,
            pocket: Some("pocket"),
        };
        assert_eq!(
            bind_upbit_account(&mut db, "rotated", None, &same_pocket).await?,
            ("upbit:production:pocket".into(), Some("pocket".into()))
        );
        assert_eq!(
            bind_upbit_account(&mut db, "rotated", None, &no_proof)
                .await?
                .0,
            "upbit:production:pocket"
        );
        sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
            .execute(&mut db)
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_account_keys_exclude_owners_across_schemas() -> Result<()> {
        use super::super::AccountLock;
        let url = std::env::var(INTEGRATION_DATABASE_URL)?;
        let first = Storage::new(url.clone(), "first".into())?;
        let second = Storage::new(url, "second".into())?;
        let key = format!("upbit:production:{}", uuid::Uuid::new_v4());
        let added = format!("upbit:production:{}", uuid::Uuid::new_v4());
        let mut owner = AccountLock::acquire(&first, std::slice::from_ref(&key)).await?;
        let rotated = [added, key];
        assert!(AccountLock::acquire(&second, &rotated).await.is_err());
        owner.extend(&rotated).await?;
        owner.check().await?;
        owner.release().await?;
        AccountLock::acquire(&second, &rotated)
            .await?
            .release()
            .await
    }

    #[tokio::test]
    async fn concurrent_first_starts_register_one_owner_and_restarts_keep_it() -> Result<()> {
        let schema = format!(
            "account_registration_{}",
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        );
        let storage = Storage::new(std::env::var(INTEGRATION_DATABASE_URL)?, schema.clone())?;
        let mut a = migrate(&storage).await?;
        let mut b = migrate(&storage).await?;
        let (first, second) = tokio::join!(
            register_account(&mut a, "broker:production:a"),
            register_account(&mut b, "broker:production:b")
        );
        assert_ne!(first.is_ok(), second.is_ok());
        let winner = if first.is_ok() { "a" } else { "b" };
        let temp = tempfile::tempdir()?;
        let config_file = temp.path().join("config.yaml");
        let config = |selector: &str| -> Result<Config> {
            std::fs::write(
                &config_file,
                format!(
                    "trading: {{mode: live}}\nbroker: {{adapter: broker, credentials_env: {INTEGRATION_DATABASE_URL}{selector}}}\nstorage: {{dsn_env: {INTEGRATION_DATABASE_URL}, schema: {schema}}}"
                ),
            )?;
            Config::load(&config_file)
        };
        let auto = config("")?;
        assert_eq!(selected_account(&auto).await?.as_deref(), Some(winner));
        register_account(&mut b, &format!("broker:production:{winner}")).await?;
        assert!(
            selected_account(&config(", account_key: other")?)
                .await
                .is_err()
        );
        // Recreate the upgrade from a manual deployment with two historical accounts.
        sqlx::query("DROP TABLE broker_account_registration")
            .execute(&mut a)
            .await?;
        sqlx::query("INSERT INTO account_positions (account_key, symbol) VALUES ('broker:production:x','TEST'), ('broker:production:y','TEST')").execute(&mut a).await?;
        sqlx::raw_sql(include_str!(
            "../../../migrations/0009_broker_account_registration.sql"
        ))
        .execute(&mut a)
        .await?;
        assert!(selected_account(&auto).await.is_err());
        assert!(
            register_account(&mut a, "broker:production:new")
                .await
                .is_err()
        );
        assert_eq!(
            selected_account(&config(", account_key: y")?)
                .await?
                .as_deref(),
            Some("y")
        );
        register_account(&mut a, "broker:production:y").await?;
        assert_eq!(selected_account(&auto).await?.as_deref(), Some("y"));
        sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
            .execute(&mut a)
            .await?;
        Ok(())
    }
}
