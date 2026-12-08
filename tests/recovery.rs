use anyhow::{Result, ensure};
use bigdecimal::BigDecimal;
use sqlx::{Connection, PgConnection, Row};
use std::{
    cell::Cell,
    str::FromStr,
    sync::atomic::{AtomicUsize, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use trading_runtime::{application, config, domain};
use trading_runtime::{
    application::{Broker, CancelOutcome, Identity, OrderPolicy, Runtime, SubmitOutcome},
    config::Storage,
    domain::{OrderIntent, OrderUpdate},
};

#[path = "../src/adapters/fixture.rs"]
mod fixture;
use fixture::FixtureBroker;

fn test_dsn() -> String {
    std::env::var("UPBIT_INTEGRATION_DATABASE_URL")
        .expect("UPBIT_INTEGRATION_DATABASE_URL must point to a disposable PostgreSQL database")
}

async fn start<'a, B: Broker>(
    storage: &Storage,
    account: &str,
    broker: &'a B,
) -> Result<Runtime<'a, B>> {
    Runtime::start(
        storage,
        account,
        broker,
        OrderPolicy {
            buy_enabled: true,
            ..OrderPolicy::default()
        },
    )
    .await
}

struct Database {
    storage: Storage,
    inspect: PgConnection,
}

impl Database {
    async fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let schema = format!(
            "upbit_test_{}_{}_{}",
            NEXT.fetch_add(1, Ordering::Relaxed),
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        );
        let storage = Storage::new(test_dsn(), schema.clone())?;
        let mut inspect = PgConnection::connect(&test_dsn()).await?;
        sqlx::query(&format!("SET search_path TO \"{schema}\""))
            .execute(&mut inspect)
            .await?;
        Ok(Self { storage, inspect })
    }
    async fn cleanup(mut self) -> Result<()> {
        sqlx::query(&format!(
            "DROP SCHEMA \"{}\" CASCADE",
            self.storage.schema()
        ))
        .execute(&mut self.inspect)
        .await?;
        Ok(())
    }
}

#[tokio::test]
async fn restart_recovers_order_without_resubmitting() -> Result<()> {
    let mut db = Database::new().await?;
    let broker = FixtureBroker::recording(&db.storage)?;
    let request = broker.request().clone();
    let account = broker.account_identity().await?.account_key;
    let mut first = start(&db.storage, &account, &broker).await?;
    assert_eq!(first.submit(&request).await?, SubmitOutcome::Unknown);
    assert_eq!(first.submit(&request).await?, SubmitOutcome::Unknown);
    let mut conflict = request.clone();
    conflict.quantity += 1;
    assert!(first.submit(&conflict).await.is_err());
    assert_eq!(broker.submit_calls(), 1);
    drop(first); // Lose the session as on a crash, without running shutdown.
    let mut second = start(&db.storage, &account, &broker).await?;
    let expected: serde_json::Value =
        serde_json::from_str(include_str!("../docs/fixtures/broker-order-recovery.json"))?;
    let expected = &expected["expected"];
    let broker_id = expected["broker_order_id"].as_str().unwrap();
    assert_eq!(
        second.submit(&request).await?,
        SubmitOutcome::Accepted(broker_id.to_owned())
    );
    second.refresh(broker_id).await?;
    second.cancel(broker_id).await?; // Fetches the duplicate update before requesting cancellation.
    let interim = sqlx::query("SELECT filled, remaining, cancelled_quantity FROM orders")
        .fetch_one(&mut db.inspect)
        .await?;
    assert_eq!(interim.get::<BigDecimal, _>("filled"), BigDecimal::from(3));
    assert_eq!(
        interim.get::<BigDecimal, _>("remaining"),
        BigDecimal::from(7)
    );
    assert!(
        interim
            .get::<Option<BigDecimal>, _>("cancelled_quantity")
            .is_none()
    );
    second.refresh(broker_id).await?;
    second.shutdown().await?;

    let row = sqlx::query(
        "SELECT i.outcome, o.*, (SELECT count(*) FROM fills) AS unique_fills
           FROM order_intents i JOIN orders o USING(account_key, client_order_id)",
    )
    .fetch_one(&mut db.inspect)
    .await?;
    assert_eq!(row.get::<String, _>("outcome"), expected["intent_outcome"]);
    assert_eq!(
        row.get::<String, _>("broker_order_id"),
        expected["broker_order_id"]
    );
    assert_eq!(row.get::<String, _>("status"), expected["status"]);
    for column in ["filled", "remaining", "cancelled_quantity", "average_price"] {
        assert_eq!(
            row.get::<BigDecimal, _>(column),
            BigDecimal::from_str(expected[column].as_str().unwrap())?
        );
    }
    assert_eq!(
        row.get::<i64, _>("unique_fills"),
        expected["unique_fills"].as_i64().unwrap()
    );
    assert_eq!(
        broker.submit_calls(),
        expected["submit_calls"].as_u64().unwrap()
    );
    assert_eq!(
        broker.cancel_calls(),
        expected["cancel_calls"].as_u64().unwrap()
    );
    db.cleanup().await
}

#[tokio::test]
async fn upgrading_a_first_release_journal_preserves_orders_and_fill_evidence() -> Result<()> {
    let mut db = Database::new().await?;
    let schema = db.storage.schema().to_owned();
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&mut db.inspect)
        .await?;
    let first_release = tempfile::tempdir()?;
    let migration = "0001_order_recovery.sql";
    std::fs::write(
        first_release.path().join(migration),
        include_bytes!("../migrations/0001_order_recovery.sql"),
    )?;
    sqlx::migrate::Migrator::new(first_release.path())
        .await?
        .run(&mut db.inspect)
        .await?;
    let account = format!("probe:test:{schema}");
    sqlx::query("INSERT INTO order_intents
        (account_key,client_order_id,symbol,side,kind,quantity,limit_price,currency,outcome,broker_order_id)
        VALUES ($1,'signal-001','TEST','BUY','LIMIT',10,9000,'KRW','accepted','BR-42')")
        .bind(&account).execute(&mut db.inspect).await?;
    sqlx::query("INSERT INTO orders
        (account_key,broker_order_id,client_order_id,status,filled,remaining,cancelled_quantity,average_price)
        VALUES ($1,'BR-42','signal-001','cancelled',3,0,7,8000)")
        .bind(&account).execute(&mut db.inspect).await?;
    sqlx::query(
        "INSERT INTO fills (account_key,broker_order_id,fill_id,cumulative_filled,average_price)
        VALUES ($1,'BR-42','F-1',3,8000)",
    )
    .bind(&account)
    .execute(&mut db.inspect)
    .await?;

    let broker = Probe::new(&schema);
    let mut runtime = start(&db.storage, &schema, &broker).await?;
    let case: serde_json::Value =
        serde_json::from_str(include_str!("../docs/fixtures/broker-order-recovery.json"))?;
    let intent = serde_json::from_value(case["request"].clone())?;
    assert_eq!(
        runtime.submit(&intent).await?,
        SubmitOutcome::Accepted("BR-42".into())
    );
    assert_eq!(broker.submitted.get(), 0);
    let preserved: bool = sqlx::query_scalar(
        "SELECT count(*) = 1 AND bool_and(
        o.status='cancelled' AND o.order_quantity=10 AND o.limit_price=9000
        AND o.filled=3 AND o.remaining=0 AND o.cancelled_quantity=7 AND o.average_price=8000
        AND f.fill_id='F-1' AND c.cumulative_filled=3 AND c.prior_filled=0
        AND c.turnover IS NULL AND c.fees IS NULL)
        FROM orders o JOIN fills f USING(account_key,broker_order_id)
        JOIN order_fill_changes c USING(account_key,broker_order_id) WHERE o.account_key=$1",
    )
    .bind(&account)
    .fetch_one(&mut db.inspect)
    .await?;
    assert!(preserved);
    runtime.shutdown().await?;
    db.cleanup().await
}

// Each independent test owns its canonical account as well as its SQL schema.
struct Probe {
    account: String,
    environment: &'static str,
    accepts: bool,
    cancels: Cell<usize>,
    submitted: Cell<usize>,
    looked_up: Cell<usize>,
    lookup_outage: Cell<bool>,
    terms_failure: Cell<Option<application::FatalBrokerError>>,
    terms_calls: Cell<usize>,
}

impl Probe {
    fn new(account: &str) -> Self {
        Self {
            account: account.into(),
            environment: "test",
            accepts: false,
            cancels: Cell::new(0),
            submitted: Cell::new(0),
            looked_up: Cell::new(0),
            lookup_outage: Cell::new(false),
            terms_failure: Cell::new(None),
            terms_calls: Cell::new(0),
        }
    }
}

impl Broker for Probe {
    async fn account_identity(&self) -> Result<Identity> {
        Ok(Identity::new(
            "probe",
            self.environment,
            &self.account,
            &self.account,
        ))
    }
    async fn terms(&self, intent: &OrderIntent, _: Option<&str>) -> Result<domain::OrderTerms> {
        let now = chrono::Utc::now();
        let step = BigDecimal::from_str("0.000000000000000001")?;
        self.terms_calls.set(self.terms_calls.get() + 1);
        let account = match self.terms_failure.take() {
            Some(application::FatalBrokerError::Authentication) => {
                return Err(
                    anyhow::Error::new(application::FatalBrokerError::Authentication)
                        .context("authenticated venue read failed"),
                );
            }
            Some(application::FatalBrokerError::AccountMismatch) => "different-account",
            None => &self.account,
        };
        Ok(domain::OrderTerms {
            canonical_account: account.to_owned(),
            symbol: intent.symbol.clone(),
            currency: intent.currency.clone(),
            checked_at: now,
            valid_until: now + chrono::Duration::minutes(1),
            market_open: true,
            supports_client_lookup: true,
            supports_kind: true,
            quantity_step: step.clone(),
            price_step: step,
            contract_multiplier: 1.into(),
            executable_price: Some(8000.into()),
            quote_at: Some(now),
            available_quantity: 1000.into(),
            notional_range: None,
            available_buying_power: Some(1000000.into()),
        })
    }
    async fn snapshot(&self, symbol: &str) -> Result<application::reconcile::AccountSnapshot> {
        use application::reconcile::{AccountSnapshot, OpenOrder};
        let open_orders = if self.accepts && self.submitted.get() > 0 {
            vec![OpenOrder {
                broker_order_id: "BR-probe".into(),
                remaining: 10.into(),
            }]
        } else {
            vec![]
        };
        Ok(AccountSnapshot {
            acquisition_cost: None,
            canonical_account: self.account.clone(),
            symbol: symbol.into(),
            observed_at: chrono::Utc::now(),
            holding: 10.into(),
            available: Some(10.into()),
            open_orders,
        })
    }
    async fn submit(&self, _: &OrderIntent) -> Result<SubmitOutcome> {
        self.submitted.set(self.submitted.get() + 1);
        Ok(if self.accepts {
            SubmitOutcome::Accepted("BR-probe".into())
        } else {
            SubmitOutcome::Unknown
        })
    }
    async fn lookup(&self, _: &str) -> Result<Option<String>> {
        self.looked_up.set(self.looked_up.get() + 1);
        ensure!(
            !self.lookup_outage.replace(false),
            "temporary lookup outage"
        );
        Ok(None)
    }
    async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
        Ok(OrderUpdate {
            turnover: None,
            fees: None,
            broker_order_id: id.into(),
            status: domain::Status::Open,
            filled: 0.into(),
            remaining: 10.into(),
            cancelled_quantity: None,
            average_price: None,
            fill_id: None,
        })
    }
    async fn cancel(&self, _: &str) -> Result<()> {
        self.cancels.set(self.cancels.get() + 1);
        anyhow::bail!("lost cancel acknowledgement")
    }
}

#[tokio::test]
async fn account_lock_spans_schemas_and_releases_at_shutdown() -> Result<()> {
    let db = Database::new().await?;
    let other = Database::new().await?;
    let broker = Probe::new(db.storage.schema());
    let first = start(&db.storage, &broker.account, &broker).await?;
    assert!(
        start(&other.storage, &broker.account, &broker)
            .await
            .is_err()
    );
    let independent = Probe::new(other.storage.schema());
    let second = start(&other.storage, &independent.account, &independent).await?;
    first.shutdown().await?;
    start(&db.storage, &broker.account, &broker)
        .await?
        .shutdown()
        .await?;
    second.shutdown().await?;
    other.cleanup().await?;
    db.cleanup().await
}

#[tokio::test]
async fn mismatch_and_lost_lock_prevent_broker_submission() -> Result<()> {
    let mut db = Database::new().await?;
    let broker = Probe::new(db.storage.schema());
    assert!(start(&db.storage, "wrong", &broker).await.is_err());
    let mut runtime = start(&db.storage, &broker.account, &broker).await?;
    let killed: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(runtime.backend_pid())
        .fetch_one(&mut db.inspect)
        .await?;
    ensure!(killed);
    assert!(
        runtime
            .submit(FixtureBroker::recording(&db.storage)?.request())
            .await
            .is_err()
    );
    assert_eq!(broker.submitted.get(), 0);
    db.cleanup().await
}

#[tokio::test]
async fn failed_audit_rolls_back_intent_before_transmission() -> Result<()> {
    let mut db = Database::new().await?;
    let broker = Probe::new(db.storage.schema());
    let mut runtime = start(&db.storage, &broker.account, &broker).await?;
    sqlx::query("ALTER TABLE operational_audit ADD CHECK (false) NOT VALID")
        .execute(&mut db.inspect)
        .await?;
    assert!(
        runtime
            .submit(FixtureBroker::recording(&db.storage)?.request())
            .await
            .is_err()
    );
    assert_eq!(broker.submitted.get(), 0);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM order_intents")
        .fetch_one(&mut db.inspect)
        .await?;
    assert_eq!(count, 0);
    runtime.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn fatal_credentials_or_other_account_response_stops_all_later_order_calls() -> Result<()> {
    use application::FatalBrokerError::{AccountMismatch, Authentication};
    for failure in [Authentication, AccountMismatch] {
        let db = Database::new().await?;
        let broker = Probe::new(db.storage.schema());
        let order = FixtureBroker::recording(&db.storage)?.request().clone();
        let mut runtime = start(&db.storage, &broker.account, &broker).await?;
        broker.terms_failure.set(Some(failure));
        for _ in 0..2 {
            let error = runtime.submit(&order).await.unwrap_err();
            assert!(error.is::<application::FatalBrokerError>());
        }
        assert_eq!(broker.submitted.get(), 0);
        assert_eq!(broker.terms_calls.get(), 1);
        runtime.shutdown().await?;
        db.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
async fn failed_acceptance_audit_preserves_broker_id_and_prevents_resubmission() -> Result<()> {
    let mut db = Database::new().await?;
    let mut broker = Probe::new(db.storage.schema());
    broker.accepts = true;
    let order = FixtureBroker::recording(&db.storage)?.request().clone();
    let mut runtime = start(&db.storage, &broker.account, &broker).await?;
    sqlx::query("ALTER TABLE operational_audit ADD CHECK (event <> 'accepted')")
        .execute(&mut db.inspect)
        .await?;
    let message = runtime.submit(&order).await.unwrap_err().to_string();
    assert!(message.contains("BR-probe") && message.contains(&order.client_order_id));
    runtime.shutdown().await?;
    let mut recovered = start(&db.storage, &broker.account, &broker).await?;
    assert_eq!(
        recovered.submit(&order).await?,
        SubmitOutcome::Accepted("BR-probe".into())
    );
    assert_eq!(broker.submitted.get(), 1);
    assert_eq!(broker.looked_up.get(), 0);
    recovered.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn missing_lookup_keeps_fractional_intent_without_resubmission() -> Result<()> {
    let mut db = Database::new().await?;
    let broker = Probe::new(db.storage.schema());
    let mut order = FixtureBroker::recording(&db.storage)?.request().clone();
    order.quantity = BigDecimal::from_str("0.000000000000000017")?;
    order.limit_price = Some(BigDecimal::from_str("9987.654321098765432109")?);
    let mut first = start(&db.storage, &broker.account, &broker).await?;
    first.submit(&order).await?;
    first.shutdown().await?;
    broker.lookup_outage.set(true);
    let mut second = start(&db.storage, &broker.account, &broker).await?;
    assert_eq!(broker.looked_up.get(), 1);
    assert_eq!(second.submit(&order).await?, SubmitOutcome::Unknown);
    second.shutdown().await?;
    let mut third = start(&db.storage, &broker.account, &broker).await?;
    assert_eq!(broker.looked_up.get(), 2);
    assert_eq!(third.submit(&order).await?, SubmitOutcome::Unknown);
    assert_eq!(broker.submitted.get(), 1);
    let row = sqlx::query("SELECT quantity, limit_price, outcome FROM order_intents")
        .fetch_one(&mut db.inspect)
        .await?;
    assert_eq!(row.get::<BigDecimal, _>("quantity"), order.quantity);
    assert_eq!(
        row.get::<Option<BigDecimal>, _>("limit_price"),
        order.limit_price
    );
    assert_eq!(row.get::<String, _>("outcome"), "unknown");
    third.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn recovery_does_not_attach_an_order_that_never_reached_the_broker() -> Result<()> {
    let db = Database::new().await?;
    let broker = FixtureBroker::recording(&db.storage)?;
    let probe = Probe::new(db.storage.schema());
    let mut first = start(&db.storage, &probe.account, &probe).await?;
    first.submit(broker.request()).await?;
    first.shutdown().await?;
    // The runtime has a durable intent but the recorded exchange never received it.
    assert_eq!(
        broker.lookup(&broker.request().client_order_id).await?,
        None
    );
    db.cleanup().await
}

#[tokio::test]
async fn lock_loss_at_intent_commit_fences_the_pending_send() -> Result<()> {
    let mut db = Database::new().await?;
    let broker = Probe::new(db.storage.schema());
    let mut runtime = start(&db.storage, &broker.account, &broker).await?;
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION terminate_lock() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_terminate_backend({}, 5000); RETURN NEW; END $$;
         CREATE CONSTRAINT TRIGGER stop_at_commit AFTER INSERT ON operational_audit
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION terminate_lock()",
        runtime.backend_pid()
    ))
    .execute(&mut db.inspect)
    .await?;
    assert!(
        runtime
            .submit(FixtureBroker::recording(&db.storage)?.request())
            .await
            .is_err()
    );
    let outcome: String = sqlx::query_scalar("SELECT outcome FROM order_intents")
        .fetch_one(&mut db.inspect)
        .await?;
    assert_eq!(outcome, "unknown");
    assert_eq!(broker.submitted.get(), 0);
    db.cleanup().await
}

#[tokio::test]
async fn identical_account_ids_in_separate_environments_have_independent_journals() -> Result<()> {
    let db = Database::new().await?;
    let sandbox = Probe::new(db.storage.schema());
    let production = Probe {
        environment: "production",
        ..Probe::new(&sandbox.account)
    };
    let request = FixtureBroker::recording(&db.storage)?.request().clone();
    let mut first = start(&db.storage, &sandbox.account, &sandbox).await?;
    first.submit(&request).await?;
    let mut second = start(&db.storage, &production.account, &production).await?;
    assert_eq!(production.looked_up.get(), 0);
    second.submit(&request).await?;
    assert_eq!(production.submitted.get(), 1);
    first.shutdown().await?;
    second.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn restart_surfaces_unconfirmed_cancellation_without_a_second_send() -> Result<()> {
    let db = Database::new().await?;
    let broker = Probe {
        accepts: true,
        ..Probe::new(db.storage.schema())
    };
    let request = FixtureBroker::recording(&db.storage)?.request().clone();
    let mut first = start(&db.storage, &broker.account, &broker).await?;
    first.submit(&request).await?;
    assert_eq!(first.cancel("BR-probe").await?, CancelOutcome::Unknown);
    first.shutdown().await?;
    let mut second = start(&db.storage, &broker.account, &broker).await?;
    let cancellation = second.cancel("BR-probe").await?;
    assert_eq!(cancellation, CancelOutcome::Unknown);
    assert_eq!(broker.cancels.get(), 1);
    second.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn previously_recorded_unsent_order_is_not_submitted_after_upgrade() -> Result<()> {
    let mut db = Database::new().await?;
    let broker = Probe {
        accepts: true,
        ..Probe::new(db.storage.schema())
    };
    let mut intent = FixtureBroker::recording(&db.storage)?.request().clone();
    let mut runtime = start(&db.storage, &broker.account, &broker).await?;
    sqlx::query(
        "INSERT INTO order_intents
         (account_key, client_order_id, symbol, side, kind, quantity, limit_price, currency, outcome)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'observed')",
    )
    .bind(format!("probe:test:{}", broker.account))
    .bind(&intent.client_order_id)
    .bind(&intent.symbol)
    .bind(intent.side.as_str())
    .bind(intent.kind.as_str())
    .bind(&intent.quantity)
    .bind(&intent.limit_price)
    .bind(&intent.currency)
    .execute(&mut db.inspect)
    .await?;
    assert!(matches!(
        runtime.submit(&intent).await?,
        SubmitOutcome::Blocked(_)
    ));
    assert_eq!(broker.submitted.get(), 0);
    intent.client_order_id = "new-order".into();
    assert_eq!(
        runtime.submit(&intent).await?,
        SubmitOutcome::Accepted("BR-probe".into())
    );
    assert_eq!(broker.submitted.get(), 1);
    runtime.shutdown().await?;
    db.cleanup().await
}

#[tokio::test]
async fn halt_and_limits_gate_new_submissions_while_allowing_existing_cancellations() -> Result<()>
{
    use application::OrderLimits;
    use domain::Side;
    let db = Database::new().await?;
    let broker = Probe {
        accepts: true,
        ..Probe::new(db.storage.schema())
    };
    let dir = tempfile::tempdir()?;
    let halt = dir.path().join("halt-orders");
    let policy = OrderPolicy {
        buy_enabled: true,
        sell_enabled: false,
        halt_file: halt.clone(),
        limits: OrderLimits {
            max_quantity: Some(10.into()),
            max_notional: Some(90_000.into()),
        },
    };
    let mut runtime = Runtime::start(&db.storage, &broker.account, &broker, policy).await?;
    let mut intent = FixtureBroker::recording(&db.storage)?.request().clone();
    assert_eq!(
        runtime.submit(&intent).await?,
        SubmitOutcome::Accepted("BR-probe".into())
    );
    intent.client_order_id = "large".into();
    intent.quantity += 1;
    assert!(
        matches!(runtime.submit(&intent).await?, SubmitOutcome::Blocked(reason) if reason.contains("quantity"))
    );
    intent.client_order_id = "expensive".into();
    intent.quantity = 10.into();
    intent.limit_price = Some(9001.into());
    assert!(
        matches!(runtime.submit(&intent).await?, SubmitOutcome::Blocked(reason) if reason.contains("value"))
    );
    intent.client_order_id = "disabled".into();
    intent.side = Side::Sell;
    assert!(
        matches!(runtime.submit(&intent).await?, SubmitOutcome::Blocked(reason) if reason.contains("direction"))
    );
    intent.client_order_id = "halted".into();
    intent.side = Side::Buy;
    std::fs::write(halt, "")?;
    assert!(
        matches!(runtime.submit(&intent).await?, SubmitOutcome::Blocked(reason) if reason.contains("halt-orders"))
    );
    assert_eq!(runtime.cancel("BR-probe").await?, CancelOutcome::Unknown);
    assert_eq!(broker.submitted.get(), 1);
    assert_eq!(broker.cancels.get(), 1);
    runtime.shutdown().await?;
    db.cleanup().await
}

#[path = "recovery/venue.rs"]
mod venue;
