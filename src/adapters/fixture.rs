//! Recorded broker responses for the opt-in test CLI and the integration suite.
use crate::{
    application::{
        Broker, Identity, SubmitOutcome,
        reconcile::{AccountSnapshot, OpenOrder},
    },
    config::Storage,
    domain::{OrderIntent, OrderTerms, OrderUpdate},
};
use anyhow::{Context, Result, ensure};
use chrono::{Duration, Utc};
use serde::Deserialize;
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::cell::Cell;

#[derive(Deserialize)]
struct Recording {
    account_key: String,
    request: OrderIntent,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum Step {
    Submit {
        broker_result: String,
    },
    ProcessRestart,
    LookupByClientOrderId {
        client_order_id: String,
        broker_order_id: String,
    },
    OrderUpdate(Box<OrderUpdate>),
    Cancel {
        broker_order_id: String,
        broker_result: String,
    },
}

/// The broker returns cumulative observations from the JSON recording. Submit
/// and cancel counters count calls, including ones that violate the script.
pub struct FixtureBroker {
    record: Recording,
    exchange: PgPool,
    submits: Cell<u64>,
    cancels: Cell<u64>,
}

impl FixtureBroker {
    pub fn recording(storage: &Storage) -> Result<Self> {
        Ok(Self {
            record: serde_json::from_str(include_str!(
                "../../docs/fixtures/broker-order-recovery.json"
            ))?,
            exchange: PgPoolOptions::new().max_connections(1).connect_lazy_with(
                storage
                    .connection_options()?
                    .options([("search_path", storage.schema())]),
            ),

            submits: Cell::default(),
            cancels: Cell::default(),
        })
    }
    pub fn request(&self) -> &OrderIntent {
        &self.record.request
    }
    pub fn submit_calls(&self) -> u64 {
        self.submits.get()
    }
    pub fn cancel_calls(&self) -> u64 {
        self.cancels.get()
    }

    async fn position(&self) -> Result<Option<i32>> {
        let initialized: bool =
            sqlx::query_scalar("SELECT to_regclass('fixture_exchange') IS NOT NULL")
                .fetch_one(&self.exchange)
                .await?;
        if !initialized {
            return Ok(None);
        }
        Ok(
            sqlx::query_scalar("SELECT position FROM fixture_exchange WHERE client_order_id=$1")
                .bind(&self.request().client_order_id)
                .fetch_optional(&self.exchange)
                .await?,
        )
    }

    async fn advance(&self, position: i32) -> Result<()> {
        sqlx::query(
            "UPDATE fixture_exchange SET position=GREATEST(position,$2) WHERE client_order_id=$1",
        )
        .bind(&self.request().client_order_id)
        .bind(position)
        .execute(&self.exchange)
        .await?;
        Ok(())
    }

    fn after_restart(&self) -> Result<usize> {
        self.record
            .steps
            .iter()
            .position(|s| matches!(s, Step::ProcessRestart))
            .map(|i| i + 1)
            .context("fixture lacks restart marker")
    }
}

impl Broker for FixtureBroker {
    async fn account_identity(&self) -> Result<Identity> {
        Ok(Identity::new(
            "fixture",
            "test",
            &self.record.account_key,
            &self.record.account_key,
        ))
    }
    async fn terms(&self, intent: &OrderIntent, original: Option<&str>) -> Result<OrderTerms> {
        let request = self.request();
        let now = Utc::now();
        Ok(OrderTerms {
            canonical_account: self.record.account_key.clone(),
            symbol: request.symbol.clone(),
            currency: request.currency.clone(),
            checked_at: now,
            valid_until: now + Duration::minutes(1),
            market_open: true,
            supports_client_lookup: true,
            supports_kind: original.is_none() && intent == request,
            quantity_step: 1.into(),
            price_step: 1.into(),
            contract_multiplier: 1.into(),
            executable_price: request.limit_price.clone(),
            quote_at: Some(now),
            available_quantity: request.quantity.clone(),
            notional_range: None,
            available_buying_power: request.limit_price.as_ref().map(|p| p * &request.quantity),
        })
    }

    async fn snapshot(&self, symbol: &str) -> Result<AccountSnapshot> {
        ensure!(symbol == self.request().symbol, "fixture symbol mismatch");
        let position = self.position().await?.unwrap_or(0) as usize;
        let observed = self
            .record
            .steps
            .iter()
            .take(position)
            .rev()
            .find_map(|s| match s {
                Step::OrderUpdate(u) => Some(u),
                _ => None,
            });
        let holding = observed.map(|u| u.filled.clone()).unwrap_or_default();
        let remaining = observed
            .map(|u| u.remaining.clone())
            .unwrap_or_else(|| self.request().quantity.clone());
        let mut open_orders = Vec::new();
        if position > 0 && remaining > 0 {
            let id = self
                .record
                .steps
                .iter()
                .find_map(|s| match s {
                    Step::LookupByClientOrderId {
                        broker_order_id, ..
                    } => Some(broker_order_id.clone()),
                    _ => None,
                })
                .context("fixture missing broker order ID")?;
            open_orders.push(OpenOrder {
                broker_order_id: id,
                remaining,
            });
        }
        Ok(AccountSnapshot {
            acquisition_cost: None,
            canonical_account: self.record.account_key.clone(),
            symbol: symbol.into(),
            observed_at: Utc::now(),
            available: Some(holding.clone()),
            holding,
            open_orders,
        })
    }
    async fn submit(&self, intent: &OrderIntent) -> Result<SubmitOutcome> {
        self.submits.set(self.submits.get() + 1);
        ensure!(intent == self.request(), "unexpected fixture request");
        ensure!(
            matches!(self.record.steps.first(), Some(Step::Submit {broker_result}) if broker_result == "response_lost_after_acceptance"),
            "unexpected fixture submission"
        );
        // The fixture represents the remote exchange. Its acceptance commits
        // independently of the runtime journal and survives process restarts.
        let mut tx = self.exchange.begin().await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS fixture_exchange (client_order_id TEXT PRIMARY KEY, position INTEGER NOT NULL)")
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO fixture_exchange VALUES ($1, 1) ON CONFLICT DO NOTHING")
            .bind(&intent.client_order_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(SubmitOutcome::Unknown)
    }
    async fn lookup(&self, client: &str) -> Result<Option<String>> {
        if client != self.request().client_order_id || self.position().await?.is_none() {
            return Ok(None);
        }
        let lookup = self.after_restart()?;
        let Step::LookupByClientOrderId {
            client_order_id,
            broker_order_id,
        } = self
            .record
            .steps
            .get(lookup)
            .context("missing fixture lookup")?
        else {
            anyhow::bail!("missing recorded lookup response")
        };
        ensure!(client == client_order_id, "unexpected fixture customer ID");
        self.advance((lookup + 1).try_into()?).await?;
        Ok(Some(broker_order_id.clone()))
    }
    async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
        let position = self
            .position()
            .await?
            .context("order absent at fixture exchange")?;
        let i = usize::try_from(position)?;
        let update = match self.record.steps.get(i) {
            Some(Step::OrderUpdate(update)) => {
                ensure!(id == update.broker_order_id, "unexpected fixture broker ID");
                self.advance(position + 1).await?;
                update
            }
            // Status queries can repeat while awaiting cancel or after the final event.
            Some(Step::Cancel { .. }) | None => {
                let Some(Step::OrderUpdate(last)) = self.record.steps.get(i.saturating_sub(1))
                else {
                    anyhow::bail!("fixture has no previous order observation")
                };
                ensure!(id == last.broker_order_id, "unexpected fixture broker ID");
                last
            }
            _ => anyhow::bail!("fixture expected another operation"),
        };
        Ok((**update).clone())
    }
    async fn cancel(&self, id: &str) -> Result<()> {
        self.cancels.set(self.cancels.get() + 1);
        let position = self
            .position()
            .await?
            .context("order absent at fixture exchange")?;
        ensure!(
            matches!(self.record.steps.get(usize::try_from(position)?), Some(Step::Cancel {broker_order_id, broker_result}) if id == broker_order_id && broker_result == "received"),
            "unexpected fixture cancellation"
        );
        self.advance(position + 1).await
    }
}
