use super::{
    Broker, CancelOutcome, OrderPolicy, SubmitOutcome,
    broker_session::BrokerSession,
    reconcile::{self, AccountSnapshot, Reconciliation},
};
use crate::{
    adapters::postgres::{AccountLock, Claim, Journal},
    config::Storage,
    domain::{Kind, OrderIntent, OrderTerms, Side, recent},
};
use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SaleScope {
    Standard,
    AvailablePosition,
    SinglePosition,
}

const BROKER_TIMEOUT: Duration = Duration::from_secs(5);

/// The single owner of a verified account. Exclusive method access serializes
/// broker writes, reconciliation and shutdown for this account.
pub struct Runtime<'a, B> {
    pub(crate) broker: Arc<BrokerSession<'a, B>>,
    pub(crate) policy: OrderPolicy,
    pub(crate) canonical_account: String,
    lock: AccountLock,
    pub(crate) journal: Journal,
}

impl<'a, B: Broker> Runtime<'a, B> {
    pub async fn start(
        storage: &Storage,
        expected_account: &str,
        broker: &'a B,
        policy: OrderPolicy,
    ) -> Result<Self> {
        Self::open(storage, expected_account, None, broker, policy).await
    }

    pub(crate) async fn configured(config: &crate::config::Config, broker: &'a B) -> Result<Self> {
        Self::open(
            &config.storage,
            &config.broker.account_key,
            Some((&config.broker.adapter, &config.broker.environment)),
            broker,
            config.policy.clone(),
        )
        .await
    }

    async fn open(
        storage: &Storage,
        expected_account: &str,
        expected_venue: Option<(&str, &str)>,
        broker: &'a B,
        policy: OrderPolicy,
    ) -> Result<Self> {
        policy.validate()?;
        let identity = timeout(BROKER_TIMEOUT, broker.account_identity())
            .await
            .context("broker identity timed out")??;
        if let Some((venue, environment)) = expected_venue {
            ensure!(
                identity.venue_matches(venue, environment),
                "authenticated broker or environment mismatch"
            );
        }
        let scope = identity.account_scope(expected_account)?;
        let key = format!("runtime:live:{scope}");
        let lock = AccountLock::acquire(storage, &key).await?;
        let journal = Journal::open(storage, scope).await?;
        let mut runtime = Self {
            broker: Arc::new(BrokerSession::new(
                broker,
                identity.canonical_account.clone(),
            )),
            policy,
            canonical_account: identity.canonical_account,
            lock,
            journal,
        };
        runtime.recover().await?;
        runtime.check_lock().await?;
        Ok(runtime)
    }

    pub fn backend_pid(&self) -> i32 {
        self.lock.pid
    }

    pub async fn check_lock(&mut self) -> Result<()> {
        self.broker.check()?;
        self.lock.check().await
    }

    pub(crate) async fn recover(&mut self) -> Result<()> {
        for client in self.journal.unresolved().await? {
            self.check_lock().await?;
            match timeout(BROKER_TIMEOUT, self.broker.lookup(&client)).await {
                Ok(Ok(Some(id))) => {
                    let original = self.journal.original(&client).await?;
                    self.record_result(&client, original.as_deref(), SubmitOutcome::Accepted(id))
                        .await?;
                }
                Ok(Ok(None)) => eprintln!("WARN unresolved order {client} requires reconciliation"),
                Ok(Err(_)) | Err(_) => {
                    self.broker.check()?;
                    log::warn!("lookup unavailable for {client}; keeping the order unresolved");
                }
            }
        }
        for id in self.journal.unconfirmed_cancels().await? {
            eprintln!(
                "WARN cancellation of broker order {id} is unconfirmed and requires reconciliation"
            );
        }
        Ok(())
    }

    pub async fn reconcile_symbol(
        &mut self,
        symbol: &str,
    ) -> Result<(Option<AccountSnapshot>, Reconciliation)> {
        self.reconcile_inventory(symbol, None).await
    }

    pub(super) async fn reconcile_inventory(
        &mut self,
        symbol: &str,
        inventory: Option<&BigDecimal>,
    ) -> Result<(Option<AccountSnapshot>, Reconciliation)> {
        self.check_lock().await?;
        let snapshot = timeout(BROKER_TIMEOUT, self.broker.snapshot(symbol)).await;
        self.broker.check()?;
        let db = &mut self.journal.db;
        let scope = &self.journal.account;
        let Ok(Ok(snapshot)) = snapshot else {
            return Ok((
                None,
                reconcile::unavailable(db, scope, symbol, Utc::now()).await?,
            ));
        };
        let result = reconcile::apply_verified(
            db,
            scope,
            &self.canonical_account,
            symbol,
            &snapshot,
            Utc::now(),
            inventory,
        )
        .await?;
        Ok((Some(snapshot), result))
    }

    pub async fn submit(&mut self, intent: &OrderIntent) -> Result<SubmitOutcome> {
        self.dispatch(intent, None, None, false, None).await
    }

    pub async fn revise(&mut self, original: &str, intent: &OrderIntent) -> Result<SubmitOutcome> {
        self.dispatch(intent, Some(original), None, false, None)
            .await
    }

    /// Manual Telegram sizing. Recheck executable terms, the market window and
    /// the original message timestamp immediately before sending the sized order.
    pub async fn market_order(
        &mut self,
        client: String,
        symbol: &str,
        currency: &str,
        side: Side,
        budget: Option<&BigDecimal>,
        sent_at: Option<DateTime<Utc>>,
    ) -> Result<SubmitOutcome> {
        if side == Side::Buy {
            ensure!(
                sent_at.is_some_and(|time| recent(time, Utc::now())),
                "manual buy requires a fresh message time"
            );
        }
        let mut intent = OrderIntent {
            client_order_id: client,
            symbol: symbol.to_owned(),
            currency: currency.to_owned(),
            side,
            kind: Kind::Market,
            quantity: 1.into(),
            limit_price: None,
        };
        let terms = self.terms(&intent, None).await?;
        intent.quantity = match side {
            Side::Buy => terms.affordable(budget.context("manual buy budget is required")?)?,
            Side::Sell => {
                let (snapshot, result) = self.reconcile_symbol(symbol).await?;
                ensure!(
                    !result.blocked,
                    "symbol reconciliation blocks emergency sale"
                );
                let snapshot = snapshot.context("account unavailable")?;
                ensure!(
                    snapshot.open_orders.is_empty(),
                    "existing order blocks emergency sale"
                );
                snapshot
                    .available
                    .context("unknown sellable quantity")?
                    .min(snapshot.holding)
                    .min(terms.available_quantity)
            }
        };
        self.dispatch(&intent, None, sent_at, side == Side::Sell, budget)
            .await
    }

    pub(super) async fn terms(
        &self,
        intent: &OrderIntent,
        original: Option<&str>,
    ) -> Result<OrderTerms> {
        timeout(BROKER_TIMEOUT, self.broker.terms(intent, original))
            .await
            .context("broker permissions timed out")?
            .context("broker order permissions unavailable")
    }

    pub(super) async fn preflight(
        &mut self,
        intent: &OrderIntent,
        original: Option<&str>,
        scope: SaleScope,
    ) -> Result<(OrderTerms, AccountSnapshot)> {
        let inventory = if self.broker.portfolio_buy_kind().is_some() {
            Some(
                self.portfolio_guard(intent, scope == SaleScope::SinglePosition)
                    .await?,
            )
        } else {
            None
        };
        if let Some(reason) = self.policy.block_reason(intent)? {
            anyhow::bail!(reason);
        }
        if intent.side == Side::Buy {
            let stopped: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM operator_controls WHERE account_key=$1 AND buy_stopped)")
                .bind(&self.journal.account).fetch_one(&mut self.journal.db).await?;
            ensure!(!stopped, "operator has stopped buys");
        }
        ensure!(
            !self.journal.unknown_for(&intent.symbol).await?,
            "symbol has an unresolved order"
        );
        if let Some(id) = original {
            ensure!(
                intent.side == Side::Sell
                    && intent.kind == Kind::Limit
                    && self.journal.can_amend(id, intent).await?,
                "only an open limit sell for the same instrument can be amended"
            );
            self.refresh(id).await?;
            ensure!(
                self.journal.can_amend(id, intent).await?,
                "order is no longer amendable"
            );
        }
        let (snapshot, result) = self
            .reconcile_inventory(&intent.symbol, inventory.as_ref())
            .await?;
        ensure!(
            !result.blocked,
            "{}",
            result
                .reason
                .as_deref()
                .unwrap_or("account reconciliation blocked")
        );
        let snapshot = snapshot.context("account snapshot unavailable")?;
        if scope != SaleScope::Standard {
            ensure!(
                snapshot.open_orders.is_empty()
                    && snapshot
                        .available
                        .as_ref()
                        .is_some_and(|v| v >= &intent.quantity)
                    && snapshot.holding >= intent.quantity,
                "emergency sale no longer matches available position"
            );
        }
        let terms = self.terms(intent, original).await?;
        let value = terms.validate_submission(
            &self.canonical_account,
            intent,
            Utc::now(),
            self.broker.portfolio_buy_kind().is_some() && original.is_none(),
        )?;
        ensure!(
            self.policy
                .limits
                .max_notional
                .as_ref()
                .is_none_or(|limit| value <= *limit),
            "order value exceeds the configured maximum"
        );
        Ok((terms, snapshot))
    }

    pub(super) async fn dispatch(
        &mut self,
        intent: &OrderIntent,
        original: Option<&str>,
        sent_at: Option<DateTime<Utc>>,
        emergency: bool,
        budget: Option<&BigDecimal>,
    ) -> Result<SubmitOutcome> {
        intent.validate()?;
        self.check_lock().await?;
        if let Some(existing) = self.journal.existing(intent, original).await? {
            return Ok(existing);
        }
        let scope = if emergency {
            SaleScope::AvailablePosition
        } else {
            SaleScope::Standard
        };
        let terms = self.preflight(intent, original, scope).await;
        self.send_checked(intent, original, sent_at, budget, terms, None)
            .await
    }

    pub(super) async fn send_checked(
        &mut self,
        intent: &OrderIntent,
        original: Option<&str>,
        sent_at: Option<DateTime<Utc>>,
        budget: Option<&BigDecimal>,
        terms: Result<(OrderTerms, AccountSnapshot)>,
        price_exit: Option<(i64, &str)>,
    ) -> Result<SubmitOutcome> {
        self.broker.check()?;
        if let Claim::Existing(result) = self.journal.claim(intent, original, price_exit).await? {
            return Ok(result);
        }
        self.check_lock().await?;
        let checks = terms.and_then(|(terms, snapshot)| {
            let now = Utc::now();
            ensure!(
                recent(snapshot.observed_at, now),
                "account snapshot expired before transmission"
            );
            let value = terms.validate_submission(
                &self.canonical_account,
                intent,
                now,
                self.broker.portfolio_buy_kind().is_some() && original.is_none(),
            )?;
            ensure!(
                budget.is_none_or(|limit| &value <= limit),
                "latest executable value exceeds manual order budget"
            );
            if self.broker.portfolio_buy_kind() == Some(intent.kind) && intent.side == Side::Buy {
                ensure!(
                    terms.available_quantity == intent.quantity,
                    "주문 가능 현금이 변경되어 매수를 중단했습니다"
                );
            }
            if let Some(t) = sent_at {
                ensure!(recent(t, now), "order signal is stale");
            }
            if let Some(reason) = self.policy.block_reason(intent)? {
                anyhow::bail!(reason);
            }
            Ok(())
        });
        let result = match checks {
            Err(e) => SubmitOutcome::Blocked(e.to_string()),
            Ok(()) => {
                let call = async {
                    match original {
                        Some(id) => self.broker.revise(id, intent).await,
                        None => self.broker.submit(intent).await,
                    }
                };
                match timeout(BROKER_TIMEOUT, call).await {
                    Ok(Ok(result)) => result,
                    _ => SubmitOutcome::Unknown,
                }
            }
        };
        self.record_result(&intent.client_order_id, original, result)
            .await
    }

    async fn record_result(
        &mut self,
        client: &str,
        original: Option<&str>,
        result: SubmitOutcome,
    ) -> Result<SubmitOutcome> {
        let mut total = None;
        if let (Some(old), SubmitOutcome::Accepted(id)) = (original, &result) {
            let evidence = timeout(
                BROKER_TIMEOUT,
                self.broker.amendment_evidence(client, old, id),
            )
            .await;
            let Ok(Ok(evidence)) = evidence else {
                // Recovery will retry the read-only amendment lookup, never the write.
                self.journal
                    .record(client, &SubmitOutcome::Unknown, None)
                    .await?;
                eprintln!(
                    "WARN amendment {client} acknowledged as {id}, awaiting confirmed quantities"
                );
                return Ok(SubmitOutcome::Unknown);
            };
            ensure!(
                evidence.total_quantity > 0,
                "broker returned invalid amended quantity"
            );
            if old != id {
                ensure!(
                    evidence.original_updates.last().is_some_and(|u| matches!(
                        u.status,
                        crate::domain::Status::Filled
                            | crate::domain::Status::Cancelled
                            | crate::domain::Status::Expired
                    )),
                    "replacement needs final broker evidence for the original order"
                );
                for update in &evidence.original_updates {
                    self.journal.observe(old, update).await?;
                }
                ensure!(
                    self.journal.tracked(old).await?.1,
                    "retired order has conflicting terminal evidence"
                );
            }
            total = Some(evidence.total_quantity);
        }
        self.journal
            .record(client, &result, total.as_ref())
            .await
            .with_context(|| match &result {
                SubmitOutcome::Accepted(id) => {
                    let message = format!("broker accepted order {id} for client {client}; verify the order journal and audit");
                    log::error!("{message}");
                    message
                }
                _ => "could not journal order result".into(),
            })?;
        Ok(result)
    }

    pub async fn refresh(&mut self, id: &str) -> Result<()> {
        self.check_lock().await?;
        let updates = timeout(BROKER_TIMEOUT, self.broker.fetch_updates(id))
            .await
            .context("broker status timed out")??;
        if updates.is_empty() {
            let cash: bool=sqlx::query_scalar("SELECT i.kind='MARKET_CASH' FROM orders o JOIN order_intents i USING (account_key,client_order_id) WHERE o.broker_order_id=$1 AND o.account_key=$2")
                .bind(id).bind(&self.journal.account).fetch_one(&mut self.journal.db).await?;
            ensure!(cash, "broker returned no order status");
        }
        for update in updates {
            self.journal.observe(id, &update).await?;
        }
        Ok(())
    }

    pub async fn track_open(&mut self) -> Result<usize> {
        self.check_lock().await?;
        let open = self.journal.open_orders().await?;
        for id in &open {
            self.refresh(id).await?;
        }
        Ok(open.len())
    }

    pub async fn cancel(&mut self, id: &str) -> Result<CancelOutcome> {
        self.check_lock().await?;
        let (client, terminal) = self.journal.tracked(id).await?;
        if terminal {
            return Ok(CancelOutcome::AlreadyTerminal);
        }
        self.refresh(id).await?;
        if let Some(existing) = self.journal.request_cancel(&client, id).await? {
            return Ok(existing);
        }
        self.check_lock().await?;
        let received = matches!(
            timeout(BROKER_TIMEOUT, self.broker.cancel(id)).await,
            Ok(Ok(()))
        );
        self.journal.cancel_result(&client, id, received).await?;
        Ok(if received {
            CancelOutcome::Received
        } else {
            CancelOutcome::Unknown
        })
    }

    /// Consumes the only request path. Calls already in progress complete
    /// before the owner can release its dedicated PostgreSQL session.
    pub async fn shutdown(self) -> Result<()> {
        self.lock.release().await
    }
}
