use super::{Broker, Runtime, SubmitOutcome, execution::SaleScope};
use crate::domain::{LastTrade, PriceExit, Side};
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use chrono::Utc;
use std::time::Duration;
use tokio::time::timeout;

pub(super) struct ExitPosition {
    pub symbol: String,
    pub quantity: BigDecimal,
    pub cost: BigDecimal,
    pub period: i64,
}

impl<B: Broker> Runtime<'_, B> {
    async fn last_trade(&self, symbol: &str) -> Result<LastTrade> {
        timeout(Duration::from_secs(5), self.broker.last_trade(symbol))
            .await
            .context("최근 체결가 조회 시간 초과")?
    }

    pub(super) async fn holding_period(&mut self, symbol: &str) -> Result<Option<i64>> {
        Ok(sqlx::query_scalar(
            "SELECT holding_period FROM account_positions
             WHERE account_key=$1 AND symbol=$2 AND block_reason IS NULL AND holding_period IS NOT NULL",
        ).bind(&self.journal.account).bind(symbol).fetch_optional(&mut self.journal.db).await?)
    }

    pub(super) async fn price_exit(
        &mut self,
        position: &ExitPosition,
        rule: &PriceExit,
        observed: Option<LastTrade>,
    ) -> Result<Option<(&'static str, SubmitOutcome)>> {
        if !self.policy.sell_enabled || !rule.enabled() {
            return Ok(None);
        }
        let symbol = &position.symbol;
        let trade = match observed {
            Some(trade) => trade,
            None => self.last_trade(symbol).await?,
        };
        if rule
            .reason(&position.quantity, &position.cost, &trade, Utc::now())
            .is_none()
        {
            return Ok(None);
        }
        // A filled exit owns this period until a broker snapshot confirms flat.
        // On a stopped partial order, wait for the account to reflect all reported fills.
        let client: Option<String> = sqlx::query_scalar(
            "SELECT gen_random_uuid()::text WHERE NOT EXISTS (
                 SELECT FROM (SELECT i.outcome,i.quantity,o.status,o.filled
                     FROM order_intents i LEFT JOIN orders o USING(account_key,client_order_id)
                     WHERE i.account_key=$1 AND i.exit_period=$2 ORDER BY i.created_at DESC LIMIT 1) last
                 WHERE (outcome IN ('rejected','blocked') OR (outcome='accepted'
                     AND status IN ('cancelled','expired','rejected') AND $3 <= quantity-filled)) IS NOT TRUE
             ) AND NOT EXISTS (SELECT FROM portfolio_switches WHERE account_key=$1)
               AND NOT EXISTS (SELECT FROM pending_liquidations WHERE account_key=$1)",
        ).bind(&self.journal.account).bind(position.period).bind(&position.quantity)
            .fetch_optional(&mut self.journal.db).await?;
        let Some(client) = client else {
            return Ok(None);
        };
        let mut sell = self.spot_intent(&client, symbol, Side::Sell)?;
        sell.quantity = position.quantity.clone();
        sell.validate()?;
        self.check_lock().await?;
        let (terms, snapshot) = self
            .preflight(&sell, None, SaleScope::SinglePosition)
            .await?;
        if self.holding_period(symbol).await? != Some(position.period) {
            return Ok(None);
        }
        let Some(cost) = &snapshot.acquisition_cost else {
            return Ok(None);
        };
        let current = self.last_trade(symbol).await?;
        let Some(reason) = rule.reason(&snapshot.holding, cost, &current, Utc::now()) else {
            return Ok(None);
        };
        let result = self
            .send_checked(
                &sell,
                None,
                Some(current.traded_at),
                None,
                Ok((terms, snapshot)),
                Some((position.period, reason)),
            )
            .await?;
        Ok(Some((reason, result)))
    }
}
