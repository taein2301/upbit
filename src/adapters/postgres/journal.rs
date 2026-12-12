use crate::{
    application::{CancelOutcome, SubmitOutcome},
    config::Storage,
    domain::{OrderIntent, OrderUpdate},
};
use anyhow::{Context, Result, bail, ensure};
use bigdecimal::BigDecimal;
use sqlx::{Connection, PgConnection, Row};

pub(crate) struct Journal {
    pub(crate) db: PgConnection,
    pub(crate) account: String,
}

pub(crate) enum Claim {
    New,
    Existing(SubmitOutcome),
}

fn outcome(row: &sqlx::postgres::PgRow) -> Result<SubmitOutcome> {
    match row.try_get::<&str, _>("outcome")? {
        "accepted" => Ok(SubmitOutcome::Accepted(row.try_get("broker_order_id")?)),
        "rejected" => Ok(SubmitOutcome::Rejected(row.try_get("reason")?)),
        // Older journals can contain a completed intent that never went to the broker.
        "observed" => Ok(SubmitOutcome::Blocked(
            "previously recorded without submission".into(),
        )),
        "blocked" => Ok(SubmitOutcome::Blocked(row.try_get("reason")?)),
        "unknown" => Ok(SubmitOutcome::Unknown),
        _ => bail!("invalid stored submission outcome"),
    }
}

async fn audit(
    db: &mut PgConnection,
    account: &str,
    client: &str,
    broker_id: Option<&str>,
    event: &str,
    detail: Option<&str>,
) -> Result<()> {
    sqlx::query("INSERT INTO operational_audit (account_key, client_order_id, broker_order_id, event, detail) VALUES ($1,$2,$3,$4,$5)")
        .bind(account).bind(client).bind(broker_id).bind(event).bind(detail).execute(db).await?;
    Ok(())
}

impl Journal {
    pub async fn open(storage: &Storage, account: String) -> Result<Self> {
        Ok(Self {
            db: super::migrate(storage).await?,
            account,
        })
    }

    pub async fn existing(
        &mut self,
        intent: &OrderIntent,
        original: Option<&str>,
    ) -> Result<Option<SubmitOutcome>> {
        let Some(row) =
            sqlx::query("SELECT * FROM order_intents WHERE account_key=$1 AND client_order_id=$2")
                .bind(&self.account)
                .bind(&intent.client_order_id)
                .fetch_optional(&mut self.db)
                .await?
        else {
            return Ok(None);
        };
        ensure!(
            row.try_get::<&str, _>("symbol")? == intent.symbol
                && row.try_get::<&str, _>("side")? == intent.side.as_str()
                && row.try_get::<&str, _>("kind")? == intent.kind.as_str()
                && row.try_get::<BigDecimal, _>("quantity")? == intent.quantity
                && row.try_get::<Option<BigDecimal>, _>("limit_price")? == intent.limit_price
                && row.try_get::<&str, _>("currency")? == intent.currency
                && row.try_get::<Option<&str>, _>("original_order_id")? == original,
            "client order ID already has different order contents"
        );
        Ok(Some(outcome(&row)?))
    }

    pub async fn claim(
        &mut self,
        intent: &OrderIntent,
        original: Option<&str>,
        price_exit: Option<(i64, &str)>,
        sale_snapshot: Option<&crate::application::reconcile::AccountSnapshot>,
    ) -> Result<Claim> {
        let mut tx = self.db.begin().await?;
        let inserted = sqlx::query("INSERT INTO order_intents
            (account_key,client_order_id,symbol,side,kind,quantity,limit_price,currency,original_order_id,exit_period,exit_reason,pre_sale_holding,pre_sale_cost,position_opened_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,
                (SELECT position_opened_at FROM account_positions WHERE account_key=$1 AND symbol=$3 AND holding=$12 AND block_reason IS NULL)) ON CONFLICT (account_key,client_order_id) DO NOTHING")
            .bind(&self.account).bind(&intent.client_order_id).bind(&intent.symbol).bind(intent.side.as_str())
            .bind(intent.kind.as_str()).bind(&intent.quantity).bind(&intent.limit_price).bind(&intent.currency)
            .bind(original).bind(price_exit.map(|e|e.0)).bind(price_exit.map(|e|e.1))
            .bind(sale_snapshot.map(|s| &s.holding)).bind(sale_snapshot.and_then(|s| s.acquisition_cost.as_ref())).execute(&mut *tx).await?.rows_affected();
        if inserted == 0 {
            tx.rollback().await?;
            return Ok(Claim::Existing(
                self.existing(intent, original)
                    .await?
                    .context("missing conflicting order intent")?,
            ));
        }
        audit(
            &mut tx,
            &self.account,
            &intent.client_order_id,
            original,
            "intent_recorded",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(Claim::New)
    }

    pub async fn can_amend(&mut self, original: &str, order: &OrderIntent) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM orders o JOIN order_intents i
            USING (account_key,client_order_id) WHERE o.account_key=$1 AND o.broker_order_id=$2
            AND i.side='SELL' AND i.kind='LIMIT' AND i.symbol=$3 AND i.currency=$4
            AND o.status IN ('accepted','open','partially_filled') AND o.cancel_state='none')",
        )
        .bind(&self.account)
        .bind(original)
        .bind(&order.symbol)
        .bind(&order.currency)
        .fetch_one(&mut self.db)
        .await?)
    }

    pub async fn record(
        &mut self,
        client: &str,
        result: &SubmitOutcome,
        amended_quantity: Option<&BigDecimal>,
    ) -> Result<()> {
        let (state, id, reason) = match result {
            SubmitOutcome::Accepted(id) => {
                ensure!(!id.trim().is_empty(), "empty broker order ID");
                ("accepted", Some(id.as_str()), None)
            }
            SubmitOutcome::Rejected(reason) => ("rejected", None, Some(reason.as_str())),
            SubmitOutcome::Blocked(reason) => ("blocked", None, Some(reason.as_str())),
            SubmitOutcome::Unknown => ("unknown", None, None),
        };
        let mut tx = self.db.begin().await?;
        let row = sqlx::query("UPDATE order_intents SET outcome=$3,broker_order_id=$4,reason=$5
            WHERE account_key=$1 AND client_order_id=$2 AND outcome='unknown' RETURNING original_order_id,quantity,limit_price,kind")
            .bind(&self.account).bind(client).bind(state).bind(id).bind(reason)
            .fetch_optional(&mut *tx).await?.context("submission outcome already resolved")?;
        if let Some(id) = id {
            let original: Option<&str> = row.try_get("original_order_id")?;
            let quantity: BigDecimal = if original.is_some() {
                amended_quantity
                    .context("missing verified amendment quantity")?
                    .clone()
            } else {
                row.try_get("quantity")?
            };
            let price: Option<BigDecimal> = row.try_get("limit_price")?;
            if original == Some(id) {
                let changed=sqlx::query("UPDATE orders SET order_quantity=$3,
                    remaining=CASE WHEN status IN ('accepted','open','partially_filled') THEN $3-COALESCE(filled,0) ELSE remaining END,
                    limit_price=$4
                    WHERE account_key=$1 AND broker_order_id=$2 AND $3>=COALESCE(filled,0)
                    AND (status!='filled' OR $3=filled)
                    AND (status!='cancelled' OR $3=filled+cancelled_quantity)")
                    .bind(&self.account).bind(id).bind(&quantity).bind(&price).execute(&mut *tx).await?;
                ensure!(changed.rows_affected() == 1, "invalid amended order total");
            } else {
                sqlx::query("INSERT INTO orders (account_key,client_order_id,broker_order_id,order_quantity,limit_price,replaces_order_id)
                    VALUES ($1,$2,$3,$4,$5,$6)")
                    .bind(&self.account).bind(client).bind(id).bind((row.try_get::<&str,_>("kind")? != "MARKET_CASH").then_some(quantity)).bind(price).bind(original).execute(&mut *tx).await?;
            }
        }
        if let Some(id) = id {
            // A failed audit insert must not roll back a confirmed broker ID.
            let mut receipt = tx.begin().await?;
            if let Err(error) =
                audit(&mut receipt, &self.account, client, Some(id), state, reason).await
            {
                receipt.rollback().await?;
                tx.commit().await?;
                return Err(error).context("receipt saved, acceptance audit unavailable");
            }
            receipt.commit().await?;
        } else {
            audit(&mut tx, &self.account, client, None, state, reason).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn original(&mut self, client: &str) -> Result<Option<String>> {
        Ok(sqlx::query_scalar("SELECT original_order_id FROM order_intents WHERE account_key=$1 AND client_order_id=$2")
            .bind(&self.account).bind(client).fetch_one(&mut self.db).await?)
    }
    pub async fn unresolved(&mut self) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar("SELECT client_order_id FROM order_intents WHERE account_key=$1 AND outcome='unknown' ORDER BY client_order_id")
            .bind(&self.account).fetch_all(&mut self.db).await?)
    }

    pub async fn unknown_for(&mut self, symbol: &str) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM order_intents WHERE account_key=$1 AND symbol=$2 AND outcome='unknown')")
            .bind(&self.account).bind(symbol).fetch_one(&mut self.db).await?)
    }

    pub async fn open_sells(&mut self) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM orders o JOIN order_intents i USING(account_key,client_order_id)
            WHERE o.account_key=$1 AND i.side='SELL' AND o.status IN ('accepted','open','partially_filled')) OR EXISTS
            (SELECT 1 FROM order_intents WHERE account_key=$1 AND side='SELL' AND outcome='unknown')")
            .bind(&self.account).fetch_one(&mut self.db).await?)
    }

    pub async fn open_orders(&mut self) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar("SELECT broker_order_id FROM orders WHERE account_key=$1 AND status IN ('accepted','open','partially_filled') ORDER BY broker_order_id")
            .bind(&self.account).fetch_all(&mut self.db).await?)
    }

    pub async fn tracked(&mut self, id: &str) -> Result<(String, bool)> {
        sqlx::query_as("SELECT client_order_id, status NOT IN ('accepted','open','partially_filled') FROM orders WHERE account_key=$1 AND broker_order_id=$2")
            .bind(&self.account).bind(id).fetch_optional(&mut self.db).await?.context("unknown broker order ID")
    }

    pub async fn observe(&mut self, id: &str, update: &OrderUpdate) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let row = sqlx::query("SELECT o.client_order_id, o.order_quantity, i.kind, i.quantity FROM orders o JOIN order_intents i USING (account_key,client_order_id) WHERE o.account_key=$1 AND o.broker_order_id=$2 FOR UPDATE OF o")
            .bind(&self.account).bind(id).fetch_one(&mut *tx).await?;
        if row.try_get::<&str, _>("kind")? == "MARKET_CASH" {
            let gross = update
                .turnover
                .as_ref()
                .context("missing cash-order turnover")?;
            ensure!(
                gross.currency == "KRW"
                    && gross.amount <= row.try_get::<BigDecimal, _>("quantity")?,
                "cash-order execution exceeds the authorized amount"
            );
            update.validate_cash(id)?;
            if update.filled > 0 {
                sqlx::query("UPDATE orders SET order_quantity=$3 WHERE account_key=$1 AND broker_order_id=$2 AND order_quantity IS NULL")
                    .bind(&self.account).bind(id).bind(&update.filled).execute(&mut *tx).await?;
            }
        } else {
            update.validate(id, &row.try_get("order_quantity")?)?;
        }
        if let Some(fill) = &update.fill_id {
            sqlx::query("INSERT INTO fills (account_key,broker_order_id,fill_id,cumulative_filled,average_price)
                VALUES ($1,$2,$3,$4,$5) ON CONFLICT (account_key,broker_order_id,fill_id) DO NOTHING")
                .bind(&self.account).bind(id).bind(fill).bind(&update.filled).bind(&update.average_price).execute(&mut *tx).await?;
        }
        let turnover = update.turnover.as_ref();
        let fees = update.fees.as_ref();
        sqlx::query("UPDATE orders SET status=$3,filled=$4,remaining=$5,cancelled_quantity=$6,
            average_price=coalesce($7, CASE WHEN filled=$4 THEN average_price END),
            turnover=coalesce($8, CASE WHEN filled=$4 THEN turnover END),
            turnover_currency=coalesce($9, CASE WHEN filled=$4 THEN turnover_currency END),
            turnover_source=coalesce($10, CASE WHEN filled=$4 THEN turnover_source END),
            fees=coalesce($11, CASE WHEN filled=$4 THEN fees END),
            fee_currency=coalesce($12, CASE WHEN filled=$4 THEN fee_currency END),
            fee_source=coalesce($13, CASE WHEN filled=$4 THEN fee_source END)
            WHERE account_key=$1 AND broker_order_id=$2 AND (status IN ('accepted','open','partially_filled')
                OR (status=$3 AND filled=$4 AND remaining=$5 AND cancelled_quantity IS NOT DISTINCT FROM $6))
            AND (filled IS NULL OR filled <= $4)")
            .bind(&self.account).bind(id).bind(update.status.as_str()).bind(&update.filled)
            .bind(&update.remaining).bind(&update.cancelled_quantity).bind(&update.average_price)
            .bind(turnover.map(|v| &v.amount)).bind(turnover.map(|v| &v.currency)).bind(turnover.map(|v| &v.source))
            .bind(fees.map(|v| &v.amount)).bind(fees.map(|v| &v.currency)).bind(fees.map(|v| &v.source))
            .execute(&mut *tx).await?;
        audit(
            &mut tx,
            &self.account,
            row.try_get("client_order_id")?,
            Some(id),
            "order_update",
            Some(update.status.as_str()),
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn unconfirmed_cancels(&mut self) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar("SELECT broker_order_id FROM orders WHERE account_key=$1
            AND cancel_state='unknown' AND status IN ('accepted','open','partially_filled') ORDER BY broker_order_id")
            .bind(&self.account).fetch_all(&mut self.db).await?)
    }

    pub async fn request_cancel(
        &mut self,
        client: &str,
        id: &str,
    ) -> Result<Option<CancelOutcome>> {
        let mut tx = self.db.begin().await?;
        let (terminal, state): (bool, String) = sqlx::query_as(
            "SELECT status NOT IN ('accepted','open','partially_filled'), cancel_state FROM orders
             WHERE account_key=$1 AND broker_order_id=$2 FOR UPDATE",
        )
        .bind(&self.account)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        let existing = match (terminal, state.as_str()) {
            (true, _) => Some(CancelOutcome::AlreadyTerminal),
            (_, "received") => Some(CancelOutcome::Received),
            (_, "unknown") => Some(CancelOutcome::Unknown),
            (_, "none") => {
                sqlx::query("UPDATE orders SET cancel_state='unknown' WHERE account_key=$1 AND broker_order_id=$2")
                    .bind(&self.account).bind(id).execute(&mut *tx).await?;
                audit(
                    &mut tx,
                    &self.account,
                    client,
                    Some(id),
                    "cancel_requested",
                    None,
                )
                .await?;
                None
            }
            _ => bail!("invalid stored cancellation state"),
        };
        tx.commit().await?;
        Ok(existing)
    }

    pub async fn cancel_result(&mut self, client: &str, id: &str, received: bool) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let event = if received {
            sqlx::query("UPDATE orders SET cancel_state='received' WHERE account_key=$1 AND broker_order_id=$2")
                .bind(&self.account).bind(id).execute(&mut *tx).await?;
            "cancel_received"
        } else {
            "cancel_unknown"
        };
        audit(&mut tx, &self.account, client, Some(id), event, None).await?;
        tx.commit().await?;
        Ok(())
    }
}
