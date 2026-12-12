//! Account comparison uses a complete, authenticated snapshot of one symbol.
use anyhow::{Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use sqlx::{Connection, PgConnection, Row};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OpenOrder {
    pub broker_order_id: String,
    pub remaining: BigDecimal,
}

#[derive(Clone, Debug)]
pub struct AccountSnapshot {
    pub canonical_account: String,
    pub symbol: String,
    pub observed_at: DateTime<Utc>,
    /// Net broker position, including a negative position in a short contract.
    pub holding: BigDecimal,
    /// Total acquisition value in quote currency, from the broker (all held units).
    pub acquisition_cost: Option<BigDecimal>,
    pub available: Option<BigDecimal>,
    /// The complete open-order list for this symbol, across all order origins.
    pub open_orders: Vec<OpenOrder>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reconciliation {
    pub blocked: bool,
    pub reason: Option<String>,
    pub corrected: bool,
}

impl Reconciliation {
    fn blocked(reason: &str) -> Self {
        Self {
            blocked: true,
            reason: Some(reason.into()),
            corrected: false,
        }
    }
}

/// Symbols with prior account evidence or journaled activity survive a restart.
pub async fn known_symbols(db: &mut PgConnection, scope: &str) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT symbol FROM account_positions WHERE account_key=$1
         UNION SELECT symbol FROM order_intents WHERE account_key=$1 ORDER BY symbol",
    )
    .bind(scope)
    .fetch_all(db)
    .await?)
}

pub(crate) async fn symbols_to_reconcile(
    db: &mut PgConnection,
    scope: &str,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT symbol FROM account_positions WHERE account_key=$1
           AND (holding <> 0 OR holding_period IS NOT NULL OR block_reason IS NOT NULL)
         UNION SELECT i.symbol FROM order_intents i LEFT JOIN orders o USING (account_key,client_order_id)
           WHERE i.account_key=$1 AND (i.outcome='unknown' OR o.status IN ('accepted','open','partially_filled'))
         ORDER BY symbol",
    )
    .bind(scope)
    .fetch_all(db)
    .await?)
}

pub async fn blocked_symbols(db: &mut PgConnection, scope: &str) -> Result<Vec<(String, String)>> {
    Ok(sqlx::query_as(
        "SELECT symbol,block_reason FROM account_positions WHERE account_key=$1
         AND block_reason IS NOT NULL ORDER BY symbol",
    )
    .bind(scope)
    .fetch_all(db)
    .await?)
}

pub async fn unavailable(
    db: &mut PgConnection,
    scope: &str,
    symbol: &str,
    now: DateTime<Utc>,
) -> Result<Reconciliation> {
    let mut tx = db.begin().await?;
    let result = block(&mut tx, scope, symbol, now, "account snapshot unavailable").await?;
    tx.commit().await?;
    Ok(result)
}

async fn block(
    db: &mut PgConnection,
    scope: &str,
    symbol: &str,
    now: DateTime<Utc>,
    reason: &str,
) -> Result<Reconciliation> {
    sqlx::query(
        "INSERT INTO account_positions(account_key,symbol,block_reason) VALUES($1,$2,$3)
         ON CONFLICT(account_key,symbol) DO UPDATE SET block_reason=$3,
         zero_candidate_at=NULL, zero_candidate_revision=NULL",
    )
    .bind(scope)
    .bind(symbol)
    .bind(reason)
    .execute(&mut *db)
    .await?;
    sqlx::query(
        "INSERT INTO reconciliations(account_key,symbol,checked_at,prior_holding,reason,action)
         SELECT account_key,symbol,$3,holding,$4,'blocked' FROM account_positions
         WHERE account_key=$1 AND symbol=$2",
    )
    .bind(scope)
    .bind(symbol)
    .bind(now)
    .bind(reason)
    .execute(db)
    .await?;
    Ok(Reconciliation::blocked(reason))
}

fn inventory(snapshot: &AccountSnapshot) -> Result<BTreeMap<&str, BigDecimal>> {
    let mut orders = BTreeMap::new();
    ensure!(
        snapshot.available.as_ref().is_none_or(|q| q >= 0),
        "negative available quantity"
    );
    for order in &snapshot.open_orders {
        ensure!(
            !order.broker_order_id.trim().is_empty() && order.remaining > 0,
            "invalid open order"
        );
        ensure!(
            orders
                .insert(order.broker_order_id.as_str(), order.remaining.normalized())
                .is_none(),
            "duplicate open order"
        );
    }
    Ok(orders)
}

pub async fn apply(
    db: &mut PgConnection,
    scope: &str,
    canonical_account: &str,
    symbol: &str,
    snapshot: &AccountSnapshot,
    now: DateTime<Utc>,
) -> Result<Reconciliation> {
    apply_verified(db, scope, canonical_account, symbol, snapshot, now, None).await
}

/// A whole-account inventory and an independent symbol snapshot must agree
/// before adopting a position changed through another trading channel.
pub(super) async fn apply_verified(
    db: &mut PgConnection,
    scope: &str,
    canonical_account: &str,
    symbol: &str,
    snapshot: &AccountSnapshot,
    now: DateTime<Utc>,
    confirmed_holding: Option<&BigDecimal>,
) -> Result<Reconciliation> {
    let mut tx = db.begin().await?;
    let age = now - snapshot.observed_at;
    let orders = inventory(snapshot);
    if snapshot.canonical_account != canonical_account
        || snapshot.symbol != symbol
        || canonical_account.trim().is_empty()
        || symbol.trim().is_empty()
        || !(TimeDelta::zero()..TimeDelta::seconds(60)).contains(&age)
        || orders.is_err()
    {
        let result = block(
            &mut tx,
            scope,
            symbol,
            now,
            "invalid, stale or unauthenticated account snapshot",
        )
        .await?;
        tx.commit().await?;
        return Ok(result);
    }
    let broker_orders = orders?;
    let serialized_orders = serde_json::to_string(&broker_orders)?;
    sqlx::query(
        "INSERT INTO account_positions(account_key,symbol) VALUES ($1,$2) ON CONFLICT DO NOTHING",
    )
    .bind(scope)
    .bind(symbol)
    .execute(&mut *tx)
    .await?;
    let state = sqlx::query(
        "SELECT * FROM account_positions WHERE account_key=$1 AND symbol=$2 FOR UPDATE",
    )
    .bind(scope)
    .bind(symbol)
    .fetch_one(&mut *tx)
    .await?;
    let last: Option<DateTime<Utc>> = state.try_get("last_snapshot_at")?;
    // A cached snapshot is harmless only when its contents match the stored evidence.
    let valid = sqlx::query(
        "INSERT INTO account_snapshots(account_key,symbol,observed_at,holding,available,open_orders)
         VALUES ($1,$2,$3,$4,$5,$6::jsonb)
         ON CONFLICT(account_key,symbol,observed_at) DO UPDATE SET observed_at=excluded.observed_at
         WHERE account_snapshots.holding=excluded.holding
         AND account_snapshots.available IS NOT DISTINCT FROM excluded.available
         AND account_snapshots.open_orders=excluded.open_orders",
    )
    .bind(scope)
    .bind(symbol)
    .bind(snapshot.observed_at)
    .bind(&snapshot.holding)
    .bind(&snapshot.available)
    .bind(serialized_orders)
    .execute(&mut *tx)
    .await?
    .rows_affected() == 1;
    // PostgreSQL retains microseconds. Compare at that resolution as well.
    let sample = DateTime::from_timestamp_micros(snapshot.observed_at.timestamp_micros())
        .expect("valid UTC account observation");
    if !valid || last.is_some_and(|seen| sample < seen) {
        let result = block(
            &mut tx,
            scope,
            symbol,
            now,
            "conflicting or out-of-order account snapshot",
        )
        .await?;
        tx.commit().await?;
        return Ok(result);
    }
    if last == Some(sample)
        && let Some(reason) = state.try_get::<Option<String>, _>("block_reason")?
    {
        return Ok(Reconciliation::blocked(&reason));
    }
    let local: BTreeMap<String, Option<BigDecimal>> = sqlx::query_as(
        "SELECT o.broker_order_id,coalesce(o.remaining, o.order_quantity-coalesce(o.filled,0))
         FROM orders o JOIN order_intents i USING (account_key,client_order_id)
         WHERE o.account_key=$1 AND i.symbol=$2
         AND o.status NOT IN ('filled','cancelled','rejected','expired','replaced')",
    )
    .bind(scope)
    .bind(symbol)
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .collect();
    let open_match = local.len() == broker_orders.len()
        && local.iter().all(|(id, remaining)| {
            broker_orders
                .get(id.as_str())
                .is_some_and(|q| remaining.as_ref() == Some(q))
        });
    let unresolved: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM order_intents WHERE account_key=$1 AND symbol=$2 AND outcome='unknown')",
    )
    .bind(scope)
    .bind(symbol)
    .fetch_one(&mut *tx)
    .await?;
    let prior: Option<BigDecimal> = state.try_get("holding")?;
    let revision: i64 = state.try_get("revision")?;
    let mut candidate_at: Option<DateTime<Utc>> = None;
    let (action, reason) = if unresolved {
        ("blocked", Some("order acceptance is unresolved"))
    } else if !open_match {
        ("blocked", Some("broker and journal open orders differ"))
    } else if confirmed_holding.is_some_and(|q| q != &snapshot.holding) {
        (
            "blocked",
            Some("account changed since whole-account inventory"),
        )
    } else if prior.is_none() {
        ("initialized", None)
    } else if prior.as_ref() == Some(&snapshot.holding) {
        ("matched", None)
    } else if confirmed_holding == Some(&snapshot.holding) && broker_orders.is_empty() {
        ("external_position", None)
    } else if snapshot.holding == 0 && broker_orders.is_empty() {
        let previous: Option<DateTime<Utc>> = state.try_get("zero_candidate_at")?;
        let prior_revision: Option<i64> = state.try_get("zero_candidate_revision")?;
        if previous.is_some_and(|at| at < sample) && prior_revision == Some(revision) {
            ("zero_corrected", None)
        } else {
            candidate_at = previous.or_else(|| (last != Some(sample)).then_some(sample));
            (
                "blocked",
                Some("zero position requires independent confirmation"),
            )
        }
    } else {
        ("blocked", Some("broker and journal holdings differ"))
    };
    let changed = matches!(
        action,
        "initialized" | "zero_corrected" | "external_position"
    );
    sqlx::query(
        "UPDATE account_positions SET holding=CASE WHEN $3 THEN $4 ELSE holding END,
         position_opened_at=CASE WHEN $3 OR ($8::text IS NULL AND $4=0) THEN NULL ELSE position_opened_at END,
         holding_period=CASE WHEN $8::text IS NOT NULL THEN holding_period
             WHEN $4 > 0 THEN coalesce(holding_period,nextval('price_exit_period_seq'))
             ELSE NULL END,
         last_snapshot_at=$5, zero_candidate_at=$6,
         zero_candidate_revision=$7, block_reason=$8 WHERE account_key=$1 AND symbol=$2",
    )
    .bind(scope)
    .bind(symbol)
    .bind(changed)
    .bind(&snapshot.holding)
    .bind(sample)
    .bind(candidate_at)
    .bind(candidate_at.map(|_| revision))
    .bind(reason)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO reconciliations(account_key,symbol,checked_at,snapshot_at,prior_holding,
         broker_holding,local_open_orders,reason,action) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9)",
    )
    .bind(scope)
    .bind(symbol)
    .bind(now)
    .bind(sample)
    .bind(prior)
    .bind(&snapshot.holding)
    .bind(serde_json::to_string(&local)?)
    .bind(reason)
    .bind(action)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Reconciliation {
        blocked: reason.is_some(),
        reason: reason.map(str::to_owned),
        corrected: action == "zero_corrected",
    })
}
