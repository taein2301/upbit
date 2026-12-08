use anyhow::{Context, Result, bail, ensure};
use bigdecimal::BigDecimal;
use chrono::DateTime;
use serde_json::Value;
use std::collections::BTreeSet;
use trading_runtime::{
    adapters::live::{decimal, string},
    domain::{BrokerAmount, OrderUpdate, Status},
};

pub fn asset(symbol: &str) -> Result<&str> {
    symbol
        .strip_prefix("KRW-")
        .filter(|s| {
            !s.is_empty()
                && s.bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        })
        .context("expected a KRW spot market")
}

pub fn price_step(price: &BigDecimal) -> BigDecimal {
    // Upbit KRW price ladder, effective 2025-07-31. Use the intended limit price.
    let units = [
        (1_000_000, 1000),
        (500_000, 500),
        (100_000, 100),
        (50_000, 50),
        (10_000, 10),
        (5_000, 5),
        (100, 1),
    ];
    for (threshold, step) in units {
        if price >= &BigDecimal::from(threshold) {
            return step.into();
        }
    }
    for scale in 1..8 {
        let tick = BigDecimal::new(1.into(), scale);
        if price >= &(&tick * BigDecimal::from(100)) {
            return tick;
        }
    }
    BigDecimal::new(1.into(), 8)
}

fn amount(value: BigDecimal, source: &str) -> BrokerAmount {
    BrokerAmount {
        amount: value,
        currency: "KRW".into(),
        source: source.into(),
    }
}
pub fn updates(order: &Value, expected_id: &str) -> Result<Vec<OrderUpdate>> {
    ensure!(
        string(order, "uuid")? == expected_id
            && matches!(
                order["ord_type"].as_str(),
                Some("limit" | "price" | "market")
            ),
        "unexpected Upbit order"
    );
    let symbol = string(order, "market")?;
    asset(symbol)?;
    let cash = order["ord_type"] == "price";
    let executed = decimal(order, "executed_volume")?;
    let state = string(order, "state")?;
    if cash {
        ensure!(
            order["side"] == "bid" && decimal(order, "price")? > 0 && executed >= 0,
            "invalid Upbit cash order"
        );
        if matches!(state, "wait" | "watch") {
            return Ok(Vec::new());
        }
    }
    let total = if cash {
        executed.clone()
    } else {
        decimal(order, "volume")?
    };
    let unfilled = &total - &executed;
    if !cash {
        let reported = decimal(order, "remaining_volume")?;
        ensure!(
            total > 0
                && executed >= 0
                && unfilled >= 0
                && (reported == unfilled || (state == "cancel" && reported == 0)),
            "inconsistent Upbit quantities"
        );
    }
    let trades = order["trades"]
        .as_array()
        .context("missing Upbit executions")?;
    ensure!(
        order["trades_count"].as_u64() == Some(trades.len() as u64),
        "incomplete Upbit executions"
    );
    let mut fills = Vec::new();
    let mut ids = BTreeSet::new();
    for t in trades {
        let id = string(t, "uuid")?;
        ensure!(
            t["market"] == symbol && ids.insert(id),
            "duplicate or mismatched Upbit execution"
        );
        fills.push((
            DateTime::parse_from_rfc3339(string(t, "created_at")?)?,
            id,
            decimal(t, "volume")?,
            decimal(t, "funds")?,
        ));
    }
    fills.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
    let mut result = Vec::new();
    let mut filled = BigDecimal::from(0);
    let mut gross = BigDecimal::from(0);
    for (_, id, qty, funds) in fills {
        ensure!(qty > 0 && funds > 0, "invalid Upbit fill");
        filled += qty;
        gross += funds;
        let update = OrderUpdate {
            broker_order_id: expected_id.into(),
            status: if filled == total {
                Status::Filled
            } else {
                Status::PartiallyFilled
            },
            fill_id: Some(id.into()),
            filled: filled.clone(),
            remaining: &total - &filled,
            cancelled_quantity: None,
            average_price: Some(&gross / &filled),
            turnover: Some(amount(gross.clone(), "Upbit trades.funds")),
            fees: None,
        };
        update.validate(expected_id, &total)?;
        if !cash {
            result.push(update);
        }
    }
    ensure!(
        filled == executed,
        "Upbit executions do not match filled quantity"
    );
    let status = match state {
        "cancel" if cash => Status::Cancelled,
        "wait" if filled == 0 => Status::Open,
        "wait" if unfilled > 0 => Status::PartiallyFilled,
        "done" if unfilled == 0 => Status::Filled,
        "cancel" if unfilled > 0 => Status::Cancelled,
        _ => bail!("unsupported Upbit order state"),
    };
    ensure!(
        !cash || gross <= decimal(order, "price")?,
        "executions exceed market buy amount"
    );
    let final_update = OrderUpdate {
        broker_order_id: expected_id.into(),
        status,
        fill_id: None,
        filled: filled.clone(),
        remaining: if status == Status::Cancelled {
            0.into()
        } else {
            unfilled.clone()
        },
        cancelled_quantity: (status == Status::Cancelled && !cash).then_some(unfilled),
        average_price: (filled > 0).then(|| &gross / &filled),
        turnover: Some(amount(gross, "Upbit trades.funds")),
        fees: Some(amount(decimal(order, "paid_fee")?, "Upbit paid_fee")),
    };
    if cash {
        final_update.validate_cash(expected_id)?;
    } else {
        final_update.validate(expected_id, &total)?;
    }
    result.push(final_update);
    Ok(result)
}
