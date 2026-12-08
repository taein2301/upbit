use anyhow::{Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, de::Error};

#[derive(Clone, Debug)]
pub struct LastTrade {
    pub price: BigDecimal,
    pub traded_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PriceExit {
    // Retained for older configuration files. The broker supplies the capability.
    #[serde(rename = "telegram_market_buy")]
    _telegram_market_buy: bool,
    #[serde(deserialize_with = "percent")]
    pub stop_loss_pct: Option<BigDecimal>,
    #[serde(deserialize_with = "percent")]
    pub take_profit_pct: Option<BigDecimal>,
}

fn percent<'de, D: Deserializer<'de>>(d: D) -> Result<Option<BigDecimal>, D::Error> {
    Option::<serde_yaml_ng::Value>::deserialize(d)?
        .map(|value| {
            let text = match value {
                serde_yaml_ng::Value::Number(n) => n.to_string(),
                serde_yaml_ng::Value::String(s) => s,
                _ => return Err(D::Error::custom("expected a percentage")),
            };
            text.parse().map_err(D::Error::custom)
        })
        .transpose()
}

impl PriceExit {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.stop_loss_pct
                .as_ref()
                .is_none_or(|p| p > 0 && p <= 100),
            "strategy.stop_loss_pct must be greater than 0 and at most 100"
        );
        ensure!(
            self.take_profit_pct.as_ref().is_none_or(|p| p > 0),
            "strategy.take_profit_pct must be greater than 0"
        );
        Ok(())
    }

    pub fn enabled(&self) -> bool {
        self.stop_loss_pct.is_some() || self.take_profit_pct.is_some()
    }

    pub fn reason(
        &self,
        quantity: &BigDecimal,
        cost: &BigDecimal,
        trade: &LastTrade,
        now: DateTime<Utc>,
    ) -> Option<&'static str> {
        if quantity <= 0 || cost <= 0 || trade.price <= 0 || !super::recent(trade.traded_at, now) {
            return None;
        }
        // Compare total values directly to avoid rounding weighted acquisition prices.
        let change = (&trade.price * quantity - cost) * BigDecimal::from(100);
        if self
            .stop_loss_pct
            .as_ref()
            .is_some_and(|p| change <= -(cost * p))
        {
            Some("손절")
        } else if self
            .take_profit_pct
            .as_ref()
            .is_some_and(|p| change >= cost * p)
        {
            Some("익절")
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;

    #[test]
    fn inclusive_thresholds_use_the_trade_time_and_exact_position_cost() -> Result<()> {
        let rule: PriceExit =
            serde_yaml_ng::from_str("stop_loss_pct: 1.25\ntake_profit_pct: '2.5'")?;
        rule.validate()?;
        let now = Utc::now();
        let evaluate = |price: &str, age| {
            let trade = LastTrade {
                price: price.parse().unwrap(),
                traded_at: now - TimeDelta::seconds(age),
            };
            rule.reason(&3.into(), &300.into(), &trade, now)
        };
        assert_eq!(evaluate("98.75", 59), Some("손절"));
        assert_eq!(evaluate("98.750001", 0), None);
        assert_eq!(evaluate("102.499999", 0), None);
        assert_eq!(evaluate("102.5", 0), Some("익절"));
        assert_eq!(evaluate("103", 60), None);
        assert_eq!(evaluate("97", -1), None);
        Ok(())
    }

    #[test]
    fn either_threshold_can_be_disabled_and_invalid_values_fail() -> Result<()> {
        let rule: PriceExit = serde_yaml_ng::from_str("stop_loss_pct: null\ntake_profit_pct: 1")?;
        let now = Utc::now();
        let trade = LastTrade {
            price: 90.into(),
            traded_at: now,
        };
        assert_eq!(rule.reason(&1.into(), &100.into(), &trade, now), None);
        assert!(!PriceExit::default().enabled());
        for yaml in [
            "stop_loss_pct: 0",
            "stop_loss_pct: 101",
            "take_profit_pct: -0.2",
        ] {
            assert!(
                serde_yaml_ng::from_str::<PriceExit>(yaml)?
                    .validate()
                    .is_err()
            );
        }
        Ok(())
    }
}
