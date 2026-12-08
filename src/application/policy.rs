use crate::domain::{OrderIntent, Side};
use anyhow::{Context, Result, ensure};
use bigdecimal::{BigDecimal, Signed};
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderLimits {
    pub max_quantity: Option<BigDecimal>,
    pub max_notional: Option<BigDecimal>,
}

impl OrderLimits {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.max_quantity.as_ref().is_none_or(Signed::is_positive)
                && self.max_notional.as_ref().is_none_or(Signed::is_positive),
            "order limits must be positive decimal strings"
        );
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct OrderPolicy {
    pub buy_enabled: bool,
    pub sell_enabled: bool,
    pub halt_file: PathBuf,
    pub limits: OrderLimits,
}

impl Default for OrderPolicy {
    fn default() -> Self {
        Self {
            buy_enabled: false,
            sell_enabled: true,
            halt_file: PathBuf::from("halt-orders"),
            limits: OrderLimits {
                max_quantity: None,
                max_notional: None,
            },
        }
    }
}

impl OrderPolicy {
    pub fn from_config(
        buy_enabled: bool,
        sell_enabled: bool,
        limits: Option<OrderLimits>,
    ) -> Result<Self> {
        let mut policy = Self {
            buy_enabled,
            sell_enabled,
            ..Self::default()
        };
        if let Some(limits) = limits {
            policy.limits = limits;
        }
        policy.validate()?;
        Ok(policy)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.limits.validate()
    }

    pub(crate) fn block_reason(&self, order: &OrderIntent) -> Result<Option<&'static str>> {
        let enabled = match order.side {
            Side::Buy => self.buy_enabled,
            Side::Sell => self.sell_enabled,
        };
        if !enabled {
            return Ok(Some("order direction is disabled"));
        }
        match self.halt_file.symlink_metadata() {
            Ok(_) => return Ok(Some("halt-orders is active")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e).context("cannot check halt-orders"),
        }
        if self.limits.max_quantity.as_ref().is_some_and(|limit| {
            order.kind == crate::domain::Kind::MarketCash || order.quantity > *limit
        }) {
            return Ok(Some("order quantity exceeds the configured maximum"));
        }
        Ok(None)
    }
}
