use super::{Kind, OrderIntent, Side};
use anyhow::{Result, ensure};
use bigdecimal::{BigDecimal, RoundingMode, Zero};
use chrono::{DateTime, Duration, Utc};

/// Account-specific permissions and executable units for this order, including
/// market/settlement rules supplied by the clone's authenticated adapter.
#[derive(Clone, Debug)]
pub struct OrderTerms {
    pub canonical_account: String,
    pub symbol: String,
    pub currency: String,
    pub checked_at: DateTime<Utc>,
    pub valid_until: DateTime<Utc>,
    pub market_open: bool,
    pub supports_kind: bool,
    pub supports_client_lookup: bool,
    pub quantity_step: BigDecimal,
    pub price_step: BigDecimal,
    pub contract_multiplier: BigDecimal,
    pub executable_price: Option<BigDecimal>,
    pub quote_at: Option<DateTime<Utc>>,
    pub available_quantity: BigDecimal,
    pub notional_range: Option<(BigDecimal, BigDecimal)>,
    pub available_buying_power: Option<BigDecimal>,
}

/// Closed means the venue calendar does not expect quotes. Open(None)
/// records an expected feed whose bid/ask has not arrived yet.
pub enum MarketQuote {
    Closed,
    Open(Option<Quote>),
}

#[cfg_attr(
    feature = "fixture-broker",
    derive(serde::Deserialize, serde::Serialize),
    serde(deny_unknown_fields)
)]
#[derive(Clone)]
pub struct Quote {
    pub symbol: String,
    pub observed_at: DateTime<Utc>,
    pub bid: BigDecimal,
    pub ask: BigDecimal,
}
impl Quote {
    pub fn valid(&self, symbol: &str, now: DateTime<Utc>) -> bool {
        self.symbol == symbol
            && self.bid > 0
            && self.ask >= self.bid
            && recent(self.observed_at, now)
    }
}

pub fn recent(time: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    time <= now && now - time < Duration::seconds(60)
}

impl OrderTerms {
    pub fn price<'a>(&'a self, order: &'a OrderIntent) -> Option<&'a BigDecimal> {
        order
            .limit_price
            .as_ref()
            .or(self.executable_price.as_ref())
    }

    pub fn validate(
        &self,
        account: &str,
        order: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<BigDecimal> {
        self.validate_submission(account, order, now, false)
    }

    pub(crate) fn validate_instrument(
        &self,
        account: &str,
        order: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<()> {
        ensure!(
            self.canonical_account == account
                && self.symbol == order.symbol
                && self.currency == order.currency,
            "broker terms do not match the requested account, symbol or currency"
        );
        ensure!(
            self.market_open && self.valid_until > now,
            "trading session closed or order permissions expired"
        );
        ensure!(recent(self.checked_at, now), "order permissions are stale");
        ensure!(self.supports_kind, "unsupported broker order type");
        if order.kind != Kind::Limit {
            ensure!(
                self.quote_at.is_some_and(|t| recent(t, now)),
                "market quote is stale or missing"
            );
            ensure!(
                self.executable_price
                    .as_ref()
                    .is_some_and(|price| price > &BigDecimal::zero()),
                "missing executable price"
            );
        }
        Ok(())
    }

    pub(crate) fn validate_submission(
        &self,
        account: &str,
        order: &OrderIntent,
        now: DateTime<Utc>,
        freeze_unknown: bool,
    ) -> Result<BigDecimal> {
        self.validate_instrument(account, order, now)?;
        ensure!(
            self.supports_client_lookup || freeze_unknown,
            "broker cannot recover this customer order ID"
        );
        ensure!(
            self.quantity_step > 0 && self.price_step > 0 && self.contract_multiplier > 0,
            "invalid instrument units"
        );
        ensure!(
            (&order.quantity % &self.quantity_step).is_zero(),
            "quantity does not match the instrument unit"
        );
        ensure!(
            order.quantity <= self.available_quantity,
            "insufficient orderable quantity"
        );
        let price = self
            .price(order)
            .filter(|p| *p > &BigDecimal::zero())
            .ok_or_else(|| anyhow::anyhow!("missing executable price"))?;
        if order.kind == Kind::Limit {
            ensure!(
                (price % &self.price_step).is_zero(),
                "limit price does not match the tick size"
            );
        }
        let notional = if order.kind == Kind::MarketCash {
            order.quantity.clone()
        } else {
            &order.quantity * price * &self.contract_multiplier
        };
        ensure!(
            self.notional_range
                .as_ref()
                .is_none_or(|(min, max)| &notional >= min && &notional <= max),
            "outside broker order value limits"
        );
        if order.side == Side::Buy {
            ensure!(
                self.available_buying_power
                    .as_ref()
                    .is_some_and(|funds| &notional <= funds),
                "insufficient verified buying power"
            );
        }
        Ok(notional)
    }

    pub fn affordable(&self, budget: &BigDecimal) -> Result<BigDecimal> {
        let price = self
            .executable_price
            .as_ref()
            .filter(|p| *p > &BigDecimal::zero())
            .ok_or_else(|| anyhow::anyhow!("missing executable price"))?;
        let funds = self
            .available_buying_power
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("unknown buying power"))?;
        ensure!(
            self.quantity_step > 0
                && self.contract_multiplier > 0
                && budget > &BigDecimal::zero()
                && self.available_quantity >= 0
                && funds >= &BigDecimal::zero(),
            "invalid budget or orderable units"
        );
        let unit = price * &self.contract_multiplier * &self.quantity_step;
        let buying_units = (budget.min(funds) / unit).with_scale_round(0, RoundingMode::Down);
        let available_units = (&self.available_quantity / &self.quantity_step)
            .with_scale_round(0, RoundingMode::Down);
        Ok(buying_units.min(available_units) * &self.quantity_step)
    }
}
