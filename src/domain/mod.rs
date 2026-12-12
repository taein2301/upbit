mod market;
mod price_exit;
use anyhow::{Result, ensure};
use bigdecimal::{BigDecimal, Signed};
pub use market::{MarketQuote, OrderTerms, Quote, recent};
pub use price_exit::{LastTrade, PriceExit};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub(crate) fn telegram_label(self) -> &'static str {
        match self {
            Self::Buy => "🔴 매수",
            Self::Sell => "🔵 매도",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "BUY",
            Self::Sell => "SELL",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum Kind {
    Limit,
    Market,
    /// The requested amount is in quote currency (KRW), rather than base units.
    #[serde(rename = "MARKET_CASH")]
    MarketCash,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "LIMIT",
            Self::Market => "MARKET",
            Self::MarketCash => "MARKET_CASH",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct OrderIntent {
    pub client_order_id: String,
    pub symbol: String,
    pub side: Side,
    pub kind: Kind,
    pub quantity: BigDecimal,
    pub limit_price: Option<BigDecimal>,
    pub currency: String,
}

impl OrderIntent {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            [&self.client_order_id, &self.symbol, &self.currency]
                .iter()
                .all(|s| !s.trim().is_empty()),
            "order identifiers and currency must be present"
        );
        ensure!(
            self.quantity > 0 && self.limit_price.as_ref().is_none_or(Signed::is_positive),
            "order values must be positive"
        );
        ensure!(
            self.kind != Kind::MarketCash || (self.side == Side::Buy && self.currency == "KRW"),
            "cash amount requires a KRW market buy"
        );
        ensure!(
            (self.kind == Kind::Limit) == self.limit_price.is_some(),
            "limit orders require a price and market orders omit it"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    #[serde(alias = "pending")]
    Open,
    PartiallyFilled,
    Filled,
    #[serde(alias = "canceled")]
    Cancelled,
    Rejected,
    Expired,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::PartiallyFilled => "partially_filled",
            Self::Filled => "filled",
            Self::Cancelled => "cancelled",
            Self::Rejected => "rejected",
            Self::Expired => "expired",
        }
    }
}

/// A cumulative monetary amount supplied by the authenticated venue, or
/// computed by its adapter using its documented contract multiplier.
#[derive(Clone, Debug, Deserialize)]
pub struct BrokerAmount {
    pub amount: BigDecimal,
    pub currency: String,
    pub source: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OrderUpdate {
    pub broker_order_id: String,
    pub status: Status,
    pub fill_id: Option<String>,
    pub filled: BigDecimal,
    pub remaining: BigDecimal,
    pub cancelled_quantity: Option<BigDecimal>,
    pub average_price: Option<BigDecimal>,
    /// Gross cumulative value across all fills of this broker order.
    pub turnover: Option<BrokerAmount>,
    /// Cumulative fees for this order. Rebates may be negative.
    pub fees: Option<BrokerAmount>,
}

impl OrderUpdate {
    pub fn validate(&self, order_id: &str, quantity: &BigDecimal) -> Result<()> {
        self.validate_units(order_id, quantity, false)
    }

    /// A terminal cash buy has exact executed base units but no requested or
    /// cancelled base quantity. The exchange releases any unspent quote cash.
    pub fn validate_cash(&self, order_id: &str) -> Result<()> {
        ensure!(
            self.remaining == 0
                && self.cancelled_quantity.is_none()
                && matches!(self.status, Status::Filled | Status::Cancelled),
            "invalid terminal cash order"
        );
        self.validate_units(order_id, &self.filled, true)
    }

    fn validate_units(&self, order_id: &str, quantity: &BigDecimal, cash: bool) -> Result<()> {
        ensure!(
            self.broker_order_id == order_id,
            "broker response belongs to another order"
        );
        ensure!(
            self.filled >= 0
                && self.remaining >= 0
                && self.average_price.as_ref().is_none_or(Signed::is_positive),
            "invalid broker quantities or price"
        );
        for value in [self.turnover.as_ref(), self.fees.as_ref()]
            .into_iter()
            .flatten()
        {
            ensure!(
                !value.currency.trim().is_empty()
                    && value.currency.trim() == value.currency
                    && !value.source.trim().is_empty(),
                "broker amount lacks currency or source"
            );
        }
        ensure!(
            self.turnover.as_ref().is_none_or(|v| v.amount >= 0),
            "negative gross turnover"
        );
        let cancelled = self.cancelled_quantity.clone().unwrap_or_default();
        ensure!(
            cancelled >= 0
                && (if matches!(self.status, Status::Expired | Status::Rejected) {
                    &self.filled + &self.remaining + &cancelled <= *quantity
                } else {
                    &self.filled + &self.remaining + &cancelled == *quantity
                }),
            "inconsistent broker quantities"
        );
        ensure!(
            self.fill_id
                .as_ref()
                .is_none_or(|id| !id.trim().is_empty() && self.filled > 0),
            "invalid fill evidence"
        );
        let valid = match self.status {
            Status::Open => self.filled == 0 && cancelled == 0,
            Status::PartiallyFilled => self.filled > 0 && self.remaining > 0 && cancelled == 0,
            Status::Filled => &self.filled == quantity && self.average_price.is_some(),
            Status::Rejected => self.filled == 0 && self.remaining == 0,
            Status::Expired => self.remaining == 0,
            Status::Cancelled => {
                cash || (self.cancelled_quantity.is_some() && self.remaining == 0 && cancelled > 0)
            }
        };
        ensure!(valid, "broker status disagrees with quantities");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_order_fields_require_exact_strings_from_the_broker() {
        let json = r#"{"client_order_id":"a","symbol":"T","side":"SELL","kind":"LIMIT",
            "quantity":"10","limit_price":123.456789123456789123,"currency":"USD"}"#;
        assert!(serde_json::from_str::<OrderIntent>(json).is_err());
    }
}
