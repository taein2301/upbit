//! Latest venue observations for the symbols currently monitored by this account.
use crate::domain::{LastTrade, Quote, recent};
use chrono::Utc;
use std::{collections::BTreeMap, sync::Mutex};
use tokio::sync::{Notify, watch};

#[derive(Default)]
struct Observation {
    trade: Option<LastTrade>,
    quote: Option<Quote>,
}

pub struct Realtime {
    symbols: watch::Sender<Vec<String>>,
    observations: Mutex<BTreeMap<String, Observation>>,
    trades: Notify,
    orders: Notify,
}

impl Default for Realtime {
    fn default() -> Self {
        Self {
            symbols: watch::Sender::new(Vec::new()),
            observations: Mutex::default(),
            trades: Notify::new(),
            orders: Notify::new(),
        }
    }
}

impl Realtime {
    pub fn subscriptions(&self) -> watch::Receiver<Vec<String>> {
        self.symbols.subscribe()
    }

    pub fn set_symbols(&self, mut symbols: Vec<String>) {
        symbols.sort_unstable();
        symbols.dedup();
        self.symbols.send_if_modified(|current| {
            if *current == symbols {
                return false;
            }
            let mut observations = self.observations.lock().unwrap();
            observations.retain(|s, _| symbols.binary_search(s).is_ok());
            for symbol in &symbols {
                observations.entry(symbol.clone()).or_default();
            }
            *current = symbols;
            true
        });
    }

    /// A disconnected socket's cached prices must not suppress REST recovery.
    pub fn clear_market(&self) {
        for value in self.observations.lock().unwrap().values_mut() {
            *value = Observation::default();
        }
    }

    pub fn trade(&self, symbol: &str, trade: LastTrade) {
        if trade.price <= 0 || !recent(trade.traded_at, Utc::now()) {
            return;
        }
        let mut observations = self.observations.lock().unwrap();
        if let Some(value) = observations.get_mut(symbol)
            && value
                .trade
                .as_ref()
                .is_none_or(|old| old.traded_at <= trade.traded_at)
        {
            value.trade = Some(trade);
            self.trades.notify_one();
        }
    }

    pub fn quote(&self, quote: Quote) {
        if !recent(quote.observed_at, Utc::now()) {
            return;
        }
        let mut observations = self.observations.lock().unwrap();
        if let Some(value) = observations.get_mut(&quote.symbol)
            && value
                .quote
                .as_ref()
                .is_none_or(|old| old.observed_at <= quote.observed_at)
        {
            value.quote = Some(quote);
        }
    }

    pub fn last_trade(&self, symbol: &str) -> Option<LastTrade> {
        self.observations
            .lock()
            .unwrap()
            .get(symbol)?
            .trade
            .clone()
            .filter(|t| recent(t.traded_at, Utc::now()))
    }

    pub fn last_quote(&self, symbol: &str) -> Option<Quote> {
        self.observations
            .lock()
            .unwrap()
            .get(symbol)?
            .quote
            .clone()
            .filter(|q| q.valid(symbol, Utc::now()))
    }

    /// Wake the account owner to refresh tracked orders, quantities and positions.
    pub fn account_changed(&self) {
        self.orders.notify_one();
    }

    pub async fn order_notification(&self) {
        self.orders.notified().await
    }

    pub(crate) async fn trade_notification(&self) {
        self.trades.notified().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;

    #[test]
    fn cache_ignores_old_ticks_and_unsubscribed_symbols() {
        let feed = Realtime::default();
        let now = Utc::now();
        let trade = |n: i64, time| LastTrade {
            price: n.into(),
            traded_at: time,
        };
        feed.set_symbols(vec!["A".into()]);
        feed.trade("A", trade(102, now));
        feed.trade("A", trade(100, now - TimeDelta::seconds(1)));
        feed.trade("B", trade(99, now));
        assert_eq!(feed.last_trade("A").unwrap().price, 102);
        assert!(feed.last_trade("B").is_none());
        feed.clear_market();
        feed.trade("A", trade(102, now - TimeDelta::minutes(2)));
        feed.trade("A", trade(102, now + TimeDelta::minutes(2)));
        assert!(feed.last_trade("A").is_none());
    }
}
