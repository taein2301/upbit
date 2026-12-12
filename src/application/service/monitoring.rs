use super::{
    CommandOutput,
    notifications::{Notifications, order_status},
};
use crate::{
    adapters::telegram::NotificationKind as N,
    application::{Broker, Runtime, SubmitOutcome, price_exit::ExitPosition, reconcile},
    config::Config,
    domain::MarketQuote,
};
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};
use tokio::time::timeout;

#[derive(Default)]
struct Feed {
    expecting_since: Option<Instant>,
    delayed: bool,
    last_quote: Option<DateTime<Utc>>,
}
#[derive(Default)]
pub(super) struct Monitor {
    pub(super) realtime: std::sync::Arc<crate::application::realtime::Realtime>,
    last_reconciliation: Option<Instant>,
    exit_position: Option<ExitPosition>,
    exit_error: Option<String>,
    feeds: BTreeMap<String, Feed>,
    retry_after: BTreeMap<String, Instant>,
}

fn reconciliation_reason(value: &str) -> &str {
    match value {
        "account snapshot unavailable" => "계좌 잔고와 미체결 주문 조회 결과를 확인할 수 없습니다",
        "invalid, stale or unauthenticated account snapshot" => {
            "계좌 조회 결과의 계좌·종목·시각 또는 주문 정보가 유효하지 않습니다"
        }
        "conflicting or out-of-order account snapshot" => {
            "계좌 조회 결과가 이전 기록과 충돌하거나 더 오래되었습니다"
        }
        "order acceptance is unresolved" => "거래소 주문 접수 여부가 아직 확인되지 않았습니다",
        "broker and journal open orders differ" => "거래소 미체결 주문과 주문 원장이 다릅니다",
        "account changed since whole-account inventory" => {
            "전체 잔고 조회 후 종목 보유 수량이 바뀌었습니다"
        }
        "zero position requires independent confirmation" => {
            "보유 수량이 0인지 별도 조회로 확인해야 합니다"
        }
        "broker and journal holdings differ" => "거래소 보유 수량과 주문 원장 수량이 다릅니다",
        other => other,
    }
}

impl Monitor {
    pub async fn reconcile<B: Broker>(
        &mut self,
        rt: &mut Runtime<'_, B>,
        config: &Config,
        notices: Option<&Notifications>,
    ) -> Result<(usize, Vec<String>)> {
        let previous = reconcile::blocked_symbols(&mut rt.journal.db, &rt.journal.account).await?;
        let mut symbols: BTreeSet<_> =
            reconcile::symbols_to_reconcile(&mut rt.journal.db, &rt.journal.account)
                .await?
                .into_iter()
                .collect();
        self.exit_position = None;
        let mut inventory = None;
        if rt.broker.portfolio_buy_kind().is_some() {
            let held = timeout(Duration::from_secs(5), rt.broker.held_positions())
                .await
                .context("account holdings timed out")
                .and_then(|result| result);
            match held {
                Ok(positions) => {
                    symbols.extend(positions.keys().cloned());
                    inventory = Some(positions);
                }
                Err(error) => {
                    log::warn!("계좌 보유 종목 조회 실패: {error:#}");
                    rt.broker.check()?;
                }
            }
        }
        self.feeds.retain(|symbol, _| symbols.contains(symbol));
        let mut blocked = Vec::new();
        let holding = inventory
            .as_ref()
            .filter(|held| held.len() == 1 && config.strategy.enabled() && rt.policy.sell_enabled)
            .and_then(|held| held.first_key_value());
        for symbol in &symbols {
            let quantity = holding
                .filter(|(held_symbol, _)| *held_symbol == symbol)
                .map(|(_, qty)| qty);
            let (snapshot, result) = rt.reconcile_inventory(symbol, quantity).await?;
            if !result.blocked
                && let Some(snapshot) = &snapshot
                && quantity == Some(&snapshot.holding)
                && snapshot.available.as_ref() == quantity
                && snapshot.open_orders.is_empty()
                && let Some(cost) = snapshot.acquisition_cost.as_ref().filter(|n| *n > 0)
                && let Some(period) = rt.holding_period(symbol).await?
            {
                self.exit_position = Some(ExitPosition {
                    symbol: symbol.clone(),
                    quantity: snapshot.holding.clone(),
                    cost: cost.clone(),
                    period,
                });
            }
            if snapshot
                .as_ref()
                .is_some_and(|s| s.holding != 0 || !s.open_orders.is_empty())
            {
                self.feeds.entry(symbol.clone()).or_default();
            } else if !result.blocked {
                self.feeds.remove(symbol);
            }
            if result.blocked {
                let reason = result.reason.unwrap_or_else(|| "확인불가".into());
                if !previous.iter().any(|(s, r)| s == symbol && r == &reason) {
                    let reason = reconciliation_reason(&reason);
                    let symbol = rt.broker.symbol_label(symbol);
                    if let Some(n) = notices {
                        n.notify(
                            config,
                            N::ReconcileBlocked,
                            &format!("⛔ 계좌 대조 차단 : {symbol} · 사유 : {reason}"),
                        );
                    } else {
                        log::warn!("계좌 대조 차단 {symbol}: {reason}");
                    }
                }
                blocked.push(symbol.clone());
            }
        }
        self.realtime
            .set_symbols(self.feeds.keys().cloned().collect());
        self.last_reconciliation = Some(Instant::now());
        Ok((symbols.len(), blocked))
    }

    async fn quotes<B: Broker>(
        &mut self,
        rt: &Runtime<'_, B>,
        config: &Config,
        notices: &Notifications,
    ) {
        for (symbol, state) in &mut self.feeds {
            let quote = match self.realtime.last_quote(symbol) {
                Some(quote) => Ok(Ok(MarketQuote::Open(Some(quote)))),
                None => timeout(Duration::from_secs(5), rt.broker.market_quote(symbol)).await,
            };
            let now = Utc::now();
            let delayed = match quote {
                Ok(Ok(MarketQuote::Closed)) => {
                    state.expecting_since = None;
                    state.delayed = false;
                    continue;
                }
                Ok(Ok(MarketQuote::Open(Some(q)))) if q.valid(symbol, now) => {
                    state.last_quote = Some(q.observed_at);
                    state.expecting_since = None;
                    false
                }
                Ok(Ok(MarketQuote::Open(Some(q))))
                    if q.symbol == *symbol
                        && now - q.observed_at >= chrono::Duration::seconds(60) =>
                {
                    true
                }
                _ => {
                    state
                        .expecting_since
                        .get_or_insert_with(Instant::now)
                        .elapsed()
                        >= Duration::from_secs(60)
                        || state
                            .last_quote
                            .is_some_and(|t| now - t >= chrono::Duration::seconds(60))
                }
            };
            if delayed != state.delayed {
                state.delayed = delayed;
                let (kind, label) = if delayed {
                    (N::QuoteDelayed, "⏳ 시세 지연")
                } else {
                    (N::QuoteResumed, "📡 시세 수신 재개")
                };
                let symbol = rt.broker.symbol_label(symbol);
                notices.notify(config, kind, &format!("{label} : {symbol}"));
            }
        }
    }

    pub async fn status<B: Broker>(
        &self,
        rt: &mut Runtime<'_, B>,
        config: &Config,
        output: CommandOutput,
    ) -> Result<String> {
        let blocked = reconcile::blocked_symbols(&mut rt.journal.db, &rt.journal.account).await?;
        let count = rt.journal.open_orders().await?.len();
        let unknown = rt.journal.unresolved().await?.len();
        let stopped: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM operator_controls WHERE account_key=$1 AND buy_stopped)",
        )
        .bind(&rt.journal.account)
        .fetch_one(&mut rt.journal.db)
        .await?;
        let last:Option<String>=sqlx::query_scalar("SELECT detail FROM operational_audit WHERE account_key=$1 AND event IN ('blocked','rejected') ORDER BY event_id DESC LIMIT 1")
            .bind(&rt.journal.account).fetch_optional(&mut rt.journal.db).await?.flatten();
        let feed = self
            .feeds
            .iter()
            .map(|(s, f)| {
                format!(
                    "{} {} {}",
                    rt.broker.symbol_label(s),
                    f.last_quote
                        .map(|t| t.to_rfc3339())
                        .unwrap_or_else(|| "수신 전".into()),
                    if f.delayed { "지연" } else { "" }
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let blocked = blocked
            .into_iter()
            .map(|(s, r)| {
                format!(
                    "{} ({})",
                    rt.broker.symbol_label(&s),
                    reconciliation_reason(&r)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let last = last.as_deref().unwrap_or("없음");
        let buy = rt.policy.buy_enabled;
        let sell = rt.policy.sell_enabled;
        Ok(match output {
            CommandOutput::Terminal => format!(
                "{}\n매수 {buy} · 매도 {sell} · 운영자 매수 중단 {stopped}\n미체결 {count} · 접수 미확정 {unknown}\n최근 차단 {last}\n계좌 불일치 {blocked}\n최근 시세 {feed}",
                config.name
            ),
            CommandOutput::Telegram => {
                let blocked = if blocked.is_empty() {
                    "없음"
                } else {
                    &blocked
                };
                let feed = if feed.is_empty() {
                    "없음"
                } else {
                    feed.trim_end()
                };
                format!(
                    "📋 운영 상태\n매수 허용 : {buy}\n매도 허용 : {sell}\n운영자 매수 중단 : {stopped}\n미체결 : {count}건\n접수 미확정 : {unknown}건\n최근 차단 : {last}\n계좌 불일치 : {blocked}\n최근 시세 : {feed}"
                )
            }
        })
    }

    async fn progress<B: Broker>(
        rt: &mut Runtime<'_, B>,
        id: &str,
    ) -> Result<(String, Option<BigDecimal>)> {
        Ok(sqlx::query_as(
            "SELECT status,filled FROM orders WHERE account_key=$1 AND broker_order_id=$2",
        )
        .bind(&rt.journal.account)
        .bind(id)
        .fetch_one(&mut rt.journal.db)
        .await?)
    }

    pub async fn tick<B: Broker>(
        &mut self,
        rt: &mut Runtime<'_, B>,
        config: &Config,
        notices: &Notifications,
        replaying: bool,
    ) -> Result<()> {
        if !replaying {
            self.refresh_orders(rt, config, notices).await?;
        } else {
            super::fill_notifications::publish(rt, config, notices).await?;
        }
        if self
            .last_reconciliation
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(30))
        {
            if config.broker.adapter != "fixture" {
                rt.recover().await?;
            }
            self.reconcile(rt, config, Some(notices)).await?;
        }
        self.quotes(rt, config, notices).await;
        if !replaying {
            self.check_exit(rt, config, notices).await?;
        }
        Ok(())
    }

    pub(super) async fn refresh_orders<B: Broker>(
        &mut self,
        rt: &mut Runtime<'_, B>,
        config: &Config,
        notices: &Notifications,
    ) -> Result<()> {
        let open: BTreeSet<_> = rt.journal.open_orders().await?.into_iter().collect();
        self.retry_after.retain(|id, _| open.contains(id));
        for id in open {
            if self
                .retry_after
                .get(&id)
                .is_some_and(|next| *next > Instant::now())
            {
                continue;
            }
            let before = Self::progress(rt, &id).await?;
            if let Err(err) = rt.refresh(&id).await {
                rt.broker.check()?;
                let next = Instant::now() + Duration::from_secs(5);
                if self.retry_after.insert(id.clone(), next).is_none() {
                    notices.notify(
                        config,
                        N::RuntimeError,
                        &format!("⏳ 주문 추적 지연 : {id} · 사유 : {err}"),
                    );
                }
                continue;
            }
            self.retry_after.remove(&id);
            let after = Self::progress(rt, &id).await?;
            let new_fill = after
                .1
                .as_ref()
                .is_some_and(|qty| *qty > 0 && before.1.as_ref().is_none_or(|prior| qty > prior));
            if after != before
                && !new_fill
                && !matches!(after.0.as_str(), "partially_filled" | "filled")
            {
                log::info!(
                    "📋 주문 추적 : {id} · 주문 상태 : {} · 누적 체결 : {}",
                    order_status(&after.0),
                    after
                        .1
                        .map(|q| q.to_string())
                        .unwrap_or_else(|| "확인불가".into())
                );
            }
        }
        super::fill_notifications::publish(rt, config, notices).await
    }

    pub(super) fn exit_triggered(&self, config: &Config) -> bool {
        self.exit_position.as_ref().is_some_and(|position| {
            self.realtime
                .last_trade(&position.symbol)
                .is_some_and(|trade| {
                    config
                        .strategy
                        .reason(&position.quantity, &position.cost, &trade, Utc::now())
                        .is_some()
                })
        })
    }

    pub(super) async fn check_exit<B: Broker>(
        &mut self,
        rt: &mut Runtime<'_, B>,
        config: &Config,
        notices: &Notifications,
    ) -> Result<()> {
        if let Some(position) = &self.exit_position {
            let observed = self.realtime.last_trade(&position.symbol);
            match rt.price_exit(position, &config.strategy, observed).await {
                Ok(Some((reason, result))) => {
                    let kind = match result {
                        SubmitOutcome::Accepted(_) => N::OrderAccepted,
                        SubmitOutcome::Unknown => N::OrderUnknown,
                        SubmitOutcome::Rejected(_) | SubmitOutcome::Blocked(_) => N::OrderRejected,
                    };
                    let name = rt.broker.symbol_name(&position.symbol);
                    let display = name.as_deref().unwrap_or(&position.symbol);
                    let reply = crate::application::PortfolioReply::order(
                        &format!("🔵 {reason} 매도"),
                        display,
                        result,
                    );
                    notices.notify(config, kind, &reply.message);
                    self.exit_position = None;
                    self.exit_error = None;
                }
                Ok(None) => self.exit_error = None,
                Err(error) => {
                    rt.check_lock().await?;
                    let message = format!(
                        "{} 자동 매도 확인 보류 · {error}",
                        rt.broker.symbol_label(&position.symbol)
                    );
                    if self.exit_error.as_ref() != Some(&message) {
                        log::warn!("{message}");
                        self.exit_error = Some(message);
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        application::portfolio::tests::Venue,
        domain::{Kind, Side},
    };

    #[tokio::test]
    async fn monitor_uses_reloaded_thresholds_without_telegram_or_buy_permission() -> Result<()> {
        let schema = format!("exit_monitor_{}", Utc::now().timestamp_nanos_opt().unwrap());
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("config.yaml");
        let yaml = format!("trading: {{mode: live, buy_enabled: false, sell_enabled: true}}
broker: {{adapter: spot, environment: test, account_key: acct, credentials_env: UPBIT_INTEGRATION_DATABASE_URL}}
storage: {{dsn_env: UPBIT_INTEGRATION_DATABASE_URL, schema: {schema}}}
strategy: {{stop_loss_pct: 2, take_profit_pct: null}}");
        std::fs::write(&path, &yaml)?;
        let mut config = Config::load(&path)?;
        let venue = Venue::holding("OLD", 4, 100, &schema);
        let mut rt = Runtime::configured(&config, &venue).await?;
        let mut monitor = Monitor::default();
        let notices = Notifications::start(None);
        monitor.tick(&mut rt, &config, &notices, false).await?;
        assert!(venue.submissions().is_empty()); // Last trade is 99, inside the 2% threshold.
        monitor.realtime.trade(
            "OLD",
            crate::domain::LastTrade {
                price: 97.into(),
                traded_at: Utc::now(),
            },
        );
        assert!(monitor.exit_triggered(&config));
        // The venue recovered to 99 before submission. Its REST recheck wins.
        monitor.check_exit(&mut rt, &config, &notices).await?;
        assert!(venue.submissions().is_empty());
        std::fs::write(&path, yaml.replace("stop_loss_pct: 2", "stop_loss_pct: 1"))?;
        config.reload(false)?;
        monitor.tick(&mut rt, &config, &notices, false).await?;
        let orders = venue.submissions();
        assert_eq!(orders.len(), 1);
        assert_eq!(
            (
                &orders[0].symbol,
                orders[0].side,
                orders[0].kind,
                orders[0].quantity.clone()
            ),
            (&"OLD".to_owned(), Side::Sell, Kind::Market, 4.into())
        );
        rt.shutdown().await
    }
}
