use super::{CommandOutput, notifications::Notifications};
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
    last_reconciliation: Option<Instant>,
    exit_position: Option<ExitPosition>,
    exit_error: Option<String>,
    feeds: BTreeMap<String, Feed>,
    retry_after: BTreeMap<String, Instant>,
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
                    rt.broker.check()?;
                    log::warn!("계좌 보유 종목 조회 실패: {error}");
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
                    if let Some(n) = notices {
                        n.notify(
                            config,
                            N::ReconcileBlocked,
                            &format!("⛔ 계좌 대조 차단 : {symbol} · 사유 : {reason}"),
                        );
                    } else {
                        eprintln!("WARN 계좌 대조 차단 {symbol}: {reason}");
                    }
                }
                blocked.push(symbol.clone());
            }
        }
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
            let quote = timeout(Duration::from_secs(5), rt.broker.market_quote(symbol)).await;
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
                    "{s} {} {}",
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
            .map(|(s, r)| format!("{s} ({r})"))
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
                if after != before {
                    let (kind, label) = match after.0.as_str() {
                        "partially_filled" => (N::PartialFill, "⏳ 부분 체결"),
                        "filled" => (N::Filled, "✅ 전량 체결"),
                        _ => (N::OrderTracking, "📋 주문 추적"),
                    };
                    notices.notify(
                        config,
                        kind,
                        &format!(
                            "{label} : {id} · 주문 상태 : {} · 누적 체결 : {}",
                            after.0,
                            after
                                .1
                                .map(|q| q.to_string())
                                .unwrap_or_else(|| "확인불가".into())
                        ),
                    );
                }
            }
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
        if !replaying && let Some(position) = &self.exit_position {
            match rt.price_exit(position, &config.strategy).await {
                Ok(Some((reason, result))) => {
                    let (kind, detail) = match result {
                        SubmitOutcome::Accepted(id) => {
                            (N::OrderTracking, format!("주문 접수 : {id}"))
                        }
                        SubmitOutcome::Unknown => {
                            (N::OrderUnknown, "⚠️ 주문 접수 : 미확정".to_owned())
                        }
                        SubmitOutcome::Rejected(r) => {
                            (N::OrderRejected, format!("❌ 거래소 거절 : {r}"))
                        }
                        SubmitOutcome::Blocked(r) => {
                            (N::OrderRejected, format!("⛔ 주문 차단 : {r}"))
                        }
                    };
                    let icon = if reason == "손절" { "📉" } else { "📈" };
                    notices.notify(
                        config,
                        kind,
                        &format!(
                            "{icon} {reason} 시장가 전량 매도 : {} · {detail}",
                            position.symbol
                        ),
                    );
                    self.exit_position = None;
                    self.exit_error = None;
                }
                Ok(None) => self.exit_error = None,
                Err(error) => {
                    rt.check_lock().await?;
                    let message = format!("{} 자동 매도 확인 보류 · {error}", position.symbol);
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
