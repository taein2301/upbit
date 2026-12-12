//! Owner-directed, whole-account spot trades. The order journal owns each leg.
use super::{Broker, Runtime, SubmitOutcome, execution::SaleScope, operator::OperatorReply};
use crate::domain::{Kind, OrderIntent, Side, recent};
use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;

#[derive(Clone, Copy, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PortfolioStatus {
    Accepted,
    Rejected,
    Blocked,
    Unknown,
    Pending,
    Unchanged,
}

#[derive(serde::Deserialize, serde::Serialize)]
pub(crate) struct PortfolioReply {
    pub(crate) status: PortfolioStatus,
    pub(super) message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    order_id: Option<String>,
}

impl From<PortfolioReply> for OperatorReply {
    fn from(reply: PortfolioReply) -> Self {
        match reply.status {
            PortfolioStatus::Accepted => Self::OrderAccepted(reply.message),
            _ => Self::Message(reply.message),
        }
    }
}

impl PortfolioReply {
    pub(crate) fn succeeded(&self) -> bool {
        matches!(
            self.status,
            PortfolioStatus::Accepted | PortfolioStatus::Pending | PortfolioStatus::Unchanged
        )
    }

    pub(super) fn control_reply(&self) -> Result<(String, bool)> {
        Ok((serde_json::to_string(self)?, self.succeeded()))
    }

    pub(super) fn order(action: &str, symbol: &str, outcome: SubmitOutcome) -> Self {
        let message = match &outcome {
            SubmitOutcome::Accepted(_) => format!("{action} 접수 · {symbol}"),
            _ => format!("{action} · {symbol} · {}", describe(&outcome)),
        };
        let (status, order_id) = match outcome {
            SubmitOutcome::Accepted(id) => (PortfolioStatus::Accepted, Some(id)),
            SubmitOutcome::Rejected(_) => (PortfolioStatus::Rejected, None),
            SubmitOutcome::Blocked(_) => (PortfolioStatus::Blocked, None),
            SubmitOutcome::Unknown => (PortfolioStatus::Unknown, None),
        };
        Self {
            status,
            message,
            order_id,
        }
    }

    pub(super) fn no_order(status: PortfolioStatus, message: String) -> Self {
        Self {
            status,
            message,
            order_id: None,
        }
    }
}

impl<B: Broker> Runtime<'_, B> {
    async fn available_inventory(&mut self) -> Result<BTreeMap<String, BigDecimal>> {
        self.check_lock().await?;
        ensure!(
            self.journal.unresolved().await?.is_empty(),
            "계좌에 접수 미확정 주문이 있습니다"
        );
        ensure!(
            self.journal.open_orders().await?.is_empty(),
            "계좌에 추적 중인 주문이 있습니다"
        );
        let positions = self.broker.inventory().await?;
        ensure!(
            positions.values().all(|q| q > &BigDecimal::from(0)),
            "invalid account inventory"
        );
        Ok(positions)
    }

    pub(super) async fn portfolio_guard(
        &mut self,
        intent: &OrderIntent,
        single_position: bool,
    ) -> Result<BigDecimal> {
        let exit: Option<String> =
            sqlx::query_scalar("SELECT request_id FROM pending_liquidations WHERE account_key=$1")
                .bind(&self.journal.account)
                .fetch_optional(&mut self.journal.db)
                .await?;
        ensure!(
            exit.is_none_or(
                |id| intent.side == Side::Sell && intent.client_order_id == format!("{id}s")
            ),
            "계좌 긴급 매도가 진행 중입니다"
        );
        let active: Option<String> =
            sqlx::query_scalar("SELECT request_id FROM portfolio_switches WHERE account_key=$1")
                .bind(&self.journal.account)
                .fetch_optional(&mut self.journal.db)
                .await?;
        if let Some(id) = active {
            ensure!(
                intent.client_order_id == format!("{id}s")
                    || intent.client_order_id == format!("{id}b"),
                "다른 종목 교체가 진행 중입니다"
            );
        }
        let held = self.available_inventory().await?;
        ensure!(
            !single_position || held.len() == 1,
            "자동 매도에는 단일 보유 종목이 필요합니다"
        );
        if intent.side == Side::Buy {
            ensure!(
                held.is_empty()
                    || (intent.kind == Kind::Limit && held.keys().all(|s| s == &intent.symbol)),
                "다른 보유 종목이 있습니다"
            );
        } else if intent.kind == Kind::Market {
            ensure!(
                held.get(&intent.symbol) == Some(&intent.quantity),
                "전량 매도 수량이 현재 계좌 보유량과 다릅니다"
            );
        }
        Ok(held.get(&intent.symbol).cloned().unwrap_or_default())
    }

    pub(super) fn spot_intent(&self, id: &str, symbol: &str, side: Side) -> Result<OrderIntent> {
        let buy_kind = self
            .broker
            .portfolio_buy_kind()
            .context("계좌 전체 주문을 지원하지 않습니다")?;
        Ok(OrderIntent {
            client_order_id: id.into(),
            symbol: symbol.into(),
            side,
            currency: "KRW".into(),
            kind: if side == Side::Buy {
                buy_kind
            } else {
                Kind::Market
            },
            quantity: 1.into(),
            limit_price: None,
        })
    }

    async fn check_buy(&mut self, intent: &OrderIntent) -> Result<()> {
        if let Some(reason) = self.policy.block_reason(intent)? {
            anyhow::bail!(reason);
        }
        let stopped: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM operator_controls WHERE account_key=$1 AND buy_stopped)",
        )
        .bind(&self.journal.account)
        .fetch_one(&mut self.journal.db)
        .await?;
        ensure!(!stopped, "운영자가 매수를 중단했습니다");
        Ok(())
    }

    async fn buy_cash(
        &mut self,
        mut intent: OrderIntent,
        sent_at: Option<DateTime<Utc>>,
    ) -> Result<SubmitOutcome> {
        let terms = self.terms(&intent, None).await?;
        intent.quantity = terms.available_quantity.clone();
        ensure!(intent.quantity > 0, "주문 가능 현금이 부족합니다");
        self.dispatch(&intent, None, sent_at, SaleScope::Standard, None)
            .await
    }

    pub(super) async fn clear_switch(&mut self) -> Result<()> {
        sqlx::query("DELETE FROM portfolio_switches WHERE account_key=$1")
            .bind(&self.journal.account)
            .execute(&mut self.journal.db)
            .await?;
        Ok(())
    }

    pub(super) async fn select_position(
        &mut self,
        id: &str,
        target: &str,
        sent_at: DateTime<Utc>,
        allow_switch: bool,
    ) -> Result<PortfolioReply> {
        ensure!(recent(sent_at, Utc::now()), "종목 메시지가 만료됐습니다");
        let target = self.broker.resolve_symbol(target).await?;
        ensure!(allow_switch || target == "KRW-BTC", "Muse 종목 식별 실패");
        let target_label = self
            .broker
            .symbol_name(&target)
            .unwrap_or_else(|| target.clone());
        let buy = self.spot_intent(&format!("{id}b"), &target, Side::Buy)?;
        self.check_buy(&buy).await?;
        let held = self.available_inventory().await?;
        ensure!(
            held.len() <= 1,
            "계좌에 여러 종목이 있어 교체를 중단했습니다"
        );
        let Some((source, qty)) = held.first_key_value() else {
            return Ok(PortfolioReply::order(
                "🔴 매수",
                &target_label,
                self.buy_cash(buy, Some(sent_at)).await?,
            ));
        };
        let source_label = self
            .broker
            .symbol_name(source)
            .unwrap_or_else(|| source.clone());
        if source == &target {
            return Ok(PortfolioReply::no_order(
                PortfolioStatus::Unchanged,
                format!("📌 이미 보유 중인 종목 : {target_label}"),
            ));
        }
        ensure!(
            allow_switch,
            "다른 보유 종목의 교체 매도는 허용하지 않습니다"
        );
        // Validate the destination even when sale proceeds are needed to buy one unit.
        let terms = self.terms(&buy, None).await?;
        terms
            .validate_instrument(&self.canonical_account, &buy, Utc::now())
            .context("교체 대상의 시장가 주문을 확인할 수 없습니다")?;
        let mut sell = self.spot_intent(&format!("{id}s"), source, Side::Sell)?;
        sell.quantity = qty.clone();
        sqlx::query("INSERT INTO portfolio_switches(account_key,request_id,source,target,sent_at) VALUES($1,$2,$3,$4,$5)")
            .bind(&self.journal.account).bind(id).bind(source).bind(&target).bind(sent_at)
            .execute(&mut self.journal.db).await.context("교체 요청이 이미 진행 중입니다")?;
        let result = self
            .dispatch(&sell, None, Some(sent_at), SaleScope::SinglePosition, None)
            .await?;
        if !matches!(result, SubmitOutcome::Accepted(_) | SubmitOutcome::Unknown) {
            self.clear_switch().await?;
        }
        Ok(PortfolioReply::order(
            "🔵 교체 매도",
            &format!("{source_label} → {target_label}"),
            result,
        ))
    }

    pub(super) async fn liquidate(
        &mut self,
        id: &str,
        only: Option<&str>,
    ) -> Result<PortfolioReply> {
        ensure!(
            self.broker.portfolio_buy_kind().is_some(),
            "계좌 전체 매도를 지원하지 않습니다"
        );
        let resolved = match only {
            Some(input) => Some(self.broker.resolve_symbol(input).await?),
            None => None,
        };
        ensure!(
            only != Some("KRW-BTC") || resolved.as_deref() == only,
            "BTC 종목 식별 실패"
        );
        let only = resolved.as_deref();
        let open:Vec<(String,String,String)>=sqlx::query_as("SELECT o.broker_order_id,i.symbol,i.kind FROM orders o JOIN order_intents i USING(account_key,client_order_id)
            WHERE o.account_key=$1 AND o.status IN ('accepted','open','partially_filled')")
            .bind(&self.journal.account).fetch_all(&mut self.journal.db).await?;
        if let [(order, symbol, kind)] = open.as_slice() {
            ensure!(
                only.is_none_or(|s| s == symbol)
                    && matches!(kind.as_str(), "MARKET" | "MARKET_CASH"),
                "기존 미체결 주문을 먼저 확인하세요"
            );
            self.clear_switch().await?;
            sqlx::query("INSERT INTO pending_liquidations(account_key,request_id,watched_order) VALUES($1,$2,$3) ON CONFLICT(account_key) DO NOTHING")
                .bind(&self.journal.account).bind(id).bind(order).execute(&mut self.journal.db).await?;
            let symbol_label = self
                .broker
                .symbol_name(symbol)
                .unwrap_or_else(|| symbol.clone());
            return Ok(PortfolioReply::no_order(
                PortfolioStatus::Pending,
                format!(
                    "⏳ 긴급 매도 대기 : {symbol_label} · 교체 매수를 해제했습니다. 시장가 주문 결과를 확인한 뒤 남은 보유분을 청산합니다"
                ),
            ));
        }
        let held = self.available_inventory().await?;
        self.sell_holding(id, only, &held).await
    }

    async fn sell_holding(
        &mut self,
        id: &str,
        only: Option<&str>,
        held: &BTreeMap<String, BigDecimal>,
    ) -> Result<PortfolioReply> {
        let Some((symbol, qty)) = held.first_key_value() else {
            if only.is_none() {
                self.clear_switch().await?;
            }
            return Ok(PortfolioReply::no_order(
                PortfolioStatus::Unchanged,
                "📭 보유 종목 : 없음".into(),
            ));
        };
        ensure!(held.len() == 1, "여러 종목이 있어 전량 매도를 중단했습니다");
        ensure!(
            only.is_none_or(|requested| requested == symbol),
            "요청한 종목을 보유하지 않았습니다"
        );
        self.clear_switch().await?;
        let mut sell = self.spot_intent(&format!("{id}s"), symbol, Side::Sell)?;
        sell.quantity = qty.clone();
        let symbol_label = self
            .broker
            .symbol_name(symbol)
            .unwrap_or_else(|| symbol.clone());
        Ok(PortfolioReply::order(
            "🔵 매도",
            &symbol_label,
            self.dispatch(&sell, None, None, SaleScope::SinglePosition, None)
                .await?,
        ))
    }

    pub(super) async fn advance_liquidation(&mut self) -> Result<Option<OperatorReply>> {
        let pending:Option<(String,String,String,String,Option<BigDecimal>)>=sqlx::query_as(
            "SELECT x.request_id,i.symbol,i.side,o.status,o.filled FROM pending_liquidations x
             JOIN orders o ON (o.account_key,o.broker_order_id)=(x.account_key,x.watched_order)
             JOIN order_intents i ON (i.account_key,i.client_order_id)=(o.account_key,o.client_order_id)
             WHERE x.account_key=$1")
            .bind(&self.journal.account).fetch_optional(&mut self.journal.db).await?;
        let Some((id, symbol, side, status, filled)) = pending else {
            return Ok(None);
        };
        if matches!(status.as_str(), "accepted" | "open" | "partially_filled") {
            return Ok(None);
        }
        let already_sent: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM order_intents WHERE account_key=$1 AND client_order_id=$2)",
        )
        .bind(&self.journal.account)
        .bind(format!("{id}s"))
        .fetch_one(&mut self.journal.db)
        .await?;
        let message = if already_sent || (side == "SELL" && status == "filled") {
            OperatorReply::Message("✅ 긴급 매도 : 이미 처리한 주문입니다".into())
        } else {
            let held = self.available_inventory().await?;
            if side == "BUY" && filled.is_some_and(|n| n > 0) && !held.contains_key(&symbol) {
                return Ok(None);
            }
            self.sell_holding(&id, Some(&symbol), &held).await?.into()
        };
        self.clear_liquidation().await?;
        Ok(Some(message))
    }

    pub(super) async fn clear_liquidation(&mut self) -> Result<()> {
        sqlx::query("DELETE FROM pending_liquidations WHERE account_key=$1")
            .bind(&self.journal.account)
            .execute(&mut self.journal.db)
            .await?;
        Ok(())
    }

    pub(super) async fn advance_switch(&mut self) -> Result<Option<OperatorReply>> {
        let row: Option<(String, String, String)> = sqlx::query_as(
            "SELECT request_id,source,target FROM portfolio_switches WHERE account_key=$1",
        )
        .bind(&self.journal.account)
        .fetch_optional(&mut self.journal.db)
        .await?;
        let Some((id, source, target)) = row else {
            return Ok(None);
        };
        let leg: Option<(String,Option<String>)> = sqlx::query_as("SELECT i.outcome,o.status FROM order_intents i LEFT JOIN orders o USING(account_key,client_order_id) WHERE i.account_key=$1 AND i.client_order_id=$2")
            .bind(&self.journal.account).bind(format!("{id}s")).fetch_optional(&mut self.journal.db).await?;
        let msg = match leg
            .as_ref()
            .map(|(outcome, status)| (outcome.as_str(), status.as_deref()))
        {
            Some(("unknown", _) | ("accepted", Some("open" | "accepted" | "partially_filled"))) => {
                return Ok(None);
            }
            Some(("accepted", Some("filled"))) => {
                let buy = self.spot_intent(&format!("{id}b"), &target, Side::Buy)?;
                let recorded: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM order_intents WHERE account_key=$1 AND client_order_id=$2)")
                    .bind(&self.journal.account).bind(&buy.client_order_id).fetch_one(&mut self.journal.db).await?;
                if recorded {
                    OperatorReply::Message("📋 교체 매수 : 이미 기록한 주문입니다".into())
                } else {
                    let held = self.available_inventory().await?;
                    if held.len() == 1 && held.contains_key(&source) {
                        return Ok(None);
                    }
                    if held.is_empty() {
                        let target_label = self
                            .broker
                            .symbol_name(&target)
                            .unwrap_or_else(|| target.clone());
                        PortfolioReply::order(
                            "🔴 교체 매수",
                            &target_label,
                            self.buy_cash(buy, None).await?,
                        )
                        .into()
                    } else {
                        OperatorReply::Message(
                            "⛔ 교체 중단 : 매도 후 다른 보유 종목이 발견됐습니다".into(),
                        )
                    }
                }
            }
            _ => {
                OperatorReply::Message("⛔ 교체 종료 : 전량 매도 체결을 확인하지 못했습니다".into())
            }
        };
        self.clear_switch().await?;
        Ok(Some(msg))
    }
}

fn describe(outcome: &SubmitOutcome) -> String {
    match outcome {
        SubmitOutcome::Accepted(id) => format!("주문 접수 : {id}"),
        SubmitOutcome::Unknown => "⚠️ 접수 미확정 : 계좌의 추가 주문을 중단합니다".into(),
        SubmitOutcome::Rejected(reason) | SubmitOutcome::Blocked(reason) => {
            format!("⛔ 주문 중단 : {reason}")
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{
        application::{Identity, OrderPolicy, reconcile::AccountSnapshot},
        config::Storage,
        domain::{OrderTerms, OrderUpdate, Status},
    };
    use std::sync::Mutex;
    #[derive(Default)]
    pub(in crate::application) struct Venue {
        canonical: String,
        held: Mutex<BTreeMap<String, BigDecimal>>,
        sent: Mutex<Vec<OrderIntent>>,
        cash: Mutex<i64>,
        fills: Mutex<i64>,
        cancelled: Mutex<bool>,
        next_submit: Mutex<Option<SubmitOutcome>>,
        trade_prices: Mutex<std::collections::VecDeque<i64>>,
        unit_cost: Mutex<Option<BigDecimal>>,
    }
    impl Venue {
        pub(in crate::application) fn holding(
            symbol: &str,
            quantity: i64,
            average: i64,
            account: &str,
        ) -> Self {
            Self {
                held: Mutex::new(BTreeMap::from([(symbol.to_owned(), quantity.into())])),
                unit_cost: Mutex::new(Some(average.into())),
                canonical: account.to_owned(),
                ..Default::default()
            }
        }
        pub(in crate::application) fn submissions(&self) -> Vec<OrderIntent> {
            self.sent.lock().unwrap().clone()
        }
    }
    impl Broker for Venue {
        fn symbol_name(&self, symbol: &str) -> Option<String> {
            match symbol {
                "OLD" => Some("기존 종목".into()),
                "NEW" => Some("새 종목".into()),
                _ => None,
            }
        }

        async fn resolve_symbol(&self, input: &str) -> Result<String> {
            match input {
                "기존 종목" => Ok("OLD".into()),
                "새 종목" => Ok("NEW".into()),
                "없는 이름" => anyhow::bail!("일치하는 종목이 없습니다"),
                code => Ok(code.into()),
            }
        }
        async fn account_identity(&self) -> Result<Identity> {
            Ok(Identity::new("spot", "test", "acct", &self.canonical))
        }
        fn portfolio_buy_kind(&self) -> Option<Kind> {
            Some(Kind::Market)
        }
        async fn held_positions(&self) -> Result<BTreeMap<String, BigDecimal>> {
            self.inventory().await
        }
        async fn inventory(&self) -> Result<BTreeMap<String, BigDecimal>> {
            Ok(self.held.lock().unwrap().clone())
        }
        async fn last_trade(&self, _: &str) -> Result<crate::domain::LastTrade> {
            Ok(crate::domain::LastTrade {
                price: self
                    .trade_prices
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or(99)
                    .into(),
                traded_at: Utc::now(),
            })
        }
        async fn snapshot(&self, s: &str) -> Result<AccountSnapshot> {
            let q = self
                .held
                .lock()
                .unwrap()
                .get(s)
                .cloned()
                .unwrap_or_default();
            Ok(AccountSnapshot {
                acquisition_cost: self
                    .unit_cost
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|unit| unit * &q),
                canonical_account: self.canonical.clone(),
                symbol: s.into(),
                observed_at: Utc::now(),
                holding: q.clone(),
                available: Some(q),
                open_orders: vec![],
            })
        }
        async fn terms(&self, i: &OrderIntent, _: Option<&str>) -> Result<OrderTerms> {
            ensure!(i.symbol != "UNKNOWN", "instrument not found");
            let cash = *self.cash.lock().unwrap();
            let qty = if i.side == Side::Buy {
                BigDecimal::from(cash / 10)
            } else {
                self.snapshot(&i.symbol).await?.holding
            };
            Ok(OrderTerms {
                canonical_account: self.canonical.clone(),
                symbol: if i.symbol == "MISMATCH" {
                    "OTHER".into()
                } else {
                    i.symbol.clone()
                },
                currency: "KRW".into(),
                checked_at: Utc::now(),
                valid_until: Utc::now() + chrono::Duration::seconds(5),
                market_open: i.symbol != "HALTED",
                supports_kind: true,
                supports_client_lookup: false,
                quantity_step: 1.into(),
                price_step: 1.into(),
                contract_multiplier: 1.into(),
                executable_price: Some(10.into()),
                quote_at: Some(Utc::now()),
                available_quantity: qty,
                available_buying_power: Some(cash.into()),
                notional_range: None,
            })
        }
        async fn submit(&self, i: &OrderIntent) -> Result<SubmitOutcome> {
            self.sent.lock().unwrap().push(i.clone());
            Ok(self
                .next_submit
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| SubmitOutcome::Accepted(i.client_order_id.clone())))
        }
        async fn lookup(&self, _: &str) -> Result<Option<String>> {
            Ok(None)
        }
        async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
            let orders = self.sent.lock().unwrap();
            let i = orders.iter().find(|o| o.client_order_id == id).unwrap();
            let filled = BigDecimal::from(*self.fills.lock().unwrap());
            let remaining = &i.quantity - &filled;
            let cancelled = *self.cancelled.lock().unwrap();
            let status = if cancelled {
                Status::Cancelled
            } else if remaining == 0 {
                Status::Filled
            } else if filled > 0 {
                Status::PartiallyFilled
            } else {
                Status::Open
            };
            Ok(OrderUpdate {
                broker_order_id: id.into(),
                status,
                fill_id: None,
                filled,
                remaining: if cancelled {
                    0.into()
                } else {
                    remaining.clone()
                },
                cancelled_quantity: cancelled.then_some(remaining),
                average_price: Some(10.into()),
                turnover: None,
                fees: None,
            })
        }
        async fn cancel(&self, _: &str) -> Result<()> {
            unreachable!()
        }
    }

    #[test]
    fn market_receipt_distinguishes_acceptance_from_unconfirmed_or_blocked_orders() -> Result<()> {
        for (outcome, status, success) in [
            (SubmitOutcome::Accepted("test-1".into()), "accepted", true),
            (SubmitOutcome::Unknown, "unknown", false),
            (SubmitOutcome::Blocked("중단".into()), "blocked", false),
            (SubmitOutcome::Rejected("거절".into()), "rejected", false),
        ] {
            let reply = PortfolioReply::order("🔴 매수", "테스트", outcome);
            let (json, succeeded) = reply.control_reply()?;
            let data: serde_json::Value = serde_json::from_str(&json)?;
            assert_eq!(data["status"], status);
            assert_eq!(succeeded, success);
            if success {
                assert_eq!(data["order_id"], "test-1");
                assert_eq!(reply.message, "🔴 매수 접수 · 테스트");
            } else {
                assert!(data.get("order_id").is_none());
            }
            assert_eq!(
                matches!(OperatorReply::from(reply), OperatorReply::OrderAccepted(_)),
                success
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn unverified_destination_preserves_existing_position() -> Result<()> {
        let storage = Storage::new(
            std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?,
            format!("unverified_{}", Utc::now().timestamp_nanos_opt().unwrap()),
        )?;
        let venue = Venue {
            canonical: storage.schema().into(),
            ..Default::default()
        };
        venue.held.lock().unwrap().insert("OLD".into(), 8.into());
        let mut rt = Runtime::start(
            &storage,
            "acct",
            &venue,
            OrderPolicy {
                buy_enabled: true,
                ..Default::default()
            },
        )
        .await?;
        for target in ["UNKNOWN", "HALTED", "MISMATCH", "없는 이름"] {
            assert!(
                rt.select_position("switch", target, Utc::now(), true)
                    .await
                    .is_err()
            );
            assert!(rt.advance_switch().await?.is_none());
        }
        assert!(
            rt.select_position("muse-buy", "KRW-BTC", Utc::now(), false)
                .await
                .is_err()
        );
        assert!(rt.liquidate("muse-sell", Some("KRW-BTC")).await.is_err());
        assert!(rt.advance_switch().await?.is_none());
        assert!(venue.sent.lock().unwrap().is_empty());
        rt.shutdown().await
    }

    #[tokio::test]
    async fn switch_survives_restart_waits_for_full_exit_and_spends_new_cash_once() -> Result<()> {
        let url = std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?;
        let storage = Storage::new(
            url,
            format!("portfolio_{}", Utc::now().timestamp_nanos_opt().unwrap()),
        )?;
        let v = Venue {
            canonical: storage.schema().into(),
            ..Default::default()
        };
        let policy = OrderPolicy {
            buy_enabled: true,
            ..Default::default()
        };
        v.held.lock().unwrap().insert("OLD".into(), 8.into());
        let mut rt = Runtime::start(&storage, "acct", &v, policy.clone()).await?;
        assert_eq!(
            rt.select_position("same", "기존 종목", Utc::now(), true)
                .await?
                .message,
            "📌 이미 보유 중인 종목 : 기존 종목"
        );
        assert!(
            rt.select_position("rotate", "새 종목", Utc::now(), true)
                .await?
                .message
                .contains("접수")
        );
        assert!(rt.liquidate("unknown", Some("없는 이름")).await.is_err());
        assert!(rt.liquidate("wrong", Some("새 종목")).await.is_err());
        *v.fills.lock().unwrap() = 3;
        rt.refresh("rotates").await?;
        assert!(rt.advance_switch().await?.is_none());
        rt.shutdown().await?;
        let mut rt = Runtime::start(&storage, "acct", &v, policy).await?;
        *v.fills.lock().unwrap() = 8;
        rt.refresh("rotates").await?;
        assert!(rt.advance_switch().await?.is_none());
        v.held.lock().unwrap().clear();
        *v.cash.lock().unwrap() = 129;
        assert!(matches!(
            rt.advance_switch().await?,
            Some(OperatorReply::OrderAccepted(_))
        ));
        assert!(rt.advance_switch().await?.is_none());
        {
            let orders = v.sent.lock().unwrap();
            assert_eq!(orders.len(), 2);
            assert_eq!(orders[0].symbol, "OLD");
            assert_eq!(orders[1].symbol, "NEW");
            assert_eq!(
                (orders[0].side, orders[0].quantity.clone()),
                (Side::Sell, 8.into())
            );
            assert_eq!(
                (orders[1].side, orders[1].quantity.clone()),
                (Side::Buy, 12.into())
            );
        }
        *v.fills.lock().unwrap() = 12;
        rt.refresh("rotateb").await?;
        v.held.lock().unwrap().insert("NEW".into(), 12.into());
        assert!(
            rt.liquidate("exit", Some("새 종목"))
                .await?
                .message
                .contains("접수")
        );
        assert_eq!(v.sent.lock().unwrap()[2].quantity, 12);
        rt.shutdown().await
    }
    #[tokio::test]
    async fn emergency_exit_during_market_buy_waits_for_balance_and_sells_once() -> Result<()> {
        let storage = Storage::new(
            std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?,
            format!("exit_{}", Utc::now().timestamp_nanos_opt().unwrap()),
        )?;
        let v = Venue {
            canonical: storage.schema().into(),
            ..Default::default()
        };
        *v.cash.lock().unwrap() = 110;
        let policy = OrderPolicy {
            buy_enabled: true,
            ..Default::default()
        };
        let mut rt = Runtime::start(&storage, "acct", &v, policy.clone()).await?;
        assert!(
            rt.select_position("flat", "새 종목", Utc::now(), true)
                .await?
                .message
                .contains("접수")
        );
        assert!(rt.liquidate("exit", None).await?.message.contains("확인"));
        assert!(rt.advance_liquidation().await?.is_none());
        rt.shutdown().await?;
        let mut rt = Runtime::start(&storage, "acct", &v, policy).await?;
        *v.fills.lock().unwrap() = 11;
        rt.refresh("flatb").await?;
        assert!(rt.advance_liquidation().await?.is_none());
        v.held.lock().unwrap().insert("NEW".into(), 11.into());
        assert!(matches!(
            rt.advance_liquidation().await?,
            Some(OperatorReply::OrderAccepted(_))
        ));
        assert!(rt.advance_liquidation().await?.is_none());
        {
            let sent = v.sent.lock().unwrap();
            assert_eq!(sent.len(), 2);
            assert_eq!(
                (sent[1].side, sent[1].quantity.clone()),
                (Side::Sell, 11.into())
            );
        }
        rt.shutdown().await
    }
    #[tokio::test]
    async fn price_exit_rechecks_price_and_retries_only_confirmed_remaining_quantity() -> Result<()>
    {
        use crate::{application::price_exit::ExitPosition, domain::PriceExit};
        let storage = Storage::new(
            std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?,
            format!("price_exit_{}", Utc::now().timestamp_nanos_opt().unwrap()),
        )?;
        let venue = Venue {
            canonical: storage.schema().into(),
            ..Default::default()
        };
        venue.held.lock().unwrap().insert("OLD".into(), 8.into());
        *venue.unit_cost.lock().unwrap() = Some(100.into());
        let rule: PriceExit = serde_yaml_ng::from_str("stop_loss_pct: 1\ntake_profit_pct: 1")?;
        let mut rt = Runtime::start(&storage, "acct", &venue, OrderPolicy::default()).await?;
        rt.reconcile_symbol("OLD").await?;
        let mut position = ExitPosition {
            symbol: "OLD".into(),
            quantity: 8.into(),
            cost: 800.into(),
            period: rt.holding_period("OLD").await?.unwrap(),
        };
        rt.policy.sell_enabled = false;
        assert!(rt.price_exit(&position, &rule, None).await?.is_none());
        rt.policy.sell_enabled = true;
        venue.trade_prices.lock().unwrap().extend([99, 100]);
        assert!(rt.price_exit(&position, &rule, None).await?.is_none());
        assert!(venue.sent.lock().unwrap().is_empty());
        *venue.next_submit.lock().unwrap() = Some(SubmitOutcome::Rejected("venue rejected".into()));
        assert!(matches!(
            rt.price_exit(&position, &rule, None).await?,
            Some(("손절", SubmitOutcome::Rejected(_)))
        ));
        let Some(("손절", SubmitOutcome::Accepted(first))) =
            rt.price_exit(&position, &rule, None).await?
        else {
            panic!("expected stop-loss sell")
        };
        assert!(rt.price_exit(&position, &rule, None).await?.is_none());
        *venue.fills.lock().unwrap() = 3;
        *venue.cancelled.lock().unwrap() = true;
        rt.refresh(&first).await?;
        rt.shutdown().await?;
        let mut rt = Runtime::start(&storage, "acct", &venue, OrderPolicy::default()).await?;
        // Broker still shows all eight, though three already filled.
        assert!(rt.price_exit(&position, &rule, None).await?.is_none());
        venue.held.lock().unwrap().insert("OLD".into(), 5.into());
        position.quantity = 5.into();
        position.cost = 500.into();
        venue.trade_prices.lock().unwrap().extend([101, 101]);
        let Some(("익절", SubmitOutcome::Accepted(second))) =
            rt.price_exit(&position, &rule, None).await?
        else {
            panic!("expected remaining five to sell")
        };
        *venue.fills.lock().unwrap() = 5;
        *venue.cancelled.lock().unwrap() = false;
        rt.refresh(&second).await?;
        assert!(rt.price_exit(&position, &rule, None).await?.is_none());
        {
            let sent = venue.sent.lock().unwrap();
            assert_eq!(sent.len(), 3);
            assert!(
                sent.iter()
                    .all(|o| o.side == Side::Sell && o.kind == Kind::Market)
            );
            assert_eq!(sent[2].quantity, 5);
        }
        venue.held.lock().unwrap().clear();
        rt.reconcile_symbol("OLD").await?;
        assert_eq!(rt.holding_period("OLD").await?, None);
        venue.held.lock().unwrap().insert("OLD".into(), 5.into());
        rt.reconcile_inventory("OLD", Some(&position.quantity))
            .await?;
        let new_period = rt.holding_period("OLD").await?.unwrap();
        assert_ne!(position.period, new_period);
        position.period = new_period;
        *venue.next_submit.lock().unwrap() = Some(SubmitOutcome::Unknown);
        assert!(matches!(
            rt.price_exit(&position, &rule, None).await?,
            Some((_, SubmitOutcome::Unknown))
        ));
        rt.shutdown().await?;
        let mut rt = Runtime::start(&storage, "acct", &venue, OrderPolicy::default()).await?;
        assert!(rt.price_exit(&position, &rule, None).await?.is_none());
        assert_eq!(venue.sent.lock().unwrap().len(), 4);
        rt.shutdown().await
    }
}
