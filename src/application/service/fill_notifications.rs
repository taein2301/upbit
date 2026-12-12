use super::notifications::{Notifications, notification_valuation, order_status};
use crate::adapters::local_api::{BUY_REQUEST_REASON, MUSE_BUY_REQUEST_REASON};
use crate::{
    adapters::telegram::NotificationKind,
    application::{
        Broker, Runtime,
        reports::{AccountValuation, VALUATION_BASIS, amount},
    },
    config::Config,
};
use anyhow::Result;
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgConnection};

#[derive(FromRow)]
struct Fill {
    broker_order_id: String,
    symbol: String,
    side: String,
    status: String,
    currency: String,
    reason: Option<String>,
    filled: BigDecimal,
    average_price: Option<BigDecimal>,
    turnover: Option<BigDecimal>,
    turnover_currency: Option<String>,
    fees: Option<BigDecimal>,
    fee_currency: Option<String>,
    pre_sale_holding: Option<BigDecimal>,
    pre_sale_cost: Option<BigDecimal>,
    position_opened_at: Option<DateTime<Utc>>,
    confirmed_at: Option<DateTime<Utc>>,
}

struct FillMessage {
    chat: String,
    log: String,
}

impl Fill {
    fn kind(&self) -> NotificationKind {
        if self.status == "filled" {
            NotificationKind::Filled
        } else {
            NotificationKind::PartialFill
        }
    }

    fn message(
        &self,
        name: Option<&str>,
        spot: bool,
        valuation: Option<&AccountValuation>,
    ) -> FillMessage {
        let symbol = format!("{}({})", self.symbol, name.unwrap_or("종목명 미확인"));
        let instrument = if name.is_some() {
            &symbol
        } else {
            &self.symbol
        };
        let buy = self.side == "BUY";
        let side = if buy { "매수" } else { "매도" };
        let (icon, status) = if self.status == "filled" {
            ("✅", "전량 체결")
        } else {
            ("⏳", "부분 체결")
        };
        let chat_status = if buy && self.status == "filled" {
            "체결"
        } else {
            status
        };
        let terminal = match self.status.as_str() {
            "cancelled" | "expired" | "rejected" => format!(" ({})", order_status(&self.status)),
            _ => String::new(),
        };
        let currency = Some(self.currency.as_str());
        let reported = self
            .turnover
            .as_ref()
            .filter(|_| self.turnover_currency.as_deref() == currency);
        let from_average = self
            .average_price
            .as_ref()
            .filter(|_| self.turnover.is_none() && spot)
            .map(|price| price * &self.filled);
        let gross = reported.or(from_average.as_ref());
        let amount_basis = if from_average.is_some() {
            " (평균 체결가 기준 추정)"
        } else {
            ""
        };
        let gross_text = amount(gross, currency);
        let equity = amount(
            valuation.map(|v| &v.equity),
            valuation.map(|v| v.currency.as_str()),
        );
        let reason = match self.reason.as_deref() {
            Some(BUY_REQUEST_REASON | MUSE_BUY_REQUEST_REASON) if buy => "API 매수",
            other => other.unwrap_or("확인불가"),
        };
        let mut details = format!(
            "누적 {side}금액 : {gross_text}{amount_basis}\n체결 수수료 : {}",
            amount(self.fees.as_ref(), self.fee_currency.as_deref())
        );
        if !buy {
            let basis = self
                .pre_sale_cost
                .as_ref()
                .filter(|cost| *cost > 0)
                .zip(
                    self.pre_sale_holding
                        .as_ref()
                        .filter(|qty| *qty >= &self.filled && self.filled > 0),
                )
                .map(|(cost, qty)| cost * &self.filled / qty);
            let gain = gross
                .zip(basis.as_ref())
                .map(|(value, basis)| value - basis);
            let (arrow, pct) = gain.as_ref().zip(basis.as_ref()).map_or_else(
                || ("", "확인불가".to_owned()),
                |(gain, basis)| {
                    let rate = (gain * 100u8 / basis).round(2);
                    let arrow = match rate.cmp(&BigDecimal::from(0)) {
                        std::cmp::Ordering::Greater => "📈 ",
                        std::cmp::Ordering::Less => "📉 ",
                        std::cmp::Ordering::Equal => "➖ ",
                    };
                    (arrow, format!("{rate:.2}%"))
                },
            );
            let held = self
                .position_opened_at
                .zip(self.confirmed_at)
                .filter(|(open, filled)| open <= filled)
                .map(|(open, filled)| {
                    let seconds = (filled - open).num_seconds();
                    format!(
                        "{}시간 {}분 {}초",
                        seconds / 3600,
                        seconds / 60 % 60,
                        seconds % 60
                    )
                })
                .unwrap_or_else(|| "확인불가".into());
            let estimate = if from_average.is_some() && gain.is_some() {
                " (추정)"
            } else {
                ""
            };
            let gain = gain.map(|value| {
                if self.currency == "KRW" {
                    value.with_scale(0)
                } else {
                    value.round(8)
                }
            });
            details.push_str(&format!(
                "\n실현손익(수수료·세금 전) : {}{estimate}\n{arrow}수익률(동일 기준) : {pct}{estimate}\n보유시간(체결 확인 기준) : {held}",
                amount(gain.as_ref(), currency)
            ));
        }
        details.push_str(&format!("\n현재평가액 : {equity}"));
        FillMessage {
            chat: format!(
                "{icon} {side} {chat_status}{terminal} · {instrument}\n사유 : {reason}\n{details}"
            ),
            log: format!(
                "{icon} {side} {status} · {symbol}\n주문번호 : {} · 주문 상태 : {}\n사유 : {reason}\n누적 체결 수량 : {}\n평균 체결가 : {}\n{details}\n평가 기준 : {VALUATION_BASIS}",
                self.broker_order_id,
                order_status(&self.status),
                self.filled.normalized().to_plain_string(),
                amount(self.average_price.as_ref(), currency)
            ),
        }
    }
}

async fn pending(db: &mut PgConnection, account: &str) -> Result<Vec<Fill>> {
    Ok(sqlx::query_as(
        "SELECT o.broker_order_id,i.symbol,i.side,o.status,i.currency,o.filled,o.average_price,
           o.turnover,o.turnover_currency,o.fees,o.fee_currency,
           i.pre_sale_holding,i.pre_sale_cost,i.position_opened_at,f.confirmed_at,
           coalesce(i.exit_reason,CASE r.command WHEN 'manual_buy' THEN
                CASE i.side WHEN 'SELL' THEN '텔레그램 종목 교체 매도' ELSE '텔레그램 종목 매수' END
                WHEN 'emergency_sell' THEN '텔레그램 종목 긴급 매도' WHEN 'liquidate' THEN '텔레그램 전량 긴급 매도' END,
                l.reason,CASE WHEN i.original_order_id IS NOT NULL THEN '주문 정정' END) AS reason
         FROM orders o JOIN order_intents i USING(account_key,client_order_id)
         LEFT JOIN order_fill_changes f ON (f.account_key,f.broker_order_id,f.cumulative_filled)=(o.account_key,o.broker_order_id,o.filled)
         LEFT JOIN operator_requests r ON r.account_key=i.account_key
             AND r.client_order_id=left(i.client_order_id,-1) AND right(i.client_order_id,1) IN ('b','s')
         LEFT JOIN LATERAL (SELECT coalesce(nullif(trim(reason),''),'로컬 운영자 주문') AS reason
             FROM local_operator_requests WHERE account_key=i.account_key
             AND (request->'intent'->>'client_order_id'=i.client_order_id OR
                  (portfolio_request_id=left(i.client_order_id,-1) AND right(i.client_order_id,1) IN ('b','s')))
             AND requested_at<=i.created_at
             ORDER BY id DESC LIMIT 1) l ON true
         WHERE o.account_key=$1 AND o.fill_notice_pending ORDER BY f.confirmed_at,o.broker_order_id"
    ).bind(account).fetch_all(db).await?)
}

pub(super) async fn publish<B: Broker>(
    rt: &mut Runtime<'_, B>,
    cfg: &Config,
    notices: &Notifications,
) -> Result<()> {
    let fills = pending(&mut rt.journal.db, &rt.journal.account).await?;
    let valuation = if !fills.is_empty() {
        notification_valuation("체결 알림", &rt.canonical_account, rt.broker.valuation()).await
    } else {
        None
    };
    for fill in fills {
        // As with scheduled reports, claim a single delivery attempt before enqueueing.
        let claimed = sqlx::query("UPDATE orders SET fill_notice_pending=false WHERE account_key=$1 AND broker_order_id=$2 AND filled=$3 AND status=$4 AND fill_notice_pending")
            .bind(&rt.journal.account).bind(&fill.broker_order_id).bind(&fill.filled).bind(&fill.status)
            .execute(&mut rt.journal.db).await?.rows_affected();
        if claimed == 1 {
            let name = rt.broker.symbol_name(&fill.symbol);
            let message = fill.message(
                name.as_deref(),
                rt.broker.portfolio_buy_kind().is_some(),
                valuation.as_ref(),
            );
            if !cfg.telegram.mode.includes(fill.kind()) {
                log::info!("{}", message.log);
                continue;
            }
            notices.publish_with_log(
                fill.kind(),
                &message.chat,
                &message.log,
                cfg.telegram.mode,
                cfg.telegram.quiet_hours.as_ref(),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "fill_notification_tests.rs"]
mod tests;
