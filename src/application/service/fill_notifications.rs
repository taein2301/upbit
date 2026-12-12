use super::notifications::{Notifications, notification_valuation, order_status};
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
        let display = name.unwrap_or(&self.symbol);
        let buy = self.side == "BUY";
        let side = if buy { "매수" } else { "매도" };
        let status = if self.status == "filled" {
            "전량 체결"
        } else {
            "부분 체결"
        };
        let icon = if self.status == "filled" {
            "✅"
        } else {
            "⏳"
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
        let direction = if buy {
            crate::domain::Side::Buy
        } else {
            crate::domain::Side::Sell
        }
        .telegram_label();
        let cumulative = if self.status == "filled" {
            ""
        } else {
            "누적 "
        };
        let estimated = if from_average.is_some() {
            " (추정)"
        } else {
            ""
        };
        let terminal = match self.status.as_str() {
            "cancelled" | "expired" | "rejected" => format!(" ({})", order_status(&self.status)),
            _ => String::new(),
        };
        let chat_amount = gross_text.replace(" 원", "원");
        let equity = amount(
            valuation.map(|v| &v.equity),
            valuation.map(|v| v.currency.as_str()),
        );
        let reason = self.reason.as_deref().unwrap_or("확인불가");
        let mut body = format!(
            "{icon} {side} {status} · {symbol}\n주문번호 : {} · 주문 상태 : {}\n사유 : {}\n누적 체결 수량 : {}\n평균 체결가 : {}\n누적 {side}금액 : {}{amount_basis}\n체결 수수료 : {}",
            self.broker_order_id,
            order_status(&self.status),
            reason,
            self.filled.normalized().to_plain_string(),
            amount(self.average_price.as_ref(), currency),
            gross_text,
            amount(self.fees.as_ref(), self.fee_currency.as_deref())
        );
        let chat = if buy {
            format!(
                "{direction} {status}{terminal} · {display} · {cumulative}{chat_amount}{estimated}"
            )
        } else {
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
            let pct = gain
                .as_ref()
                .zip(basis.as_ref())
                .map(|(gain, basis)| format!("{}%", (gain * 100u8 / basis).round(2)))
                .unwrap_or_else(|| "확인불가".into());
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
            let gain_text = if let Some(value) = &gain {
                let sign = if value > 0 { "+" } else { "" };
                format!(
                    "{sign}{}{estimate} (비용 전)",
                    amount(Some(value), currency).replace(" 원", "원")
                )
            } else {
                "확인불가".into()
            };
            body.push_str(&format!(
                "\n실현손익(수수료·세금 전) : {}{estimate}\n수익률(동일 기준) : {pct}{estimate}\n보유시간(체결 확인 기준) : {held}",
                amount(gain.as_ref(), currency)
            ));
            let instrument = if name.is_some() {
                &symbol
            } else {
                &self.symbol
            };
            format!(
                "{direction} {status}{terminal} · {cumulative}{chat_amount}{estimated}\n\
                 📌 종목 : {instrument}\n\
                 📝 사유 : {reason}\n\
                 📈 수익률 : {pct}{estimate}\n\
                 🕒 보유시간 : {held}\n\
                 💰 이번 매도 손익 : {gain_text}\n\
                 💼 현재평가액 : {} ({VALUATION_BASIS})",
                equity.replace(" 원", "원")
            )
        };
        body.push_str(&format!(
            "\n현재평가액 : {equity}\n평가 기준 : {VALUATION_BASIS}"
        ));
        FillMessage { chat, log: body }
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
