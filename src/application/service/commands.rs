use super::{CommandOutput, Monitor, Notifications, notifications::order_status};
use crate::{
    adapters::{control::ControlCommand, telegram::NotificationKind as N},
    application::{
        Broker, CancelOutcome, PortfolioReply, PortfolioStatus, Runtime, SubmitOutcome,
        operator::{HELP_TEXT, OperatorCommand, OperatorReply, OperatorRequest},
    },
    config::Config,
};
use anyhow::{Context, Result, ensure};
use std::time::Duration;
use tokio::time::{Instant, sleep};

fn local_submission(
    result: SubmitOutcome,
    intent: &crate::domain::OrderIntent,
    broker: &impl Broker,
    cfg: &Config,
    n: &Notifications,
) -> Result<String> {
    let detail = match &result {
        SubmitOutcome::Accepted(id) => Some(format!("📨 주문 접수 : {id}")),
        _ => None,
    };
    let (kind, notice, reply) = match result {
        SubmitOutcome::Accepted(id) => (
            N::OrderAccepted,
            format!(
                "{} 접수 · {}",
                intent.side.telegram_label(),
                broker
                    .symbol_name(&intent.symbol)
                    .as_deref()
                    .unwrap_or(&intent.symbol)
            ),
            format!("주문 접수 {id}"),
        ),
        SubmitOutcome::Unknown => (
            N::OrderUnknown,
            "⚠️ 주문 접수 : 미확정".into(),
            "주문 접수 미확정".into(),
        ),
        SubmitOutcome::Rejected(reason) => (
            N::OrderRejected,
            format!("❌ 거래소 거절 : {reason}"),
            format!("거래소 거절: {reason}"),
        ),
        SubmitOutcome::Blocked(reason) => (
            N::OrderRejected,
            format!("⛔ 주문 차단 : {reason}"),
            format!("주문 차단: {reason}"),
        ),
    };
    n.publish_with_log(
        kind,
        &notice,
        detail.as_deref().unwrap_or(&notice),
        cfg.telegram.mode,
        cfg.telegram.quiet_hours.as_ref(),
    );
    ensure!(detail.is_some(), "{reply}");
    Ok(reply)
}

fn local_portfolio_reply(
    reply: PortfolioReply,
    cfg: &Config,
    n: &Notifications,
) -> Result<(String, bool)> {
    let kind = match reply.status {
        PortfolioStatus::Accepted => Some(N::OrderAccepted),
        PortfolioStatus::Pending => Some(N::OrderTracking),
        PortfolioStatus::Unknown => Some(N::OrderUnknown),
        PortfolioStatus::Rejected | PortfolioStatus::Blocked => Some(N::OrderRejected),
        PortfolioStatus::Unchanged => None,
    };
    if let Some(kind) = kind {
        n.notify(cfg, kind, &reply.message);
    }
    reply.control_reply()
}

async fn reload<B: Broker>(rt: &mut Runtime<'_, B>, cfg: &mut Config) -> Result<String> {
    cfg.reload(rt.journal.open_sells().await?)?;
    rt.policy = cfg.policy.clone();
    Ok("매수·매도 스위치, 손절·익절률과 알림 모드를 갱신했습니다".into())
}

async fn reconcile<B: Broker>(
    rt: &mut Runtime<'_, B>,
    m: &mut Monitor,
    cfg: &Config,
    n: &Notifications,
    output: CommandOutput,
) -> Result<String> {
    rt.recover().await?;
    rt.track_open().await?;
    let (count, blocked) = m.reconcile(rt, cfg, Some(n)).await?;
    let total = blocked.len();
    let symbols = blocked
        .iter()
        .map(|symbol| rt.broker.symbol_label(symbol))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(match output {
        CommandOutput::Terminal => format!("계좌 대조 {count}종목, 차단 {total}종목 {symbols}"),
        CommandOutput::Telegram => {
            let symbols = if blocked.is_empty() {
                "없음"
            } else {
                &symbols
            };
            format!("🔍 계좌 대조 : {count}종목 · 차단 : {total}종목 · 차단 종목 : {symbols}")
        }
    })
}

pub(super) async fn local_command<B: Broker>(
    cmd: ControlCommand,
    operator: (u32, Option<&str>),
    rt: &mut Runtime<'_, B>,
    m: &mut Monitor,
    cfg: &mut Config,
    n: &Notifications,
) -> Result<String> {
    if cmd == ControlCommand::Status {
        return m.status(rt, cfg, CommandOutput::Terminal).await;
    }
    let (id, portfolio_id): (i64, Option<String>) = sqlx::query_as(
        "INSERT INTO local_operator_requests (account_key,operator_uid,request,reason,portfolio_request_id)
         VALUES ($1,$2,$3::jsonb,$4,CASE WHEN $5 THEN replace(gen_random_uuid()::text,'-','') END)
         RETURNING id,portfolio_request_id",
    )
    .bind(&rt.journal.account)
    .bind(i64::from(operator.0))
    .bind(serde_json::to_string(&cmd)?)
    .bind(operator.1)
    .bind(matches!(cmd, ControlCommand::Buy { .. } | ControlCommand::Sell | ControlCommand::MuseBuyBtc | ControlCommand::MuseSellBtc))
    .fetch_one(&mut rt.journal.db)
    .await?;
    let result = apply_local(cmd, portfolio_id.as_deref(), rt, m, cfg, n).await;
    // A portfolio command may have submitted before journaling its result failed.
    // Confirm the absence of every durable pre-dispatch claim before reporting a conflict.
    let result = match (result, portfolio_id.as_deref()) {
        (Err(error), Some(request)) => {
            let started: Result<bool, sqlx::Error> = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM order_intents WHERE account_key=$1 AND client_order_id IN ($2 || 's',$2 || 'b'))
                 OR EXISTS(SELECT FROM pending_liquidations WHERE account_key=$1 AND request_id=$2)
                 OR EXISTS(SELECT FROM portfolio_switches WHERE account_key=$1 AND request_id=$2)"
            ).bind(&rt.journal.account).bind(request).fetch_one(&mut rt.journal.db).await;
            let status = if matches!(started, Ok(false)) {
                PortfolioStatus::Blocked
            } else {
                PortfolioStatus::Unknown
            };
            PortfolioReply::no_order(status, error.to_string()).control_reply()
        }
        (other, _) => other,
    };
    let (text, succeeded) = match &result {
        Ok(reply) => reply.clone(),
        Err(error) => (error.to_string(), false),
    };
    if sqlx::query(
        "UPDATE local_operator_requests SET completed_at=now(),succeeded=$2,result=$3 WHERE id=$1",
    )
    .bind(id)
    .bind(succeeded)
    .bind(&text)
    .execute(&mut rt.journal.db)
    .await
    .is_err()
    {
        let detail = format!("로컬 명령 {id} 결과 기록 실패 · {text}");
        n.notify(
            cfg,
            N::RuntimeError,
            &format!("❌ 로컬 명령 기록 실패 : {id} · 처리 결과 : {text}"),
        );
        if portfolio_id.is_some() && result.is_ok() {
            log::error!("{detail}");
        } else {
            anyhow::bail!(detail);
        }
    }
    result.map(|(text, _)| text)
}

async fn apply_local<B: Broker>(
    cmd: ControlCommand,
    portfolio_id: Option<&str>,
    rt: &mut Runtime<'_, B>,
    m: &mut Monitor,
    cfg: &mut Config,
    n: &Notifications,
) -> Result<(String, bool)> {
    let message = match cmd {
        ControlCommand::Buy { symbol } => {
            let id = portfolio_id.context("missing local portfolio request ID")?;
            let reply = rt
                .select_position(id, &symbol, chrono::Utc::now(), true)
                .await?;
            return local_portfolio_reply(reply, cfg, n);
        }
        ControlCommand::MuseBuyBtc | ControlCommand::MuseSellBtc => {
            let id = portfolio_id.context("missing Muse request ID")?;
            let reply = if cmd == ControlCommand::MuseBuyBtc {
                rt.select_position(id, "KRW-BTC", chrono::Utc::now(), false)
                    .await?
            } else {
                rt.liquidate(id, Some("KRW-BTC")).await?
            };
            return local_portfolio_reply(reply, cfg, n);
        }
        ControlCommand::Sell => {
            let id = portfolio_id.context("missing local portfolio request ID")?;
            rt.clear_switch().await?;
            let reply = rt.liquidate(id, None).await?;
            return local_portfolio_reply(reply, cfg, n);
        }
        ControlCommand::Status => m.status(rt, cfg, CommandOutput::Terminal).await?,
        ControlCommand::Quote { symbol } => {
            use crate::domain::MarketQuote;
            rt.check_lock().await?;
            let quote =
                tokio::time::timeout(Duration::from_secs(5), rt.broker.market_quote(&symbol))
                    .await
                    .context("broker quote timed out")??;
            match quote {
                MarketQuote::Closed => serde_json::json!({"symbol": symbol, "symbol_name":rt.broker.symbol_name(&symbol),"closed":true}),
                MarketQuote::Open(None) => serde_json::json!({"symbol": symbol, "symbol_name":rt.broker.symbol_name(&symbol),"available":false}),
                MarketQuote::Open(Some(q)) => {
                    serde_json::json!({"symbol":q.symbol, "symbol_name":rt.broker.symbol_name(&symbol), "bid":q.bid, "ask":q.ask,
                    "observed_at":q.observed_at, "valid":q.valid(&symbol,chrono::Utc::now())})
                }
            }
            .to_string()
        }
        ControlCommand::Holdings { symbol } => {
            let (snapshot, reconciliation) = rt.reconcile_symbol(&symbol).await?;
            let s = snapshot.context("계좌 잔고와 미체결 주문 조회 결과를 확인할 수 없습니다")?;
            serde_json::json!({"symbol":symbol, "symbol_name":rt.broker.symbol_name(&symbol), "observed_at":s.observed_at, "holding":s.holding,
                "available":s.available, "open_orders":s.open_orders, "blocked":reconciliation.reason}).to_string()
        }
        ControlCommand::Reload => reload(rt, cfg).await?,
        ControlCommand::Reconcile => reconcile(rt, m, cfg, n, CommandOutput::Terminal).await?,
        ControlCommand::Submit { intent } => local_submission(
            rt.submit(&intent).await?,
            &intent,
            rt.broker.as_ref(),
            cfg,
            n,
        )?,
        ControlCommand::Revise { original, intent } => local_submission(
            rt.revise(&original, &intent).await?,
            &intent,
            rt.broker.as_ref(),
            cfg,
            n,
        )?,
        ControlCommand::Cancel { id } => {
            let result = rt.cancel(&id).await?;
            if result == CancelOutcome::Received {
                let until = Instant::now() + Duration::from_secs(5);
                while Instant::now() < until {
                    sleep(Duration::from_millis(250)).await;
                    match tokio::time::timeout_at(until, rt.refresh(&id)).await {
                        Ok(Ok(())) => (),
                        Ok(Err(e)) => {
                            n.notify(
                                cfg,
                                N::RuntimeError,
                                &format!("⏳ 취소 상태 확인 지연 : {id} · 사유 : {e}"),
                            );
                            break;
                        }
                        Err(_) => break,
                    }
                    if rt.journal.tracked(&id).await?.1 {
                        break;
                    }
                }
            }
            let status: String = sqlx::query_scalar(
                "SELECT status FROM orders WHERE account_key=$1 AND broker_order_id=$2",
            )
            .bind(&rt.journal.account)
            .bind(&id)
            .fetch_one(&mut rt.journal.db)
            .await?;
            let text = format!("취소 요청 {id}: {result:?} · 주문 상태 {status}");
            if result == CancelOutcome::Unknown {
                let status = order_status(&status);
                n.notify(
                    cfg,
                    N::OrderUnknown,
                    &format!("⚠️ 취소 접수 미확정 : {id} · 주문 상태 : {status}"),
                );
                anyhow::bail!(text);
            }
            text
        }
    };
    Ok((message, true))
}

pub(super) async fn telegram_command<B: Broker>(
    req: &OperatorRequest,
    rt: &mut Runtime<'_, B>,
    m: &mut Monitor,
    cfg: &mut Config,
    n: &Notifications,
) -> Result<OperatorReply> {
    let message = match &req.command {
        OperatorCommand::Help => HELP_TEXT.into(),
        OperatorCommand::Notice(text) => format!("⚠️ 명령 안내 : {text}"),
        OperatorCommand::Status => m.status(rt, cfg, CommandOutput::Telegram).await?,
        OperatorCommand::SetBuyStop(true) => {
            rt.clear_switch().await?;
            "⏸️ 신규 매수 : 운영자 중단".into()
        }
        OperatorCommand::SetBuyStop(false) => format!(
            "▶️ 운영자 매수 중단 : 해제 · 설정 매수 : {}",
            cfg.policy.buy_enabled
        ),
        OperatorCommand::Reload => format!("🔄 설정 갱신 : {}", reload(rt, cfg).await?),
        OperatorCommand::Reconcile => reconcile(rt, m, cfg, n, CommandOutput::Telegram).await?,
        OperatorCommand::Liquidate => {
            return Ok(rt.liquidate(&req.client_order_id, None).await?.into());
        }
        OperatorCommand::ManualBuy { symbol, sent_at } => {
            return Ok(rt
                .select_position(&req.client_order_id, symbol, *sent_at, true)
                .await?
                .into());
        }
        OperatorCommand::EmergencySell(symbol) => {
            return Ok(rt
                .liquidate(&req.client_order_id, Some(symbol))
                .await?
                .into());
        }
    };
    Ok(OperatorReply::Message(message))
}
