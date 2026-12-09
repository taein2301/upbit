use super::{CommandOutput, Monitor, Notifications};
use crate::{
    adapters::{control::ControlCommand, telegram::NotificationKind as N},
    application::{
        Broker, CancelOutcome, Runtime, SubmitOutcome,
        operator::{HELP_TEXT, OperatorCommand, OperatorRequest},
    },
    config::Config,
};
use anyhow::{Context, Result, ensure};
use std::time::Duration;
use tokio::time::{Instant, sleep};

fn submitted(result: SubmitOutcome, cfg: &Config, n: &Notifications) -> String {
    let (kind, notice, reply) = match result {
        SubmitOutcome::Accepted(id) => (
            N::OrderTracking,
            format!("📨 주문 접수 : {id}"),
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
    n.notify(cfg, kind, &notice);
    reply
}

fn local_submission(result: SubmitOutcome, cfg: &Config, n: &Notifications) -> Result<String> {
    let success = matches!(result, SubmitOutcome::Accepted(_));
    let message = submitted(result, cfg, n);
    ensure!(success, "{message}");
    Ok(message)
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
    let symbols = blocked.join(", ");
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
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO local_operator_requests (account_key,operator_uid,request,reason)
         VALUES ($1,$2,$3::jsonb,$4) RETURNING id",
    )
    .bind(&rt.journal.account)
    .bind(i64::from(operator.0))
    .bind(serde_json::to_string(&cmd)?)
    .bind(operator.1)
    .fetch_one(&mut rt.journal.db)
    .await?;
    let result = apply_local(cmd, rt, m, cfg, n).await;
    let text = match &result {
        Ok(text) => text.clone(),
        Err(error) => error.to_string(),
    };
    if sqlx::query(
        "UPDATE local_operator_requests SET completed_at=now(),succeeded=$2,result=$3 WHERE id=$1",
    )
    .bind(id)
    .bind(result.is_ok())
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
        anyhow::bail!(detail);
    }
    result
}

async fn apply_local<B: Broker>(
    cmd: ControlCommand,
    rt: &mut Runtime<'_, B>,
    m: &mut Monitor,
    cfg: &mut Config,
    n: &Notifications,
) -> Result<String> {
    Ok(match cmd {
        ControlCommand::Status => m.status(rt, cfg, CommandOutput::Terminal).await?,
        ControlCommand::Quote { symbol } => {
            use crate::domain::MarketQuote;
            rt.check_lock().await?;
            let quote =
                tokio::time::timeout(Duration::from_secs(5), rt.broker.market_quote(&symbol))
                    .await
                    .context("broker quote timed out")??;
            match quote {
                MarketQuote::Closed => serde_json::json!({"symbol": symbol,"closed":true}),
                MarketQuote::Open(None) => serde_json::json!({"symbol": symbol,"available":false}),
                MarketQuote::Open(Some(q)) => {
                    serde_json::json!({"symbol":q.symbol, "bid":q.bid, "ask":q.ask,
                    "observed_at":q.observed_at, "valid":q.valid(&symbol,chrono::Utc::now())})
                }
            }
            .to_string()
        }
        ControlCommand::Holdings { symbol } => {
            let (snapshot, reconciliation) = rt.reconcile_symbol(&symbol).await?;
            let s = snapshot.context("account snapshot unavailable")?;
            serde_json::json!({"symbol":symbol, "observed_at":s.observed_at, "holding":s.holding,
                "available":s.available, "open_orders":s.open_orders, "blocked":reconciliation.reason}).to_string()
        }
        ControlCommand::Reload => reload(rt, cfg).await?,
        ControlCommand::Reconcile => reconcile(rt, m, cfg, n, CommandOutput::Terminal).await?,
        ControlCommand::Submit { intent } => local_submission(rt.submit(&intent).await?, cfg, n)?,
        ControlCommand::Revise { original, intent } => {
            local_submission(rt.revise(&original, &intent).await?, cfg, n)?
        }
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
                n.notify(
                    cfg,
                    N::OrderUnknown,
                    &format!("⚠️ 취소 접수 미확정 : {id} · 주문 상태 : {status}"),
                );
                anyhow::bail!(text);
            }
            text
        }
    })
}

pub(super) async fn telegram_command<B: Broker>(
    req: &OperatorRequest,
    rt: &mut Runtime<'_, B>,
    m: &mut Monitor,
    cfg: &mut Config,
    n: &Notifications,
) -> Result<String> {
    Ok(match &req.command {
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
        OperatorCommand::Liquidate => rt.liquidate(&req.client_order_id, None).await?,
        OperatorCommand::ManualBuy { symbol, sent_at } => {
            rt.select_position(&req.client_order_id, symbol, *sent_at)
                .await?
        }
        OperatorCommand::EmergencySell(symbol) => {
            rt.liquidate(&req.client_order_id, Some(symbol)).await?
        }
    })
}
