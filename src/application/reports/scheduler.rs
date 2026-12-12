use super::{
    AccountValuation, ReportKind, ReportSchedule, ReportSlot, ValuationRead, claim_observation,
    pending, stored_valuation,
};
use crate::{
    adapters::telegram::{NotificationKind, NotificationMode},
    application::{Broker, FatalBrokerError},
    config::Storage,
};
use anyhow::Result;
use chrono::{TimeDelta, Utc};
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, MissedTickBehavior, interval, sleep, timeout, timeout_at},
};

type Notice = (NotificationKind, String);

struct Scheduler<'a, B> {
    scope: &'a str,
    canonical: &'a str,
    broker: &'a B,
    pool: sqlx::PgPool,
}

async fn read_valuation<F>(mut read: impl FnMut() -> F, deadline: Instant) -> ValuationRead
where
    F: Future<Output = Result<AccountValuation>>,
{
    let mut reason = "평가액 조회 시간 부족";
    for attempt in 1..=3 {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        match timeout_at(deadline.min(now + Duration::from_secs(5)), read()).await {
            Ok(Ok(value)) => return ValuationRead::Fresh(value),
            Ok(Err(error)) => {
                log::warn!("보고서 평가액 조회 {attempt}회 실패 · {error:#}");
                match error.downcast_ref::<FatalBrokerError>() {
                    Some(FatalBrokerError::Authentication) => {
                        return ValuationRead::Invalid("거래소 인증 실패");
                    }
                    Some(FatalBrokerError::AccountMismatch) => {
                        return ValuationRead::Invalid("거래소 계좌 불일치");
                    }
                    None => reason = "평가액 조회 실패",
                }
            }
            Err(_) => {
                reason = "평가액 조회 시간 초과";
                log::warn!("보고서 평가액 조회 {attempt}회 시간 초과");
            }
        }
        let pause = Duration::from_secs(1);
        if attempt == 3 || Instant::now() + pause >= deadline {
            break;
        }
        sleep(pause).await;
    }
    ValuationRead::Unavailable(reason)
}

impl<B: Broker> Scheduler<'_, B> {
    async fn checkpoint(&self, slot: &ReportSlot) -> Result<Option<Notice>> {
        let mut db = self.pool.acquire().await?;
        if !pending(&mut db, self.scope, slot).await? {
            return Ok(None);
        }
        // Leave time to commit an unavailable valuation before the slot ends
        // when the process starts in the final seconds of a reporting window.
        let left = slot.cutoff + TimeDelta::seconds(60) - Utc::now();
        let budget = (left - TimeDelta::seconds(1)).to_std().unwrap_or_default();
        let deadline = Instant::now() + budget;
        let read = if stored_valuation(&mut db, self.scope, slot.cutoff, Utc::now())
            .await?
            .is_some()
        {
            ValuationRead::Stored
        } else {
            read_valuation(|| self.broker.valuation(), deadline).await
        };
        let text =
            claim_observation(&mut db, self.scope, self.canonical, slot, read, Utc::now()).await?;
        let kind = match slot.kind {
            ReportKind::MidnightSettlement => return Ok(None),
            ReportKind::Daily => NotificationKind::DailyReport,
            ReportKind::Evening => NotificationKind::EveningReport,
            ReportKind::SessionStart(_) | ReportKind::SessionEnd(_) => {
                NotificationKind::SessionReport
            }
        };
        Ok(text.map(|text| (kind, text)))
    }
}

/// Run concurrently with order tracking and operator commands. The valuation
/// reads and single database connection are independent of the order executor.
/// Only a currently open one-minute slot can be claimed. Waking after an
/// entire window has passed never substitutes a later account value.
pub async fn run_scheduler<B: Broker>(
    storage: &Storage,
    scope: &str,
    canonical: &str,
    broker: &B,
    schedule: &ReportSchedule,
    mode: watch::Receiver<NotificationMode>,
    results: mpsc::Sender<Notice>,
) -> Result<()> {
    let options = storage.connection_options()?.options([
        ("search_path", storage.schema()),
        ("statement_timeout", "5000"),
    ]);
    let scheduler = Scheduler {
        scope,
        canonical,
        broker,
        pool: PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy_with(options),
    };
    let mut timer = interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut calendar_failed = false;
    let mut backfilled_through = None;
    let mut backfill_retry = tokio::time::Instant::now();
    loop {
        tokio::select! {
            _ = results.closed() => return Ok(()),
            _ = timer.tick() => (),
        }
        if let Some(slot) = ReportSlot::midnight_settlement(Utc::now())
            && let Err(error) = scheduler.checkpoint(&slot).await
        {
            log::warn!("자정 일일 결산 저장 실패 · {error:#}");
        }
        // The midnight observation can still arrive during the first minute.
        let closed = (Utc::now() - TimeDelta::minutes(1))
            .with_timezone(&chrono_tz::Asia::Seoul)
            .date_naive();
        if backfilled_through != Some(closed) && tokio::time::Instant::now() >= backfill_retry {
            match sqlx::query("SELECT backfill_daily_settlements($1)")
                .bind(scope)
                .execute(&scheduler.pool)
                .await
            {
                Ok(_) => backfilled_through = Some(closed),
                Err(error) => {
                    log::warn!("누락된 일일 결산 복구 실패 · {error}");
                    backfill_retry = tokio::time::Instant::now() + Duration::from_secs(30);
                }
            }
        }
        let full = *mode.borrow() == NotificationMode::Full;
        let slots = match schedule.due(Utc::now(), full, broker.report_calendar()) {
            Ok(slots) => {
                calendar_failed = false;
                slots
            }
            Err(error) => {
                if !calendar_failed {
                    calendar_failed = true;
                    let notice = (
                        NotificationKind::RuntimeError,
                        format!("⚠️ 보고 달력 조회 실패 : {error}"),
                    );
                    if results.try_send(notice).is_err() {
                        log::warn!(
                            "보고 일정 조회 실패 · 알림을 대기열에 넣지 못했습니다 · {error}"
                        );
                    }
                }
                continue;
            }
        };
        for slot in slots {
            let notice = match scheduler.checkpoint(&slot).await {
                Ok(Some(report)) => report,
                Ok(None) => continue,
                Err(err) => (
                    NotificationKind::RuntimeError,
                    format!("⚠️ 보고서 생성 실패 : {err}"),
                ),
            };
            match timeout(Duration::from_secs(1), results.send(notice)).await {
                Ok(Ok(())) => (),
                Ok(Err(_)) => return Ok(()),
                Err(_) => log::warn!(
                    "보고서 알림 전송 지연 · 대기열이 1초 동안 가득 차 이번 알림을 건너뜁니다"
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::ready;

    #[tokio::test]
    async fn retries_transient_reads_and_stops_on_authentication_failure_or_deadline() {
        let mut attempts = 0;
        let read = read_valuation(
            || {
                attempts += 1;
                ready(if attempts == 1 {
                    Err(anyhow::anyhow!("temporary error"))
                } else {
                    Ok(AccountValuation {
                        canonical_account: "acct".into(),
                        observed_at: Utc::now(),
                        currency: "KRW".into(),
                        equity: 6964.into(),
                        source: "broker".into(),
                    })
                })
            },
            Instant::now() + Duration::from_secs(4),
        )
        .await;
        assert!(matches!(read, ValuationRead::Fresh(v) if v.equity == 6964));
        assert_eq!(attempts, 2);
        let mut failures = 0;
        let read = read_valuation(
            || {
                failures += 1;
                ready(Err(FatalBrokerError::Authentication.into()))
            },
            Instant::now() + Duration::from_secs(4),
        )
        .await;
        assert!(matches!(read, ValuationRead::Invalid("거래소 인증 실패")));
        assert_eq!(failures, 1);
        let expired = read_valuation(
            || -> std::future::Ready<Result<AccountValuation>> { panic!("expired slot") },
            Instant::now(),
        )
        .await;
        assert!(matches!(
            expired,
            ValuationRead::Unavailable("평가액 조회 시간 부족")
        ));
    }
}
