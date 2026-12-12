use super::{ReportKind, ReportSchedule, ReportSlot, claim, pending};
use crate::{
    adapters::telegram::{NotificationKind, NotificationMode},
    application::Broker,
    config::Storage,
};
use anyhow::Result;
use chrono::{TimeDelta, Utc};
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;
use tokio::{
    sync::{mpsc, watch},
    time::{MissedTickBehavior, interval, timeout},
};

type Notice = (NotificationKind, String);

struct Scheduler<'a, B> {
    scope: &'a str,
    canonical: &'a str,
    broker: &'a B,
    pool: sqlx::PgPool,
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
        let valuation = if budget.is_zero() {
            None
        } else {
            match timeout(budget.min(Duration::from_secs(5)), self.broker.valuation()).await {
                Ok(Ok(value)) => Some(value),
                Ok(Err(error)) => {
                    log::warn!("보고서 평가액 조회 실패 · {error:#}");
                    None
                }
                Err(_) => {
                    log::warn!("보고서 평가액 조회 시간 초과");
                    None
                }
            }
        };
        let text = claim(
            &mut db,
            self.scope,
            self.canonical,
            slot,
            valuation.as_ref(),
            Utc::now(),
        )
        .await?;
        let kind = match slot.kind {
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
    loop {
        tokio::select! {
            _ = results.closed() => return Ok(()),
            _ = timer.tick() => (),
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
