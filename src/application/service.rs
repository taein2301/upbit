//! Entry point shared by exchange clones and the opt-in recorded broker.
mod commands;
mod fill_notifications;
mod monitoring;
mod notifications;

use super::{
    Broker, Runtime, SubmitOutcome,
    operator::{OperatorReply, OperatorStore},
};
use crate::{
    adapters::{
        control::ControlServer,
        telegram::{NotificationKind as N, Telegram, TelegramUpdate},
    },
    config::Config,
    domain::OrderIntent,
};
use anyhow::{Context, Result, bail};
use commands::{local_command, telegram_command};
use monitoring::Monitor;
use notifications::{Notifications, Poller};
use std::time::Duration;
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{MissedTickBehavior, interval, timeout},
};

#[derive(Clone, Copy)]
enum CommandOutput {
    Terminal,
    Telegram,
}

pub const STARTUP_VERSION: &str = "V26121210";

/// Register an authenticated broker in the clone's bootstrap and call this
/// function to run operator commands and configured spot price exits.
pub async fn run<B: Broker>(config: Config, broker: &B) -> Result<()> {
    serve(config, broker, None).await
}

#[cfg(feature = "fixture-broker")]
pub async fn replay(
    config: Config,
    broker: &crate::adapters::fixture::FixtureBroker,
) -> Result<()> {
    serve(config, broker, Some(broker.request())).await
}

enum Replay {
    Submit,
    Observe(String),
    Cancel(String),
    Confirm,
    Done,
}
impl Replay {
    async fn advance<B: Broker>(
        &mut self,
        rt: &mut Runtime<'_, B>,
        request: &OrderIntent,
    ) -> Result<()> {
        *self = match self {
            Self::Submit => match rt.submit(request).await? {
                SubmitOutcome::Unknown => {
                    log::warn!("모의 주문 접수 미확정 · 재시작 시 주문 조회를 다시 실행합니다");
                    Self::Done
                }
                SubmitOutcome::Accepted(id) => Self::Observe(id),
                SubmitOutcome::Blocked(reason) => {
                    log::warn!("모의 주문 차단 · 사유={reason}");
                    Self::Done
                }
                SubmitOutcome::Rejected(_) => bail!("recorded order was rejected"),
            },
            Self::Observe(id) => {
                rt.track_open().await?;
                Self::Cancel(id.clone())
            }
            Self::Cancel(id) => {
                rt.cancel(id).await?;
                Self::Confirm
            }
            Self::Confirm if rt.track_open().await? == 0 => {
                log::info!("모의 주문 복구 완료");
                Self::Done
            }
            Self::Confirm => Self::Confirm,
            Self::Done => Self::Done,
        };
        Ok(())
    }
}

async fn handle_telegram_update<B: Broker>(
    update: &TelegramUpdate,
    store: &mut OperatorStore,
    rt: &mut Runtime<'_, B>,
    monitor: &mut Monitor,
    config: &mut Config,
    notices: &Notifications,
) -> Result<()> {
    let Some(request) = store.accept(update, chrono::Utc::now()).await? else {
        return Ok(());
    };
    if let Some(message) = &update.message
        && let Some(text) = &message.text
    {
        use super::operator::OperatorCommand;
        let name = match &request.command {
            OperatorCommand::ManualBuy { symbol, .. } | OperatorCommand::EmergencySell(symbol) => {
                rt.broker.symbol_name(symbol)
            }
            _ => None,
        };
        let suffix = name.map(|name| format!("({name})")).unwrap_or_default();
        log::info!(
            "텔레그램 수신 · 업데이트={} · 메시지={} · {}{suffix}",
            update.update_id,
            message.message_id,
            text.trim()
        );
    }
    let answer = telegram_command(&request, rt, monitor, config, notices)
        .await
        .unwrap_or_else(|e| {
            log::warn!(
                "텔레그램 명령 처리 실패 · 업데이트={} · {e:#}",
                update.update_id
            );
            OperatorReply::Message(format!("❌ 요청 처리 실패 : {e}"))
        });
    store.finish(&request, answer.text()).await?;
    notices.reply(answer);
    Ok(())
}

async fn serve<B: Broker>(
    mut config: Config,
    broker: &B,
    recording: Option<&OrderIntent>,
) -> Result<()> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let stop = async move {
        tokio::select! { _=interrupt.recv()=>(), _=terminate.recv()=>() }
    };
    tokio::pin!(stop);
    let startup = async {
        let mut rt = Runtime::configured(&config, broker).await?;
        let mut monitor = Monitor::default();
        // Catch up known order quantities before establishing position baselines.
        rt.track_open().await?;
        monitor.reconcile(&mut rt, &config, None).await?;
        let socket = ControlServer::bind(config.storage.schema()).await?;
        let telegram = match &config.telegram_credentials {
            Some((token, chat)) => Some(Telegram::connect(token, *chat, &config.name).await?),
            None => None,
        };
        let store = match &telegram {
            Some(t) => Some(
                OperatorStore::open(
                    &config.storage,
                    &rt.journal.account,
                    t,
                    broker.portfolio_buy_kind().is_some(),
                )
                .await?,
            ),
            None => None,
        };
        let startup_notice =
            notifications::startup_message(&config.telegram, rt.broker.startup_assets()).await;
        rt.check_lock().await?;
        let api = crate::adapters::local_api::LocalApi::bind(
            config.local_api_port,
            config.storage.schema(),
        )
        .await?;
        Ok::<_, anyhow::Error>((rt, monitor, socket, api, telegram, store, startup_notice))
    };
    let (mut rt, mut monitor, mut socket, api, telegram, mut store, startup_notice) = tokio::select! { biased;
        _=&mut stop=>{crate::logging::critical(format_args!("서비스 종료 중 · {} shutting down", config.name)); return Ok(());},
        result=startup=>result?,
    };
    let mut poller = match (&telegram, &mut store) {
        (Some(t), Some(store)) => Poller::start(t.clone(), store.offset().await?),
        _ => Poller::disabled(),
    };
    let notices = Notifications::start(telegram);
    crate::logging::critical(format_args!(
        "서비스 기동 완료 · {} {STARTUP_VERSION} ready",
        config.name
    ));
    notices.notify(&config, N::Startup, &startup_notice);
    let mut replay = Replay::Submit;
    let mut tick = interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let realtime = monitor.realtime.clone();
    let stream = broker.stream(&realtime);
    enum Event {
        Trade,
        Account,
        Tick,
        Local(
            crate::adapters::control::ControlCommand,
            crate::adapters::control::ControlReply,
        ),
        Telegram(notifications::Frame),
    }
    let (mode_tx, mode_rx) = tokio::sync::watch::channel(config.telegram.mode);
    let (report_tx, mut report_rx) = tokio::sync::mpsc::channel(8);
    let storage = config.storage.clone();
    let scope = rt.journal.account.clone();
    let canonical = rt.canonical_account.clone();
    let schedule = config.report_schedule.clone();
    let quiet = config.telegram.quiet_hours.clone();
    let reporting_broker = rt.broker.clone();
    let refresh_names = async {
        loop {
            if let Err(error) = reporting_broker.refresh_symbol_names().await {
                reporting_broker.check()?;
                log::warn!("종목명 목록 갱신 실패 · {error:#}");
            }
            // A successful catalog is reused for the rest of the Korean calendar day.
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    };
    let scheduler = super::reports::run_scheduler(
        &storage,
        &scope,
        &canonical,
        reporting_broker.as_ref(),
        &schedule,
        mode_rx.clone(),
        report_tx,
    );
    let forward = async {
        while let Some((kind, text)) = report_rx.recv().await {
            notices.publish(kind, &text, *mode_rx.borrow(), quiet.as_ref());
        }
    };
    let owner = async {
        loop {
            let incoming = async {
                tokio::select! {
                    _=tick.tick()=>Ok(Event::Tick),
                    _=realtime.trade_notification()=>Ok(Event::Trade),
                    _=realtime.order_notification()=>Ok(Event::Account),
                    cmd=socket.next()=>cmd.map(|(cmd,reply)|Event::Local(cmd,reply)),
                    Some(frame)=poller.receive()=>Ok(Event::Telegram(frame)),
                }
            };
            let event = tokio::select! { biased; _=&mut stop=>break, event=incoming=>event?, };
            if matches!(event, Event::Trade) && !monitor.exit_triggered(&config) {
                continue;
            }
            let work = async {
                rt.check_lock().await?;
                match event {
                    Event::Trade => monitor.check_exit(&mut rt, &config, &notices).await?,
                    Event::Account => {
                        monitor.refresh_orders(&mut rt, &config, &notices).await?;
                        rt.recover().await?;
                        monitor.reconcile(&mut rt, &config, Some(&notices)).await?;
                    }
                    Event::Tick => {
                        let replaying = recording.is_some() && !matches!(replay, Replay::Done);
                        if let Some(request) = recording.filter(|_| replaying) {
                            replay.advance(&mut rt, request).await?;
                        }
                        monitor.tick(&mut rt, &config, &notices, replaying).await?;
                        if rt.broker.portfolio_buy_kind().is_some() {
                            match rt.advance_liquidation().await {
                                Ok(Some(message)) => notices.reply(message),
                                Ok(None) => (),
                                Err(error) => {
                                    rt.check_lock().await?;
                                    rt.clear_liquidation().await?;
                                    notices.reply(OperatorReply::Message(format!(
                                        "🚨 긴급 매도 중단 : {error}"
                                    )));
                                }
                            }
                            match rt.advance_switch().await {
                                Ok(Some(message)) => notices.reply(message),
                                Ok(None) => (),
                                Err(error) => {
                                    rt.check_lock().await?;
                                    rt.clear_switch().await?;
                                    notices.reply(OperatorReply::Message(format!(
                                        "⛔ 교체 중단 : {error}"
                                    )));
                                }
                            }
                        }
                    }
                    Event::Local(cmd, reply) => {
                        let answer = match reply.operator() {
                            Ok(operator) => {
                                local_command(
                                    cmd,
                                    operator,
                                    &mut rt,
                                    &mut monitor,
                                    &mut config,
                                    &notices,
                                )
                                .await
                            }
                            Err(error) => Err(error),
                        };
                        let _ = reply.send(answer.map_err(|e| e.to_string())).await;
                    }
                    Event::Telegram(frame) => {
                        let store = store.as_mut().context("missing operator store")?;
                        if let Some(update) = frame.update {
                            handle_telegram_update(
                                &update,
                                store,
                                &mut rt,
                                &mut monitor,
                                &mut config,
                                &notices,
                            )
                            .await?;
                        }
                        let _ = frame.ack.send(store.offset().await?);
                    }
                }
                mode_tx.send_if_modified(|m| {
                    let changed = *m != config.telegram.mode;
                    *m = config.telegram.mode;
                    changed
                });
                Ok::<(), anyhow::Error>(())
            };
            tokio::pin!(work);
            tokio::select! {
                biased;
                _=&mut stop=>{ timeout(Duration::from_secs(10),work).await.context("request drain timed out")??; break; },
                result=&mut work=>result?,
            }
        }
        Ok(())
    };
    let result: Result<()> = tokio::select! {
        result=owner=>result,
        result=stream=>result.and(Err(anyhow::anyhow!("WebSocket 수신 종료"))),
        result=refresh_names=>result,
        result=api.serve()=>result,
        result=scheduler=>result.and(Err(anyhow::anyhow!("report scheduler exited"))),
        _=forward=>Err(anyhow::anyhow!("report notification channel closed")),
    };
    poller.stop();
    crate::logging::critical(format_args!(
        "서비스 종료 중 · {} shutting down",
        config.name
    ));
    if let Err(error) = &result {
        let message = match error.downcast_ref::<super::FatalBrokerError>() {
            Some(fatal) => format!("🚨 브로커 호출 중단 : {fatal}"),
            None => "🚨 서비스 종료 사유 : 런타임 오류".to_owned(),
        };
        notices.notify(&config, N::RuntimeError, &message);
    }
    notices.notify(&config, N::Shutdown, "🔴 서비스 상태 : 종료");
    let closed = rt.shutdown().await;
    notices.drain().await;
    result.and(closed)
}

#[cfg(test)]
mod telegram_tests;
