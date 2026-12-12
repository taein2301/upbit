use crate::application::operator::OperatorReply;
use crate::{
    adapters::telegram::{
        NotificationKind, NotificationMode, QuietHours, Telegram, TelegramUpdate,
    },
    application::reports::{AccountValuation, StartupAssets, amount},
    config::{Config, TelegramSettings},
    domain::recent,
};
use chrono::Utc;
use std::time::Duration;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};

pub(super) async fn notification_valuation(
    purpose: &str,
    account: &str,
    lookup: impl Future<Output = anyhow::Result<AccountValuation>>,
) -> Option<AccountValuation> {
    match timeout(Duration::from_secs(5), lookup).await {
        Ok(Ok(value))
            if value.canonical_account == account
                && recent(value.observed_at, Utc::now())
                && !value.source.trim().is_empty()
                && !value.currency.trim().is_empty() =>
        {
            Some(value)
        }
        Ok(Ok(_)) => {
            log::warn!("{purpose} 평가액 확인 불가 · 계좌·시각·통화·출처 검증 실패");
            None
        }
        Ok(Err(error)) => {
            log::warn!("{purpose} 평가액 조회 실패 · {error:#}");
            None
        }
        Err(_) => {
            log::warn!("{purpose} 평가액 조회 시간 초과 · 5초");
            None
        }
    }
}

pub(super) fn order_status(value: &str) -> &str {
    match value {
        "accepted" => "접수",
        "open" => "미체결",
        "partially_filled" => "부분 체결",
        "filled" => "전량 체결",
        "cancelled" => "취소",
        "rejected" => "거절",
        "expired" => "만료",
        other => other,
    }
}

pub(super) async fn startup_message(
    settings: &TelegramSettings,
    lookup: impl Future<Output = anyhow::Result<StartupAssets>>,
) -> String {
    let title = format!("🟢 서비스 시작 : {}", super::STARTUP_VERSION);
    if !settings.enabled || !settings.mode.includes(NotificationKind::Startup) {
        return title;
    }
    let assets = match lookup.await {
        Ok(assets) => assets,
        Err(error) => {
            log::warn!("시작 알림 계좌 정보 확인 불가 · {error:#}");
            StartupAssets::default()
        }
    };
    let won = |value: &Option<bigdecimal::BigDecimal>| amount(value.as_ref(), Some("KRW"));
    format!(
        "{title}\n계좌 총자산 : {}\n보유 종목 평가액 : {}\n원화 매수 가능 금액 : {}",
        won(&assets.total),
        won(&assets.positions),
        won(&assets.buying_power)
    )
}

pub(super) struct Frame {
    pub update: Option<TelegramUpdate>,
    pub ack: oneshot::Sender<i64>,
}
pub(super) struct Poller {
    rx: mpsc::Receiver<Frame>,
    task: Option<JoinHandle<()>>,
}

impl Poller {
    pub fn disabled() -> Self {
        let (_, rx) = mpsc::channel(1);
        Self { rx, task: None }
    }
    pub fn start(bot: Telegram, mut offset: i64) -> Self {
        let (tx, rx) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            loop {
                let batch = match bot.poll(offset).await {
                    Ok(batch) => batch,
                    Err(err) => {
                        log::warn!("텔레그램 수신 실패 · {err:#}");
                        sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                };
                if !batch.is_empty() {
                    log::debug!("텔레그램 업데이트 수신 · {}건", batch.len());
                }
                let mut frames = batch.into_iter().map(Some).peekable();
                let idle = frames.peek().is_none().then_some(None);
                for update in frames.chain(idle) {
                    let (ack, done) = oneshot::channel();
                    if tx.send(Frame { update, ack }).await.is_err() {
                        return;
                    }
                    let Ok(next) = done.await else { return };
                    offset = next;
                }
            }
        });
        Self {
            rx,
            task: Some(task),
        }
    }
    pub async fn receive(&mut self) -> Option<Frame> {
        self.rx.recv().await
    }
    pub fn stop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
impl Drop for Poller {
    fn drop(&mut self) {
        self.stop();
    }
}

enum Message {
    Notice(
        NotificationKind,
        String,
        NotificationMode,
        Option<QuietHours>,
        chrono::DateTime<Utc>,
    ),
    Reply(String),
}
pub(super) struct Notifications {
    worker: Option<(mpsc::Sender<Message>, JoinHandle<()>)>,
}

impl Notifications {
    pub fn start(bot: Option<Telegram>) -> Self {
        let worker = bot.map(|bot| {
            let (tx, mut rx) = mpsc::channel(128);
            let task = tokio::spawn(async move {
                while let Some(message) = rx.recv().await {
                    let result = match message {
                        Message::Notice(kind, text, mode, quiet, now) => bot
                            .notify(kind, &text, mode, quiet.as_ref(), now)
                            .await
                            .map(|sent| {
                                if !sent {
                                    log::debug!(
                                        "텔레그램 알림 발신 생략 · {} · 알림 모드 또는 무음 시간",
                                        kind.label()
                                    );
                                }
                            }),
                        Message::Reply(text) => bot.reply(&text).await,
                    };
                    if let Err(e) = result {
                        log::warn!("텔레그램 발신 실패 · {e:#}");
                    }
                }
            });
            (tx, task)
        });
        Self { worker }
    }
    fn enqueue(&self, msg: Message) {
        if let Some((tx, _)) = &self.worker
            && tx.try_send(msg).is_err()
        {
            log::warn!("텔레그램 발신 실패 · 전송 대기열 사용 불가");
        }
    }
    pub fn notify(&self, config: &Config, kind: NotificationKind, text: &str) {
        self.publish(
            kind,
            text,
            config.telegram.mode,
            config.telegram.quiet_hours.as_ref(),
        );
    }
    pub fn publish(
        &self,
        kind: NotificationKind,
        text: &str,
        mode: NotificationMode,
        quiet: Option<&QuietHours>,
    ) {
        self.publish_with_log(kind, text, text, mode, quiet);
    }

    pub fn publish_with_log(
        &self,
        kind: NotificationKind,
        text: &str,
        log_text: &str,
        mode: NotificationMode,
        quiet: Option<&QuietHours>,
    ) {
        if kind == NotificationKind::OrderAccepted {
            log::info!("{log_text}");
            return;
        }
        if mode.includes(kind) {
            match kind {
                NotificationKind::RuntimeError => log::error!("{log_text}"),
                NotificationKind::OrderRejected
                | NotificationKind::OrderUnknown
                | NotificationKind::ReconcileBlocked
                | NotificationKind::QuoteDelayed => log::warn!("{log_text}"),
                _ => log::info!("{log_text}"),
            }
            self.enqueue(Message::Notice(
                kind,
                text.into(),
                mode,
                quiet.cloned(),
                Utc::now(),
            ));
        }
    }
    pub fn reply(&self, reply: OperatorReply) {
        match reply {
            OperatorReply::Message(text) => {
                log::info!("텔레그램 답장 생성 · {text}");
                self.enqueue(Message::Reply(text));
            }
            OperatorReply::OrderAccepted(text) => log::info!("{text}"),
        }
    }
    pub async fn drain(self) {
        if let Some((tx, mut task)) = self.worker {
            drop(tx);
            if timeout(Duration::from_secs(5), &mut task).await.is_err() {
                task.abort();
            }
        }
    }
}
