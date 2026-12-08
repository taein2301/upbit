use crate::{
    adapters::telegram::{
        NotificationKind, NotificationMode, QuietHours, Telegram, TelegramUpdate,
    },
    config::Config,
};
use chrono::Utc;
use std::time::Duration;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};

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
                        log::warn!("Telegram polling: {err}");
                        sleep(Duration::from_secs(5)).await;
                        continue;
                    }
                };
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
                            .map(|_| ()),
                        Message::Reply(text) => bot.reply(&text).await,
                    };
                    if let Err(e) = result {
                        log::warn!("Telegram delivery: {e}");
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
            log::warn!("Telegram delivery queue unavailable");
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
        if mode.includes(kind) {
            match kind {
                NotificationKind::RuntimeError => log::error!("{text}"),
                NotificationKind::OrderRejected
                | NotificationKind::OrderUnknown
                | NotificationKind::ReconcileBlocked
                | NotificationKind::QuoteDelayed => log::warn!("{text}"),
                _ => log::info!("{text}"),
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
    pub fn reply(&self, text: String) {
        self.enqueue(Message::Reply(text));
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
