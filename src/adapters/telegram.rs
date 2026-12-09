mod store;
pub use store::{OperatorStore, load_buy_stop};

use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::{DateTime, NaiveTime, Utc};
use chrono_tz::Tz;
use reqwest::{Client, StatusCode};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum NotificationMode {
    Simple,
    #[default]
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotificationKind {
    DailyReport,
    OrderRejected,
    OrderUnknown,
    ReconcileBlocked,
    QuoteDelayed,
    RuntimeError,
    Startup,
    Shutdown,
    OrderTracking,
    PartialFill,
    Filled,
    QuoteResumed,
    EveningReport,
    SessionReport,
}

impl NotificationMode {
    pub fn includes(self, kind: NotificationKind) -> bool {
        use NotificationKind::*;
        self == Self::Full
            || matches!(
                kind,
                DailyReport
                    | OrderRejected
                    | OrderUnknown
                    | ReconcileBlocked
                    | QuoteDelayed
                    | RuntimeError
            )
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(try_from = "QuietWindowConfig")]
pub struct QuietHours {
    zone: Tz,
    start: NaiveTime,
    end: NaiveTime,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QuietWindowConfig {
    timezone: String,
    start: String,
    end: String,
}

impl TryFrom<QuietWindowConfig> for QuietHours {
    type Error = anyhow::Error;

    fn try_from(value: QuietWindowConfig) -> Result<Self> {
        Self::new(&value.timezone, &value.start, &value.end)
    }
}

impl QuietHours {
    pub fn new(timezone: &str, start: &str, end: &str) -> Result<Self> {
        let zone = timezone
            .parse()
            .map_err(|_| anyhow!("unknown quiet hours timezone"))?;
        let start =
            NaiveTime::parse_from_str(start, "%H:%M").context("invalid quiet hours start")?;
        let end = NaiveTime::parse_from_str(end, "%H:%M").context("invalid quiet hours end")?;
        ensure!(
            start != end,
            "quiet hours require distinct start and end times"
        );
        Ok(Self { zone, start, end })
    }

    pub fn contains(&self, now: DateTime<Utc>) -> bool {
        let time = now.with_timezone(&self.zone).time();
        if self.start < self.end {
            (self.start..self.end).contains(&time)
        } else {
            time >= self.start || time < self.end
        }
    }
}

#[derive(Deserialize)]
pub struct TelegramUpdate {
    pub update_id: i64,
    // edited_message, channel_post, and business_message are separate update types.
    pub(crate) message: Option<Message>,
}

#[derive(Deserialize)]
pub(crate) struct Message {
    pub message_id: i64,
    pub chat: Chat,
    pub from: Option<User>,
    pub date: i64,
    pub text: Option<String>,
    pub forward_origin: Option<Value>,
    pub via_bot: Option<Value>,
    pub sender_chat: Option<Value>,
    pub sender_business_bot: Option<Value>,
}

#[derive(Deserialize)]
pub(crate) struct Chat {
    pub id: i64,
    #[serde(rename = "type")]
    pub kind: String,
}

#[derive(Deserialize)]
pub(crate) struct User {
    pub id: i64,
    pub is_bot: bool,
    pub username: Option<String>,
}

#[derive(Clone)]
pub struct Telegram {
    client: Client,
    // Contains the credential. Never include the URL or raw reqwest errors in logs.
    endpoint: String,
    pub(crate) bot_id: i64,
    pub(crate) username: String,
    pub(crate) chat_id: i64,
    prefix: String,
    last_gateway_warning: Arc<Mutex<Option<Instant>>>,
}

#[derive(Deserialize)]
struct ApiResponse<T> {
    ok: bool,
    error_code: Option<u16>,
    result: Option<T>,
}

enum ApiError {
    Gateway,
    Failed(anyhow::Error),
}

impl ApiError {
    fn into_error(self) -> anyhow::Error {
        match self {
            Self::Gateway => anyhow!("Telegram returned HTTP 502"),
            Self::Failed(err) => err,
        }
    }
}

async fn call<T: DeserializeOwned>(
    client: &Client,
    endpoint: &str,
    method: &str,
    body: Value,
) -> Result<T, ApiError> {
    let response = client
        .post(format!("{endpoint}/{method}"))
        .json(&body)
        .send()
        .await
        .map_err(|_| ApiError::Failed(anyhow!("Telegram {method} connection failed")))?;
    let status = response.status();
    if status == StatusCode::BAD_GATEWAY {
        return Err(ApiError::Gateway);
    }
    if !status.is_success() {
        return Err(ApiError::Failed(anyhow!(
            "Telegram {method} returned HTTP {}",
            status.as_u16()
        )));
    }
    let response: ApiResponse<T> = response
        .json()
        .await
        .map_err(|_| ApiError::Failed(anyhow!("invalid Telegram {method} response")))?;
    if !response.ok {
        if response.error_code == Some(502) {
            return Err(ApiError::Gateway);
        }
        return Err(ApiError::Failed(anyhow!(
            "Telegram rejected {method} (code {:?})",
            response.error_code
        )));
    }
    response
        .result
        .ok_or_else(|| ApiError::Failed(anyhow!("missing Telegram {method} result")))
}

impl Telegram {
    pub async fn connect(token: &str, chat_id: i64, app_name: &str) -> Result<Self> {
        Self::connect_at("https://api.telegram.org", token, chat_id, app_name).await
    }

    async fn connect_at(base: &str, token: &str, chat_id: i64, app_name: &str) -> Result<Self> {
        ensure!(
            token
                .split_once(':')
                .is_some_and(|(id, secret)| !id.is_empty()
                    && id.bytes().all(|b| b.is_ascii_digit())
                    && !secret.is_empty()
                    && secret
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))),
            "invalid Telegram token format"
        );
        ensure!(chat_id != 0, "invalid Telegram chat ID");
        let app_name = app_name.to_uppercase();
        ensure!(
            !app_name.trim().is_empty()
                && app_name.encode_utf16().count() <= 4091
                && !app_name.chars().any(char::is_control),
            "invalid Telegram app name"
        );
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .context("cannot initialize Telegram client")?;
        let endpoint = format!("{base}/bot{token}");
        let me: User = call(&client, &endpoint, "getMe", json!({}))
            .await
            .map_err(ApiError::into_error)?;
        ensure!(me.is_bot && me.id > 0, "invalid Telegram bot identity");
        let username = me
            .username
            .filter(|s| !s.is_empty())
            .context("missing Telegram bot username")?;
        Ok(Self {
            client,
            endpoint,
            bot_id: me.id,
            username,
            chat_id,
            prefix: format!("[{app_name}]\n"),
            last_gateway_warning: Arc::new(Mutex::new(None)),
        })
    }

    /// Long poll in a cancellable task. Advance the offset only after committing
    /// all earlier updates, including updates for other chats.
    pub async fn poll(&self, offset: i64) -> Result<Vec<TelegramUpdate>> {
        ensure!(offset >= 0, "invalid Telegram update offset");
        let mut delay = Duration::from_secs(1);
        loop {
            match call(
                &self.client,
                &self.endpoint,
                "getUpdates",
                json!({
                    "offset": offset, "timeout": 20, "allowed_updates": ["message"]
                }),
            )
            .await
            {
                Ok(updates) => return Ok(updates),
                Err(ApiError::Gateway) => {
                    self.warn_gateway(Instant::now());
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(15));
                }
                Err(error) => return Err(error.into_error()),
            }
        }
    }

    fn warn_gateway(&self, now: Instant) -> bool {
        let mut last = self
            .last_gateway_warning
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if last.is_some_and(|previous| now.duration_since(previous) < Duration::from_secs(60)) {
            return false;
        }
        *last = Some(now);
        eprintln!("WARN Telegram polling returned HTTP 502, retrying");
        true
    }

    pub async fn reply(&self, text: &str) -> Result<()> {
        if text.is_empty() {
            bail!("cannot send empty Telegram message");
        }
        let mut part = self.prefix.clone();
        let prefix_len = self.prefix.encode_utf16().count();
        let mut length = prefix_len;
        for character in text.chars() {
            if length + character.len_utf16() > 4096 {
                self.send_part(&part).await?;
                part.truncate(self.prefix.len());
                length = prefix_len;
            }
            part.push(character);
            length += character.len_utf16();
        }
        self.send_part(&part).await
    }

    async fn send_part(&self, text: &str) -> Result<()> {
        let _: Value = call(
            &self.client,
            &self.endpoint,
            "sendMessage",
            json!({"chat_id": self.chat_id, "text": text}),
        )
        .await
        .map_err(ApiError::into_error)?;
        Ok(())
    }

    pub async fn notify(
        &self,
        kind: NotificationKind,
        text: &str,
        mode: NotificationMode,
        quiet: Option<&QuietHours>,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        if !mode.includes(kind) || quiet.is_some_and(|window| window.contains(now)) {
            return Ok(false);
        }
        self.reply(text).await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
