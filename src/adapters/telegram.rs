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
    OrderAccepted,
    OrderTracking,
    PartialFill,
    Filled,
    QuoteResumed,
    EveningReport,
    SessionReport,
}

impl NotificationKind {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::DailyReport => "일일 보고",
            Self::OrderRejected => "주문 거절",
            Self::OrderUnknown => "주문 접수 미확정",
            Self::ReconcileBlocked => "계좌 대조 차단",
            Self::QuoteDelayed => "시세 지연",
            Self::RuntimeError => "서비스 오류",
            Self::Startup => "서비스 기동",
            Self::Shutdown => "서비스 종료",
            Self::OrderAccepted => "주문 접수",
            Self::OrderTracking => "주문 추적",
            Self::PartialFill => "부분 체결",
            Self::Filled => "전량 체결",
            Self::QuoteResumed => "시세 수신 재개",
            Self::EveningReport => "저녁 보고",
            Self::SessionReport => "거래 시간대 보고",
        }
    }
}

impl NotificationMode {
    pub fn includes(self, kind: NotificationKind) -> bool {
        use NotificationKind::*;
        (self == Self::Full && kind != OrderAccepted)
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
    error_code: Option<Value>,
    result: Option<T>,
}

#[derive(Clone, Copy)]
struct TelegramMethod {
    id: &'static str,
    name: &'static str,
}

impl std::fmt::Display for TelegramMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "텔레그램 {} ({})", self.id, self.name)
    }
}

const GET_ME: TelegramMethod = TelegramMethod {
    id: "getMe",
    name: "봇 인증 확인",
};
const GET_UPDATES: TelegramMethod = TelegramMethod {
    id: "getUpdates",
    name: "새 메시지 조회",
};
const SEND_MESSAGE: TelegramMethod = TelegramMethod {
    id: "sendMessage",
    name: "메시지 발신",
};

enum ApiError {
    Gateway(anyhow::Error),
    Failed(anyhow::Error),
}

impl ApiError {
    fn rejected(method: TelegramMethod, status: StatusCode, code: Option<&Value>) -> Self {
        let detail = match code.filter(|v| v.is_number() || v.is_string()) {
            Some(code) => anyhow!("{method} · HTTP {} error_code={code}", status.as_u16()),
            None => anyhow!("{method} · HTTP {}", status.as_u16()),
        };
        if status == StatusCode::BAD_GATEWAY
            || (status.is_success() && code.and_then(Value::as_i64) == Some(502))
        {
            Self::Gateway(detail)
        } else {
            Self::Failed(detail)
        }
    }

    fn into_error(self) -> anyhow::Error {
        match self {
            Self::Gateway(err) | Self::Failed(err) => err,
        }
    }
}

async fn call<T: DeserializeOwned>(
    client: &Client,
    endpoint: &str,
    method: TelegramMethod,
    body: Value,
) -> Result<T, ApiError> {
    let response = client
        .post(format!("{endpoint}/{}", method.id))
        .json(&body)
        .send()
        .await
        .map_err(|_| ApiError::Failed(anyhow!("{method} · 서버 연결 실패")))?;
    let status = response.status();
    if !status.is_success() {
        let body = response.json::<Value>().await.ok();
        let code = body.as_ref().and_then(|v| v.get("error_code"));
        return Err(ApiError::rejected(method, status, code));
    }
    let response: ApiResponse<T> = response
        .json()
        .await
        .map_err(|_| ApiError::Failed(anyhow!("{method} · 응답 본문 형식 오류")))?;
    if !response.ok {
        return Err(ApiError::rejected(
            method,
            status,
            response.error_code.as_ref(),
        ));
    }
    response
        .result
        .ok_or_else(|| ApiError::Failed(anyhow!("{method} · 응답에 result 필드 누락")))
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
        let me: User = call(&client, &endpoint, GET_ME, json!({}))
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
                GET_UPDATES,
                json!({
                    "offset": offset, "timeout": 20, "allowed_updates": ["message"]
                }),
            )
            .await
            {
                Ok(updates) => return Ok(updates),
                Err(ApiError::Gateway(error)) => {
                    if self.should_warn_gateway(Instant::now()) {
                        log::warn!(
                            "텔레그램 새 메시지 조회 실패 · {error} · {}초 후 재시도",
                            delay.as_secs()
                        );
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(15));
                }
                Err(error) => return Err(error.into_error()),
            }
        }
    }

    fn should_warn_gateway(&self, now: Instant) -> bool {
        let mut last = self
            .last_gateway_warning
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if last.is_some_and(|previous| now.duration_since(previous) < Duration::from_secs(60)) {
            return false;
        }
        *last = Some(now);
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
        let receipt: Value = call(
            &self.client,
            &self.endpoint,
            SEND_MESSAGE,
            json!({"chat_id": self.chat_id, "text": text}),
        )
        .await
        .map_err(ApiError::into_error)?;
        if let Some(id) = receipt["message_id"].as_i64() {
            log::info!("텔레그램 발신 완료 · 메시지={id}");
        } else {
            log::info!("텔레그램 발신 완료");
        }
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
pub(crate) mod tests;
