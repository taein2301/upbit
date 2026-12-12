//! Shared transport and spot order validation for production brokers.
use crate::{
    application::FatalBrokerError,
    domain::{Kind, MarketQuote, OrderIntent, OrderTerms, Side},
};
use anyhow::{Context, Result, bail, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use reqwest::{RequestBuilder, Response};
use serde_json::Value;
use std::{collections::HashMap, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};

/// Only static identifiers enter request logs. Account, order and token values
/// in URLs, headers and request bodies stay outside this descriptor.
#[derive(Clone, Copy, Debug)]
pub struct ApiOperation {
    venue_method: &'static str,
    pub id: &'static str,
    name: &'static str,
}

impl ApiOperation {
    pub const fn new(venue_method: &'static str, id: &'static str, name: &'static str) -> Self {
        Self {
            venue_method,
            id,
            name,
        }
    }
}

impl std::fmt::Display for ApiOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let method = if f.alternate() {
            self.venue_method
                .rsplit_once(' ')
                .map_or(self.venue_method, |(_, method)| method)
        } else {
            self.venue_method
        };
        write!(f, "{method}={} ({})", self.id, self.name)
    }
}

pub struct ApiResponse {
    pub operation: ApiOperation,
    pub raw: Response,
}

pub struct Http {
    pub client: reqwest::Client,
    next: Mutex<Instant>,
    spacing: Duration,
}

impl Http {
    pub fn new(spacing: Duration) -> Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(4))
                .build()?,
            next: Mutex::new(Instant::now()),
            spacing,
        })
    }

    pub async fn send(
        &self,
        operation: ApiOperation,
        request: RequestBuilder,
    ) -> Result<ApiResponse> {
        let mut next = self.next.lock().await;
        sleep_until(*next).await;
        *next = Instant::now() + self.spacing;
        drop(next);
        log::trace!("거래소 요청 전송 · {operation}");
        let started = Instant::now();
        let response = request.send().await.map_err(|error| {
            let reason = if error.is_timeout() {
                "응답 대기 시간 초과"
            } else if error.is_connect() {
                "서버 연결 실패"
            } else {
                "요청 전송 실패"
            };
            let elapsed = started.elapsed().as_millis();
            let detail = format!("{operation} · {reason} · 소요={elapsed}ms");
            log::warn!("거래소 통신 실패 · {detail}");
            anyhow::anyhow!(detail)
        })?;
        log::debug!(
            "{operation:#} · HTTP {} · 소요={}ms",
            response.status().as_u16(),
            started.elapsed().as_millis()
        );
        Ok(ApiResponse {
            operation,
            raw: response,
        })
    }
}

/// Format only documented code fields. JSON formatting preserves both the type and the
/// spelling of string codes, while escaping embedded line breaks in the log.
pub fn broker_response_error(
    operation: ApiOperation,
    status: reqwest::StatusCode,
    body: &Value,
) -> anyhow::Error {
    response_error(operation, status, body, false)
}

fn response_error(
    operation: ApiOperation,
    status: reqwest::StatusCode,
    body: &Value,
    oauth: bool,
) -> anyhow::Error {
    use std::fmt::Write;
    let mut detail = format!("{operation} · HTTP {}", status.as_u16());
    for (name, value) in [
        ("return_code", &body["return_code"]),
        ("error.code", &body["error"]["code"]),
        ("error.name", &body["error"]["name"]),
        ("error", if oauth { &body["error"] } else { &Value::Null }),
    ] {
        if value.is_number() || value.is_string() {
            write!(detail, " {name}={value}").expect("writing to String");
        }
    }
    if body["error"]["name"] == "out_of_scope" {
        detail.push_str(" · API 키에 이 작업의 권한이 없습니다");
    }
    // Some callers must return an unknown order outcome. Record the response before
    // those callers classify it, without logging request headers or response messages.
    let reason = match status.as_u16() {
        401 => "인증 거절",
        403 => "접근 권한 거절",
        404 => "요청 대상 없음",
        429 => "요청 횟수 제한",
        500..=599 => "거래소 서버 오류",
        _ => "거래소 오류 응답",
    };
    log::warn!("{reason} · {detail}");
    if status == reqwest::StatusCode::UNAUTHORIZED {
        anyhow::Error::new(FatalBrokerError::Authentication).context(detail)
    } else {
        anyhow::anyhow!(detail)
    }
}

pub async fn read_broker_error(reply: ApiResponse) -> (Value, anyhow::Error) {
    let ApiResponse {
        operation,
        raw: response,
    } = reply;
    let status = response.status();
    let oauth = response.url().path() == "/oauth2/token";
    let body = response.json::<Value>().await.unwrap_or(Value::Null);
    let error = response_error(operation, status, &body, oauth);
    (body, error)
}

pub async fn success(reply: ApiResponse) -> Result<Value> {
    let status = reply.raw.status();
    if !status.is_success() {
        return Err(read_broker_error(reply).await.1);
    }
    let ApiResponse {
        operation,
        raw: response,
    } = reply;
    let oauth = response.url().path() == "/oauth2/token";
    let body: Value = response.json().await.map_err(|error| {
        let reason = if error.is_timeout() {
            "응답 본문 수신 시간 초과"
        } else {
            "응답 본문을 JSON으로 읽을 수 없음"
        };
        let detail = format!("{operation} · HTTP {} · {reason}", status.as_u16());
        log::warn!("거래소 응답 해석 실패 · {detail}");
        anyhow::anyhow!(detail)
    })?;
    if body
        .get("error")
        .is_some_and(|v| v.is_object() || (oauth && v.is_string()))
    {
        return Err(response_error(operation, status, &body, oauth));
    }
    Ok(body)
}

pub struct Token {
    pub bearer: String,
    pub expires: DateTime<Utc>,
}

#[derive(Default)]
pub struct TokenCache(Mutex<Option<Token>>);

impl TokenCache {
    pub async fn get(&self, issue: impl AsyncFnOnce() -> Result<Token>) -> Result<String> {
        let mut cache = self.0.lock().await;
        if let Some(token) = cache.as_ref()
            && token.expires > Utc::now() + chrono::Duration::seconds(30)
        {
            return Ok(token.bearer.clone());
        }
        let token = issue().await?;
        ensure!(
            !token.bearer.is_empty() && token.expires > Utc::now(),
            "거래소 접근 토큰이 비어 있거나 유효 시간이 만료됨"
        );
        let bearer = token.bearer.clone();
        *cache = Some(token);
        Ok(bearer)
    }
}

pub fn string<'a>(v: &'a Value, field: &str) -> Result<&'a str> {
    v[field]
        .as_str()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("거래소 응답 필드 누락 · {field}"))
}
pub fn decimal(v: &Value, field: &str) -> Result<BigDecimal> {
    string(v, field)?
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("거래소 응답 숫자 형식 오류 · {field}"))
}
/// Accumulate verified cost across lots. One unknown cost invalidates the total.
pub fn add_lot_cost(cost: &mut Option<BigDecimal>, qty: &BigDecimal, row: &Value, field: &str) {
    if qty == 0 {
        return;
    }
    *cost = cost.take().and_then(|total| {
        let average = decimal(row, field).ok()?;
        (average > 0 && qty > 0).then(|| total + qty * average)
    });
}

pub fn rows<'a>(v: &'a Value, field: &str) -> Result<&'a Vec<Value>> {
    v[field]
        .as_array()
        .with_context(|| format!("거래소 응답 목록 누락 · {field}"))
}
pub fn domestic(symbol: &str) -> Result<()> {
    ensure!(
        symbol.len() == 6
            && symbol
                .bytes()
                .all(|c| c.is_ascii_digit() || c.is_ascii_uppercase()),
        "expected a six-character Korean stock code"
    );
    Ok(())
}

/// Match whole names. Duplicate listings of the same instrument are harmless.
#[derive(Default)]
pub struct SymbolNames {
    by_name: HashMap<String, Option<String>>,
    by_code: HashMap<String, String>,
}

impl SymbolNames {
    pub fn insert(&mut self, name: &str, symbol: &str) {
        if !name.trim().is_empty() && !name.chars().any(char::is_control) {
            self.by_code
                .entry(symbol.to_owned())
                .or_insert_with(|| name.trim().to_owned());
        }
        self.by_name
            .entry(name_key(name))
            .and_modify(|entry| {
                if entry.as_deref() != Some(symbol) {
                    *entry = None;
                }
            })
            .or_insert_with(|| Some(symbol.to_owned()));
    }

    pub fn resolve(&self, input: &str) -> Result<String> {
        self.by_name
            .get(&name_key(input))
            .context("일치하는 종목이 없습니다. 전체 종목명이나 코드를 확인하세요")?
            .clone()
            .context("같은 이름의 종목이 여러 개입니다. 종목 코드를 입력하세요")
    }
}

/// A daily catalog. Display reads never wait on a network request.
#[derive(Default)]
pub struct DailyStockNames {
    names: std::sync::RwLock<SymbolNames>,
    fetched_on: Mutex<Option<chrono::NaiveDate>>,
}

impl DailyStockNames {
    pub async fn refresh(&self, load: impl AsyncFnOnce() -> Result<SymbolNames>) -> Result<()> {
        let mut day = self.fetched_on.lock().await;
        let today = Utc::now()
            .with_timezone(&chrono_tz::Asia::Seoul)
            .date_naive();
        if *day != Some(today) {
            let fresh = load().await?;
            *self.names.write().unwrap_or_else(|e| e.into_inner()) = fresh;
            *day = Some(today);
        }
        Ok(())
    }

    pub async fn resolve(
        &self,
        input: &str,
        load: impl AsyncFnOnce() -> Result<SymbolNames>,
    ) -> Result<String> {
        self.refresh(load).await?;
        self.names
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .resolve(input)
    }

    pub fn display_name(&self, symbol: &str) -> Option<String> {
        self.names
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .by_code
            .get(symbol)
            .cloned()
    }

    pub fn remember_display_name(&self, symbol: &str, name: &str) {
        let name = name.trim();
        if !name.is_empty() && !name.chars().any(char::is_control) {
            self.names
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .by_code
                .insert(symbol.to_owned(), name.to_owned());
        }
    }
}

pub fn name_key(name: &str) -> String {
    const LETTERS: [&str; 26] = [
        "에이",
        "비",
        "씨",
        "디",
        "이",
        "에프",
        "지",
        "에이치",
        "아이",
        "제이",
        "케이",
        "엘",
        "엠",
        "엔",
        "오",
        "피",
        "큐",
        "알",
        "에스",
        "티",
        "유",
        "브이",
        "더블유",
        "엑스",
        "와이",
        "제트",
    ];
    let mut key = String::new();
    for c in name.chars().filter(|c| !c.is_whitespace()) {
        if c.is_ascii_alphabetic() {
            key.push_str(LETTERS[(c.to_ascii_uppercase() as u8 - b'A') as usize]);
        } else {
            key.push(c);
        }
    }
    key
}

pub fn stock_market(i: &OrderIntent) -> Result<()> {
    i.validate()?;
    domestic(&i.symbol)?;
    ensure!(
        i.kind == Kind::Market && i.currency == "KRW" && i.quantity.is_integer(),
        "expected a domestic whole-share market order"
    );
    Ok(())
}

pub fn stock_terms(
    account: &str,
    i: &OrderIntent,
    quote: MarketQuote,
    available: BigDecimal,
    cash: Option<BigDecimal>,
) -> Result<OrderTerms> {
    let MarketQuote::Open(Some(q)) = quote else {
        bail!("stock market quote unavailable")
    };
    let now = Utc::now();
    ensure!(
        q.valid(&i.symbol, now) && available >= 0 && available.is_integer(),
        "invalid market quote or quantity"
    );
    Ok(OrderTerms {
        canonical_account: account.into(),
        symbol: i.symbol.clone(),
        currency: "KRW".into(),
        checked_at: now,
        valid_until: now + chrono::Duration::seconds(5),
        market_open: true,
        supports_kind: true,
        supports_client_lookup: false,
        quantity_step: 1.into(),
        price_step: 1.into(),
        contract_multiplier: 1.into(),
        executable_price: Some(if i.side == Side::Buy { q.ask } else { q.bid }),
        quote_at: Some(q.observed_at),
        available_quantity: available,
        notional_range: None,
        available_buying_power: cash,
    })
}

/// Optional selector until the first authenticated response. Subsequent responses must match.
#[derive(Default)]
pub struct AccountPin(std::sync::OnceLock<String>);

impl AccountPin {
    pub fn new(expected: Option<String>) -> Self {
        Self(expected.map(std::sync::OnceLock::from).unwrap_or_default())
    }

    pub async fn load(config: &crate::config::Config) -> Result<Self> {
        Ok(Self::new(
            super::postgres::registration::selected_account(config).await?,
        ))
    }

    pub fn selected(&self) -> Option<&str> {
        self.0.get().map(String::as_str)
    }

    pub fn key(&self) -> Result<&str> {
        self.selected().context("account has not been identified")
    }

    pub fn verify(&self, native: &str) -> Result<&str> {
        ensure!(!native.trim().is_empty(), "empty broker account identifier");
        let key = account_key(native);
        let pinned = self.0.get_or_init(|| key.clone());
        ensure!(*pinned == key, FatalBrokerError::AccountMismatch);
        Ok(pinned)
    }
}

/// Hash the verified identifier before storing it in the order journal.
pub fn account_key(native_id: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(native_id.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_keep_unknown_codes_verbatim_and_omit_absent_codes() {
        let operation = ApiOperation::new("테스트 GET", "accounts", "계좌 조회");
        let status = reqwest::StatusCode::BAD_REQUEST;
        let body = serde_json::json!({"error":{"code":"001-Future","message":"private request"}});
        assert_eq!(
            broker_response_error(operation, status, &body).to_string(),
            r#"테스트 GET=accounts (계좌 조회) · HTTP 400 error.code="001-Future""#
        );
        assert_eq!(
            broker_response_error(operation, status, &Value::Null).to_string(),
            "테스트 GET=accounts (계좌 조회) · HTTP 400"
        );
    }

    #[tokio::test]
    async fn failed_refresh_never_resolves_a_name_from_yesterdays_list() -> Result<()> {
        let mut old = SymbolNames::default();
        old.insert("종목명", "000001");
        let cache = DailyStockNames {
            names: std::sync::RwLock::new(old),
            fetched_on: Mutex::new(Some(chrono::NaiveDate::MIN)),
        };
        assert!(
            cache
                .resolve("종목명", async || bail!("목록 조회 실패"))
                .await
                .is_err()
        );
        let code = cache
            .resolve("종목명", async || {
                let mut new = SymbolNames::default();
                new.insert("종목명", "000002");
                Ok(new)
            })
            .await?;
        assert_eq!(code, "000002");
        Ok(())
    }
}
