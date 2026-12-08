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

    pub async fn send(&self, request: RequestBuilder) -> Result<Response> {
        let mut next = self.next.lock().await;
        sleep_until(*next).await;
        *next = Instant::now() + self.spacing;
        drop(next);
        request
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("broker connection failed"))
    }
}

pub async fn success(response: Response) -> Result<Value> {
    let status = response.status();
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(FatalBrokerError::Authentication.into());
    }
    ensure!(
        status.is_success(),
        "broker returned HTTP {}",
        status.as_u16()
    );
    response
        .json()
        .await
        .map_err(|_| anyhow::anyhow!("invalid broker response"))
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
            "invalid broker token"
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
        .with_context(|| format!("missing broker field {field}"))
}
pub fn decimal(v: &Value, field: &str) -> Result<BigDecimal> {
    string(v, field)?
        .trim()
        .parse()
        .with_context(|| format!("invalid broker decimal {field}"))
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
        .with_context(|| format!("missing broker list {field}"))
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
pub struct SymbolNames(HashMap<String, Option<String>>);

impl SymbolNames {
    pub fn insert(&mut self, name: &str, symbol: &str) {
        self.0
            .entry(name_key(name))
            .and_modify(|entry| {
                if entry.as_deref() != Some(symbol) {
                    *entry = None;
                }
            })
            .or_insert_with(|| Some(symbol.to_owned()));
    }

    pub fn resolve(&self, input: &str) -> Result<String> {
        self.0
            .get(&name_key(input))
            .context("일치하는 종목이 없습니다. 전체 종목명이나 코드를 확인하세요")?
            .clone()
            .context("같은 이름의 종목이 여러 개입니다. 종목 코드를 입력하세요")
    }
}

/// A complete domestic listing for a Korean calendar day. Trading terms stay live.
#[derive(Default)]
pub struct DailyStockNames(Mutex<Option<(chrono::NaiveDate, SymbolNames)>>);

impl DailyStockNames {
    pub async fn resolve(
        &self,
        input: &str,
        load: impl AsyncFnOnce() -> Result<SymbolNames>,
    ) -> Result<String> {
        let mut cache = self.0.lock().await;
        let today = Utc::now()
            .with_timezone(&chrono_tz::Asia::Seoul)
            .date_naive();
        if let Some((day, names)) = cache.as_ref()
            && *day == today
        {
            return names.resolve(input);
        }
        let names = load().await?;
        let result = names.resolve(input);
        *cache = Some((today, names));
        result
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

/// The configured public fingerprint pins an account independently of rotating credentials.
pub fn account_key(native_id: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(native_id.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_refresh_never_resolves_a_name_from_yesterdays_list() -> Result<()> {
        let mut old = SymbolNames::default();
        old.insert("종목명", "000001");
        let cache = DailyStockNames(Mutex::new(Some((chrono::NaiveDate::MIN, old))));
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
