use crate::{
    auth::{Credentials, jwt},
    orders::{asset, price_step, updates},
};
#[path = "websocket.rs"]
mod websocket;

use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Duration, Utc};
use reqwest::{Method, StatusCode};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration as StdDuration,
};
use trading_runtime::{
    adapters::live::{
        AccountPin, ApiOperation, ApiResponse, DailyStockNames, Http, SymbolNames, account_key,
        add_lot_cost, decimal, name_key, read_broker_error, rows, string, success,
    },
    application::{
        Broker, Identity, SubmitOutcome,
        reconcile::{AccountSnapshot, OpenOrder},
        reports::{AccountValuation, StartupAssets, startup_component},
    },
    config::Config,
    domain::{Kind, MarketQuote, OrderIntent, OrderTerms, OrderUpdate, Quote, Side},
};
use uuid::Uuid;

const BASE: &str = "https://api.upbit.com/v1";

const API_KEYS: ApiOperation = ApiOperation::new("업비트 GET", "api_keys", "계정 API 키 목록 조회");
const POCKETS: ApiOperation = ApiOperation::new("업비트 GET", "pockets", "포켓 정보 조회");
const ACCOUNTS: ApiOperation = ApiOperation::new("업비트 GET", "accounts", "계좌 잔고 조회");
const MARKETS: ApiOperation =
    ApiOperation::new("업비트 GET", "market/all", "거래 가능 종목 목록 조회");
const TICKER: ApiOperation = ApiOperation::new("업비트 GET", "ticker", "현재가 조회");
const ORDERBOOK: ApiOperation = ApiOperation::new("업비트 GET", "orderbook", "호가 조회");
const OPEN_ORDERS: ApiOperation =
    ApiOperation::new("업비트 GET", "orders/open", "미체결 주문 조회");
const ORDER: ApiOperation = ApiOperation::new("업비트 GET", "order", "개별 주문 조회");
const ORDER_CHANCE: ApiOperation =
    ApiOperation::new("업비트 GET", "orders/chance", "주문 가능 금액·수량 조회");
const PLACE_ORDER: ApiOperation = ApiOperation::new("업비트 POST", "orders", "주문 접수");
const CANCEL_ORDER: ApiOperation = ApiOperation::new("업비트 DELETE", "order", "주문 취소");

fn krw_lookup_key(input: &str) -> Result<String> {
    let input = input.trim().to_ascii_uppercase();
    let base = if let Some((base, quote)) = input.split_once('/') {
        ensure!(quote.trim() == "KRW", "업비트는 원화 마켓만 지원합니다");
        base.trim()
    } else {
        input.strip_prefix("KRW-").unwrap_or(&input)
    };
    ensure!(!base.is_empty(), "조회할 종목을 입력하세요");
    if base.bytes().all(|b| b.is_ascii_alphanumeric()) {
        Ok(format!("KRW-{base}"))
    } else {
        Ok(base.to_owned())
    }
}

fn account_lock_keys(keys: &Value, current: &str) -> Result<Vec<String>> {
    let mut hashes = BTreeSet::new();
    for row in keys.as_array().context("업비트 API 키 목록 형식 오류")? {
        let key = string(row, "access_key")?;
        ensure!(
            !key.trim().is_empty(),
            "업비트 API 키 목록에 빈 키가 있습니다"
        );
        hashes.insert(account_key(key));
    }
    ensure!(
        hashes.contains(&account_key(current)),
        "인증에 사용한 키가 업비트 계정의 키 목록에 없습니다"
    );
    Ok(hashes.into_iter().collect())
}

fn balance_parts(row: &Value) -> Result<(BigDecimal, BigDecimal)> {
    let free = decimal(row, "balance")?;
    let locked = decimal(row, "locked")?;
    ensure!(free >= 0 && locked >= 0, "invalid Upbit balances");
    Ok((free, locked))
}

fn total_balance(row: &Value) -> Result<BigDecimal> {
    let (free, locked) = balance_parts(row)?;
    Ok(free + locked)
}

fn coin_positions(accounts: &[Value]) -> Result<BTreeMap<String, BigDecimal>> {
    let mut held = BTreeMap::new();
    for row in accounts {
        let currency = string(row, "currency")?;
        if currency == "KRW" {
            continue;
        }
        let quantity = total_balance(row)?;
        if quantity > 0 {
            let market = format!("KRW-{currency}");
            asset(&market)?;
            ensure!(
                held.insert(market, quantity).is_none(),
                "duplicate Upbit balance"
            );
        }
    }
    Ok(held)
}

struct SpotBalances {
    available_cash: BigDecimal,
    cash: BigDecimal,
    positions: BTreeMap<String, BigDecimal>,
}

impl SpotBalances {
    fn from_accounts(accounts: &Value) -> Result<Self> {
        let accounts = accounts.as_array().context("missing Upbit balances")?;
        let mut won = accounts.iter().filter(|row| row["currency"] == "KRW");
        let (available_cash, locked) = won
            .next()
            .map(balance_parts)
            .transpose()?
            .unwrap_or_default();
        ensure!(won.next().is_none(), "duplicate KRW balance");
        Ok(Self {
            cash: &available_cash + locked,
            available_cash,
            positions: coin_positions(accounts)?,
        })
    }

    fn equity(mut self, tickers: &Value) -> Result<BigDecimal> {
        for ticker in tickers.as_array().context("missing Upbit tickers")? {
            let market = string(ticker, "market")?;
            let quantity = self
                .positions
                .remove(market)
                .context("unexpected or duplicate Upbit ticker")?;
            let price: BigDecimal = ticker["trade_price"]
                .as_number()
                .context("missing Upbit trade price")?
                .to_string()
                .parse()?;
            ensure!(price > 0, "invalid Upbit trade price for {market}");
            self.cash += quantity * price;
        }
        if let Some((missing, _)) = self.positions.first_key_value() {
            anyhow::bail!("missing Upbit ticker for {missing}");
        }
        Ok(self.cash)
    }
}

pub struct Upbit {
    base: String,
    http: Http,
    credentials: Credentials,
    account: AccountPin,
    names: DailyStockNames,
}
pub async fn connect(config: &Config) -> Result<Upbit> {
    let credentials: Credentials = serde_json::from_str(&config.credentials)
        .map_err(|_| anyhow::anyhow!("invalid Upbit credentials JSON"))?;
    ensure!(
        !credentials.access_key.is_empty() && !credentials.secret_key.is_empty(),
        "empty Upbit credentials"
    );
    Ok(Upbit {
        base: BASE.into(),
        http: Http::new(StdDuration::from_millis(135))?,
        credentials,
        account: AccountPin::default(),
        names: DailyStockNames::default(),
    })
}
impl Upbit {
    async fn account_equity(&self, balances: SpotBalances) -> Result<BigDecimal> {
        Ok(if balances.positions.is_empty() {
            balances.cash
        } else {
            let markets = balances
                .positions
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(",");
            let request = self
                .http
                .client
                .get(format!("{}/ticker", self.base))
                .query(&[("markets", &markets)]);
            let tickers = success(self.http.send(TICKER, request).await?)
                .await
                .context("업비트 원화 시세 조회")?;
            balances.equity(&tickers)?
        })
    }

    async fn stock_names(&self) -> Result<SymbolNames> {
        let request = self.http.client.get(format!("{}/market/all", self.base));
        let markets = success(self.http.send(MARKETS, request).await?).await?;
        let mut names = SymbolNames::default();
        for pair in markets.as_array().context("missing Upbit market list")? {
            let code = string(pair, "market")?;
            if asset(code).is_err() {
                continue;
            }
            let name = string(pair, "korean_name")?;
            names.insert(name, code);
            names.insert(code, code);
            if code == "KRW-ETH" && name == "이더리움" {
                names.insert("이더리얼", code);
            }
        }
        Ok(names)
    }

    async fn signed(
        &self,
        method: Method,
        operation: ApiOperation,
        params: &[(&str, &str)],
    ) -> Result<ApiResponse> {
        let token = jwt(&self.credentials, params, &Uuid::new_v4().to_string())?;
        let is_post = method == Method::POST;
        let req = self
            .http
            .client
            .request(method, format!("{}/{}", self.base, operation.id))
            .bearer_auth(token);
        let req = if is_post {
            // Order bodies and the JWT hash use the same lexicographic field order.
            let body: BTreeMap<_, _> = params.iter().copied().collect();
            ensure!(
                body.keys().copied().eq(params.iter().map(|p| p.0)),
                "unordered Upbit order parameters"
            );
            req.json(&body)
        } else {
            req.query(params)
        };
        self.http.send(operation, req).await
    }
    async fn get(&self, operation: ApiOperation, params: &[(&str, &str)]) -> Result<Value> {
        success(self.signed(Method::GET, operation, params).await?).await
    }
    async fn open_orders(&self, symbol: &str) -> Result<Vec<OpenOrder>> {
        let mut open = Vec::new();
        let mut ids = BTreeSet::new();
        for n in 1u64.. {
            let page = n.to_string();
            let v = self
                .get(
                    OPEN_ORDERS,
                    &[
                        ("market", symbol),
                        ("states[]", "wait"),
                        ("states[]", "watch"),
                        ("limit", "100"),
                        ("order_by", "asc"),
                        ("page", &page),
                    ],
                )
                .await?;
            let items = v.as_array().context("missing Upbit open orders")?;
            for o in items {
                let id = string(o, "uuid")?;
                ensure!(
                    o["market"] == symbol && ids.insert(id.to_owned()),
                    "inconsistent Upbit open-order pages"
                );
                open.push(OpenOrder {
                    broker_order_id: id.into(),
                    remaining: decimal(o, "remaining_volume")?,
                });
            }
            if items.len() < 100 {
                return Ok(open);
            }
        }
        unreachable!()
    }
    async fn detail(&self, id: &str) -> Result<Vec<OrderUpdate>> {
        Uuid::parse_str(id)?;
        updates(&self.get(ORDER, &[("uuid", id)]).await?, id)
    }
}
fn side_name(side: Side) -> &'static str {
    match side {
        Side::Buy => "bid",
        Side::Sell => "ask",
    }
}
fn client_id_ok(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-._~".contains(&c))
}
fn limit_request(i: &OrderIntent) -> Result<&BigDecimal> {
    i.validate()?;
    asset(&i.symbol)?;
    ensure!(
        i.currency == "KRW" && i.kind == Kind::Limit && client_id_ok(&i.client_order_id),
        "Upbit requires a KRW limit order and a URI-unreserved client ID of at most 64 characters"
    );
    i.limit_price.as_ref().context("limit price required")
}

impl Upbit {
    async fn market_terms(&self, i: &OrderIntent) -> Result<OrderTerms> {
        let coin = asset(&i.symbol)?;
        i.validate()?;
        ensure!(
            i.currency == "KRW"
                && matches!(
                    (i.side, i.kind),
                    (Side::Buy, Kind::MarketCash) | (Side::Sell, Kind::Market)
                ),
            "invalid spot order denomination"
        );
        let v = self.get(ORDER_CHANCE, &[("market", &i.symbol)]).await?;
        let m = &v["market"];
        let side = side_name(i.side);
        let kind = if i.side == Side::Buy {
            "price"
        } else {
            "market"
        };
        ensure!(
            m["id"] == i.symbol
                && m["bid"]["currency"] == "KRW"
                && m["ask"]["currency"] == coin
                && v["bid_account"]["currency"] == "KRW"
                && v["ask_account"]["currency"] == coin,
            "unexpected Upbit market or balance"
        );
        let fee = decimal(&v, "bid_fee")?;
        ensure!(fee >= 0, "invalid Upbit fee");
        let funds =
            (decimal(&v["bid_account"], "balance")? / (BigDecimal::from(1) + fee)).with_scale(0);
        let (available, step) = if i.side == Side::Buy {
            (funds.clone(), 1.into())
        } else {
            (
                decimal(&v["ask_account"], "balance")?,
                BigDecimal::new(1.into(), 8),
            )
        };
        let MarketQuote::Open(Some(q)) = self.market_quote(&i.symbol).await? else {
            anyhow::bail!("missing Upbit market quote")
        };
        let now = Utc::now();
        ensure!(q.valid(&i.symbol, now), "stale Upbit quote");
        Ok(OrderTerms {
            canonical_account: self.account.key()?.to_owned(),
            symbol: i.symbol.clone(),
            currency: "KRW".into(),
            checked_at: now,
            valid_until: now + Duration::seconds(5),
            market_open: m["state"] == "active",
            supports_kind: rows(m, &format!("{side}_types"))?.iter().any(|k| k == kind)
                && rows(m, "order_sides")?.iter().any(|s| s == side),
            supports_client_lookup: true,
            quantity_step: step,
            price_step: 1.into(),
            contract_multiplier: 1.into(),
            executable_price: Some(if i.side == Side::Buy { q.ask } else { q.bid }),
            quote_at: Some(q.observed_at),
            notional_range: Some((decimal(&m[side], "min_total")?, decimal(m, "max_total")?)),
            available_quantity: available,
            available_buying_power: Some(funds),
        })
    }
    async fn submit_market(&self, i: &OrderIntent) -> Result<SubmitOutcome> {
        i.validate()?;
        asset(&i.symbol)?;
        ensure!(
            i.currency == "KRW" && client_id_ok(&i.client_order_id),
            "invalid Upbit market order"
        );
        let value = i.quantity.normalized().to_plain_string();
        let mut p = vec![
            ("identifier", i.client_order_id.as_str()),
            ("market", &i.symbol),
        ];
        let (kind, field) = match (i.side, i.kind) {
            (Side::Buy, Kind::MarketCash) => {
                p.extend([("ord_type", "price"), ("price", &value), ("side", "bid")]);
                ("price", "price")
            }
            (Side::Sell, Kind::Market) => {
                p.extend([("ord_type", "market"), ("side", "ask"), ("volume", &value)]);
                ("market", "volume")
            }
            _ => anyhow::bail!("invalid market order unit"),
        };
        let response = self.signed(Method::POST, PLACE_ORDER, &p).await?;
        if response.raw.status() == StatusCode::BAD_REQUEST {
            let (body, error) = read_broker_error(response).await;
            let Some(reason) = body["error"]["name"].as_str() else {
                return Err(error);
            };
            if matches!(
                reason,
                "insufficient_funds_bid"
                    | "insufficient_funds_ask"
                    | "under_min_total_bid"
                    | "under_min_total_ask"
            ) {
                return Ok(SubmitOutcome::Rejected(reason.into()));
            }
            return Ok(SubmitOutcome::Unknown);
        }
        let v = success(response).await?;
        ensure!(
            v["market"] == i.symbol
                && v["side"] == side_name(i.side)
                && v["ord_type"] == kind
                && decimal(&v, field)? == i.quantity
                && (v["identifier"].is_null() || v["identifier"] == i.client_order_id),
            "Upbit market acknowledgement mismatch"
        );
        Ok(SubmitOutcome::Accepted(
            Uuid::parse_str(string(&v, "uuid")?)?.to_string(),
        ))
    }
}
impl Broker for Upbit {
    async fn stream(&self, feed: &trading_runtime::application::realtime::Realtime) -> Result<()> {
        websocket::run(self, feed).await
    }

    fn symbol_name(&self, symbol: &str) -> Option<String> {
        self.names.display_name(&krw_lookup_key(symbol).ok()?)
    }

    async fn refresh_symbol_names(&self) -> Result<()> {
        self.names.refresh(|| self.stock_names()).await
    }

    async fn resolve_symbol(&self, input: &str) -> Result<String> {
        let key = krw_lookup_key(input)?;
        let code = self.names.resolve(&key, || self.stock_names()).await?;
        ensure!(
            name_key(&key) != "이더리얼" || code == "KRW-ETH",
            "이더리얼과 이름이 겹치는 종목이 있습니다. 원화 마켓 코드를 입력하세요"
        );
        Ok(code)
    }

    fn portfolio_buy_kind(&self) -> Option<Kind> {
        Some(Kind::MarketCash)
    }
    async fn inventory(&self) -> Result<BTreeMap<String, BigDecimal>> {
        let open = self
            .get(
                OPEN_ORDERS,
                &[("states[]", "wait"), ("states[]", "watch"), ("limit", "1")],
            )
            .await?;
        ensure!(
            open.as_array().context("missing Upbit orders")?.is_empty(),
            "업비트 계좌에 미체결 주문이 있습니다"
        );
        self.held_positions().await
    }

    async fn held_positions(&self) -> Result<BTreeMap<String, BigDecimal>> {
        let accounts = self.get(ACCOUNTS, &[]).await?;
        coin_positions(accounts.as_array().context("missing Upbit balances")?)
    }
    async fn startup_assets(&self) -> Result<StartupAssets> {
        let canonical_account = self.account.key()?.to_owned();
        let accounts = startup_component("원화·코인 잔고", self.get(ACCOUNTS, &[])).await?;
        let Some(accounts) = accounts else {
            return Ok(StartupAssets {
                canonical_account,
                ..Default::default()
            });
        };
        let balances = SpotBalances::from_accounts(&accounts)?;
        let cash = balances.cash.clone();
        let buying_power = Some(balances.available_cash.clone());
        let total = startup_component("원화 환산 평가액", self.account_equity(balances)).await?;
        let positions = total.as_ref().map(|equity| equity - cash);
        Ok(StartupAssets {
            canonical_account,
            total,
            positions,
            buying_power,
        })
    }

    async fn valuation(&self) -> Result<AccountValuation> {
        let accounts = self.get(ACCOUNTS, &[]).await.context("업비트 잔고 조회")?;
        let balances = SpotBalances::from_accounts(&accounts)?;
        let canonical_account = self.account.key()?.to_owned();
        let equity = self.account_equity(balances).await?;
        Ok(AccountValuation {
            canonical_account,
            observed_at: Utc::now(),
            currency: "KRW".into(),
            equity,
            source: "Upbit accounts.balance + locked, ticker.trade_price (KRW)".into(),
        })
    }
    async fn account_identity(&self) -> Result<Identity> {
        let keys = self.get(API_KEYS, &[]).await?;
        let hashes = account_lock_keys(&keys, &self.credentials.access_key)?;
        let key = self.account.verify(&self.credentials.access_key)?;
        Ok(Identity::new("upbit", "production", key, key).with_upbit_key_hashes(hashes))
    }
    async fn legacy_pocket_key(&self) -> Result<String> {
        let pockets = self.get(POCKETS, &[]).await?;
        let mut main = pockets
            .as_array()
            .context("missing Upbit pockets")?
            .iter()
            .filter(|p| p["type"] == "main");
        let uuid = string(main.next().context("missing main pocket")?, "uuid")?;
        Uuid::parse_str(uuid)?;
        ensure!(main.next().is_none(), "ambiguous Upbit main pocket");
        Ok(account_key(uuid))
    }
    async fn terms(&self, i: &OrderIntent, original: Option<&str>) -> Result<OrderTerms> {
        ensure!(original.is_none(), "Upbit amendments are disabled");
        if i.kind != Kind::Limit {
            return self.market_terms(i).await;
        }
        let price = limit_request(i)?;
        let checked_at = Utc::now();
        let info = self.get(ORDER_CHANCE, &[("market", &i.symbol)]).await?;
        let market = &info["market"];
        let side = side_name(i.side);
        ensure!(
            market["id"] == i.symbol
                && market["bid"]["currency"] == "KRW"
                && market["ask"]["currency"] == asset(&i.symbol)?,
            "Upbit market mismatch"
        );
        ensure!(
            info["bid_account"]["currency"] == "KRW"
                && info["ask_account"]["currency"] == asset(&i.symbol)?,
            "Upbit balance currency mismatch"
        );
        let total = price * &i.quantity;
        ensure!(
            total >= decimal(&market[side], "min_total")? && total <= decimal(market, "max_total")?,
            "outside Upbit order value limits"
        );
        let fee = decimal(&info, "bid_fee")?.max(decimal(&info, "maker_bid_fee")?);
        ensure!(fee >= 0, "invalid trading fee");
        let funds = decimal(&info["bid_account"], "balance")? / (BigDecimal::from(1) + fee);
        let available = match i.side {
            Side::Buy => &funds / price,
            Side::Sell => decimal(&info["ask_account"], "balance")?,
        };
        Ok(OrderTerms {
            canonical_account: self.account.key()?.to_owned(),
            symbol: i.symbol.clone(),
            currency: "KRW".into(),
            checked_at,
            valid_until: checked_at + Duration::seconds(5),
            market_open: market["state"] == "active",
            supports_kind: rows(market, &format!("{side}_types"))?
                .iter()
                .any(|k| k == "limit")
                && rows(market, "order_sides")?.iter().any(|s| s == side),
            supports_client_lookup: true,
            quantity_step: BigDecimal::new(1.into(), 8),
            price_step: price_step(price),
            contract_multiplier: 1.into(),
            executable_price: None,
            quote_at: None,
            available_quantity: available,
            notional_range: None,
            available_buying_power: Some(funds),
        })
    }
    async fn snapshot(&self, symbol: &str) -> Result<AccountSnapshot> {
        let currency = asset(symbol)?;
        let observed_at = Utc::now();
        let v = self.get(ACCOUNTS, &[]).await.context("잔고 조회")?;
        let mut balance = None;
        let mut acquisition_cost = None;
        for row in v.as_array().context("missing Upbit balances")? {
            if string(row, "currency")? == currency {
                ensure!(balance.is_none(), "duplicate Upbit balance");
                let free = decimal(row, "balance")?;
                let locked = decimal(row, "locked")?;
                if row["unit_currency"] == "KRW" && row["avg_buy_price_modified"] == false {
                    acquisition_cost = Some(0.into());
                    add_lot_cost(
                        &mut acquisition_cost,
                        &(&free + &locked),
                        row,
                        "avg_buy_price",
                    );
                }
                balance = Some((free, locked));
            }
        }
        let (available, locked) = balance.unwrap_or_default();
        ensure!(available >= 0 && locked >= 0, "invalid Upbit balances");
        Ok(AccountSnapshot {
            canonical_account: self.account.key()?.to_owned(),
            symbol: symbol.into(),
            observed_at,
            holding: &available + locked,
            acquisition_cost,
            available: Some(available),
            open_orders: self.open_orders(symbol).await.context("미체결 주문 조회")?,
        })
    }
    async fn last_trade(&self, symbol: &str) -> Result<trading_runtime::domain::LastTrade> {
        asset(symbol)?;
        let req = self
            .http
            .client
            .get(format!("{}/ticker", self.base))
            .query(&[("markets", symbol)]);
        let prices = success(self.http.send(TICKER, req).await?).await?;
        let [row] = prices
            .as_array()
            .context("missing Upbit ticker")?
            .as_slice()
        else {
            anyhow::bail!("missing or ambiguous Upbit last trade");
        };
        ensure!(row["market"] == symbol, "unexpected Upbit ticker market");
        Ok(trading_runtime::domain::LastTrade {
            price: row["trade_price"]
                .as_number()
                .context("missing trade price")?
                .to_string()
                .parse()?,
            traded_at: DateTime::from_timestamp_millis(
                row["trade_timestamp"]
                    .as_i64()
                    .context("missing trade time")?,
            )
            .context("invalid Upbit trade time")?,
        })
    }
    async fn market_quote(&self, symbol: &str) -> Result<MarketQuote> {
        asset(symbol)?;
        let req = self
            .http
            .client
            .get(format!("{}/orderbook", self.base))
            .query(&[("markets", symbol)]);
        // Preserve the original JSON numbers, including sub-won quotes.
        let books = success(self.http.send(ORDERBOOK, req).await?).await?;
        let b = &books[0];
        ensure!(b["market"] == symbol, "unexpected Upbit orderbook");
        let Some(top) = rows(b, "orderbook_units")?.first() else {
            return Ok(MarketQuote::Open(None));
        };
        let price = |field: &str| -> Result<BigDecimal> {
            top[field]
                .as_number()
                .context("missing orderbook price")?
                .to_string()
                .parse()
                .context("invalid orderbook price")
        };
        Ok(MarketQuote::Open(Some(Quote {
            symbol: symbol.into(),
            observed_at: DateTime::from_timestamp_millis(
                b["timestamp"]
                    .as_i64()
                    .context("missing Upbit quote time")?,
            )
            .context("invalid quote time")?,
            bid: price("bid_price")?,
            ask: price("ask_price")?,
        })))
    }
    async fn submit(&self, i: &OrderIntent) -> Result<SubmitOutcome> {
        if i.kind != Kind::Limit {
            return self.submit_market(i).await;
        }
        let price = limit_request(i)?.normalized().to_plain_string();
        let qty = i.quantity.normalized().to_plain_string();
        let params = [
            ("identifier", i.client_order_id.as_str()),
            ("market", &i.symbol),
            ("ord_type", "limit"),
            ("price", &price),
            ("side", side_name(i.side)),
            ("volume", &qty),
        ];
        let response = self.signed(Method::POST, PLACE_ORDER, &params).await?;
        if response.raw.status() == StatusCode::BAD_REQUEST {
            let (body, error) = read_broker_error(response).await;
            if body.is_null() {
                return Err(error);
            }
            let name = body["error"]["name"].as_str().unwrap_or("");
            return Ok(match name {
                "insufficient_funds_bid"
                | "insufficient_funds_ask"
                | "under_min_total_bid"
                | "under_min_total_ask"
                | "invalid_price_bid"
                | "invalid_price_ask" => SubmitOutcome::Rejected(name.into()),
                _ => SubmitOutcome::Unknown,
            });
        }
        let v = success(response).await?;
        ensure!(
            (v["identifier"].is_null() || v["identifier"] == i.client_order_id)
                && v["ord_type"] == "limit"
                && decimal(&v, "volume")? == i.quantity
                && Some(decimal(&v, "price")?) == i.limit_price
                && v["market"] == i.symbol
                && v["side"] == side_name(i.side),
            "Upbit acknowledgement mismatch"
        );
        Ok(SubmitOutcome::Accepted(
            Uuid::parse_str(string(&v, "uuid")?)?.to_string(),
        ))
    }
    async fn lookup(&self, client: &str) -> Result<Option<String>> {
        ensure!(client_id_ok(client), "invalid Upbit client ID");
        let response = self
            .signed(Method::GET, ORDER, &[("identifier", client)])
            .await?;
        if response.raw.status() == StatusCode::NOT_FOUND {
            let (body, error) = read_broker_error(response).await;
            ensure!(body["error"]["name"] == "order_not_found", error);
            return Ok(None);
        }
        let v = success(response).await?;
        ensure!(
            v["identifier"] == client,
            "Upbit lookup returned another identifier"
        );
        Ok(Some(Uuid::parse_str(string(&v, "uuid")?)?.to_string()))
    }
    async fn fetch(&self, id: &str) -> Result<OrderUpdate> {
        self.detail(id)
            .await?
            .pop()
            .context("missing Upbit order state")
    }
    async fn fetch_updates(&self, id: &str) -> Result<Vec<OrderUpdate>> {
        self.detail(id).await
    }
    async fn cancel(&self, id: &str) -> Result<()> {
        Uuid::parse_str(id)?;
        let response = success(
            self.signed(Method::DELETE, CANCEL_ORDER, &[("uuid", id)])
                .await?,
        )
        .await?;
        ensure!(
            response["uuid"] == id,
            "Upbit cancel returned a different order"
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
