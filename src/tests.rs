use super::*;
use crate::mock_http::{Reply, server};
use serde_json::json;
use trading_runtime::{
    application::{FatalBrokerError, OrderPolicy, Runtime},
    config::Storage,
    domain::Status,
};

const ORDER: &str = "ce8ebcca-c432-4292-be91-63aecf76851f";
const POCKET: &str = "64cbfa7b-87e1-4baa-9042-487bab41d683";
const ACCESS_KEY: &str = "test-access-key";

#[test]
fn valuation_includes_reserved_cash_and_coins_at_their_krw_prices() -> Result<()> {
    let accounts = json!([
        {"currency":"ETH","balance":"0.5","locked":"0.25"},
        {"currency":"KRW","balance":"3000.25","locked":"1000"},
        {"currency":"BTC","balance":"0","locked":"0.125"},
        {"currency":"OLD","balance":"0","locked":"0"}
    ]);
    let balances = SpotBalances::from_accounts(&accounts)?;
    let tickers = json!([
        {"market":"KRW-ETH","trade_price":1000.2},
        {"market":"KRW-BTC","trade_price":8000}
    ]);
    assert_eq!(balances.equity(&tickers)?, "5750.4".parse::<BigDecimal>()?);
    Ok(())
}

#[test]
fn valuation_rejects_partial_or_ambiguous_prices() -> Result<()> {
    let accounts = json!([{"currency":"BTC","balance":"0.5","locked":"0"}]);
    for tickers in [
        json!([]),
        json!([{"market":"KRW-ETH","trade_price":2}]),
        json!([{"market":"KRW-BTC","trade_price":2},{"market":"KRW-BTC","trade_price":2}]),
        json!([{"market":"KRW-BTC","trade_price":0}]),
    ] {
        assert!(
            SpotBalances::from_accounts(&accounts)?
                .equity(&tickers)
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn valuation_accepts_empty_and_cash_only_accounts() -> Result<()> {
    for (accounts, expected) in [
        (json!([]), 0),
        (
            json!([{"currency":"KRW","balance":"123","locked":"7"}]),
            130,
        ),
    ] {
        let balances = SpotBalances::from_accounts(&accounts)?;
        assert_eq!(balances.equity(&json!([]))?, expected);
    }
    Ok(())
}

fn authenticated_keys() -> Reply {
    Reply {
        contains: &["authorization: Bearer "],
        ..Reply::ok("GET /api_keys", json!([{"access_key":ACCESS_KEY}]))
    }
}
fn observed(state: &str) -> Value {
    json!({"uuid":ORDER,"identifier":"operator-1","ord_type":"limit","market":"KRW-BTC",
        "state":state,"volume":"0.0001","executed_volume":"0.00003","remaining_volume":"0.00007","paid_fee":"1.5","trades_count":2,
        "trades":[{"uuid":"second","market":"KRW-BTC","created_at":"2026-01-02T00:02:00Z","volume":"0.00001","funds":"1000"},
                  {"uuid":"first","market":"KRW-BTC","created_at":"2026-01-02T00:01:00Z","volume":"0.00002","funds":"2000"}]})
}
pub(super) fn adapter(base: String) -> Result<Upbit> {
    Ok(Upbit {
        base,
        http: Http::new(StdDuration::ZERO)?,
        credentials: Credentials {
            access_key: ACCESS_KEY.into(),
            secret_key: "secret".into(),
        },
        account: AccountPin::new(Some(account_key(ACCESS_KEY))),
        names: DailyStockNames::default(),
    })
}

#[tokio::test]
async fn account_report_prices_all_held_coins_in_one_request() -> Result<()> {
    let (base, peer) = server(vec![
        Reply {
            contains: &["authorization: Bearer "],
            ..Reply::ok(
                "GET /accounts",
                json!([{"currency":"BTC","balance":"0.1","locked":"0"},
                       {"currency":"ETH","balance":"0","locked":"0.2"},
                       {"currency":"KRW","balance":"1000","locked":"0"}]),
            )
        },
        Reply::ok(
            "GET /ticker?markets=KRW-BTC%2CKRW-ETH",
            json!([{"market":"KRW-BTC","trade_price":20000},{"market":"KRW-ETH","trade_price":5000}]),
        ),
    ]);
    let value = adapter(base)?.valuation().await?;
    assert_eq!(value.canonical_account, account_key(ACCESS_KEY));
    assert_eq!(value.currency, "KRW");
    assert_eq!(value.equity, 4000);
    peer.join().unwrap();
    Ok(())
}
#[tokio::test]
async fn account_errors_keep_the_exchange_name_even_on_authentication_failure() -> Result<()> {
    let failure = Reply {
        status: 401,
        ..Reply::ok(
            "GET /api_keys",
            json!({"error":{"name":"out_of_scope","message":"private account"}}),
        )
    };
    let (base, peer) = server(vec![failure]);
    let error = adapter(base)?
        .account_identity()
        .await
        .err()
        .context("expected authorization error")?;
    assert!(error.is::<FatalBrokerError>());
    assert_eq!(
        error.to_string(),
        r#"업비트 GET=api_keys (계정 API 키 목록 조회) · HTTP 401 error.name="out_of_scope" · API 키에 이 작업의 권한이 없습니다"#
    );
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn telegram_tickers_and_pairs_match_only_listed_won_markets() -> Result<()> {
    let pairs = json!([
        {"market":"USDT-ETH","korean_name":"이더리움"},
        {"market":"BTC-ALT","korean_name":"알트"},
        {"market":"KRW-ETH","korean_name":"이더리움"},
        {"market":"KRW-1INCH","korean_name":"1인치네트워크"}
    ]);
    let (base, peer) = server(vec![Reply::ok("GET /market/all", pairs)]);
    let broker = adapter(base)?;
    for input in [
        "ETH",
        "eth",
        " ETH/krw ",
        "krw-eth",
        "이더리움/KRW",
        "이더리얼/krw",
    ] {
        assert_eq!(broker.resolve_symbol(input).await?, "KRW-ETH", "{input}");
    }
    assert_eq!(broker.resolve_symbol("1inch").await?, "KRW-1INCH");
    assert_eq!(broker.symbol_name("eth/krw").as_deref(), Some("이더리움"));
    for input in [
        "ALT",
        "ALT/KRW",
        "KRW-ALT",
        "알트",
        "ETH/USDT",
        "BTC-ETH",
        "/KRW",
        "ETH/KRW/KRW",
    ] {
        assert!(broker.resolve_symbol(input).await.is_err(), "{input}");
    }
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn korean_names_and_the_eth_alias_resolve_only_to_listed_krw_pairs() -> Result<()> {
    let pairs = json!([
        {"market":"BTC-ETH","korean_name":"이더리움"},
        {"market":"KRW-BTC","korean_name":"비트코인"},
        {"market":"KRW-ETH","korean_name":"이더리움"},
        {"market":"KRW-ETC","korean_name":"이더리움클래식"}
    ]);
    for (input, expected) in [
        ("이더리얼", Some("KRW-ETH")),
        ("이더리움", Some("KRW-ETH")),
        ("비트코인", Some("KRW-BTC")),
        ("이더", None),
        ("이더리얼클래식", None),
    ] {
        let (base, peer) = server(vec![Reply::ok("GET /market/all", pairs.clone())]);
        let broker = adapter(base)?;
        assert_eq!(broker.resolve_symbol("KRW-ETH").await?, "KRW-ETH");
        assert_eq!(broker.resolve_symbol(input).await.ok().as_deref(), expected);
        assert_eq!(broker.symbol_label("KRW-ETH"), "KRW-ETH(이더리움)");
        peer.join().unwrap();
    }
    for unavailable in [
        json!([{"market":"BTC-ETH","korean_name":"이더리움"}]),
        json!([{"market":"KRW-FAKE","korean_name":"이더리얼"}]),
        json!([{"market":"KRW-ETH","korean_name":"이더리움"},{"market":"KRW-OTHER","korean_name":"이더리얼"}]),
    ] {
        let (base, peer) = server(vec![Reply::ok("GET /market/all", unavailable)]);
        assert!(adapter(base)?.resolve_symbol("이더리얼").await.is_err());
        peer.join().unwrap();
    }
    Ok(())
}

#[test]
fn partially_filled_cancellation_preserves_trade_ids_and_rejects_missing_fills() -> Result<()> {
    let mut v = observed("cancel");
    let u = updates(&v, ORDER)?;
    assert_eq!(u.len(), 3);
    assert_eq!(u[0].fill_id.as_deref(), Some("first"));
    assert_eq!(u[1].fill_id.as_deref(), Some("second"));
    assert_eq!(u[2].status, Status::Cancelled);
    assert_eq!(u[2].cancelled_quantity, Some("0.00007".parse()?));
    assert_eq!(u[2].average_price, Some(100_000_000.into()));
    v["trades_count"] = 3.into();
    assert!(updates(&v, ORDER).is_err());
    Ok(())
}
#[test]
fn tick_uses_subwon_and_whole_won_price_boundaries() -> Result<()> {
    for (price, step) in [
        ("1000000", "1000"),
        ("999999", "500"),
        ("100", "1"),
        ("99.9", "0.1"),
        ("10", "0.1"),
        ("9.99", "0.01"),
        ("0.00000999", "0.00000001"),
    ] {
        assert_eq!(price_step(&price.parse()?), step.parse::<BigDecimal>()?);
    }
    Ok(())
}
#[tokio::test]
async fn authenticated_key_must_match_the_registered_journal() -> Result<()> {
    let (base, peer) = server(vec![authenticated_keys()]);
    let mut broker = adapter(base)?;
    broker.account = AccountPin::new(Some(account_key("wrong")));
    assert!(matches!(
        broker
            .account_identity()
            .await
            .err()
            .unwrap()
            .downcast_ref::<FatalBrokerError>(),
        Some(FatalBrokerError::AccountMismatch)
    ));
    peer.join().unwrap();
    Ok(())
}
#[tokio::test]
async fn restart_recovers_one_submission_then_tracks_partial_fill_and_cancel() -> Result<()> {
    let chance = Reply::ok(
        "GET /orders/chance?market=KRW-BTC",
        json!({"bid_fee":"0.0005","maker_bid_fee":"0.0005",
        "market":{"id":"KRW-BTC","bid":{"currency":"KRW","min_total":"5000"},"ask":{"currency":"BTC","min_total":"5000"},"max_total":"1000000000","state":"active","bid_types":["limit"],"order_sides":["bid","ask"]},
        "bid_account":{"currency":"KRW","balance":"10005"},"ask_account":{"currency":"BTC","balance":"0"}}),
    );
    let mut submission = Reply::ok("POST /orders", json!({}));
    submission.status = 503;
    submission.contains = &[
        "authorization: Bearer ",
        "{\"identifier\":\"operator-1\",\"market\":\"KRW-BTC\",\"ord_type\":\"limit\",\"price\":\"100000000\",\"side\":\"bid\",\"volume\":\"0.0001\"}",
    ];
    let detail = "GET /order?uuid=ce8ebcca-c432-4292-be91-63aecf76851f";
    let cancel = "DELETE /order?uuid=ce8ebcca-c432-4292-be91-63aecf76851f";
    let (base, peer) = server(vec![
        authenticated_keys(),
        Reply::ok(
            "GET /orders/open?states%5B%5D=wait&states%5B%5D=watch&limit=1",
            json!([]),
        ),
        Reply::ok("GET /accounts", json!([])),
        Reply::ok(
            "GET /accounts",
            json!([{"currency":"KRW","balance":"10005","locked":"0"}]),
        ),
        Reply::ok(
            "GET /orders/open?market=KRW-BTC&states%5B%5D=wait&states%5B%5D=watch&limit=100&order_by=asc&page=1",
            json!([]),
        ),
        chance,
        submission,
        authenticated_keys(),
        Reply::ok(
            "GET /order?identifier=operator-1",
            json!({"uuid":ORDER,"identifier":"operator-1"}),
        ),
        Reply::ok(detail, observed("wait")),
        Reply::ok(cancel, json!({"uuid":ORDER})),
        Reply::ok(detail, observed("cancel")),
    ]);
    let broker = adapter(base.clone())?;
    let config = Storage::new(
        std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?,
        format!("upbit_test_{}", Uuid::new_v4().simple()),
    )?;
    let policy = OrderPolicy {
        buy_enabled: true,
        ..Default::default()
    };
    let account = account_key(ACCESS_KEY);
    let order: OrderIntent = serde_json::from_value(
        json!({"client_order_id":"operator-1","symbol":"KRW-BTC","kind":"LIMIT","side":"BUY","quantity":"0.0001","limit_price":"100000000","currency":"KRW"}),
    )?;
    let mut rt = Runtime::start(&config, &account, &broker, policy.clone()).await?;
    assert_eq!(rt.submit(&order).await?, SubmitOutcome::Unknown);
    rt.shutdown().await?;
    let restarted = adapter(base)?;
    let mut rt = Runtime::start(&config, &account, &restarted, policy).await?;
    assert_eq!(
        rt.submit(&order).await?,
        SubmitOutcome::Accepted(ORDER.into())
    );
    assert_eq!(
        rt.cancel(ORDER).await?,
        trading_runtime::application::CancelOutcome::Received
    );
    rt.refresh(ORDER).await?;
    assert_eq!(rt.track_open().await?, 0);
    rt.shutdown().await?;
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn accepts_matching_sell_receipt_and_distinguishes_rejection_from_uncertainty() -> Result<()>
{
    let accepted = Reply::ok(
        "POST /orders",
        json!({"uuid":ORDER,"ord_type":"limit","market":"KRW-BTC","side":"ask","price":"100000000.0","volume":"0.0001"}),
    );
    let mut refused = Reply::ok(
        "POST /orders",
        json!({"error":{"name":"insufficient_funds_ask"}}),
    );
    refused.status = 400;
    let mut uncertain = Reply::ok("POST /orders", json!({"error":{"name":"validation_error"}}));
    uncertain.status = 400;
    let (base, peer) = server(vec![accepted, refused, uncertain]);
    let broker = adapter(base)?;
    let mut order: OrderIntent = serde_json::from_value(
        json!({"client_order_id":"sell-1","symbol":"KRW-BTC","kind":"LIMIT","side":"SELL","quantity":"0.0001","limit_price":"100000000","currency":"KRW"}),
    )?;
    assert_eq!(
        broker.submit(&order).await?,
        SubmitOutcome::Accepted(ORDER.into())
    );
    order.client_order_id = "sell-2".into();
    assert!(matches!(
        broker.submit(&order).await?,
        SubmitOutcome::Rejected(_)
    ));
    order.client_order_id = "sell-3".into();
    assert_eq!(broker.submit(&order).await?, SubmitOutcome::Unknown);
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn market_buy_sizes_net_of_fee_and_orders_by_krw_and_sell_by_volume() -> Result<()> {
    let chance = Reply::ok(
        "GET /orders/chance?market=KRW-BTC",
        json!({"bid_fee":"0.0005","market":{"id":"KRW-BTC","state":"active","bid_types":["price"],"order_sides":["bid","ask"],"bid":{"currency":"KRW","min_total":"5000"},"ask":{"currency":"BTC"},"max_total":"1000000000"},"bid_account":{"currency":"KRW","balance":"10005"},"ask_account":{"currency":"BTC","balance":"0"}}),
    );
    let book = Reply::ok(
        "GET /orderbook?markets=KRW-BTC",
        json!([{"market":"KRW-BTC","timestamp":Utc::now().timestamp_millis(),"orderbook_units":[{"bid_price":999,"ask_price":1000}]}]),
    );
    let mut buy = Reply::ok(
        "POST /orders",
        json!({"uuid":ORDER,"ord_type":"price","price":"10000","side":"bid","market":"KRW-BTC"}),
    );
    buy.contains = &[
        r#"{"identifier":"test","market":"KRW-BTC","ord_type":"price","price":"10000","side":"bid"}"#,
    ];
    let mut sell = Reply::ok(
        "POST /orders",
        json!({"uuid":ORDER,"ord_type":"market","volume":"10","side":"ask","market":"KRW-BTC"}),
    );
    sell.contains = &[
        r#"{"identifier":"exit","market":"KRW-BTC","ord_type":"market","side":"ask","volume":"10"}"#,
    ];
    let (base, peer) = server(vec![chance, book, buy, sell]);
    let v = adapter(base)?;
    let mut i = OrderIntent {
        client_order_id: "test".into(),
        side: Side::Buy,
        kind: Kind::MarketCash,
        symbol: "KRW-BTC".into(),
        currency: "KRW".into(),
        limit_price: None,
        quantity: 1.into(),
    };
    let terms = v.terms(&i, None).await?;
    i.quantity = terms.available_quantity.clone();
    assert_eq!(i.quantity, 10000);
    assert_eq!(terms.validate(v.account.key()?, &i, Utc::now())?, 10000);
    assert_eq!(v.submit(&i).await?, SubmitOutcome::Accepted(ORDER.into()));
    let exit = OrderIntent {
        client_order_id: "exit".into(),
        side: Side::Sell,
        kind: Kind::Market,
        quantity: 10.into(),
        ..i
    };
    assert_eq!(
        v.submit(&exit).await?,
        SubmitOutcome::Accepted(ORDER.into())
    );
    peer.join().unwrap();
    Ok(())
}

#[test]
fn cash_buy_with_krw_remainder_records_actual_coins_and_turnover() -> Result<()> {
    let mut v = observed("cancel");
    v["ord_type"] = "price".into();
    v["side"] = "bid".into();
    v["price"] = "3001".into();
    v["volume"] = Value::Null;
    v["remaining_volume"] = Value::Null;
    let u = updates(&v, ORDER)?.pop().unwrap();
    assert_eq!(u.status, Status::Cancelled);
    assert_eq!(u.filled, "0.00003".parse::<BigDecimal>()?);
    assert_eq!(u.turnover.unwrap().amount, 3000);
    Ok(())
}

#[tokio::test]
async fn journal_records_cash_commitment_and_terminal_coin_fill_in_separate_units() -> Result<()> {
    let access_key = Uuid::new_v4().to_string();
    let funds = json!([{"currency":"KRW","balance":"10005","locked":"0"}]);
    let chance = Reply::ok(
        "GET /orders/chance?market=KRW-BTC",
        json!({"bid_fee":"0.0005","market":{"id":"KRW-BTC","state":"active","bid_types":["price"],"order_sides":["bid","ask"],"bid":{"currency":"KRW","min_total":"5000"},"ask":{"currency":"BTC"},"max_total":"1000000000"},"bid_account":{"currency":"KRW","balance":"10005"},"ask_account":{"currency":"BTC","balance":"0"}}),
    );
    let mut fill = observed("cancel");
    fill["ord_type"] = "price".into();
    fill["side"] = "bid".into();
    fill["price"] = "10000".into();
    fill["volume"] = Value::Null;
    fill["remaining_volume"] = Value::Null;
    let (base, peer) = server(vec![
        Reply::ok("GET /api_keys", json!([{"access_key":access_key}])),
        Reply::ok(
            "GET /orders/open?states%5B%5D=wait&states%5B%5D=watch&limit=1",
            json!([]),
        ),
        Reply::ok("GET /accounts", funds.clone()),
        Reply::ok("GET /accounts", funds),
        Reply::ok(
            "GET /orders/open?market=KRW-BTC&states%5B%5D=wait&states%5B%5D=watch&limit=100&order_by=asc&page=1",
            json!([]),
        ),
        chance,
        Reply::ok(
            "GET /orderbook?markets=KRW-BTC",
            json!([{"market":"KRW-BTC","timestamp":Utc::now().timestamp_millis(),"orderbook_units":[{"bid_price":999,"ask_price":1000}]}]),
        ),
        Reply::ok(
            "POST /orders",
            json!({"uuid":ORDER,"ord_type":"price","price":"10000","side":"bid","market":"KRW-BTC"}),
        ),
        Reply::ok("GET /order?uuid=ce8ebcca-c432-4292-be91-63aecf76851f", fill),
    ]);
    let mut broker = adapter(base)?;
    broker.credentials.access_key = access_key.clone();
    broker.account = AccountPin::default();
    let url = std::env::var("UPBIT_INTEGRATION_DATABASE_URL")?;
    let storage = Storage::new(
        url.clone(),
        format!("upbit_cash_{}", Uuid::new_v4().simple()),
    )?;
    let mut rt = Runtime::start(
        &storage,
        &account_key(&access_key),
        &broker,
        OrderPolicy {
            buy_enabled: true,
            ..Default::default()
        },
    )
    .await?;
    let i = OrderIntent {
        client_order_id: "operator-1".into(),
        symbol: "KRW-BTC".into(),
        currency: "KRW".into(),
        side: Side::Buy,
        kind: Kind::MarketCash,
        quantity: 10000.into(),
        limit_price: None,
    };
    assert_eq!(rt.submit(&i).await?, SubmitOutcome::Accepted(ORDER.into()));
    rt.refresh(ORDER).await?;
    assert_eq!(rt.track_open().await?, 0);
    rt.shutdown().await?;
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn exit_uses_verified_krw_cost_and_the_last_execution_timestamp() -> Result<()> {
    for (modified, expected) in [(false, Some("0.75".parse()?)), (true, None)] {
        let (base, peer) = server(vec![
            Reply::ok(
                "GET /accounts",
                json!([{"currency":"BTC","unit_currency":"KRW","balance":"0.25","locked":"0.125","avg_buy_price":"2","avg_buy_price_modified":modified}]),
            ),
            Reply::ok(
                "GET /orders/open?market=KRW-BTC&states%5B%5D=wait&states%5B%5D=watch&limit=100&order_by=asc&page=1",
                json!([]),
            ),
            Reply::ok(
                "GET /ticker?markets=KRW-BTC",
                json!([{"market":"KRW-BTC","trade_price":2.015,"trade_timestamp":1700000000123i64,"timestamp":1700000030123i64}]),
            ),
        ]);
        let broker = adapter(base)?;
        assert_eq!(broker.snapshot("KRW-BTC").await?.acquisition_cost, expected);
        let trade = broker.last_trade("KRW-BTC").await?;
        assert_eq!(trade.price, "2.015".parse::<BigDecimal>()?);
        assert_eq!(trade.traded_at.timestamp_millis(), 1700000000123i64);
        peer.join().unwrap();
    }
    Ok(())
}

#[test]
fn concurrent_keys_require_overlapping_locks_even_after_key_issuance() -> Result<()> {
    let old = account_lock_keys(&json!([{"access_key":"first"}]), "first")?;
    let new = account_lock_keys(
        &json!([{"access_key":"second"},{"access_key":"first"}]),
        "second",
    )?;
    assert!(new.contains(&old[0]));
    assert!(new.contains(&account_key("second")));
    for response in [
        json!([]),
        json!({}),
        json!([{"access_key":"another"}]),
        json!([{"access_key":"first"},{}]),
    ] {
        assert!(account_lock_keys(&response, "first").is_err());
    }
    Ok(())
}

#[tokio::test]
async fn legacy_pocket_proof_requires_the_authenticated_main_uuid() -> Result<()> {
    let (base, peer) = server(vec![Reply::ok(
        "GET /pockets",
        json!([{"type":"main","uuid":POCKET}]),
    )]);
    assert_eq!(
        adapter(base)?.legacy_pocket_key().await?,
        account_key(POCKET)
    );
    peer.join().unwrap();
    Ok(())
}

#[tokio::test]
async fn failed_or_malformed_key_list_leaves_the_journal_unbound() -> Result<()> {
    for (status, body) in [
        (401, json!({"error":{"name":"jwt_verification"}})),
        (200, json!({})),
    ] {
        let (base, peer) = server(vec![Reply {
            status,
            ..Reply::ok("GET /api_keys", body)
        }]);
        let mut broker = adapter(base)?;
        broker.account = AccountPin::default();
        assert!(broker.account_identity().await.is_err());
        assert!(broker.account.selected().is_none());
        peer.join().unwrap();
    }
    Ok(())
}

#[tokio::test]
async fn startup_assets_exclude_locked_won_from_buying_power_and_keep_it_on_ticker_failure()
-> Result<()> {
    let accounts = json!([{"currency":"ETH","balance":"2","locked":"0.5"},
                          {"currency":"KRW","balance":"800","locked":"100"}]);
    for (prices, total, positions) in [
        (
            json!([{"market":"KRW-ETH","trade_price":100}]),
            Some(1150.into()),
            Some(250.into()),
        ),
        (json!([]), None, None),
    ] {
        let (base, peer) = server(vec![
            Reply::ok("GET /accounts", accounts.clone()),
            Reply::ok("GET /ticker?markets=KRW-ETH", prices),
        ]);
        let assets = adapter(base)?.startup_assets().await?;
        assert_eq!(assets.total, total);
        assert_eq!(assets.positions, positions);
        assert_eq!(assets.buying_power, Some(800.into()));
        peer.join().unwrap();
    }
    Ok(())
}
