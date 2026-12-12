use super::*;
use crate::{
    adapters::telegram::tests::{MockApi, me},
    application::{SubmitOutcome, portfolio::tests::Venue},
    config::INTEGRATION_DATABASE_URL,
    domain::{BrokerAmount, Kind, OrderIntent, OrderUpdate, Side, Status},
};
use serde_json::json;
use tokio::time::{Duration, timeout};

fn update(id: &str, filled: i64, price: i64) -> OrderUpdate {
    let full = filled == 4;
    OrderUpdate {
        broker_order_id: id.into(),
        status: if full {
            Status::Filled
        } else {
            Status::PartiallyFilled
        },
        fill_id: None,
        filled: filled.into(),
        remaining: (4 - filled).into(),
        cancelled_quantity: None,
        average_price: Some(price.into()),
        turnover: Some(BrokerAmount {
            amount: (price * filled).into(),
            currency: "KRW".into(),
            source: "venue".into(),
        }),
        fees: None,
    }
}

#[test]
fn fill_message_keeps_the_same_fields_for_reported_estimated_and_missing_amounts() {
    let mut fill = Fill {
        broker_order_id: "order-7".into(),
        symbol: "TEST".into(),
        side: "SELL".into(),
        status: "partially_filled".into(),
        currency: "KRW".into(),
        reason: Some("손절".into()),
        filled: 2.into(),
        average_price: Some(90.into()),
        turnover: Some(180.into()),
        turnover_currency: Some("KRW".into()),
        fees: None,
        fee_currency: None,
        pre_sale_holding: Some(4.into()),
        pre_sale_cost: Some(400.into()),
        position_opened_at: None,
        confirmed_at: None,
    };
    let expected = format!(
        concat!(
            "⏳ 매도 부분 체결 · TEST(테스트)\n",
            "주문번호 : order-7 · 주문 상태 : 부분 체결\n",
            "사유 : 손절\n",
            "누적 체결 수량 : 2\n",
            "평균 체결가 : 90 원\n",
            "누적 매도금액 : 180 원\n",
            "체결 수수료 : 확인불가\n",
            "실현손익(수수료·세금 전) : -20 원\n",
            "수익률(동일 기준) : -10.00%\n",
            "보유시간(체결 확인 기준) : 확인불가\n",
            "현재평가액 : 확인불가\n",
            "평가 기준 : {}"
        ),
        VALUATION_BASIS
    );
    assert_eq!(fill.message(Some("테스트"), true, None).log, expected);
    let chat = format!(
        "🔵 매도 부분 체결 · 누적 180원\n\
         📌 종목 : TEST(테스트)\n\
         📝 사유 : 손절\n\
         📈 수익률 : -10.00%\n\
         🕒 보유시간 : 확인불가\n\
         💰 이번 매도 손익 : -20원 (비용 전)\n\
         💼 현재평가액 : 확인불가 ({VALUATION_BASIS})"
    );
    assert_eq!(fill.message(Some("테스트"), true, None).chat, chat);
    fill.turnover = None;
    let unnamed = chat.replace("TEST(테스트)", "TEST");
    assert_eq!(
        fill.message(None, true, None).chat,
        unnamed
            .replace("180원", "180원 (추정)")
            .replace("-10.00%", "-10.00% (추정)")
            .replace("-20원", "-20원 (추정)")
    );
    assert_eq!(
        fill.message(None, false, None).chat,
        unnamed
            .replace("180원", "확인불가")
            .replace("-10.00%", "확인불가")
            .replace("-20원 (비용 전)", "확인불가")
    );
    let estimate = expected
        .replace("180 원", "180 원 (평균 체결가 기준 추정)")
        .replace("-20 원", "-20 원 (추정)")
        .replace("-10.00%", "-10.00% (추정)");
    assert_eq!(fill.message(Some("테스트"), true, None).log, estimate);
    let unavailable = expected
        .replace("180 원", "확인불가")
        .replace("-20 원", "확인불가")
        .replace("-10.00%", "확인불가");
    assert_eq!(fill.message(Some("테스트"), false, None).log, unavailable);
    let opened = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let confirmed = opened + chrono::Duration::seconds(17 * 60 + 57);
    let valuation = AccountValuation {
        canonical_account: "acct".into(),
        observed_at: confirmed,
        source: "venue".into(),
        currency: "KRW".into(),
        equity: 142081.into(),
    };
    fill.position_opened_at = Some(opened);
    fill.confirmed_at = Some(confirmed);
    fill.reason = None;
    fill.status = "filled".into();
    fill.turnover = Some(220.into());
    assert_eq!(
        fill.message(Some("테스트"), true, Some(&valuation)).chat,
        format!(
            "🔵 매도 전량 체결 · 220원\n\
             📌 종목 : TEST(테스트)\n\
             📝 사유 : 확인불가\n\
             📈 수익률 : 10.00%\n\
             🕒 보유시간 : 0시간 17분 57초\n\
             💰 이번 매도 손익 : +20원 (비용 전)\n\
             💼 현재평가액 : 142,081원 ({VALUATION_BASIS})"
        )
    );
    fill.turnover = None;
    fill.side = "BUY".into();
    fill.status = "filled".into();
    assert_eq!(
        fill.message(Some("테스트"), true, None).chat,
        "🔴 매수 전량 체결 · 테스트 · 180원 (추정)"
    );
}

#[tokio::test]
async fn confirmed_fills_reach_telegram_with_cost_basis_and_no_duplicates() -> Result<()> {
    let schema = format!("fill_note_{}", Utc::now().timestamp_nanos_opt().unwrap());
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config.yaml");
    std::fs::write(
        &path,
        format!(
            "trading: {{mode: live, buy_enabled: true, sell_enabled: true}}\nbroker: {{adapter: spot, environment: test, account_key: acct, credentials_env: {INTEGRATION_DATABASE_URL}}}\nstorage: {{dsn_env: {INTEGRATION_DATABASE_URL}, schema: {schema}}}"
        ),
    )?;
    let cfg = Config::load(&path)?;
    let venue = Venue::holding("OLD", 4, 100, &schema);
    let mut rt = Runtime::configured(&cfg, &venue).await?;
    let db = &mut rt.journal.db;
    let scope = rt.journal.account.clone();
    sqlx::query("INSERT INTO account_positions(account_key,symbol,holding) VALUES ($1,'OLD',0)")
        .bind(&scope)
        .execute(&mut *db)
        .await?;
    sqlx::query("INSERT INTO operator_requests(bot_id, chat_id, message_id, account_key,sender_id,sent_at,command,client_order_id) VALUES (1,2,3,$1,2,now(),'manual_buy','first'),(1,2,4,$1,2,now(),'emergency_sell','exit')")
        .bind(&scope).execute(&mut *db).await?;
    let buy = OrderIntent {
        client_order_id: "firstb".into(),
        symbol: "OLD".into(),
        side: Side::Buy,
        kind: Kind::Market,
        quantity: 4.into(),
        limit_price: None,
        currency: "KRW".into(),
    };
    rt.journal.claim(&buy, None, None, None).await?;
    rt.journal
        .record("firstb", &SubmitOutcome::Accepted("firstb".into()), None)
        .await?;
    rt.journal
        .observe("firstb", &update("firstb", 4, 100))
        .await?;

    let ack = (200, json!({"ok":true,"result":{"message_id":1}}));
    let api = MockApi::start(vec![me(), ack.clone(), ack.clone(), ack]).await?;
    let notices = Notifications::start(Some(api.client(7).await?));
    publish(&mut rt, &cfg, &notices).await?;
    rt.liquidate("exit", Some("OLD")).await?;
    let partial = update("exits", 2, 110);
    rt.journal.observe("exits", &partial).await?;
    publish(&mut rt, &cfg, &notices).await?;
    rt.journal.observe("exits", &partial).await?;
    assert!(pending(&mut rt.journal.db, &scope).await?.is_empty());

    rt.journal.observe("exits", &update("exits", 4, 90)).await?;
    rt.shutdown().await?;
    let mut rt = Runtime::configured(&cfg, &venue).await?;
    let fill = pending(&mut rt.journal.db, &scope).await?.pop().unwrap();
    let valuation = AccountValuation {
        canonical_account: schema,
        observed_at: Utc::now(),
        source: "venue".into(),
        currency: "KRW".into(),
        equity: 30000.into(),
    };
    assert!(
        fill.message(Some("기존 종목"), true, Some(&valuation))
            .log
            .contains("현재평가액 : 30,000 원")
    );
    publish(&mut rt, &cfg, &notices).await?;
    assert!(pending(&mut rt.journal.db, &scope).await?.is_empty());
    notices.drain().await;
    let requests = timeout(Duration::from_secs(5), api.requests).await???;
    let messages: Vec<_> = requests
        .iter()
        .filter_map(|(_, v)| v["text"].as_str())
        .collect();
    assert_eq!(messages.len(), 3);
    assert!(messages[0].ends_with("\n🔴 매수 전량 체결 · 기존 종목 · 400원"));
    for (msg, heading, rate, gain) in [
        (messages[1], "부분 체결 · 누적 220원", "10.00%", "+20원"),
        (messages[2], "전량 체결 · 360원", "-10.00%", "-40원"),
    ] {
        let lines: Vec<_> = msg.lines().skip(1).collect();
        assert_eq!(lines.len(), 7);
        assert_eq!(lines[0], format!("🔵 매도 {heading}"));
        assert_eq!(lines[1], "📌 종목 : OLD(기존 종목)");
        assert_eq!(lines[2], "📝 사유 : 텔레그램 종목 긴급 매도");
        assert_eq!(lines[3], format!("📈 수익률 : {rate}"));
        assert!(lines[4].starts_with("🕒 보유시간 : ") && lines[4].ends_with('초'));
        assert_eq!(lines[5], format!("💰 이번 매도 손익 : {gain} (비용 전)"));
        assert!(lines[6].ends_with(&format!(" ({VALUATION_BASIS})")));
    }
    let unavailable = Fill {
        position_opened_at: None,
        pre_sale_cost: None,
        ..fill
    };
    let message = unavailable.message(Some("기존 종목"), true, None);
    assert!(message.chat.contains("\n💰 이번 매도 손익 : 확인불가\n"));
    assert!(message.log.contains("보유시간(체결 확인 기준) : 확인불가"));
    rt.shutdown().await
}
