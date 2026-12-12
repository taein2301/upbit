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
fn buy_and_sell_fill_messages_match_the_telegram_format() {
    let opened = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let mut valuation = AccountValuation {
        canonical_account: "acct".into(),
        observed_at: opened,
        source: "venue".into(),
        currency: "KRW".into(),
        equity: 7102.into(),
    };
    let mut fill = Fill {
        broker_order_id: "order-7".into(),
        symbol: "KRW-BARD".into(),
        side: "BUY".into(),
        status: "filled".into(),
        currency: "KRW".into(),
        reason: Some("텔레그램 종목 매수".into()),
        filled: 67.into(),
        average_price: Some(106.into()),
        turnover: Some(7102.into()),
        turnover_currency: Some("KRW".into()),
        fees: Some(3.into()),
        fee_currency: Some("KRW".into()),
        pre_sale_holding: None,
        pre_sale_cost: None,
        position_opened_at: None,
        confirmed_at: None,
    };
    let buy = concat!(
        "✅ 매수 체결 · KRW-BARD(롬바드)\n",
        "사유 : 텔레그램 종목 매수\n",
        "누적 매수금액 : 7,102 원\n",
        "체결 수수료 : 3 원\n",
        "현재평가액 : 7,102 원",
    );
    let message = fill.message(Some("롬바드"), true, Some(&valuation));
    assert_eq!(message.chat, buy);
    assert!(
        message
            .log
            .contains("누적 체결 수량 : 67\n평균 체결가 : 106 원")
    );
    assert!(
        message
            .log
            .contains("주문번호 : order-7 · 주문 상태 : 전량 체결")
    );
    fill.status = "partially_filled".into();
    assert_eq!(
        fill.message(None, true, Some(&valuation)).chat,
        buy.replace(
            "✅ 매수 체결 · KRW-BARD(롬바드)",
            "⏳ 매수 부분 체결 · KRW-BARD"
        )
    );
    for audit_reason in ["로컬 API 종목 매수 요청", "Muse 비트코인 매수 요청"] {
        fill.reason = Some(audit_reason.into());
        for status in ["partially_filled", "filled"] {
            fill.status = status.into();
            let chat = fill.message(Some("롬바드"), true, None).chat;
            assert_eq!(chat.lines().nth(1), Some("사유 : API 매수"));
        }
        fill.side = "SELL".into();
        let switch_sale = fill.message(None, true, None).chat;
        assert_eq!(
            switch_sale.lines().nth(1),
            Some(format!("사유 : {audit_reason}").as_str())
        );
        fill.side = "BUY".into();
    }
    fill.status = "filled".into();
    fill.side = "SELL".into();
    fill.reason = Some("손절".into());
    fill.average_price = Some(104.into());
    fill.turnover = Some(6968.into());
    fill.pre_sale_holding = Some(67.into());
    fill.pre_sale_cost = Some(7102.into());
    fill.position_opened_at = Some(opened);
    fill.confirmed_at = Some(opened + chrono::Duration::seconds(147));
    valuation.equity = 6964.into();
    let sell = concat!(
        "✅ 매도 전량 체결 · KRW-BARD(롬바드)\n",
        "사유 : 손절\n",
        "누적 매도금액 : 6,968 원\n",
        "체결 수수료 : 3 원\n",
        "실현손익(수수료·세금 전) : -134 원\n",
        "📉 수익률(동일 기준) : -1.89%\n",
        "보유시간(체결 확인 기준) : 0시간 2분 27초\n",
        "현재평가액 : 6,964 원",
    );
    assert_eq!(
        fill.message(Some("롬바드"), true, Some(&valuation)).chat,
        sell
    );
    for (gross, rate) in [
        (7236, "📈 수익률(동일 기준) : 1.89%"),
        (7102, "➖ 수익률(동일 기준) : 0.00%"),
    ] {
        fill.turnover = Some(gross.into());
        let chat = fill.message(None, true, None).chat;
        assert!(
            chat.lines().any(|line| line == rate),
            "expected {rate} in {chat}"
        );
    }
    fill.turnover = None;
    fill.status = "cancelled".into();
    let estimate = fill.message(None, true, None);
    assert!(
        estimate
            .chat
            .starts_with("⏳ 매도 부분 체결 (취소) · KRW-BARD\n")
    );
    for text in [&estimate.chat, &estimate.log] {
        assert!(text.contains("누적 매도금액 : 6,968 원 (평균 체결가 기준 추정)"));
        assert!(text.contains("실현손익(수수료·세금 전) : -134 원 (추정)"));
        assert!(text.contains("📉 수익률(동일 기준) : -1.89% (추정)"));
    }
    let missing = fill.message(None, false, None);
    for text in [&missing.chat, &missing.log] {
        assert!(text.contains("누적 매도금액 : 확인불가"));
        assert!(text.contains("실현손익(수수료·세금 전) : 확인불가\n수익률(동일 기준) : 확인불가"));
        assert!(text.contains("현재평가액 : 확인불가"));
    }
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
    notices.reply(rt.liquidate("exit", Some("OLD")).await?.into());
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
    let buy = messages[0].split_once('\n').unwrap().1;
    assert_eq!(
        buy,
        "✅ 매수 체결 · OLD(기존 종목)\n사유 : 텔레그램 종목 매수\n누적 매수금액 : 400 원\n체결 수수료 : 확인불가\n현재평가액 : 확인불가"
    );
    for (msg, heading, gross, gain, rate) in [
        (
            messages[1],
            "⏳ 매도 부분 체결",
            220,
            20,
            "📈 수익률(동일 기준) : 10.00%",
        ),
        (
            messages[2],
            "✅ 매도 전량 체결",
            360,
            -40,
            "📉 수익률(동일 기준) : -10.00%",
        ),
    ] {
        let lines: Vec<_> = msg.lines().skip(1).collect();
        assert_eq!(lines.len(), 8);
        assert_eq!(lines[0], format!("{heading} · OLD(기존 종목)"));
        assert_eq!(lines[1], "사유 : 텔레그램 종목 긴급 매도");
        assert_eq!(lines[2], format!("누적 매도금액 : {gross} 원"));
        assert_eq!(lines[3], "체결 수수료 : 확인불가");
        assert_eq!(lines[4], format!("실현손익(수수료·세금 전) : {gain} 원"));
        assert_eq!(lines[5], rate);
        assert!(lines[6].starts_with("보유시간(체결 확인 기준) : ") && lines[6].ends_with('초'));
        assert_eq!(lines[7], "현재평가액 : 확인불가");
    }
    let unavailable = Fill {
        position_opened_at: None,
        pre_sale_cost: None,
        ..fill
    };
    let message = unavailable.message(Some("기존 종목"), true, None);
    assert!(
        message
            .chat
            .contains("\n실현손익(수수료·세금 전) : 확인불가\n")
    );
    assert!(message.log.contains("보유시간(체결 확인 기준) : 확인불가"));
    rt.shutdown().await
}
