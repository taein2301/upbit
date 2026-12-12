use super::Upbit;
use crate::auth::jwt;
use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use trading_runtime::{
    adapters::{
        live::string,
        websocket::{Socket, reconnect},
    },
    application::realtime::Realtime,
    domain::{LastTrade, Quote},
};
use uuid::Uuid;

const PUBLIC: &str = "wss://api.upbit.com/websocket/v1";
const PRIVATE: &str = "wss://api.upbit.com/websocket/v1/private";

fn price(value: &Value, field: &str) -> Result<BigDecimal> {
    value[field]
        .as_number()
        .context("업비트 WebSocket 가격 누락")?
        .to_string()
        .parse()
        .context("업비트 WebSocket 가격 오류")
}

fn timestamp(value: &Value, field: &str) -> Result<DateTime<Utc>> {
    value[field]
        .as_i64()
        .and_then(DateTime::from_timestamp_millis)
        .context("업비트 WebSocket 시각 오류")
}

fn market(feed: &Realtime, value: &Value) -> Result<()> {
    ensure!(value["error"].is_null(), "업비트 WebSocket 시세 구독 거절");
    match value["type"].as_str() {
        Some("trade") => feed.trade(
            string(value, "code")?,
            LastTrade {
                price: price(value, "trade_price")?,
                traded_at: timestamp(value, "trade_timestamp")?,
            },
        ),
        Some("orderbook") => {
            let top = &value["orderbook_units"][0];
            feed.quote(Quote {
                symbol: string(value, "code")?.into(),
                observed_at: timestamp(value, "timestamp")?,
                bid: price(top, "bid_price")?,
                ask: price(top, "ask_price")?,
            });
        }
        _ => (),
    }
    Ok(())
}

async fn public(feed: &Realtime, url: &str) -> Result<()> {
    let mut symbols = feed.subscriptions();
    symbols.wait_for(|s| !s.is_empty()).await?;
    let mut socket = Socket::open(url, None).await?;
    let ticket = Uuid::new_v4().to_string();
    loop {
        let codes = symbols.borrow_and_update().clone();
        if codes.is_empty() {
            return Ok(());
        }
        socket
            .json(&json!([
                {"ticket":ticket},{"type":"trade","codes":codes},{"type":"orderbook","codes":codes}
            ]))
            .await?;
        loop {
            tokio::select! {
                changed = symbols.changed() => {changed?; break;}
                value = socket.read() => market(feed, &value?)?,
            }
        }
    }
}

async fn private(broker: &Upbit, feed: &Realtime, url: &str) -> Result<()> {
    let token = jwt(&broker.credentials, &[], &Uuid::new_v4().to_string())?;
    let mut socket = Socket::open(url, Some(&token)).await?;
    socket
        .json(&json!([{"ticket":Uuid::new_v4().to_string()},{"type":"myOrder"}]))
        .await?;
    log::info!("업비트 WebSocket 주문 구독 요청 완료");
    feed.account_changed();
    loop {
        let value = socket.read().await?;
        ensure!(value["error"].is_null(), "업비트 WebSocket 주문 구독 거절");
        if value["type"] == "myOrder" {
            feed.account_changed();
        }
    }
}

pub(super) async fn run(broker: &Upbit, feed: &Realtime) -> Result<()> {
    tokio::try_join!(
        reconnect(
            "업비트 시세",
            async || public(feed, PUBLIC).await,
            || feed.clear_market()
        ),
        reconnect(
            "업비트 주문",
            async || private(broker, feed, PRIVATE).await,
            || ()
        ),
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "../tests/support/ws_peer.rs"]
mod peer;

#[cfg(test)]
mod tests {
    use super::{peer::Peer, *};
    use crate::broker::tests::adapter;
    use tokio::net::TcpListener;
    use tokio::time::{Duration, timeout};

    #[tokio::test]
    async fn public_quotes_and_authenticated_order_notifications_use_separate_sockets() -> Result<()>
    {
        let broker = adapter(String::new())?;
        let feed = Realtime::default();
        feed.set_symbols(vec!["KRW-BTC".into()]);
        let public_listener = TcpListener::bind("127.0.0.1:0").await?;
        let private_listener = TcpListener::bind("127.0.0.1:0").await?;
        let public_url = format!("ws://{}", public_listener.local_addr()?);
        let private_url = format!("ws://{}", private_listener.local_addr()?);
        let peer = async {
            let mut quotes = Peer::accept(&public_listener).await?;
            assert!(quotes.authorization.is_none());
            let request = quotes.read().await?;
            assert_eq!(request[1], json!({"type":"trade","codes":["KRW-BTC"]}));
            assert_eq!(request[2], json!({"type":"orderbook","codes":["KRW-BTC"]}));
            let mut orders = Peer::accept(&private_listener).await?;
            assert!(
                orders
                    .authorization
                    .as_deref()
                    .is_some_and(|token| token.starts_with("Bearer "))
            );
            assert_eq!(orders.read().await?[1], json!({"type":"myOrder"}));
            feed.order_notification().await;
            let now = Utc::now().timestamp_millis();
            quotes.send(json!({"type":"trade","code":"KRW-BTC","trade_price":100.1,"trade_timestamp":now})).await?;
            quotes.send(json!({"type":"orderbook","code":"KRW-BTC","orderbook_units":[{"bid_price":99,"ask_price":101}],"timestamp":now})).await?;
            loop {
                if feed.last_quote("KRW-BTC").is_some() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            orders
                .send(json!({"type":"myOrder","code":"KRW-BTC","state":"trade"}))
                .await?;
            feed.order_notification().await;
            assert_eq!(
                feed.last_trade("KRW-BTC").unwrap().price,
                "100.1".parse::<BigDecimal>()?
            );
            assert_eq!(feed.last_quote("KRW-BTC").unwrap().bid, 99);
            feed.set_symbols(vec!["KRW-ETH".into()]);
            assert_eq!(quotes.read().await?[1]["codes"], json!(["KRW-ETH"]));
            Ok::<(), anyhow::Error>(())
        };
        timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = peer => result,
                result = public(&feed, &public_url) => result.and(Err(anyhow::anyhow!("public client exited"))),
                result = private(&broker, &feed, &private_url) => result.and(Err(anyhow::anyhow!("private client exited"))),
            }
        }).await??;
        Ok(())
    }
}
