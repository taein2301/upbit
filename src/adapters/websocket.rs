//! Receive-only venue WebSocket transport. Brokers supply authentication and subscriptions.
use anyhow::{Context, Result, anyhow, bail};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::{
    net::TcpStream,
    time::{Instant, Interval, interval_at, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const HEARTBEAT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub struct Unauthorized;

impl std::fmt::Display for Unauthorized {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WebSocket 인증 거절")
    }
}

impl std::error::Error for Unauthorized {}

pub struct Socket {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
    ping: Interval,
    last_read: Instant,
}

impl Socket {
    pub async fn open(url: &str, bearer: Option<&str>) -> Result<Self> {
        let mut request = url.into_client_request()?;
        if let Some(token) = bearer {
            request
                .headers_mut()
                .insert("Authorization", format!("Bearer {token}").parse()?);
        }
        let (stream, _) = timeout(IO_TIMEOUT, connect_async(request))
            .await
            .context("WebSocket 연결 시간 초과")?
            .map_err(|err| match err {
                tokio_tungstenite::tungstenite::Error::Http(response)
                    if response.status().as_u16() == 401 =>
                {
                    Unauthorized.into()
                }
                tokio_tungstenite::tungstenite::Error::Http(response) => {
                    anyhow!("WebSocket 연결 거절 · HTTP {}", response.status().as_u16())
                }
                _ => anyhow!("WebSocket 연결 실패"),
            })?;
        let now = Instant::now();
        Ok(Self {
            stream,
            ping: interval_at(now + HEARTBEAT, HEARTBEAT),
            last_read: now,
        })
    }

    async fn send(&mut self, message: Message) -> Result<()> {
        timeout(IO_TIMEOUT, self.stream.send(message))
            .await
            .context("WebSocket 전송 시간 초과")?
            .map_err(|_| anyhow!("WebSocket 전송 실패"))
    }

    pub async fn json(&mut self, data: &Value) -> Result<()> {
        self.send(Message::text(data.to_string())).await
    }

    pub async fn read(&mut self) -> Result<Value> {
        loop {
            tokio::select! {
                _ = sleep_until(self.last_read + 3 * HEARTBEAT) => bail!("WebSocket 수신 시간 초과"),
                _ = self.ping.tick() => self.send(Message::Ping(Default::default())).await?,
                item = self.stream.next() => {
                    let item = item.context("WebSocket 연결 종료")?.map_err(|_| anyhow!("WebSocket 수신 실패"))?;
                    self.last_read = Instant::now();
                    match item {
                        Message::Text(_) | Message::Binary(_) => return serde_json::from_slice(&item.into_data())
                            .context("WebSocket JSON 응답 오류"),
                        Message::Close(_) => bail!("WebSocket 연결 종료"),
                        // Tungstenite has queued the matching Pong.
                        Message::Ping(_) => timeout(IO_TIMEOUT, self.stream.flush()).await?
                            .map_err(|_| anyhow!("WebSocket PONG 전송 실패"))?,
                        _ => (),
                    }
                }
            }
        }
    }
}

/// Rebuild credentials and subscriptions for each connection. A failed market
/// connection invalidates only market observations; REST continues independently.
pub async fn reconnect(
    name: &str,
    mut session: impl AsyncFnMut() -> Result<()>,
    disconnected: impl Fn(),
) -> Result<()> {
    let mut delay = 1;
    loop {
        let started = Instant::now();
        let result = session().await;
        disconnected();
        if let Err(error) = result {
            if error
                .downcast_ref::<crate::application::FatalBrokerError>()
                .is_some()
            {
                return Err(error);
            }
            if started.elapsed() >= Duration::from_secs(60) {
                delay = 1;
            }
            log::warn!("{name} WebSocket 재연결 · 대기={delay}초 · {error}");
            let jitter = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .subsec_millis() as u64;
            sleep(Duration::from_secs(delay) + Duration::from_millis(jitter)).await;
            delay = (delay * 2).min(60);
        } else {
            delay = 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{application::realtime::Realtime, domain::LastTrade};
    use chrono::Utc;
    use serde_json::json;
    use tokio::{net::TcpListener, sync::Notify};
    use tokio_tungstenite::accept_async;

    #[tokio::test]
    async fn disconnect_discards_cached_prices_and_reconnects_with_current_subscriptions()
    -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let feed = Realtime::default();
        feed.set_symbols(vec!["OLD".into()]);
        let disconnected = Notify::new();
        let client = reconnect(
            "test",
            async || {
                let mut socket = Socket::open(&url, None).await?;
                let symbols = feed.subscriptions().borrow().clone();
                socket.json(&json!(symbols)).await?;
                loop {
                    let frame = socket.read().await?;
                    let trade = LastTrade {
                        price: frame["price"].as_i64().context("missing price")?.into(),
                        traded_at: Utc::now(),
                    };
                    feed.trade(frame["symbol"].as_str().context("missing symbol")?, trade);
                }
            },
            || {
                feed.clear_market();
                disconnected.notify_one();
            },
        );
        let peer = async {
            let mut socket = accept_async(listener.accept().await?.0).await?;
            assert_eq!(
                socket.next().await.context("no subscription")??.to_text()?,
                r#"["OLD"]"#
            );
            socket
                .send(Message::text(r#"{"symbol":"OLD","price":100}"#))
                .await?;
            feed.trade_notification().await;
            assert_eq!(feed.last_trade("OLD").unwrap().price, 100);
            socket.close(None).await?;
            disconnected.notified().await;
            assert!(feed.last_trade("OLD").is_none());
            feed.set_symbols(vec!["NEW".into()]);
            let mut socket = accept_async(listener.accept().await?.0).await?;
            assert_eq!(
                socket.next().await.context("no subscription")??.to_text()?,
                r#"["NEW"]"#
            );
            Ok::<(), anyhow::Error>(())
        };
        timeout(Duration::from_secs(8), async {
            tokio::select! {
                result = peer => result,
                result = client => result.and(Err(anyhow!("client exited"))),
            }
        })
        .await??;
        Ok(())
    }
}
