//! Loopback HTTP adapter for the account owner's serialized, audited control commands.
use super::control::{self, ControlCommand};
use crate::application::{PortfolioReply, PortfolioStatus};
use anyhow::{Context, Result};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{future::pending, net::Ipv4Addr, num::NonZeroU16, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    task::JoinSet,
    time::timeout,
};

pub(crate) const BUY_REQUEST_REASON: &str = "로컬 API 종목 매수 요청";
pub(crate) const MUSE_BUY_REQUEST_REASON: &str = "Muse 비트코인 매수 요청";

const MAX_HEADERS: usize = 8192;
const MAX_BODY: usize = 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct LocalApi {
    listener: Option<(TcpListener, Arc<str>)>,
    schema: Arc<str>,
}

impl LocalApi {
    pub async fn bind(port: Option<NonZeroU16>, schema: &str) -> Result<Self> {
        let listener = match port {
            Some(port) => Some((
                TcpListener::bind((Ipv4Addr::LOCALHOST, port.get()))
                    .await
                    .with_context(|| format!("cannot bind local order API on 127.0.0.1:{port}"))?,
                control::http_authorization(schema)?.into(),
            )),
            None => None,
        };
        Ok(Self {
            listener,
            schema: schema.into(),
        })
    }

    pub async fn serve(self) -> Result<()> {
        let Some((listener, authorization)) = self.listener else {
            return pending().await;
        };
        let port = listener.local_addr()?.port();
        let mut requests = JoinSet::new();
        loop {
            tokio::select! {
                _ = requests.join_next(), if !requests.is_empty() => (),
                incoming = listener.accept(), if requests.len() < 16 => {
                    let (mut stream, _) = match incoming {
                        Ok(connection) => connection,
                        Err(error) => {
                            log::warn!("로컬 주문 API 연결 수신 실패 · {error}");
                            tokio::time::sleep(Duration::from_millis(250)).await;
                            continue;
                        }
                    };
                    let schema = self.schema.clone();
                    let authorization = authorization.clone();
                    requests.spawn(async move {
                        let _ = handle(&mut stream, port, &authorization, |command| async move {
                            let reason = match command {
                                ControlCommand::MuseBuyBtc => MUSE_BUY_REQUEST_REASON,
                                ControlCommand::MuseSellBtc => "Muse 비트코인 매도 요청",
                                ControlCommand::Buy { .. } => BUY_REQUEST_REASON,
                                _ => "로컬 API 전량 매도 요청",
                            };
                            control::request_with_reason(&schema, &command, Some(reason.into())).await
                        }).await;
                    });
                }
            }
        }
    }
}

type BadRequest = (StatusCode, &'static str);
const INVALID: BadRequest = (StatusCode::BAD_REQUEST, "잘못된 요청입니다");

fn header<'a>(headers: &[httparse::Header<'a>], name: &str) -> Result<Option<&'a str>, BadRequest> {
    let mut matches = headers.iter().filter(|h| h.name.eq_ignore_ascii_case(name));
    let value = matches
        .next()
        .map(|h| std::str::from_utf8(h.value))
        .transpose()
        .map_err(|_| INVALID)?;
    if matches.next().is_some() {
        return Err(INVALID);
    }
    Ok(value)
}

async fn read_command(
    stream: &mut (impl AsyncRead + Unpin),
    port: u16,
    authorization: &str,
) -> Result<ControlCommand, BadRequest> {
    let mut buf = [0; MAX_HEADERS];
    let mut used = 0;
    let end = loop {
        if used == buf.len() {
            return Err((
                StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
                "요청 헤더가 너무 깁니다",
            ));
        }
        let n = stream.read(&mut buf[used..]).await.map_err(|_| INVALID)?;
        if n == 0 {
            return Err(INVALID);
        }
        let start = used.saturating_sub(3);
        used += n;
        if let Some(offset) = buf[start..used].windows(4).position(|s| s == b"\r\n\r\n") {
            break start + offset + 4;
        }
    };
    let mut slots = [httparse::EMPTY_HEADER; 32];
    let mut request = httparse::Request::new(&mut slots);
    if request.parse(&buf[..end]).map_err(|_| INVALID)? != httparse::Status::Complete(end) {
        return Err(INVALID);
    }
    let headers = &request.headers;
    let host = header(headers, "Host")?.ok_or(INVALID)?;
    let local = host.eq_ignore_ascii_case(&format!("localhost:{port}"))
        || host == format!("127.0.0.1:{port}")
        || (port == 80 && (host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1"));
    if !local
        || header(headers, "Origin")?
            .is_some_and(|origin| !origin.eq_ignore_ascii_case(&format!("http://{host}")))
        || header(headers, "Sec-Fetch-Site")?
            .is_some_and(|site| !matches!(site, "same-origin" | "none"))
    {
        return Err((StatusCode::FORBIDDEN, "로컬 요청만 허용합니다"));
    }
    if header(headers, "Authorization")? != Some(authorization) {
        return Err((StatusCode::UNAUTHORIZED, "로컬 주문 API 인증이 필요합니다"));
    }
    if request.method != Some("POST") {
        return Err((StatusCode::METHOD_NOT_ALLOWED, "POST를 사용하세요"));
    }
    let buy = match request.path {
        Some("/buy") => true,
        Some("/sell" | "/muse/buy" | "/muse/sell") => false,
        _ => return Err((StatusCode::NOT_FOUND, "경로를 찾을 수 없습니다")),
    };
    if header(headers, "Transfer-Encoding")?.is_some() {
        return Err(INVALID);
    }
    let raw_length = header(headers, "Content-Length")?.unwrap_or("0");
    if !raw_length.bytes().all(|b| b.is_ascii_digit()) {
        return Err(INVALID);
    }
    let length: usize = raw_length.parse().map_err(|_| INVALID)?;
    if length > MAX_BODY {
        return Err((StatusCode::PAYLOAD_TOO_LARGE, "요청 본문이 너무 깁니다"));
    }
    if used - end > length {
        return Err(INVALID);
    }
    let mime =
        header(headers, "Content-Type")?.map(|value| value.split(';').next().unwrap_or("").trim());
    if mime.is_some_and(|value| !value.eq_ignore_ascii_case("application/json"))
        || (length > 0 && mime.is_none())
    {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "application/json을 사용하세요",
        ));
    }
    let empty_command = match request.path {
        Some("/muse/buy") => ControlCommand::MuseBuyBtc,
        Some("/muse/sell") => ControlCommand::MuseSellBtc,
        _ => ControlCommand::Sell,
    };
    if length == 0 {
        return if buy { Err(INVALID) } else { Ok(empty_command) };
    }
    let mut body = vec![0; length];
    body[..used - end].copy_from_slice(&buf[end..used]);
    stream
        .read_exact(&mut body[used - end..])
        .await
        .map_err(|_| INVALID)?;
    if buy {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Buy {
            symbol: String,
        }
        let input: Buy = serde_json::from_slice(&body).map_err(|_| INVALID)?;
        let symbol = input.symbol.trim();
        if symbol.is_empty() || input.symbol.chars().any(char::is_control) {
            return Err(INVALID);
        }
        Ok(ControlCommand::Buy {
            symbol: symbol.into(),
        })
    } else if serde_json::from_slice::<Value>(&body).ok() == Some(json!({})) {
        Ok(empty_command)
    } else {
        Err(INVALID)
    }
}

async fn handle(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    port: u16,
    authorization: &str,
    execute: impl AsyncFnOnce(ControlCommand) -> Result<String>,
) -> Result<()> {
    let command = timeout(IO_TIMEOUT, read_command(stream, port, authorization))
        .await
        .unwrap_or(Err((
            StatusCode::REQUEST_TIMEOUT,
            "요청 수신 시간이 초과됐습니다",
        )));
    let (status, body) = match command {
        Err((code, message)) => (code, json!({"status":"error","message":message})),
        Ok(command) => match execute(command).await {
            Ok(text) => match serde_json::from_str::<PortfolioReply>(&text) {
                Ok(result) => {
                    let code = match result.status {
                        PortfolioStatus::Accepted
                        | PortfolioStatus::Pending
                        | PortfolioStatus::Unknown => StatusCode::ACCEPTED,
                        PortfolioStatus::Rejected | PortfolioStatus::Blocked => {
                            StatusCode::CONFLICT
                        }
                        PortfolioStatus::Unchanged => StatusCode::OK,
                    };
                    (code, serde_json::to_value(result)?)
                }
                Err(_) => (
                    StatusCode::BAD_GATEWAY,
                    json!({"status":"unknown","message":"거래 서비스 응답 형식을 확인할 수 없습니다"}),
                ),
            },
            Err(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"status":"unknown","message":"거래 서비스 응답을 확인할 수 없습니다. 재호출 전에 주문 내역을 확인하세요."}),
            ),
        },
    };
    let body = serde_json::to_vec(&body)?;
    let allow = if status == StatusCode::METHOD_NOT_ALLOWED {
        "Allow: POST\r\n"
    } else {
        ""
    };
    let head = format!(
        "HTTP/1.1 {} {}\r\n{allow}Content-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n",
        status.as_u16(),
        status.canonical_reason().unwrap_or(""),
        body.len()
    );
    timeout(IO_TIMEOUT, async {
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(&body).await?;
        stream.shutdown().await
    })
    .await??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn exchange(
        method: &str,
        path: &str,
        host: &str,
        extra: &str,
        body: &str,
    ) -> (String, Option<ControlCommand>) {
        let auth = if extra.starts_with("Authorization:") || extra == "X-No-Auth: 1\r\n" {
            ""
        } else {
            "Authorization: Bearer test\r\n"
        };
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{auth}{extra}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let (mut client, mut server) = tokio::io::duplex(8192);
        client.write_all(request.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        let mut called = None;
        handle(&mut server, 18773, "Bearer test", async |command| {
            called = Some(command);
            Ok(
                json!({"status":"accepted","message":"주문 접수","order_id":"test-order"})
                    .to_string(),
            )
        })
        .await
        .unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        (response, called)
    }

    #[tokio::test]
    async fn lost_control_reply_preserves_order_uncertainty() {
        let (mut client, mut server) = tokio::io::duplex(8192);
        client.write_all(b"POST /sell HTTP/1.1\r\nHost: localhost:18773\r\nAuthorization: Bearer test\r\n\r\n").await.unwrap();
        client.shutdown().await.unwrap();
        handle(&mut server, 18773, "Bearer test", async |_| {
            Err(control::RemoteError("audit update failed".into()).into())
        })
        .await
        .unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 503"));
        let (_, body) = response.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(body).unwrap()["status"],
            "unknown"
        );
    }

    #[tokio::test]
    async fn local_post_dispatches_only_the_requested_market_operation() {
        let host = "127.0.0.1:18773";
        for (path, body, expected) in [
            (
                "/buy",
                r#"{"symbol":"이더리움"}"#,
                ControlCommand::Buy {
                    symbol: "이더리움".into(),
                },
            ),
            ("/sell", "", ControlCommand::Sell),
            ("/sell", "{}", ControlCommand::Sell),
            ("/muse/buy", "", ControlCommand::MuseBuyBtc),
            ("/muse/sell", "", ControlCommand::MuseSellBtc),
        ] {
            let (response, called) = exchange("POST", path, host, "", body).await;
            assert_eq!(called, Some(expected));
            assert!(response.starts_with("HTTP/1.1 202"));
            assert!(response.contains("test-order"));
        }
        for (method, path, authority, extra, body, code) in [
            ("POST", "/sell", host, "X-No-Auth: 1\r\n", "", 401),
            (
                "POST",
                "/sell",
                host,
                "Authorization: Bearer invalid\r\n",
                "",
                401,
            ),
            ("GET", "/sell", host, "", "", 405),
            ("POST", "/buy", host, "", "{}", 400),
            (
                "POST",
                "/buy",
                host,
                "",
                r#"{"symbol":"A","quantity":1}"#,
                400,
            ),
            ("POST", "/sell", host, "", r#"{"symbol":"A"}"#, 400),
            ("POST", "/sell", "example.org:18773", "", "", 403),
            (
                "POST",
                "/sell",
                host,
                "Origin: https://example.org\r\n",
                "",
                403,
            ),
            ("POST", "/sell", host, "Content-Length: 0\r\n", "", 400),
        ] {
            let (response, called) = exchange(method, path, authority, extra, body).await;
            assert_eq!(called, None);
            assert!(response.starts_with(&format!("HTTP/1.1 {code}")));
        }
    }
}
