use super::*;
use crate::{
    application::operator::OperatorCommand,
    config::{INTEGRATION_DATABASE_URL, Storage},
};
use sqlx::{Connection, PgConnection};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinHandle,
};

pub(crate) struct MockApi {
    base: String,
    pub(crate) requests: JoinHandle<Result<Vec<(String, Value)>>>,
}

impl MockApi {
    pub(crate) async fn start(responses: Vec<(u16, Value)>) -> Result<Self> {
        let server = TcpListener::bind(("127.0.0.1", 0)).await?;
        let base = format!("http://{}", server.local_addr()?);
        let requests = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, response) in responses {
                let (socket, _) = server.accept().await?;
                let mut stream = BufReader::new(socket);
                let mut line = String::new();
                stream.read_line(&mut line).await?;
                let path = line
                    .split_whitespace()
                    .nth(1)
                    .context("missing request path")?
                    .to_owned();
                let mut length = None;
                loop {
                    line.clear();
                    ensure!(stream.read_line(&mut line).await? > 0, "unexpected EOF");
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = Some(value.trim().parse::<usize>()?);
                    }
                }
                let mut body = vec![0; length.context("missing length")?];
                stream.read_exact(&mut body).await?;
                requests.push((path, serde_json::from_slice(&body)?));
                let body = response.to_string();
                let response = format!(
                    "HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.get_mut().write_all(response.as_bytes()).await?;
            }
            Ok(requests)
        });
        Ok(Self { base, requests })
    }

    pub(crate) async fn client(&self, chat: i64) -> Result<Telegram> {
        Telegram::connect_at(&self.base, "501:mock-token", chat, "ToSs-주식봇").await
    }
}

pub(crate) fn me() -> (u16, Value) {
    (
        200,
        json!({"ok":true, "result":{"id":501,"username":"ExampleBot","is_bot":true}}),
    )
}

#[tokio::test]
async fn telegram_distinguishes_http_status_from_the_code_in_the_body() -> Result<()> {
    for (status, body, expected) in [
        (
            200,
            json!({"ok":false,"error_code":502}),
            "HTTP 200 error_code=502",
        ),
        (
            502,
            json!({"ok":false,"error_code":451}),
            "HTTP 502 error_code=451",
        ),
        (
            403,
            json!({"description":"private error description"}),
            "HTTP 403",
        ),
    ] {
        let api = MockApi::start(vec![(status, body)]).await?;
        let error = api.client(7).await.err().context("expected rejection")?;
        assert_eq!(
            error.to_string(),
            format!("텔레그램 getMe (봇 인증 확인) · {expected}")
        );
        api.requests.await??;
    }
    Ok(())
}

#[tokio::test]
async fn polling_retries_gateway_errors_and_limits_repeated_warnings() -> Result<()> {
    let api = MockApi::start(vec![
        me(),
        (502, json!({})),
        (200, json!({"ok":true,"result":[{"update_id":101}]})),
    ])
    .await?;
    let telegram = api.client(7).await?;
    let updates = telegram.poll(100).await?;
    assert_eq!(updates[0].update_id, 101);
    let now = Instant::now();
    assert!(!telegram.should_warn_gateway(now));
    assert!(telegram.should_warn_gateway(now + Duration::from_secs(60)));
    assert!(!telegram.should_warn_gateway(now + Duration::from_secs(119)));
    let requests = api.requests.await??;
    assert_eq!(requests.len(), 3);
    assert!(requests[0].0.ends_with("/getMe"));
    assert!(requests[1].0.ends_with("/getUpdates"));
    assert_eq!(requests[1], requests[2]);
    assert_eq!(requests[1].1["offset"], 100);
    assert_eq!(requests[1].1["allowed_updates"], json!(["message"]));
    Ok(())
}

#[tokio::test]
async fn quiet_hours_and_modes_filter_alerts_while_replies_reach_the_configured_chat() -> Result<()>
{
    let sent = (200, json!({"ok":true,"result":{"message_id":11}}));
    let api = MockApi::start(vec![me(), sent.clone(), sent]).await?;
    let telegram = api.client(7).await?;
    let quiet = QuietHours::new("Asia/Seoul", "23:00", "06:00")?;
    let midnight: DateTime<Utc> = "2025-03-09T15:00:00Z".parse()?;
    let morning: DateTime<Utc> = "2025-03-09T21:00:00Z".parse()?;
    use NotificationKind::*;
    for mode in [NotificationMode::Simple, NotificationMode::Full] {
        assert!(
            !telegram
                .notify(OrderAccepted, "주문 접수", mode, None, morning)
                .await?
        );
    }
    assert!(
        !telegram
            .notify(
                OrderUnknown,
                "미확정",
                NotificationMode::Full,
                Some(&quiet),
                midnight
            )
            .await?
    );
    assert!(
        !telegram
            .notify(
                Filled,
                "체결",
                NotificationMode::Simple,
                Some(&quiet),
                morning
            )
            .await?
    );
    telegram.reply("상태: ready").await?;
    assert!(
        telegram
            .notify(
                OrderUnknown,
                "미확정",
                NotificationMode::Simple,
                Some(&quiet),
                morning
            )
            .await?
    );
    let requests = api.requests.await??;
    assert_eq!(
        requests[1].1,
        json!({"chat_id":7,"text":"[TOSS-주식봇]\n상태: ready"})
    );
    assert_eq!(
        requests[2].1,
        json!({"chat_id":7,"text":"[TOSS-주식봇]\n미확정"})
    );
    Ok(())
}

pub(crate) fn message(update: i64, message: i64, chat: i64, sender: i64, text: &str) -> Value {
    json!({"update_id":update, "message":{"message_id":message, "date":1_700_000_000,
           "chat":{"id":chat,"type":if chat > 0 {"private"} else {"group"}},
           "from":{"id":sender,"is_bot":false},"text":text}})
}

#[tokio::test]
async fn only_authorized_commands_are_claimed_and_restart_keeps_offsets_control_and_deduplication()
-> Result<()> {
    let api = MockApi::start(vec![me(), me()]).await?;
    let private = api.client(7).await?;
    let group = api.client(-31).await?;
    api.requests.await??;

    let schema = format!(
        "upbit_operator_{}_{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let dsn = std::env::var(INTEGRATION_DATABASE_URL)
        .expect("a disposable PostgreSQL database is required");
    let storage = Storage::new(dsn.clone(), schema.clone())?;
    let mut db = PgConnection::connect(&dsn).await?;
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&mut db)
        .await?;
    sqlx::query(&format!("SET search_path TO \"{schema}\""))
        .execute(&mut db)
        .await?;
    sqlx::migrate!().run(&mut db).await?;

    let now = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let mut room = OperatorStore::open(&storage, "broker:test:one", &group, true).await?;
    let status = serde_json::from_value(message(90, 117, -31, 123, "/status@ExampleBot"))?;
    assert_eq!(
        room.accept(&status, now).await?.unwrap().command,
        OperatorCommand::Status
    );
    for (index, text) in [
        "/stop",
        "/start",
        "/reload",
        "/reconcile",
        "x TEST",
        "TEST",
        "/help@AnotherBot",
    ]
    .into_iter()
    .enumerate()
    {
        let id = 91 + index as i64;
        let update = serde_json::from_value(message(id, id, -31, 123, text))?;
        assert!(room.accept(&update, now).await?.is_none(), "{text}");
    }
    assert!(!room.buys_stopped().await?);
    drop(room);

    let mut owner = OperatorStore::open(&storage, "broker:test:one", &private, true).await?;
    let mut forwarded = message(102, 12, 7, 7, "/stop");
    forwarded["message"]["forward_origin"] = json!({"type":"user"});
    let mut bot_sender = message(103, 13, 7, 7, "/stop");
    bot_sender["message"]["from"]["is_bot"] = json!(true);
    let edited = json!({"update_id":104,"edited_message":message(104,14,7,7,"/stop")["message"]});
    for skipped in [
        message(100, 10, 8, 8, "/help"),
        message(101, 11, 7, 8, "/stop"),
        forwarded,
        bot_sender,
        edited,
    ] {
        assert!(
            owner
                .accept(&serde_json::from_value(skipped)?, now)
                .await?
                .is_none()
        );
    }
    assert!(!owner.buys_stopped().await?);
    let stop = serde_json::from_value(message(105, 15, 7, 7, "/stop"))?;
    let request = owner.accept(&stop, now).await?.unwrap();
    assert_eq!(request.command, OperatorCommand::SetBuyStop(true));
    // Crash after claiming the update and before the runtime can reply.
    drop(owner);
    assert!(load_buy_stop(&storage, "broker:test:one").await?);
    assert!(!load_buy_stop(&storage, "broker:test:two").await?);
    let mut owner = OperatorStore::open(&storage, "broker:test:one", &private, true).await?;
    assert_eq!(owner.offset().await?, 106);
    assert!(owner.accept(&stop, now).await?.is_none());
    let duplicate_with_new_update = serde_json::from_value(message(106, 15, 7, 7, "/start"))?;
    assert!(
        owner
            .accept(&duplicate_with_new_update, now)
            .await?
            .is_none()
    );
    assert!(owner.buys_stopped().await?);
    let resume = serde_json::from_value(message(107, 16, 7, 7, "/start"))?;
    let request = owner.accept(&resume, now).await?.unwrap();
    assert_eq!(request.command, OperatorCommand::SetBuyStop(false));
    owner.finish(&request, "재개").await?;
    assert!(!owner.buys_stopped().await?);
    let order = serde_json::from_value(message(108, 17, 7, 7, "x TEST"))?;
    let mut other = OperatorStore::open(&storage, "broker:test:one", &private, true).await?;
    let (a, b) = tokio::try_join!(owner.accept(&order, now), other.accept(&order, now))?;
    let unique: Vec<_> = a.into_iter().chain(b).collect();
    assert_eq!(unique.len(), 1);
    assert_eq!(
        unique[0].command,
        OperatorCommand::EmergencySell("TEST".into())
    );

    // A failure while reserving the command must roll back the offset.
    sqlx::query("ALTER TABLE operator_requests ADD CHECK (command != 'manual_buy')")
        .execute(&mut db)
        .await?;
    let buy = serde_json::from_value(message(109, 18, 7, 7, "TEST"))?;
    assert!(owner.accept(&buy, now).await.is_err());
    assert_eq!(owner.offset().await?, 109);
    drop((owner, other));
    sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .execute(&mut db)
        .await?;
    Ok(())
}

#[tokio::test]
async fn failed_requests_keep_token_and_telegram_response_body_out_of_errors() -> Result<()> {
    let api = MockApi::start(vec![(
        401,
        json!({"description":"sensitive echo","ok":false}),
    )])
    .await?;
    let error = api
        .client(7)
        .await
        .err()
        .expect("failed authorization")
        .to_string();
    assert!(error.contains("401"));
    assert!(!error.contains("mock-token") && !error.contains("sensitive"));
    api.requests.await??;
    Ok(())
}
