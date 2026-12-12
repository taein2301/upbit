use super::*;
use crate::{
    adapters::telegram::tests::{MockApi, me, message},
    application::{operator::HELP_TEXT, portfolio::tests::Venue},
    config::INTEGRATION_DATABASE_URL,
};
use serde_json::json;

#[tokio::test]
async fn telegram_command_logs_receipt_reply_and_delivery_result_once() -> Result<()> {
    // The logger is process-global. Capture the service's output in its own test process.
    const CHILD: &str = "TELEGRAM_COMMAND_LOG_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "application::service::telegram_tests::telegram_command_logs_receipt_reply_and_delivery_result_once", "--nocapture"])
            .env(CHILD, "1")
            .output()?;
        let log = String::from_utf8(output.stderr)?;
        assert!(output.status.success(), "{log}");
        let sequence = [
            "][INFO] 텔레그램 수신 · 업데이트=100 · 메시지=12 · /help",
            "][INFO] 텔레그램 답장 생성",
            "][INFO] 텔레그램 발신 완료 · 메시지=456",
        ];
        let mut rest = log.as_str();
        for event in sequence {
            rest = rest
                .split_once(event)
                .unwrap_or_else(|| panic!("missing {event}: {log}"))
                .1;
        }
        assert!(log.contains(&format!("][INFO] {}", HELP_TEXT.lines().nth(1).unwrap())));
        assert_eq!(log.matches("텔레그램 수신 · 업데이트=100").count(), 1);
        assert_eq!(log.matches("텔레그램 답장 생성").count(), 2);
        assert_eq!(log.matches("텔레그램 발신 완료").count(), 1);
        assert!(
            log.contains(
                "][WARN] 텔레그램 발신 실패 · 텔레그램 sendMessage (메시지 발신) · HTTP 403 error_code=452"
            )
        );
        assert!(!log.contains("mock-token") && !log.contains("private error description"));
        return Ok(());
    }

    crate::logging::LogLevel::Debug.install();
    let allowed = message(100, 12, 7, 7, "/help");
    let batch = vec![allowed.clone(), allowed, message(101, 13, 7, 7, "/help")];
    let api = MockApi::start(vec![
        me(),
        (200, json!({"ok":true,"result":batch})),
        (200, json!({"ok":true,"result":{"message_id":456}})),
        (
            403,
            json!({"ok":false,"error_code":452,"description":"private error description"}),
        ),
    ])
    .await?;
    let telegram = api.client(7).await?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("config.yaml");
    let schema = format!("test_telegram_log_{}", std::process::id());
    std::fs::write(
        &path,
        format!(
            "trading: {{mode: live, buy_enabled: false, sell_enabled: false}}\nbroker: {{adapter: spot, environment: test, account_key: acct, credentials_env: {INTEGRATION_DATABASE_URL}}}\nstorage: {{dsn_env: {INTEGRATION_DATABASE_URL}, schema: {schema}}}"
        ),
    )?;
    let mut config = Config::load(&path)?;
    let venue = Venue::holding("TEST", 1, 100, &schema);
    let mut rt = Runtime::configured(&config, &venue).await?;
    let mut store =
        OperatorStore::open(&config.storage, &rt.journal.account, &telegram, false).await?;
    let mut monitor = Monitor::default();
    let updates = telegram.poll(0).await?;
    let notices = Notifications::start(Some(telegram));
    for update in updates {
        handle_telegram_update(
            &update,
            &mut store,
            &mut rt,
            &mut monitor,
            &mut config,
            &notices,
        )
        .await?;
    }
    notices.drain().await;
    rt.shutdown().await
}

#[tokio::test]
async fn startup_notice_sends_the_common_asset_fields_in_order() -> Result<()> {
    use crate::{application::reports::StartupAssets, config::TelegramSettings};
    let api = MockApi::start(vec![
        me(),
        (200, json!({"ok":true,"result":{"message_id":2}})),
    ])
    .await?;
    let bot = api.client(7).await?;
    let settings = TelegramSettings {
        enabled: true,
        ..Default::default()
    };
    let assets = StartupAssets {
        canonical_account: "acct".into(),
        total: None,
        positions: Some("1234567.99".parse()?),
        buying_power: Some(0.into()),
    };
    let notice = notifications::startup_message(&settings, async { Ok(assets) }).await;
    let notices = Notifications::start(Some(bot));
    notices.publish(N::Startup, &notice, settings.mode, None);
    notices.drain().await;
    let requests = timeout(Duration::from_secs(5), api.requests).await???;
    let message = requests[1].1["text"]
        .as_str()
        .context("missing startup message")?;
    assert!(message.ends_with(&format!("🟢 서비스 시작 : {STARTUP_VERSION}\n계좌 총자산 : 확인불가\n보유 종목 평가액 : 1,234,567 원\n원화 매수 가능 금액 : 0 원")));
    let absent =
        notifications::startup_message(&settings, async { anyhow::bail!("unavailable") }).await;
    assert_eq!(absent.matches(" : 확인불가").count(), 3);
    for muted in [
        TelegramSettings::default(),
        TelegramSettings {
            enabled: true,
            mode: crate::adapters::telegram::NotificationMode::Simple,
            ..Default::default()
        },
    ] {
        let title =
            notifications::startup_message(&muted, async { panic!("unexpected account query") })
                .await;
        assert_eq!(title, format!("🟢 서비스 시작 : {STARTUP_VERSION}"));
    }
    Ok(())
}
