use std::process::Command;

fn bot_command() -> Command {
    Command::new(env!("CARGO_BIN_EXE_upbit"))
}

#[test]
fn help_and_version_work_without_configuration() {
    let help = bot_command().arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("start"));
    let version = bot_command().arg("--version").output().unwrap();
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8(version.stdout).unwrap().trim(),
        concat!("upbit ", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn start_uses_an_explicit_config_before_the_default() {
    let output = bot_command()
        .args(["start", "--config", "missing-explicit.yaml"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing-explicit.yaml"));
}

#[test]
fn invalid_trading_mode_exits_without_printing_credentials() {
    use std::io::Write;
    let mut config = tempfile::NamedTempFile::new().unwrap();
    write!(
        config,
        "{}",
        std::fs::read_to_string("config.yaml")
            .unwrap()
            .replace("mode: live", "mode: paper")
    )
    .unwrap();
    let output = bot_command()
        .args(["start", "--config"])
        .arg(config.path())
        .env("UPBIT_CREDENTIALS", "credential-that-must-be-redacted")
        .env(
            "UPBIT_DATABASE_URL",
            "postgres://secret-user:secret-password@localhost/db",
        )
        .output()
        .unwrap();
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(!output.status.success());
    assert!(error.contains("trading.mode"));
    assert!(!error.contains("credential-that-must-be-redacted"));
    assert!(!error.contains("secret-password"));
}

#[test]
fn start_and_ctl_read_config_yaml_in_the_project_directory() {
    let project = tempfile::tempdir().unwrap();
    std::fs::write(project.path().join("config.yaml"), "[").unwrap();
    for args in [vec!["start"], vec!["ctl", "status"]] {
        let output = bot_command()
            .current_dir(project.path())
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("invalid YAML"));
    }
}

#[cfg(not(feature = "fixture-broker"))]
#[test]
fn default_build_rejects_the_replay_adapter() {
    let help = bot_command().arg("--help").output().unwrap();
    assert!(!String::from_utf8_lossy(&help.stdout).contains("replay-quotes"));
    let output = bot_command()
        .args(["start", "--config", "test/fixture.yaml"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("fixture-broker Cargo feature"));
}

#[cfg(feature = "fixture-broker")]
#[test]
fn replay_uses_recorded_arrival_times_and_rejects_out_of_order_input() {
    let play = |path: &std::path::Path| {
        bot_command()
            .args(["replay-quotes", "--symbol", "TEST", "--input"])
            .arg(path)
            .env_remove("UPBIT_INTEGRATION_DATABASE_URL")
            .output()
            .unwrap()
    };
    let sample = std::path::Path::new("docs/fixtures/market-quotes.jsonl");
    let output = play(sample);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let valid: Vec<_> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["valid"]
                .as_bool()
                .unwrap()
        })
        .collect();
    assert_eq!(valid, [true, false, false, true]);
    let reversed = tempfile::NamedTempFile::new().unwrap();
    let original = std::fs::read_to_string(sample).unwrap();
    std::fs::write(
        reversed.path(),
        original.lines().rev().collect::<Vec<_>>().join("\n"),
    )
    .unwrap();
    let output = play(reversed.path());
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("out-of-order"));
}

#[cfg(feature = "fixture-broker")]
#[test]
fn fixture_cannot_fall_back_to_the_operational_database() {
    let output = bot_command()
        .args(["start", "--config", "test/fixture.yaml"])
        .env_remove("UPBIT_INTEGRATION_DATABASE_URL")
        .env("UPBIT_FIXTURE_CREDENTIALS", "fixture-only")
        .env("UPBIT_DATABASE_URL", "postgresql://127.0.0.1/production")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("storage.dsn_env"));
}

#[test]
fn start_applies_logging_settings_and_cli_overrides_to_both_outputs() -> anyhow::Result<()> {
    let home = tempfile::tempdir()?;
    let config = home.path().join("config.yaml");
    let file = home.path().join("logs/test-bot.log");
    let yaml = r#"
app: {name: test-bot, log_level: debug}
logging: {level: INFO, format: '{level}|{message}', rotation: '08:30'}
trading: {mode: live}
broker: {adapter: unregistered, credentials_env: TEST_CREDENTIALS}
storage: {dsn_env: TEST_DSN, schema: test}
"#;
    std::fs::write(&config, yaml)?;
    let start = |args: &[&str]| {
        bot_command()
            .arg("start")
            .args(args)
            .arg("--config")
            .arg(&config)
            .env("HOME", home.path())
            .env("TEST_CREDENTIALS", "unused")
            .env("TEST_DSN", "postgresql://localhost/unused")
            .output()
    };
    // An unregistered broker exits before any broker connection or database access.
    let normal = start(&[])?;
    assert!(!normal.status.success());
    let version = trading_runtime::application::service::STARTUP_VERSION;
    let digits = version.strip_prefix('V').expect("version starts with V");
    assert!(digits.len() == 8 && digits.bytes().all(|c| c.is_ascii_digit()));
    let startup = format!("CRITICAL|서비스 기동 시작 · test-bot · 버전={version}\n");
    assert!(normal.stderr.starts_with(startup.as_bytes()));
    assert_eq!(std::fs::read(&file)?, normal.stderr);
    let debug = start(&["--log-level", "DEBUG"])?;
    assert!(
        debug
            .stderr
            .starts_with("DEBUG|서비스 설정 검증 완료 · test-bot\n".as_bytes())
    );
    assert_eq!(
        std::fs::read(&file)?,
        [normal.stderr, debug.stderr].concat()
    );

    let expired = file.with_extension("log_20000101");
    std::fs::write(&expired, "expired")?;
    std::fs::write(
        &config,
        yaml.replace(
            "rotation: '08:30'",
            "rotation: '100 KB', retention: '5 days'",
        ),
    )?;
    let with_retention = start(&[])?;
    assert!(with_retention.stderr.starts_with(b"CRITICAL|"));
    assert!(!expired.exists());

    let legacy = yaml
        .lines()
        .filter(|line| !line.starts_with("logging:"))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&config, legacy)?;
    let legacy = start(&[])?;
    assert!(
        String::from_utf8(legacy.stderr)?.contains("][DEBUG] 서비스 설정 검증 완료 · test-bot")
    );

    std::fs::write(&config, yaml.replace("08:30", "24:00"))?;
    let invalid = start(&[])?;
    assert!(!invalid.status.success());
    assert!(String::from_utf8(invalid.stderr)?.contains("logging.rotation"));
    Ok(())
}
