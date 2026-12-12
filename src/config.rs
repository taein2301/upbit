use crate::domain::PriceExit;
use crate::{
    adapters::telegram::{NotificationMode, QuietHours},
    application::{OrderLimits, OrderPolicy, reports::ReportSchedule},
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::path::PathBuf;
use std::{env, fs, path::Path};

pub const INTEGRATION_DATABASE_URL: &str = "UPBIT_INTEGRATION_DATABASE_URL";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    local_api_port: Option<std::num::NonZeroU16>,
    #[serde(default)]
    app: AppSettings,
    #[serde(default)]
    logging: crate::logging::LoggingSettings,
    #[serde(default)]
    telegram: TelegramSettings,
    #[serde(default)]
    reports: ReportSettings,
    strategy: Option<PriceExit>,
    trading: Trading,
    broker: BrokerConfig,
    storage: FileStorage,
}

impl FileConfig {
    fn read(path: &Path) -> Result<(Self, String)> {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("cannot read configuration {}", path.display()))?;
        // Parser diagnostics can include raw YAML and inline credentials.
        let file = serde_yaml_ng::from_str(&contents)
            .map_err(|_| anyhow::anyhow!("invalid YAML configuration or unsupported fields"))?;
        Ok((file, contents))
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct AppSettings {
    name: Option<String>,
    log_level: crate::logging::LogLevel,
}
impl Default for AppSettings {
    fn default() -> Self {
        Self {
            name: None,
            log_level: crate::logging::LogLevel::Info,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TelegramSettings {
    pub enabled: bool,
    pub mode: NotificationMode,
    pub token_env: Option<String>,
    pub chat_id_env: Option<String>,
    pub quiet_hours: Option<QuietHours>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ReportSettings {
    timezone: Option<String>,
    daily: Option<String>,
    evening: Option<String>,
}

impl ReportSettings {
    fn schedule(&self) -> Result<ReportSchedule> {
        let mut schedule = ReportSchedule::default();
        if let Some(zone) = &self.timezone {
            schedule.timezone = zone
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid report IANA timezone"))?;
        }
        if let Some(time) = &self.daily {
            schedule.daily = chrono::NaiveTime::parse_from_str(time, "%H:%M")
                .context("invalid daily report time")?;
        }
        if let Some(time) = &self.evening {
            schedule.evening = chrono::NaiveTime::parse_from_str(time, "%H:%M")
                .context("invalid evening report time")?;
        }
        ensure!(
            schedule.evening > schedule.daily,
            "evening report must follow daily report"
        );
        Ok(schedule)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Trading {
    mode: String,
    #[serde(default)]
    buy_enabled: bool,
    #[serde(default = "enabled")]
    sell_enabled: bool,
    limits: Option<OrderLimits>,
}

fn enabled() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerConfig {
    pub adapter: String,
    #[serde(default = "live_environment")]
    pub environment: String,
    pub account_key: Option<String>,
    credentials_env: String,
}

fn live_environment() -> String {
    "production".to_owned()
}

impl BrokerConfig {
    pub fn selected_account(&self) -> Option<&str> {
        self.account_key
            .as_deref()
            .filter(|key| !key.trim().is_empty() && *key != "replace-with-registered-account")
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileStorage {
    dsn_env: String,
    schema: String,
}

impl FileStorage {
    fn resolve(self) -> Result<Storage> {
        let dsn = required_env(&self.dsn_env, "storage.dsn_env")?;
        Storage::new(dsn, self.schema)
    }
}

pub struct Config {
    pub local_api_port: Option<std::num::NonZeroU16>,
    path: PathBuf,
    fixed_settings: serde_yaml_ng::Value,
    pub name: String,
    pub log_level: crate::logging::LogLevel,
    pub logging: crate::logging::LoggingSettings,
    pub telegram: TelegramSettings,
    pub telegram_credentials: Option<(String, i64)>,
    pub report_schedule: ReportSchedule,
    pub broker: BrokerConfig,
    pub credentials: String,
    pub storage: Storage,
    pub policy: OrderPolicy,
    pub strategy: PriceExit,
}

#[derive(Clone)]
pub struct Storage {
    dsn: String,
    schema: String,
}

impl Storage {
    /// Read database settings without requiring broker or Telegram credentials.
    pub fn from_config(path: &Path) -> Result<Self> {
        let (file, _) = FileConfig::read(path)?;
        file.storage.resolve()
    }

    pub fn new(dsn: String, schema: String) -> Result<Self> {
        ensure!(!dsn.trim().is_empty(), "empty PostgreSQL connection URL");
        let mut bytes = schema.bytes();
        ensure!(
            schema.len() <= 63
                && bytes
                    .next()
                    .is_some_and(|c| c.is_ascii_lowercase() || c == b'_')
                && bytes.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
                && !schema.starts_with("pg_")
                && schema != "information_schema",
            "invalid PostgreSQL schema name"
        );
        Ok(Self { dsn, schema })
    }
    pub fn schema(&self) -> &str {
        &self.schema
    }
    pub fn connection_options(&self) -> Result<sqlx::postgres::PgConnectOptions> {
        self.dsn
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid PostgreSQL connection URL"))
    }

    /// Explicit login password in the DSN, used only when provisioning a missing role.
    pub fn configured_password(&self) -> Result<Option<String>> {
        let url = reqwest::Url::parse(&self.dsn)
            .map_err(|_| anyhow::anyhow!("invalid PostgreSQL connection URL"))?;
        // PostgreSQL URI query parameters override credentials in the authority.
        if let Some((_, value)) = url
            .query_pairs()
            .filter(|(key, _)| key == "password")
            .last()
        {
            return Ok(Some(value.into_owned()));
        }
        url.password()
            .map(|value| {
                percent_encoding::percent_decode_str(value)
                    .decode_utf8()
                    .map(|password| password.into_owned())
                    .context("invalid database password encoding")
            })
            .transpose()
    }
}

fn required_env(name: &str, field: &str) -> Result<String> {
    let mut bytes = name.bytes();
    ensure!(
        bytes
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
            && bytes.all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        "invalid environment variable name for {field}"
    );
    env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .with_context(|| format!("missing environment variable for {field}"))
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let (file, contents) = FileConfig::read(path)?;
        ensure!(file.trading.mode == "live", "trading.mode must be live");
        ensure!(
            [&file.broker.adapter, &file.broker.environment]
                .iter()
                .all(|s| !s.trim().is_empty()),
            "broker identity settings are required"
        );
        if file.broker.environment != "production" {
            ensure!(
                file.broker.selected_account().is_some(),
                "broker.account_key is required outside production"
            );
        }
        if file.broker.adapter == "fixture" {
            ensure!(
                cfg!(feature = "fixture-broker"),
                "fixture adapter requires the fixture-broker Cargo feature"
            );
            ensure!(
                file.broker.environment == "test"
                    && file.storage.dsn_env == INTEGRATION_DATABASE_URL,
                "fixture replay requires the test environment and UPBIT_INTEGRATION_DATABASE_URL"
            );
        }
        let name = file
            .app
            .name
            .clone()
            .unwrap_or_else(|| file.broker.adapter.clone());
        ensure!(
            !name.trim().is_empty() && !name.chars().any(char::is_control),
            "invalid app name"
        );
        let strategy = file.strategy.unwrap_or_default();
        strategy.validate()?;
        let telegram_credentials = if file.telegram.enabled {
            let token = required_env(
                file.telegram
                    .token_env
                    .as_deref()
                    .context("missing telegram.token_env")?,
                "telegram.token_env",
            )?;
            let chat = required_env(
                file.telegram
                    .chat_id_env
                    .as_deref()
                    .context("missing telegram.chat_id_env")?,
                "telegram.chat_id_env",
            )?;
            let id: i64 = chat.parse().context("invalid Telegram chat ID")?;
            ensure!(id != 0, "invalid Telegram chat ID");
            Some((token, id))
        } else {
            None
        };
        let mut fixed_settings: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&contents).map_err(|_| anyhow::anyhow!("invalid YAML"))?;
        for (section, field) in [
            ("trading", "buy_enabled"),
            ("trading", "sell_enabled"),
            ("telegram", "mode"),
            ("strategy", "stop_loss_pct"),
            ("strategy", "take_profit_pct"),
        ] {
            if let Some(map) = fixed_settings
                .get_mut(section)
                .and_then(|s| s.as_mapping_mut())
            {
                map.remove(field);
            }
        }
        if fixed_settings
            .get("strategy")
            .is_some_and(|s| s.is_null() || s.as_mapping().is_some_and(|m| m.is_empty()))
            && let Some(map) = fixed_settings.as_mapping_mut()
        {
            map.remove("strategy");
        }
        let credentials = required_env(&file.broker.credentials_env, "broker.credentials_env")?;
        Ok(Self {
            path: path.to_owned(),
            fixed_settings,
            local_api_port: file.local_api_port,
            name,
            log_level: file.logging.level.unwrap_or(file.app.log_level),
            logging: file.logging,
            telegram: file.telegram,
            telegram_credentials,
            report_schedule: file.reports.schedule()?,
            broker: file.broker,
            storage: file.storage.resolve()?,
            credentials,
            strategy,
            policy: OrderPolicy::from_config(
                file.trading.buy_enabled,
                file.trading.sell_enabled,
                file.trading.limits,
            )?,
        })
    }
    pub fn local_api_settings(path: &Path) -> Result<(std::num::NonZeroU16, String)> {
        let (file, _) = FileConfig::read(path)?;
        Ok((
            file.local_api_port.context("local order API is disabled")?,
            file.storage.schema,
        ))
    }
    pub fn control_schema(path: &Path) -> Result<String> {
        let (file, _) = FileConfig::read(path)?;
        Ok(file.storage.schema)
    }
    pub fn reload(&mut self, open_sell: bool) -> Result<()> {
        let next = Self::load(&self.path)?;
        ensure!(
            next.fixed_settings == self.fixed_settings
                && next.storage.dsn == self.storage.dsn
                && next.credentials == self.credentials
                && next.telegram_credentials == self.telegram_credentials,
            "immutable configuration changed; restart required"
        );
        ensure!(!open_sell, "unresolved or open sell prevents reload");
        self.policy.buy_enabled = next.policy.buy_enabled;
        self.policy.sell_enabled = next.policy.sell_enabled;
        self.telegram.mode = next.telegram.mode;
        self.strategy = next.strategy;
        Ok(())
    }
}
