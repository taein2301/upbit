mod file;
mod format;

use anyhow::{Context, Result, ensure};
use chrono::Local;
use clap::ValueEnum;
use file::{RotatingFile, Rotation, retention_days};
use format::LogFormat;
use log::{LevelFilter, Log, Metadata, Record};
use serde::Deserialize;
use std::{
    fmt,
    io::{self, Write},
    path::Path,
    sync::OnceLock,
};

const DEFAULT_FORMAT: &str = "[{time:HH:mm:ss}][{level}] {message}";
const CRITICAL: &str = concat!(env!("CARGO_CRATE_NAME"), "::critical");

#[derive(Clone, Copy, Default, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    #[serde(alias = "CRITICAL")]
    Critical,
    #[serde(alias = "ERROR")]
    Error,
    #[serde(alias = "WARN", alias = "WARNING", alias = "warning")]
    #[value(alias = "warning")]
    Warn,
    #[default]
    #[serde(alias = "INFO")]
    Info,
    #[serde(alias = "DEBUG")]
    Debug,
    #[serde(alias = "TRACE")]
    Trace,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoggingSettings {
    pub level: Option<LogLevel>,
    format: String,
    rotation: String,
    retention: Option<String>,
}

impl Default for LoggingSettings {
    fn default() -> Self {
        Self {
            level: None,
            format: DEFAULT_FORMAT.into(),
            rotation: "00:00".into(),
            retention: None,
        }
    }
}

impl LoggingSettings {
    pub fn install(&self, binary: &'static str, app: &str, level: LogLevel) -> Result<()> {
        let format = LogFormat::parse(&self.format)?;
        let rotation = Rotation::parse(&self.rotation)?;
        let retention = self.retention.as_deref().map(retention_days).transpose()?;
        ensure!(
            Path::new(app).file_name() == Some(app.as_ref()),
            "app.name must be a single file name"
        );
        let destination = std::env::home_dir()
            .context("cannot locate home directory for logs")
            .and_then(|home| {
                RotatingFile::open(
                    home.join("logs").join(format!("{app}.log")),
                    rotation,
                    retention,
                )
            });
        let (file, console) = match destination {
            Ok((file, console)) => (Some(file), console),
            Err(error) => {
                let _ = writeln!(io::stderr().lock(), "file logging unavailable: {error:#}");
                (None, true)
            }
        };
        RuntimeLogger {
            binary,
            format,
            file,
            console,
            level,
        }
        .install()
    }
}

impl LogLevel {
    pub fn install(self) {
        self.install_for(env!("CARGO_CRATE_NAME"));
    }

    pub fn install_for(self, binary: &'static str) {
        let _ = RuntimeLogger {
            binary,
            level: self,
            file: None,
            console: true,
            format: LogFormat::parse(DEFAULT_FORMAT).expect("valid built-in log format"),
        }
        .install();
    }
}

pub(crate) fn critical(message: fmt::Arguments<'_>) {
    log::error!(target: CRITICAL, "{message}");
}

struct RuntimeLogger {
    binary: &'static str,
    format: LogFormat,
    file: Option<RotatingFile>,
    console: bool,
    level: LogLevel,
}

impl RuntimeLogger {
    fn install(self) -> Result<()> {
        static LOGGER: OnceLock<RuntimeLogger> = OnceLock::new();
        let filter = match self.level {
            LogLevel::Critical | LogLevel::Error => LevelFilter::Error,
            LogLevel::Warn => LevelFilter::Warn,
            LogLevel::Info => LevelFilter::Info,
            LogLevel::Debug => LevelFilter::Debug,
            LogLevel::Trace => LevelFilter::Trace,
        };
        log::set_logger(LOGGER.get_or_init(|| self))
            .map_err(|_| anyhow::anyhow!("logger already installed"))?;
        log::set_max_level(filter);
        Ok(())
    }
}

impl Log for RuntimeLogger {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        if metadata.target() == CRITICAL {
            return true;
        }
        let target = metadata.target().split("::").next();
        !matches!(self.level, LogLevel::Critical)
            && (target == Some(env!("CARGO_CRATE_NAME")) || target == Some(self.binary))
            && metadata.level() <= log::max_level()
    }

    fn log(&self, record: &Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let now = Local::now();
        let level = if record.target() == CRITICAL {
            "CRITICAL"
        } else {
            record.level().as_str()
        };
        let line = self.format.render(record, level, now);
        if self.console {
            let _ = io::stderr().lock().write_all(line.as_bytes());
        }
        if let Some(file) = &self.file
            && let Err(error) = file.append(now, &line)
        {
            let mut stderr = io::stderr().lock();
            if !self.console {
                let _ = stderr.write_all(line.as_bytes());
            }
            let _ = writeln!(stderr, "cannot write {}: {error}", file.path.display());
        }
    }

    fn flush(&self) {}
}

#[cfg(test)]
mod tests;
