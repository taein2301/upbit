use clap::ValueEnum;
use log::{LevelFilter, Log, Metadata, Record};
use serde::Deserialize;

#[derive(Clone, Copy, Default, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}
impl LogLevel {
    pub fn install(self) {
        self.install_for(env!("CARGO_CRATE_NAME"));
    }
    pub fn install_for(self, binary: &'static str) {
        static LOGGER: std::sync::OnceLock<Console> = std::sync::OnceLock::new();
        if log::set_logger(LOGGER.get_or_init(|| Console(binary))).is_ok() {
            log::set_max_level(match self {
                Self::Error => LevelFilter::Error,
                Self::Warn => LevelFilter::Warn,
                Self::Info => LevelFilter::Info,
                Self::Debug => LevelFilter::Debug,
                Self::Trace => LevelFilter::Trace,
            });
        }
    }
}
struct Console(&'static str);
impl Log for Console {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        let target = metadata.target().split("::").next();
        (target == Some(env!("CARGO_CRATE_NAME")) || target == Some(self.0))
            && metadata.level() <= log::max_level()
    }
    fn log(&self, record: &Record<'_>) {
        if self.enabled(record.metadata()) {
            eprintln!("{} {}", record.level(), record.args());
        }
    }
    fn flush(&self) {}
}
