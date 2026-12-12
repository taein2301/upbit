use crate::{
    adapters::control::{self, ControlCommand},
    config::Config,
};
use anyhow::Result;
use clap::{Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use std::path::PathBuf;

#[cfg(feature = "fixture-broker")]
use crate::replay_quotes;

#[derive(Parser)]
#[command(version, about = "Account-scoped trading bot runtime")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Replay recorded quotes through the market-data checks using their recorded arrival times.
    #[cfg(feature = "fixture-broker")]
    ReplayQuotes {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        symbol: String,
    },
    /// Print the configured local API port and credential path, without broker credentials.
    LocalApiConfig {
        #[command(flatten)]
        location: Location,
    },
    /// Validate configuration, recover existing orders and start the service.
    Start {
        #[command(flatten)]
        location: Location,
        #[arg(long)]
        verbose: bool,
        #[arg(long, value_enum, ignore_case = true)]
        log_level: Option<crate::logging::LogLevel>,
    },
    /// Send a manual operation to the service in this working directory.
    Ctl {
        #[command(flatten)]
        location: Location,
        /// Operator's reason for the change, recorded with the verified local UID.
        #[arg(long, global = true)]
        reason: Option<String>,
        #[command(subcommand)]
        command: Box<ControlCommand>,
    },
}

#[derive(Args)]
struct Location {
    /// Configuration file, relative to the current working directory.
    #[arg(long, default_value = "config.yaml")]
    config: PathBuf,
}

pub fn main_with(start: impl AsyncFnOnce(Config) -> Result<()>) -> std::process::ExitCode {
    main_with_name("upbit", start)
}

pub fn main_with_name(
    name: &'static str,
    start: impl AsyncFnOnce(Config) -> Result<()>,
) -> std::process::ExitCode {
    let mut matches = Cli::command().name(name).get_matches();
    let command = Cli::from_arg_matches_mut(&mut matches)
        .unwrap_or_else(|error| error.exit())
        .command;
    let result = tokio::runtime::Runtime::new()
        .map_err(anyhow::Error::from)
        .and_then(|runtime| runtime.block_on(run(command, name, start)));
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            if log::max_level() == log::LevelFilter::Off {
                eprintln!("{name}: {e}");
            } else {
                crate::logging::critical(format_args!("{name} 실행 실패 · {e}"));
            }
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run(
    command: Commands,
    name: &'static str,
    start: impl AsyncFnOnce(Config) -> Result<()>,
) -> Result<()> {
    match command {
        #[cfg(feature = "fixture-broker")]
        Commands::ReplayQuotes { input, symbol } => replay_quotes::run(&input, &symbol),
        Commands::Start {
            location,
            verbose,
            log_level,
        } => {
            let config = Config::load(&location.config)?;
            let level = if verbose {
                crate::logging::LogLevel::Debug
            } else {
                log_level.unwrap_or(config.log_level)
            };
            config.logging.install(name, &config.name, level)?;
            log::debug!("서비스 설정 검증 완료 · {}", config.name);
            crate::logging::critical(format_args!(
                "서비스 기동 시작 · {} · 버전={}",
                config.name,
                crate::application::service::STARTUP_VERSION
            ));
            start(config).await
        }
        Commands::LocalApiConfig { location } => {
            let (port, schema) = Config::local_api_settings(&location.config)?;
            println!("{}", serde_json::json!({"port": port, "schema": schema}));
            Ok(())
        }
        Commands::Ctl {
            location,
            command,
            reason,
        } => {
            let schema = Config::control_schema(&location.config)?;
            let text = control::request_with_reason(&schema, &command, reason).await?;
            println!("{text}");
            if matches!(
                *command,
                control::ControlCommand::Buy { .. }
                    | control::ControlCommand::Sell
                    | control::ControlCommand::MuseBuyBtc
                    | control::ControlCommand::MuseSellBtc
            ) {
                let reply: crate::application::PortfolioReply = serde_json::from_str(&text)?;
                anyhow::ensure!(reply.succeeded(), "주문 처리 결과를 확인하세요");
            }
            Ok(())
        }
    }
}
