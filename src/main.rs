mod auth;
mod broker;
mod orders;
use anyhow::{Result, ensure};
use trading_runtime::{application::service, config::Config};

async fn start(config: Config) -> Result<()> {
    ensure!(
        config.broker.adapter == "upbit" && config.broker.environment == "production",
        "expected upbit production configuration"
    );
    let broker = broker::connect(&config).await?;
    service::run(config, &broker).await
}

fn main() -> std::process::ExitCode {
    trading_runtime::cli::main_with_name(env!("CARGO_BIN_NAME"), start)
}

#[cfg(test)]
#[path = "../tests/support/broker_http.rs"]
mod mock_http;
