//! The Shuftle multiplayer server.

use std::{fs, path::PathBuf};

use anyhow::Context;
use clap::Parser;
use grpc::config::Config;
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use tracing::info;

/// The Shuftle multiplayer server.
#[derive(Parser)]
struct Args {
    /// The TOML configuration file.
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().json().init();
    let args = Args::parse();
    let path = args.config.display();
    let config: Config = fs::read_to_string(&args.config)
        .with_context(|| format!("reading {path}"))?
        .parse()
        .with_context(|| format!("reading {path}"))?;
    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("binding {}", config.listen))?;
    let metrics_address = config.telemetry.metrics_listen;
    let metrics_listener = TcpListener::bind(metrics_address)
        .await
        .with_context(|| format!("binding {metrics_address}"))?;
    let mut terminate = signal(SignalKind::terminate()).context("listening for SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("listening for SIGINT")?;
    let shutdown = async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    };
    let store = valkey::Store::connect(&config.valkey.url).await?;
    info!(address = %config.listen, "serving");
    grpc::serve(
        listener,
        metrics_listener,
        config.cors,
        config.auth,
        store,
        shutdown,
    )
    .await?;
    info!("stopped");
    Ok(())
}
