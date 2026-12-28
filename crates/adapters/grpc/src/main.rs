//! The Shuftle multiplayer server.

use std::{fs, path::PathBuf};

use anyhow::Context;
use clap::Parser;
use grpc::{
    SERVICE_NAME,
    config::{Config, Traces},
};
use opentelemetry::trace::TracerProvider;
use opentelemetry_otlp::{SpanExporter, WithExportConfig};
use opentelemetry_sdk::{Resource, trace::SdkTracerProvider};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use tracing::{info, level_filters::LevelFilter};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// The Shuftle multiplayer server.
#[derive(Parser)]
struct Args {
    /// The TOML configuration file.
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let path = args.config.display();
    let config: Config = fs::read_to_string(&args.config)
        .with_context(|| format!("reading {path}"))?
        .parse()
        .with_context(|| format!("reading {path}"))?;
    let traces = traces_to(&config.telemetry.traces)?;
    // Logs and traces come from the same events; dependencies are chatty below this level.
    tracing_subscriber::registry()
        .with(LevelFilter::INFO)
        .with(tracing_subscriber::fmt::layer().json())
        .with(traces.as_ref().map(|provider| {
            tracing_opentelemetry::layer().with_tracer(provider.tracer(SERVICE_NAME))
        }))
        .init();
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
    // Sends the spans still waiting to be sent.
    if let Some(provider) = traces {
        provider.shutdown().context("sending the last traces")?;
    }
    Ok(())
}

/// Where spans go to reach `traces`, unless traces are off.
fn traces_to(traces: &Traces) -> anyhow::Result<Option<SdkTracerProvider>> {
    let Traces::To(address) = traces else {
        return Ok(None);
    };
    let exporter = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(address.as_str())
        .build()
        .with_context(|| format!("preparing to send traces to {address}"))?;
    Ok(Some(
        SdkTracerProvider::builder()
            .with_resource(Resource::builder().with_service_name(SERVICE_NAME).build())
            .with_batch_exporter(exporter)
            .build(),
    ))
}
