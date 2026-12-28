//! What the server reports about itself: metrics, on a page of their own.

mod calls;

use std::collections::HashSet;

use calls::CallsLayer;

use anyhow::Context;
use bytes::Bytes;
use http::{Request, Response, StatusCode, header::CONTENT_TYPE};
use http_body_util::Full;
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::{Resource, metrics::SdkMeterProvider};
use prometheus::{Registry, TEXT_FORMAT, TextEncoder};
use prost::Message;
use prost_types::FileDescriptorSet;
use proto::FILE_DESCRIPTOR_SET;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::error;

/// The path of the metrics page.
const METRICS_PATH: &str = "/metrics";

/// The name telemetry knows the server by.
pub const SERVICE_NAME: &str = "shuftle-server";

/// The upper bounds of the buckets counting call durations, in seconds: those OpenTelemetry sets
/// for gRPC.
const DURATION_BOUNDARIES: [f64; 41] = [
    0.0, 0.000_01, 0.000_05, 0.000_1, 0.000_3, 0.000_6, 0.000_8, 0.001, 0.002, 0.003, 0.004, 0.005,
    0.006, 0.008, 0.01, 0.013, 0.016, 0.02, 0.025, 0.03, 0.04, 0.05, 0.065, 0.08, 0.1, 0.13, 0.16,
    0.2, 0.25, 0.3, 0.4, 0.5, 0.65, 0.8, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0,
];

/// The server's metrics.
#[derive(Debug, Clone)]
pub struct Metrics {
    /// What the metrics page shows.
    registry: Registry,
    /// Records the measures into `registry`.
    provider: SdkMeterProvider,
}

impl Metrics {
    /// Metrics with nothing measured yet.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the Prometheus exporter from being built.
    pub fn new() -> anyhow::Result<Self> {
        let registry = Registry::new();
        let exporter = opentelemetry_prometheus::exporter()
            .with_registry(registry.clone())
            .build()
            .context("building the Prometheus exporter")?;
        Ok(Self {
            registry,
            provider: SdkMeterProvider::builder()
                .with_resource(Resource::builder().with_service_name(SERVICE_NAME).build())
                .with_reader(exporter)
                .build(),
        })
    }

    /// A layer measuring into these metrics every call that passes through it.
    ///
    /// # Errors
    ///
    /// Returns why the methods of the protocol cannot be read.
    pub fn calls(&self) -> anyhow::Result<CallsLayer> {
        let duration = self
            .provider
            .meter(SERVICE_NAME)
            .f64_histogram("rpc.server.call.duration")
            .with_unit("s")
            .with_description("How long calls take.")
            .with_boundaries(DURATION_BOUNDARIES.to_vec())
            .build();
        Ok(CallsLayer::new(duration, methods()?))
    }

    /// Serves the metrics page on `listener` until `shutdown` is cancelled.
    pub async fn serve_page(self, listener: TcpListener, shutdown: CancellationToken) {
        loop {
            let accepted = tokio::select! {
                () = shutdown.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            let stream = match accepted {
                Ok((stream, _)) => stream,
                Err(accept_error) => {
                    error!(error = %accept_error, "accepting a metrics connection failed");
                    continue;
                }
            };
            let metrics = self.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<_>| {
                    let page = metrics.page(request.uri().path());
                    async move { page }
                });
                // A scraper that breaks off scrapes again: nothing to do about its error.
                http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await
                    .ok();
            });
        }
    }

    /// The response to a request for `path`.
    fn page(&self, path: &str) -> http::Result<Response<Full<Bytes>>> {
        if path != METRICS_PATH {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::default());
        }
        match TextEncoder::new().encode_to_string(&self.registry.gather()) {
            Ok(text) => Response::builder()
                .header(CONTENT_TYPE, TEXT_FORMAT)
                .body(Full::new(text.into())),
            Err(encode_error) => {
                error!(error = %encode_error, "encoding the metrics failed");
                Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(Full::default())
            }
        }
    }
}

/// Every method of the protocol, as `package.Service/Method`.
fn methods() -> anyhow::Result<HashSet<String>> {
    let descriptors = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET)
        .context("the protocol's descriptors should decode. This is a bug.")?;
    Ok(descriptors
        .file
        .iter()
        .flat_map(|file| {
            file.service.iter().flat_map(|service| {
                service.method.iter().map(|method| {
                    format!("{}.{}/{}", file.package(), service.name(), method.name())
                })
            })
        })
        .collect())
}
