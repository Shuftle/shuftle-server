//! Health checks, as the gRPC Health Checking Protocol defines them.

use std::time::Duration;

use anyhow::Context;
use tokio::time::timeout;
use tonic::{Request, Response, Status, codegen::BoxStream};
use tonic_health::pb::{
    HealthCheckRequest, HealthCheckResponse, health_check_response::ServingStatus,
    health_server::Health,
};
use tracing::error;
use valkey::Store;

/// The name asking whether the server is alive: the protocol's name for the server as a whole.
const ALIVE: &str = "";

/// The name asking whether the server is ready to serve players.
const READY: &str = "readiness";

/// How long Valkey has to answer for the server to be ready. Kubernetes waits one second for a
/// probe's answer unless told otherwise.
const VALKEY_WAIT: Duration = Duration::from_millis(500);

/// Answers health checks.
pub struct HealthChecks {
    /// What the server needs to be ready.
    pub store: Store,
}

impl HealthChecks {
    /// Whether the server can serve players now.
    async fn readiness(&self) -> ServingStatus {
        let reached = timeout(VALKEY_WAIT, self.store.ping())
            .await
            .context("no answer in time")
            .and_then(|answered| answered);
        match reached {
            Ok(()) => ServingStatus::Serving,
            Err(failure) => {
                error!(
                    error = format!("{failure:#}"),
                    "not ready: Valkey cannot be reached"
                );
                ServingStatus::NotServing
            }
        }
    }
}

#[tonic::async_trait]
impl Health for HealthChecks {
    type WatchStream = BoxStream<HealthCheckResponse>;

    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let status = match request.get_ref().service.as_str() {
            ALIVE => ServingStatus::Serving,
            READY => self.readiness().await,
            _ => return Err(Status::not_found("no such service")),
        };
        Ok(Response::new(HealthCheckResponse {
            status: status.into(),
        }))
    }

    async fn watch(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("watching health is not supported"))
    }
}
