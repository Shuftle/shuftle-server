//! Health checks, as Kubernetes asks them.

use std::{net::SocketAddr, time::Duration};

use anyhow::ensure;
use proto::shuftle::version::v1::{
    GetVersionRequest, version_service_client::VersionServiceClient,
};
use test_utils::{
    ValkeyProxy, capture_logs, scrape, spawn_server, spawn_server_through,
    spawn_server_with_metrics,
};
use tokio::time::{sleep, timeout};
use tonic::{Code, Status, transport::Channel};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
};

/// The name asking whether the server is alive.
const ALIVE: &str = "";

/// The name asking whether the server is ready.
const READY: &str = "readiness";

/// How long an answer or a measure may take.
const GUARD: Duration = Duration::from_secs(5);

/// How often the test looks for a measure.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Asks the server at `address`, without signing in, about `name`.
async fn ask(address: SocketAddr, name: &str) -> anyhow::Result<Result<ServingStatus, Status>> {
    let channel = Channel::from_shared(format!("http://{address}"))?
        .connect()
        .await?;
    let mut client = HealthClient::new(channel);
    let request = HealthCheckRequest {
        service: name.to_owned(),
    };
    let answer = timeout(GUARD, client.check(request)).await?;
    Ok(answer.map(|response| response.into_inner().status()))
}

#[tokio::test]
async fn a_server_reaching_valkey_is_alive_and_ready() -> anyhow::Result<()> {
    let address = spawn_server().await?;

    let alive = ask(address, ALIVE).await??;
    let ready = ask(address, READY).await??;

    ensure!(
        alive == ServingStatus::Serving && ready == ServingStatus::Serving,
        "got alive {alive:?} and ready {ready:?}, expected both serving"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_cut_off_from_valkey_is_alive_but_not_ready() -> anyhow::Result<()> {
    let (logs, _guard) = capture_logs();
    let mut proxy = ValkeyProxy::start().await?;
    let address = spawn_server_through(&proxy).await?;

    proxy.cut().await;
    let alive = ask(address, ALIVE).await??;
    let ready = ask(address, READY).await??;

    ensure!(
        alive == ServingStatus::Serving && ready == ServingStatus::NotServing,
        "got alive {alive:?} and ready {ready:?}"
    );
    let logged = logs.text()?;
    ensure!(
        logged.contains("not ready: Valkey cannot be reached"),
        "expected why the server is not ready, logged: {logged}"
    );
    Ok(())
}

#[tokio::test]
async fn asking_about_an_unknown_name_is_not_found() -> anyhow::Result<()> {
    let address = spawn_server().await?;

    let answer = ask(address, "no.such.Service").await?;

    ensure!(
        answer
            .as_ref()
            .is_err_and(|status| status.code() == Code::NotFound),
        "got {answer:?}, expected NOT_FOUND"
    );
    Ok(())
}

#[tokio::test]
async fn health_checks_are_not_counted() -> anyhow::Result<()> {
    let (address, metrics) = spawn_server_with_metrics().await?;

    ask(address, ALIVE).await??;
    VersionServiceClient::connect(format!("http://{address}"))
        .await?
        .get_version(GetVersionRequest {})
        .await?;

    // Once the later call is counted, an earlier health check would be too.
    let page = timeout(GUARD, async {
        loop {
            let page = scrape(metrics).await?;
            if page.contains("GetVersion") {
                return anyhow::Ok(page);
            }
            sleep(POLL_INTERVAL).await;
        }
    })
    .await??;
    ensure!(
        !page.contains("_OTHER"),
        "a health check was counted: {page}"
    );
    Ok(())
}
