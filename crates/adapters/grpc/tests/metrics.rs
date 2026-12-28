//! What the metrics page tells about calls.

use std::{net::SocketAddr, time::Duration};

use anyhow::{Context, ensure};
use proto::shuftle::{
    table::v1alpha1::{
        LeaveTableRequest, SubscribeRequest, TableId, table_service_client::TableServiceClient,
    },
    version::v1::{GetVersionRequest, version_service_client::VersionServiceClient},
};
use test_utils::{Claims, TestKey, dealt_table, scrape, spawn_server_with_metrics, test_store};
use tokio::time::{sleep, timeout};
use tonic::{Request, client::Grpc, metadata::MetadataValue, transport::Channel};
use tonic_prost::ProstCodec;
use uuid::Uuid;
use valkey::AnyTable;

/// How long a call may take to show on the metrics page.
const METRIC_GUARD: Duration = Duration::from_secs(5);

/// How often the test reads the page while waiting for a call to show.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Waits until the page at `address` counts one call with every one of `labels`.
async fn ensure_counted(address: SocketAddr, labels: &[&str]) -> anyhow::Result<()> {
    let mut page = String::new();
    timeout(METRIC_GUARD, async {
        loop {
            page = scrape(address).await?;
            let counted = page.lines().any(|line| {
                line.starts_with("rpc_server_call_duration_seconds_count{")
                    && labels.iter().all(|label| line.contains(label))
                    && line.ends_with(" 1")
            });
            if counted {
                return anyhow::Ok(());
            }
            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .with_context(|| format!("no call counted with {labels:?}: {page}"))?
}

/// `message` sent by `player`, signed in.
fn signed<M>(player: &str, message: M) -> anyhow::Result<Request<M>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(request)
}

#[tokio::test]
async fn an_answered_call_is_counted() -> anyhow::Result<()> {
    let (address, metrics) = spawn_server_with_metrics().await?;
    let mut client = VersionServiceClient::connect(format!("http://{address}")).await?;

    client.get_version(GetVersionRequest {}).await?;

    ensure_counted(
        metrics,
        &[
            r#"rpc_system_name="grpc""#,
            r#"rpc_method="shuftle.version.v1.VersionService/GetVersion""#,
            r#"rpc_status_code="OK""#,
        ],
    )
    .await
}

#[tokio::test]
async fn a_refused_call_is_counted_with_its_status() -> anyhow::Result<()> {
    let (address, metrics) = spawn_server_with_metrics().await?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;

    let refused = client
        .subscribe(SubscribeRequest::default())
        .await
        .map(|_| ());

    ensure!(refused.is_err(), "got {refused:?}, expected a refusal");
    ensure_counted(
        metrics,
        &[
            r#"rpc_method="shuftle.table.v1alpha1.TableService/Subscribe""#,
            r#"rpc_status_code="UNAUTHENTICATED""#,
        ],
    )
    .await?;

    let page = scrape(metrics).await?;
    ensure!(
        !page.contains("error_type"),
        "a refused call is no server error: {page}"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_failure_is_counted_as_an_error() -> anyhow::Result<()> {
    let (address, metrics) = spawn_server_with_metrics().await?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;

    let answer = client
        .leave_table(signed(
            &Uuid::new_v4().to_string(),
            LeaveTableRequest::default(),
        )?)
        .await
        .map(|_| ());

    ensure!(answer.is_err(), "got {answer:?}, expected UNIMPLEMENTED");
    ensure_counted(
        metrics,
        &[
            r#"rpc_status_code="UNIMPLEMENTED""#,
            r#"error_type="UNIMPLEMENTED""#,
        ],
    )
    .await
}

#[tokio::test]
async fn a_method_the_protocol_lacks_is_not_named() -> anyhow::Result<()> {
    let (address, metrics) = spawn_server_with_metrics().await?;
    let channel = Channel::from_shared(format!("http://{address}"))?
        .connect()
        .await?;
    let mut client = Grpc::new(channel);
    client.ready().await?;

    let codec: ProstCodec<GetVersionRequest, ()> = ProstCodec::default();
    let answer = client
        .unary(
            Request::new(GetVersionRequest {}),
            "/made.up.Service/Method".parse()?,
            codec,
        )
        .await;

    ensure!(answer.is_err(), "got {answer:?}, expected a refusal");
    ensure_counted(metrics, &[r#"rpc_method="_OTHER""#]).await
}

#[tokio::test]
async fn a_stream_the_caller_drops_is_counted_as_cancelled() -> anyhow::Result<()> {
    let table = dealt_table()?;
    let player = table
        .seats()
        .first()
        .context("a seated player")?
        .1
        .to_string();
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(table))
        .await?
        .to_string();
    let (address, metrics) = spawn_server_with_metrics().await?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let request = SubscribeRequest {
        table_id: Some(TableId { value: id }),
        since_step: 0,
    };
    let mut stream = client
        .subscribe(signed(&player, request)?)
        .await?
        .into_inner();
    stream.message().await?.context("a snapshot")?;

    drop(stream);

    ensure_counted(metrics, &[r#"rpc_status_code="CANCELLED""#]).await
}
