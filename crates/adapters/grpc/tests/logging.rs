//! What the server logs when something fails.

use std::time::Duration;

use anyhow::{Context, ensure};
use proto::shuftle::table::v1alpha1::{
    SubscribeRequest, TableId, table_service_client::TableServiceClient,
};
use test_utils::{
    Claims, KeyServer, TestKey, block_table_steps, capture_logs, dealt_table, spawn_server,
    spawn_server_with_keys, test_store,
};
use tokio::time::{advance, pause, sleep, timeout};
use tonic::{Code, Request, metadata::MetadataValue};
use uuid::Uuid;
use valkey::AnyTable;

#[tokio::test]
async fn an_internal_error_is_logged_with_its_cause() -> anyhow::Result<()> {
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?
        .to_string();
    // Reading the steps now fails with Valkey's WRONGTYPE.
    block_table_steps(&id).await?;
    let (logs, _guard) = capture_logs();
    let address = spawn_server().await?;
    let token = TestKey::published()?.sign(&Claims::valid(&Uuid::new_v4().to_string())?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(SubscribeRequest {
        table_id: Some(TableId { value: id }),
        since_step: 0,
    });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );

    let refused = client.subscribe(request).await.map(|_| ());

    ensure!(refused.is_err(), "got {refused:?}, expected an error");
    let logged = logs.text()?;
    ensure!(
        logged
            .lines()
            .any(|line| line.contains(r#""level":"ERROR""#) && line.contains("WRONGTYPE")),
        "expected an error with its cause, logged: {logged}"
    );
    Ok(())
}

#[tokio::test]
async fn a_refused_sign_in_is_logged_with_its_cause() -> anyhow::Result<()> {
    let (logs, _guard) = capture_logs();
    let address = spawn_server().await?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;

    let refused = client
        .subscribe(SubscribeRequest::default())
        .await
        .map(|_| ());

    ensure!(refused.is_err(), "got {refused:?}, expected a refusal");
    let logged = logs.text()?;
    ensure!(
        logged.lines().any(|line| line.contains(r#""level":"WARN""#)
            && line.contains("missing authorization metadata")),
        "expected a warning with its cause, logged: {logged}"
    );
    Ok(())
}

/// Long enough on the paused clock for the server to refetch its signing keys in the background
/// before they expire: it trusts them for 10 minutes and starts 2 minutes ahead.
const NEARLY_EXPIRED: Duration = Duration::from_secs(8 * 60 + 1);

/// How often the test looks for a log line.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// How long on the paused clock before a log line counts as missing.
const LOG_GUARD: Duration = Duration::from_mins(1);

#[tokio::test]
async fn a_failed_key_refresh_is_logged_with_its_cause() -> anyhow::Result<()> {
    let (logs, _guard) = capture_logs();
    let keys = KeyServer::start(&[TestKey::published()?]).await?;
    let address = spawn_server_with_keys(keys.url()).await?;
    pause();
    let token = TestKey::published()?.sign(&Claims::valid(&Uuid::new_v4().to_string())?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    // A request naming no table is refused past sign-in, without reaching Valkey.
    let mut signed_in = async || {
        let mut request = Request::new(SubscribeRequest::default());
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}"))?,
        );
        let status = client.subscribe(request).await.map(|_| ());
        ensure!(
            status
                .as_ref()
                .is_err_and(|status| status.code() == Code::InvalidArgument),
            "got {status:?}, expected to be signed in"
        );
        anyhow::Ok(())
    };
    signed_in().await?;

    keys.hang();
    advance(NEARLY_EXPIRED).await;
    signed_in().await?;

    timeout(LOG_GUARD, async {
        while !logs.text()?.lines().any(|line| {
            line.contains(r#""level":"WARN""#) && line.contains("fetching the signing keys")
        }) {
            sleep(POLL_INTERVAL).await;
        }
        anyhow::Ok(())
    })
    .await
    .context("the failed refresh was not logged")?
}

#[tokio::test]
async fn what_is_logged_during_a_call_names_the_call() -> anyhow::Result<()> {
    let (logs, _guard) = capture_logs();
    let address = spawn_server().await?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;

    let refused = client
        .subscribe(SubscribeRequest::default())
        .await
        .map(|_| ());

    ensure!(refused.is_err(), "got {refused:?}, expected a refusal");
    let logged = logs.text()?;
    ensure!(
        logged.lines().any(|line| line.contains("call refused")
            && line.contains(r#""rpc.method":"shuftle.table.v1alpha1.TableService/Subscribe""#)),
        "expected the refusal to name its call, logged: {logged}"
    );
    Ok(())
}
