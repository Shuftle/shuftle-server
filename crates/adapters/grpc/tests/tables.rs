//! Tables: seated players follow their games.

use std::net::SocketAddr;

use anyhow::ensure;
use proto::shuftle::table::v1alpha1::{
    SubscribeRequest, TableId, table_service_client::TableServiceClient,
};
use test_utils::{Claims, TestKey, check_against_server, not_a_uuid, spawn_server};
use tonic::{Code, Request, Status, metadata::MetadataValue};
use uuid::Uuid;

/// A player id as the identity provider issues it.
const PLAYER: &str = "6f1c7c4e-0b7a-4b5e-9d2a-3f8e2c1d5a90";

/// Subscribes to `table_id` from the start on the server at `address`, as `PLAYER`, returning the
/// call's outcome without reading the stream.
async fn subscribe(
    address: SocketAddr,
    table_id: Option<TableId>,
) -> anyhow::Result<Result<(), Status>> {
    let token = TestKey::published()?.sign(&Claims::valid(PLAYER)?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(SubscribeRequest {
        table_id,
        since_step: 0,
    });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.subscribe(request).await.map(|_| ()))
}

#[tokio::test]
async fn subscribing_to_an_unknown_table_is_not_found() -> anyhow::Result<()> {
    let address = spawn_server().await?;

    let result = subscribe(
        address,
        Some(TableId {
            value: Uuid::new_v4().to_string(),
        }),
    )
    .await?;

    ensure!(
        result
            .as_ref()
            .is_err_and(|status| status.code() == Code::NotFound),
        "got {result:?}, expected NOT_FOUND"
    );
    Ok(())
}

#[tokio::test]
async fn subscribing_without_a_table_id_is_an_invalid_argument() -> anyhow::Result<()> {
    let address = spawn_server().await?;

    let result = subscribe(address, None).await?;

    ensure!(
        result.as_ref().is_err_and(|status| {
            status.code() == Code::InvalidArgument && status.message() == "table_id is missing"
        }),
        "got {result:?}, expected INVALID_ARGUMENT saying table_id is missing"
    );
    Ok(())
}

#[test]
fn subscribing_with_a_malformed_table_id_is_an_invalid_argument() -> anyhow::Result<()> {
    check_against_server(file!(), &not_a_uuid(), |address, value| async move {
        let result = subscribe(address, Some(TableId { value })).await?;

        ensure!(
            result.as_ref().is_err_and(|status| {
                status.code() == Code::InvalidArgument
                    && status.message() == "table_id is not a table id"
            }),
            "got {result:?}, expected INVALID_ARGUMENT saying table_id is not a table id"
        );
        Ok(())
    })
}
