//! The traces calls leave.

use std::time::Duration;

use anyhow::{Context, ensure};
use opentelemetry::trace::{SpanKind, Status};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use proto::shuftle::{
    table::v1alpha1::{LeaveTableRequest, table_service_client::TableServiceClient},
    version::v1::{GetVersionRequest, version_service_client::VersionServiceClient},
};
use test_utils::{Claims, TestKey, capture_spans, spawn_server};
use tokio::time::{sleep, timeout};
use tonic::{Request, client::Grpc, metadata::MetadataValue, transport::Channel};
use tonic_prost::ProstCodec;
use uuid::Uuid;

/// How long a call may take to leave its span.
const SPAN_GUARD: Duration = Duration::from_secs(5);

/// How often the test looks for the span.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Waits for the span named `name` among those kept in `spans`.
async fn span_named(spans: &InMemorySpanExporter, name: &str) -> anyhow::Result<SpanData> {
    timeout(SPAN_GUARD, async {
        loop {
            let found = spans
                .get_finished_spans()?
                .into_iter()
                .find(|span| span.name == name);
            if let Some(span) = found {
                return anyhow::Ok(span);
            }
            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .with_context(|| format!("no span named {name}"))?
}

/// Whether `span` has the attribute `key` with the value `value`.
fn has(span: &SpanData, key: &str, value: &str) -> bool {
    span.attributes
        .iter()
        .any(|attribute| attribute.key.as_str() == key && attribute.value.as_str() == value)
}

#[tokio::test]
async fn an_answered_call_leaves_a_span() -> anyhow::Result<()> {
    let (spans, _guard) = capture_spans();
    let address = spawn_server().await?;
    let mut client = VersionServiceClient::connect(format!("http://{address}")).await?;

    client.get_version(GetVersionRequest {}).await?;

    let method = "shuftle.version.v1.VersionService/GetVersion";
    let span = span_named(&spans, method).await?;
    ensure!(
        span.span_kind == SpanKind::Server
            && has(&span, "rpc.system.name", "grpc")
            && has(&span, "rpc.method", method)
            && has(&span, "rpc.status_code", "OK")
            && span.status == Status::Unset,
        "got {span:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_failure_marks_its_span_as_an_error() -> anyhow::Result<()> {
    let (spans, _guard) = capture_spans();
    let address = spawn_server().await?;
    let token = TestKey::published()?.sign(&Claims::valid(&Uuid::new_v4().to_string())?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(LeaveTableRequest::default());
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );

    let answer = client.leave_table(request).await.map(|_| ());

    ensure!(answer.is_err(), "got {answer:?}, expected UNIMPLEMENTED");
    let span = span_named(&spans, "shuftle.table.v1alpha1.TableService/LeaveTable").await?;
    ensure!(
        matches!(span.status, Status::Error { .. }) && has(&span, "error.type", "UNIMPLEMENTED"),
        "got {span:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_method_the_protocol_lacks_does_not_name_its_span() -> anyhow::Result<()> {
    let (spans, _guard) = capture_spans();
    let address = spawn_server().await?;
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
    span_named(&spans, "grpc").await.map(|_| ())
}
