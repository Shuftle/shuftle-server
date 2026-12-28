//! The Shuftle multiplayer server.

mod auth;
pub mod config;
mod gameflow;
mod health;
mod matchmaking;
mod starter;
mod table;
mod telemetry;
mod turns;

#[cfg(feature = "testing")]
use std::sync::Arc;
use std::{any::Any, panic::AssertUnwindSafe, time::Duration};

use anyhow::Context;
use auth::AuthLayer;
use config::{Auth, Cors};
#[cfg(feature = "testing")]
use fail_parallel::FailPointRegistry;
use futures_util::FutureExt;
use gameflow::Gameflows;
use health::HealthChecks;
use http::{HeaderName, HeaderValue, Method, header::CONTENT_TYPE};
use identity::PlayerId;
use matchmaking::{Matchmaking, matchmake, time_out_offers};
use proto::{
    PROTOCOL_VERSION,
    shuftle::gameflow::v1alpha1::gameflow_service_server::GameflowServiceServer,
    shuftle::matchmaking::v1alpha1::matchmaking_service_server::MatchmakingServiceServer,
    shuftle::table::v1alpha1::table_service_server::TableServiceServer,
    shuftle::version::v1::{
        self, GetVersionRequest, GetVersionResponse,
        version_service_server::{VersionService, VersionServiceServer},
    },
};
use starter::start_games;
use table::Tables;
use tables::TableId;
use telemetry::Metrics;
pub use telemetry::SERVICE_NAME;
use tokio::{net::TcpListener, time::sleep};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::TcpIncoming},
};
use tonic_health::pb::health_server::HealthServer;
use tonic_web::GrpcWebLayer;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tracing::error;
use turns::play_overdue_turns;
use valkey::{AnyTable, LoadError, Store};

/// How long browsers may reuse a preflight's answer: a day, as tonic-web's former built-in CORS
/// support used. Browsers may cap it lower.
const PREFLIGHT_MAX_AGE: Duration = Duration::from_hours(24);

/// The request headers browser pages may send: gRPC-Web's, and the protocol version every call
/// but `GetVersion` carries.
const ALLOWED_HEADERS: [HeaderName; 5] = [
    CONTENT_TYPE,
    HeaderName::from_static("x-grpc-web"),
    HeaderName::from_static("x-user-agent"),
    HeaderName::from_static("grpc-timeout"),
    HeaderName::from_static("shuftle-protocol-version"),
];

/// The response headers browser pages may read: the call's gRPC status.
const EXPOSED_HEADERS: [HeaderName; 3] = [
    HeaderName::from_static("grpc-status"),
    HeaderName::from_static("grpc-message"),
    HeaderName::from_static("grpc-status-details-bin"),
];

/// How long one wait for changes blocks in Valkey. A finite wait lets a dead connection show as a
/// read that gets no answer in time.
const FOLLOW_BLOCK: Duration = Duration::from_secs(10);

/// How many messages wait for a stream's reader before the server waits too.
const SUBSCRIBER_BUFFER: usize = 16;

/// How long background work pauses after Valkey failed it, before trying again.
const RETRY_PAUSE: Duration = Duration::from_secs(1);

/// Serves every service on `listener`, over gRPC and gRPC-Web to the browser pages `cors` allows,
/// until `shutdown` completes, keeping live state in `store`. Calls outside the public services
/// need a token `auth` accepts.
///
/// # Errors
///
/// Returns the error that kept the server from starting or stopped it.
pub async fn serve(
    listener: TcpListener,
    metrics_listener: TcpListener,
    cors: Cors,
    auth: Auth,
    store: Store,
    shutdown: impl Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    let tables = Tables {
        store,
        shutdown: CancellationToken::new(),
        #[cfg(feature = "testing")]
        failpoints: Arc::new(FailPointRegistry::new()),
    };
    serve_tables(listener, metrics_listener, cors, auth, tables, shutdown).await
}

/// Serves like [`serve`], pausing at the fail points configured in `failpoints`.
///
/// # Errors
///
/// Returns the error that kept the server from starting or stopped it.
#[cfg(feature = "testing")]
pub async fn serve_with_failpoints(
    listener: TcpListener,
    metrics_listener: TcpListener,
    cors: Cors,
    auth: Auth,
    store: Store,
    failpoints: Arc<FailPointRegistry>,
    shutdown: impl Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    let tables = Tables {
        store,
        failpoints,
        shutdown: CancellationToken::new(),
    };
    serve_tables(listener, metrics_listener, cors, auth, tables, shutdown).await
}

/// Serves like [`serve`], answering table calls with `tables`.
async fn serve_tables(
    listener: TcpListener,
    metrics_listener: TcpListener,
    cors: Cors,
    auth: Auth,
    tables: Tables,
    shutdown: impl Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    // Streams that would not end by themselves watch this to end, so the server can stop.
    let stopping = tables.shutdown.clone();
    let shutdown = {
        let stopping = stopping.clone();
        async move {
            shutdown.await;
            stopping.cancel();
        }
    };
    let matchmaking = matchmake(tables.store.clone(), stopping.clone());
    let starting = start_games(tables.store.clone(), stopping.clone());
    let timing_out = time_out_offers(tables.store.clone(), stopping.clone());
    let playing_late = play_overdue_turns(tables.store.clone(), stopping.clone());
    let metrics = Metrics::new()?;
    let router = Server::builder()
        .accept_http1(cfg!(feature = "dev"))
        .layer(cors_layer(&cors)?)
        .layer(GrpcWebLayer::new())
        .layer(metrics.calls()?)
        .layer(AuthLayer::new(&auth).context("building the authentication layer")?)
        .add_service(HealthServer::new(HealthChecks {
            store: tables.store.clone(),
        }))
        .add_service(VersionServiceServer::new(Version))
        .add_service(MatchmakingServiceServer::new(Matchmaking {
            store: tables.store.clone(),
        }))
        .add_service(GameflowServiceServer::new(Gameflows {
            store: tables.store.clone(),
            shutdown: stopping.clone(),
        }))
        .add_service(TableServiceServer::new(tables));
    #[cfg(feature = "dev")]
    let router = router.add_service(
        tonic_reflection::server::Builder::configure()
            .register_encoded_file_descriptor_set(proto::FILE_DESCRIPTOR_SET)
            .build_v1()
            .context("building the reflection service")?,
    );
    let metrics_page = metrics.serve_page(metrics_listener, stopping.clone());
    // TCP_NODELAY as tonic enables it by default; its builder setting skips a listener passed in.
    let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
    // All stop with the server's shutdown.
    tokio::spawn(matchmaking);
    tokio::spawn(starting);
    tokio::spawn(timing_out);
    tokio::spawn(playing_late);
    tokio::spawn(metrics_page);
    router
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
        .context("serving")
}

/// Lets the pages `cors` allows make gRPC-Web calls, without credentials.
fn cors_layer(cors: &Cors) -> anyhow::Result<CorsLayer> {
    let origins = cors
        .allowed_origins
        .iter()
        .map(|origin| {
            HeaderValue::from_str(origin.as_str())
                .with_context(|| format!("`{}` is not a header value", origin.as_str()))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok(CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_methods([Method::POST])
        .allow_headers(ALLOWED_HEADERS)
        .expose_headers(EXPOSED_HEADERS)
        .max_age(PREFLIGHT_MAX_AGE))
}

/// Answers which protocol version the server speaks.
struct Version;

#[tonic::async_trait]
impl VersionService for Version {
    async fn get_version(
        &self,
        _request: Request<GetVersionRequest>,
    ) -> Result<Response<GetVersionResponse>, Status> {
        let part = |part: u64| {
            u32::try_from(part).map_err(|_| {
                Status::internal(format!(
                    "protocol version {PROTOCOL_VERSION} does not fit the version message"
                ))
            })
        };
        let version = v1::Version {
            major: part(PROTOCOL_VERSION.major)?,
            minor: part(PROTOCOL_VERSION.minor)?,
            patch: part(PROTOCOL_VERSION.patch)?,
        };
        Ok(Response::new(GetVersionResponse {
            version: Some(version),
        }))
    }
}

/// The service a call to `path` is made to, if it names a method of one.
fn service_of(path: &str) -> Option<&str> {
    let (service, _method) = path.strip_prefix('/')?.split_once('/')?;
    Some(service)
}

/// Runs `work`, which returns only when Valkey fails, again after each failure or panic and a
/// pause, until `shutdown` is cancelled.
async fn until_shutdown<F>(shutdown: CancellationToken, work: impl Fn() -> F)
where
    F: Future<Output = anyhow::Result<()>>,
{
    let working = async {
        loop {
            // A panic left to unwind would end the task, and the work with it.
            match AssertUnwindSafe(work()).catch_unwind().await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    error!(error = format!("{error:#}"), "background task failed");
                }
                Err(panic) => error!(error = panic_message(&*panic), "background task panicked"),
            }
            sleep(RETRY_PAUSE).await;
        }
    };
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = working => {}
    }
}

/// What the panic carrying `payload` said.
fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

/// The gRPC status for `error`, a failure the caller can do nothing about.
fn internal_status(error: anyhow::Error) -> Status {
    error!(error = format!("{error:#}"), "internal error");
    Status::internal("internal server error")
}

/// The player making `request`, as the authentication layer found it in the access token.
fn caller<T>(request: &Request<T>) -> Result<PlayerId, Status> {
    request
        .extensions()
        .get::<PlayerId>()
        .copied()
        .context(
            "the authentication layer should have stored the caller's player id. This is a bug.",
        )
        .map_err(internal_status)
}
/// The gRPC status ending a stream because the server is shutting down.
fn shutting_down_status() -> Status {
    Status::unavailable("the server is shutting down, reconnect")
}

/// The game at table `id`, unless it is over or the table is gone.
async fn unfinished_game(store: &Store, id: TableId) -> Result<Option<AnyTable>, Status> {
    match store.load_table(id).await {
        Ok(AnyTable::Tressette(table)) => {
            Ok((!table.is_over()).then_some(AnyTable::Tressette(table)))
        }
        Err(LoadError::NotFound) => Ok(None),
        Err(LoadError::Internal(error)) => Err(internal_status(error)),
    }
}

/// The number of the last of `steps` steps.
fn step_no(steps: usize) -> Result<u64, Status> {
    u64::try_from(steps)
        .with_context(|| format!("{steps} steps should fit a u64. This is a bug."))
        .map_err(internal_status)
}

/// Names of the fail points tests can pause the server at.
#[cfg(feature = "testing")]
pub mod test_utils {
    /// In Act, after the table decided on the move and before the steps are saved.
    pub const ACT_BEFORE_SAVE: &str = "act-before-save";
}

#[cfg(test)]
mod tests {
    use std::panic::resume_unwind;

    use anyhow::{Context, ensure};
    use tokio::{
        sync::mpsc,
        time::{Instant, timeout},
    };

    use super::*;

    /// Longer than the pause before a retry: work that has not run again by then will not.
    const RERUN_GUARD: Duration = Duration::from_mins(1);

    #[tokio::test(start_paused = true)]
    async fn work_that_panics_runs_again_after_a_pause() -> anyhow::Result<()> {
        let (runs, mut ran) = mpsc::unbounded_channel();
        let shutdown = CancellationToken::new();
        let working = tokio::spawn(until_shutdown(shutdown.clone(), move || {
            let runs = runs.clone();
            async move {
                runs.send(Instant::now())?;
                resume_unwind(Box::new("a bug in the work"))
            }
        }));

        let first = timeout(RERUN_GUARD, ran.recv())
            .await?
            .context("the work never ran")?;
        let second = timeout(RERUN_GUARD, ran.recv()).await?;

        ensure!(
            second.is_some_and(|at| at - first == RETRY_PAUSE),
            "first run at {first:?}, second at {second:?}, expected {RETRY_PAUSE:?} apart"
        );
        shutdown.cancel();
        working.await?;
        Ok(())
    }

    /// Runs `work` in the background until it has logged an error holding `cause`.
    async fn ensure_logged<F>(
        work: impl Fn() -> F + Send + Sync + 'static,
        cause: &str,
    ) -> anyhow::Result<()>
    where
        F: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let (logs, _guard) = ::test_utils::capture_logs();
        let shutdown = CancellationToken::new();
        let working = tokio::spawn(until_shutdown(shutdown.clone(), work));

        let logged = timeout(RERUN_GUARD, async {
            while !logs
                .text()?
                .lines()
                .any(|line| line.contains(r#""level":"ERROR""#) && line.contains(cause))
            {
                sleep(RETRY_PAUSE).await;
            }
            anyhow::Ok(())
        })
        .await;

        shutdown.cancel();
        working.await?;
        logged.with_context(|| format!("no error with {cause:?} was logged"))?
    }

    #[tokio::test(start_paused = true)]
    async fn work_that_fails_is_logged_with_its_cause() -> anyhow::Result<()> {
        ensure_logged(
            || async { Err(anyhow::anyhow!("the root cause").context("the work")) },
            "the root cause",
        )
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn work_that_panics_is_logged_with_its_message() -> anyhow::Result<()> {
        ensure_logged(
            || async { resume_unwind(Box::new("a bug in the work")) },
            "a bug in the work",
        )
        .await
    }
}
