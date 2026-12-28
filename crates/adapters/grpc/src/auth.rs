//! Authentication: every call outside the public ones must carry a valid access token.

use std::{
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
    time::Duration,
};

use anyhow::{Context as _, anyhow};
use headers::{Authorization, HeaderMapExt, authorization::Bearer};
use http::{HeaderMap, Request, Response};
use identity::PlayerId;
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    jwk::{Jwk, JwkSet},
};
use serde::Deserialize;
use thiserror::Error;
use tokio::{sync::Mutex, time::Instant};
use tonic::Status;
use tower_layer::Layer;
use tower_service::Service;
use tracing::{error, warn};
use url::Url;

use crate::config::Auth;

/// The services anyone may call without a token.
const PUBLIC_SERVICES: [&str; 1] = ["shuftle.version.v1.VersionService"];

/// The reflection service, public in development builds for tools such as grpcurl.
const REFLECTION_SERVICE: &str = "grpc.reflection.v1.ServerReflection";

/// Refuses calls without a valid access token from the configured identity provider.
#[derive(Debug, Clone)]
pub struct AuthLayer {
    keys: Arc<SigningKeys>,
    validation: Arc<Validation>,
}

impl AuthLayer {
    /// A layer accepting the tokens `auth` describes.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the HTTP client for fetching signing keys from being built.
    pub fn new(auth: &Auth) -> anyhow::Result<Self> {
        Ok(Self {
            keys: Arc::new(SigningKeys {
                url: auth.jwks_url.clone(),
                client: reqwest::Client::builder().timeout(FETCH_TIMEOUT).build()?,
                cached: RwLock::new(None),
                missed_at: Arc::new(Mutex::new(None)),
            }),
            validation: Arc::new(validation(auth)),
        })
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = Authenticated<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Authenticated {
            inner,
            keys: Arc::clone(&self.keys),
            validation: Arc::clone(&self.validation),
        }
    }
}

/// The service behind [`AuthLayer`].
#[derive(Debug, Clone)]
pub struct Authenticated<S> {
    inner: S,
    keys: Arc<SigningKeys>,
    validation: Arc<Validation>,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for Authenticated<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default + Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, mut request: Request<ReqBody>) -> Self::Future {
        // The ready inner service handles this call; a fresh clone waits for the next one.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let keys = Arc::clone(&self.keys);
        let validation = Arc::clone(&self.validation);
        Box::pin(async move {
            if is_public(request.uri().path()) {
                return inner.call(request).await;
            }
            match authenticate(&keys, &validation, request.headers()).await {
                Ok(player) => {
                    request.extensions_mut().insert(player);
                    inner.call(request).await
                }
                Err(refusal) => {
                    // The status tells the caller what to do; only the log tells why.
                    refusal.log();
                    Ok(refusal.into_status().into_http())
                }
            }
        })
    }
}

/// The checks a token from the identity provider `auth` describes must pass.
fn validation(auth: &Auth) -> Validation {
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_issuer(&[&auth.issuer]);
    validation.set_audience(&[&auth.audience]);
    // set_issuer and set_audience only check a claim the token carries.
    validation.set_required_spec_claims(&["exp", "iss", "aud"]);
    validation
}

/// The claims of an access token the server reads.
#[derive(Debug, Deserialize)]
struct Claims {
    /// The player's id at the identity provider.
    sub: String,
}

/// Checks the access token in `headers` against `validation`, returning the player it was issued
/// to.
async fn authenticate(
    keys: &Arc<SigningKeys>,
    validation: &Validation,
    headers: &HeaderMap,
) -> Result<PlayerId, Refusal> {
    let Authorization(bearer) = headers
        .typed_try_get::<Authorization<Bearer>>()
        .context("authorization is not a Bearer token")
        .map_err(Refusal::Unauthenticated)?
        .ok_or_else(|| Refusal::Unauthenticated(anyhow!("missing authorization metadata")))?;
    let header = decode_header(bearer.token())
        .context("malformed token")
        .map_err(Refusal::Unauthenticated)?;
    let kid = header
        .kid
        .ok_or_else(|| Refusal::Unauthenticated(anyhow!("the token names no signing key")))?;
    let jwk = keys
        .find(&kid)
        .await?
        .ok_or_else(|| Refusal::Unauthenticated(anyhow!("unknown signing key {kid}")))?;
    let key = DecodingKey::from_jwk(&jwk)
        .with_context(|| format!("unusable signing key {kid}"))
        .map_err(Refusal::Unavailable)?;
    let claims = decode::<Claims>(bearer.token(), &key, validation)
        .with_context(|| format!("verifying the token signed by key {kid}"))
        .map_err(Refusal::Unauthenticated)?
        .claims;
    claims
        .sub
        .parse()
        .with_context(|| format!("the token's subject {:?} is not a player id", claims.sub))
        .map_err(Refusal::Unauthenticated)
}

/// How long fetching the signing keys may take before the call is refused as unavailable.
const FETCH_TIMEOUT: Duration = Duration::from_secs(1);

/// How long fetching the signing keys pauses after a fetch that failed or lacked the requested key,
/// so tokens naming made-up keys cannot make every call fetch.
const MIN_REFETCH_INTERVAL: Duration = Duration::from_mins(1);

/// How long fetched signing keys are trusted, so a key the identity provider removed stops being
/// accepted.
const MAX_KEY_AGE: Duration = Duration::from_mins(10);

/// How long before the signing keys expire a call starts refetching them in the background, so
/// calls rarely wait for a fetch. Longer than [`MIN_REFETCH_INTERVAL`], so a failed refresh gets
/// retried before the keys expire.
const REFRESH_AHEAD: Duration = Duration::from_mins(2);

/// The identity provider's signing keys, fetched from its JWK Set and refreshed when a token names
/// a key not seen yet or when they near [`MAX_KEY_AGE`].
#[derive(Debug)]
struct SigningKeys {
    url: Url,
    client: reqwest::Client,
    /// The last key set fetched, if any.
    cached: RwLock<Option<Fetched>>,
    /// When the last fetch failed or lacked the requested key.
    missed_at: Arc<Mutex<Option<Instant>>>,
}

/// A key set and when it was fetched.
#[derive(Debug)]
struct Fetched {
    keys: JwkSet,
    at: Instant,
}

impl SigningKeys {
    /// The key named `kid`, refetching the key set when it is not cached or too old.
    async fn find(self: &Arc<Self>, kid: &str) -> Result<Option<Jwk>, Refusal> {
        if let Some((jwk, fetched_at)) = self.cached(kid)? {
            if fetched_at.elapsed() > MAX_KEY_AGE - REFRESH_AHEAD {
                self.refresh_in_background();
            }
            return Ok(Some(jwk));
        }
        // Held during the fetch: calls missing the same key wait for it, then find the key cached.
        let mut missed_at = self.missed_at.lock().await;
        if let Some((jwk, _)) = self.cached(kid)? {
            return Ok(Some(jwk));
        }
        if paused(*missed_at) {
            return Err(Refusal::Unavailable(anyhow!(
                "signing key {kid} not cached, and the last fetch missed less than {MIN_REFETCH_INTERVAL:?} ago"
            )));
        }
        self.refetch(&mut missed_at).await?;
        let found = self.cached(kid)?.map(|(jwk, _)| jwk);
        if found.is_none() {
            *missed_at = Some(Instant::now());
        }
        Ok(found)
    }

    /// Refetches the key set in a task of its own, unless a fetch is running or fetching is paused.
    fn refresh_in_background(self: &Arc<Self>) {
        let Ok(mut missed_at) = Arc::clone(&self.missed_at).try_lock_owned() else {
            return;
        };
        if paused(*missed_at) {
            return;
        }
        let keys = Arc::clone(self);
        // A failed refresh is recorded in `missed_at`; calls keep using the cached keys.
        tokio::spawn(async move {
            if let Err(refusal) = keys.refetch(&mut missed_at).await {
                let error = format!("{:#}", refusal.cause());
                warn!(error, "refreshing the signing keys failed");
            }
        });
    }

    /// Fetches the key set into the cache, recording a miss in `missed_at` when the fetch fails.
    async fn refetch(&self, missed_at: &mut Option<Instant>) -> Result<(), Refusal> {
        let fresh = match self.fetch().await {
            Ok(fresh) => fresh,
            Err(error) => {
                *missed_at = Some(Instant::now());
                return Err(Refusal::Unavailable(
                    error.context(format!("fetching the signing keys from {}", self.url)),
                ));
            }
        };
        *self
            .cached
            .write()
            .map_err(|error| Refusal::Internal(anyhow!("writing the key cache: {error}")))? =
            Some(Fetched {
                keys: fresh,
                at: Instant::now(),
            });
        Ok(())
    }

    /// The cached key named `kid` and when it was fetched, unless the cache is older than
    /// [`MAX_KEY_AGE`].
    fn cached(&self, kid: &str) -> Result<Option<(Jwk, Instant)>, Refusal> {
        Ok(self
            .cached
            .read()
            .map_err(|error| Refusal::Internal(anyhow!("reading the key cache: {error}")))?
            .as_ref()
            .filter(|fetched| fetched.at.elapsed() < MAX_KEY_AGE)
            .and_then(|fetched| Some((fetched.keys.find(kid)?.clone(), fetched.at))))
    }

    /// The key set the identity provider publishes now.
    async fn fetch(&self) -> anyhow::Result<JwkSet> {
        Ok(self
            .client
            .get(self.url.clone())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}

/// Whether fetching is paused after the miss at `missed_at`.
fn paused(missed_at: Option<Instant>) -> bool {
    missed_at.is_some_and(|at| at.elapsed() < MIN_REFETCH_INTERVAL)
}

/// Why a call did not reach its service: one variant per thing the caller must do. Each carries
/// the chain of causes.
#[derive(Debug, Error)]
enum Refusal {
    /// The caller must sign in again.
    #[error("invalid access token, sign in again")]
    Unauthenticated(#[source] anyhow::Error),
    /// The caller may retry later.
    #[error("cannot verify access tokens right now, retry later")]
    Unavailable(#[source] anyhow::Error),
    /// A server bug the caller cannot act on.
    #[error("internal server error")]
    Internal(#[source] anyhow::Error),
}

impl Refusal {
    /// Why the call is refused.
    const fn cause(&self) -> &anyhow::Error {
        match self {
            Self::Unauthenticated(cause) | Self::Unavailable(cause) | Self::Internal(cause) => {
                cause
            }
        }
    }

    /// Logs why the call is refused.
    fn log(&self) {
        let error = format!("{:#}", self.cause());
        match self {
            Self::Unauthenticated(_) | Self::Unavailable(_) => warn!(error, "call refused"),
            Self::Internal(_) => error!(error, "call refused"),
        }
    }

    /// The gRPC status telling the caller what to do.
    fn into_status(self) -> Status {
        let message = self.to_string();
        match self {
            Self::Unauthenticated(_) => Status::unauthenticated(message),
            Self::Unavailable(_) => Status::unavailable(message),
            Self::Internal(_) => Status::internal(message),
        }
    }
}

/// Whether the call at `path` needs no token.
fn is_public(path: &str) -> bool {
    let service = path
        .strip_prefix('/')
        .and_then(|path| path.split_once('/'))
        .map(|(service, _method)| service);
    service.is_some_and(|service| {
        PUBLIC_SERVICES.contains(&service)
            || (cfg!(feature = "dev") && service == REFLECTION_SERVICE)
    })
}
