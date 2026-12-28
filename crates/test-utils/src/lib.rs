//! Helpers shared by the Shuftle server's tests.

use std::{
    cell::OnceCell,
    fmt::Debug,
    fs, future, io,
    net::SocketAddr,
    sync::{
        Arc, LazyLock, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, anyhow, ensure};
use aws_lc_rs::{
    encoding::AsDer,
    rsa::{KeyPair, KeySize},
    signature::KeyPair as _,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use fail_parallel::FailPointRegistry;
use grpc::config::{Auth, Cors, Valkey};
use http_body::Body;
use http_body_util::{BodyExt, Full};
use hyper::{Response, StatusCode, server::conn::http1, service::service_fn};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
};
use identity::PlayerId;
use jsonwebtoken::{
    Algorithm, EncodingKey, Header,
    jwk::{
        AlgorithmParameters, CommonParameters, Jwk, JwkSet, KeyAlgorithm, PublicKeyUse,
        RSAKeyParameters, RSAKeyType,
    },
};
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use pkcs8::PrivateKeyInfoRef;
use proptest::{
    strategy::Strategy,
    test_runner::{Config, TestCaseError, TestRunner},
};
use redis::{AsyncCommands, aio::MultiplexedConnection};
use serde::{Deserialize, Serialize};
use shuftlib::{
    cards::deck::Deck,
    engine::Session,
    tressette::{self, Deal, HAND_SIZE, PerSeat, Seat, Tressette, TressetteCard},
};
use tables::{NewTable, Table};
use tokio::{
    io::copy_bidirectional,
    net::TcpStream,
    task::{JoinHandle, JoinSet},
};
use tokio::{net::TcpListener, runtime::Builder};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::SubscriberExt;
use url::Url;
use uuid::Uuid;
use valkey::Store;

/// Starts the server on a free port of this machine, refusing every browser page, and returns its
/// address. The server runs until the test's runtime shuts down.
///
/// # Errors
///
/// Returns the error that kept the server from listening or reaching the test Valkey.
pub async fn spawn_server() -> anyhow::Result<SocketAddr> {
    spawn_server_with_keys(KeyServer::start(&[TestKey::published()?]).await?.url()).await
}

/// Starts the server on a free port of this machine, allowing the browser pages `cors` allows, and
/// returns its address. The server runs until the test's runtime shuts down.
///
/// # Errors
///
/// Returns the error that kept the server from listening or reaching the test Valkey.
pub async fn spawn_server_with_cors(cors: Cors) -> anyhow::Result<SocketAddr> {
    let keys = KeyServer::start(&[TestKey::published()?]).await?;
    Ok(spawn(cors, keys.url().clone(), future::pending()).await?.0)
}

/// Starts the server on a free port of this machine, trusting the keys published at `jwks_url`,
/// and returns its address. The server runs until the test's runtime shuts down.
///
/// # Errors
///
/// Returns the error that kept the server from listening or reaching the test Valkey.
pub async fn spawn_server_with_keys(jwks_url: &Url) -> anyhow::Result<SocketAddr> {
    let (address, _) = spawn(
        Cors {
            allowed_origins: Vec::new(),
        },
        jwks_url.clone(),
        future::pending(),
    )
    .await?;
    Ok(address)
}

/// Starts the server on a free port of this machine, shutting down when `shutdown` completes, and
/// returns its address.
///
/// # Errors
///
/// Returns the error that kept the server from listening or reaching the test Valkey.
pub async fn spawn_server_until(
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<SocketAddr> {
    let keys = KeyServer::start(&[TestKey::published()?]).await?;
    let cors = Cors {
        allowed_origins: Vec::new(),
    };
    Ok(spawn(cors, keys.url().clone(), shutdown).await?.0)
}

/// Starts the server on a free port of this machine, pausing at the fail points configured in
/// `failpoints`, and returns its address. The server runs until the test's runtime shuts down.
///
/// # Errors
///
/// Returns the error that kept the server from listening or reaching the test Valkey.
pub async fn spawn_server_with_failpoints(
    failpoints: Arc<FailPointRegistry>,
) -> anyhow::Result<SocketAddr> {
    let keys = KeyServer::start(&[TestKey::published()?]).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(grpc::serve_with_failpoints(
        listener,
        TcpListener::bind("127.0.0.1:0").await?,
        Cors {
            allowed_origins: Vec::new(),
        },
        test_auth(keys.url().clone())?,
        test_store().await?,
        failpoints,
        future::pending(),
    ));
    Ok(address)
}

/// Starts the server on a free port of this machine with `cors`, trusting the keys published at
/// `jwks_url`, keeping live state in the test Valkey, and returns its address.
async fn spawn(
    cors: Cors,
    jwks_url: Url,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<(SocketAddr, SocketAddr)> {
    let metrics = TcpListener::bind("127.0.0.1:0").await?;
    let metrics_address = metrics.local_addr()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(grpc::serve(
        listener,
        metrics,
        cors,
        test_auth(jwks_url)?,
        test_store().await?,
        shutdown,
    ));
    Ok((address, metrics_address))
}

/// The configuration file naming the services `scripts/db.sh start` runs.
const TEST_CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/test.toml");

/// The part of the server's configuration the tests read from [`TEST_CONFIG`].
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TestConfig {
    /// The test Valkey.
    valkey: Valkey,
}

/// Connects to the test Valkey named in `config/test.toml`.
///
/// # Errors
///
/// Returns the error that kept the file from being read or the connection from opening; run
/// `scripts/db.sh start` first.
pub async fn test_store() -> anyhow::Result<Store> {
    Store::connect(&test_valkey_url()?)
        .await
        .context("connecting to the test Valkey; run `scripts/db.sh start` first")
}

/// Connects to a database of the test Valkey that nothing has used, for each case of a property
/// test to start empty.
///
/// # Errors
///
/// Returns the error that kept the file from being read or the connection from opening; run
/// `scripts/db.sh start` first.
pub async fn empty_test_store() -> anyhow::Result<Store> {
    connect_store(&empty_test_database()?).await
}

/// Connects `count` times to one database of the test Valkey that nothing has used, as that many
/// servers would.
///
/// # Errors
///
/// Returns the error that kept the file from being read or a connection from opening; run
/// `scripts/db.sh start` first.
pub async fn empty_test_stores(count: usize) -> anyhow::Result<Vec<Store>> {
    let url = empty_test_database()?;
    let mut stores = Vec::with_capacity(count);
    for _ in 0..count {
        stores.push(connect_store(&url).await?);
    }
    Ok(stores)
}

/// The URL of a database of the test Valkey that nothing has used.
fn empty_test_database() -> anyhow::Result<Url> {
    let mut url = configured_valkey_url()?;
    url.set_path(&take_database(&url)?.to_string());
    Ok(url)
}

/// Connects to the test Valkey at `url`.
async fn connect_store(url: &Url) -> anyhow::Result<Store> {
    Store::connect(url)
        .await
        .context("connecting to the test Valkey; run `scripts/db.sh start` first")
}

/// How many connections to the test Valkey bear `name`.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from listing its connections; run
/// `scripts/db.sh start` first.
pub async fn connections_named(name: &str) -> anyhow::Result<usize> {
    let mut connection = test_valkey().await?;
    let clients: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(&mut connection)
        .await
        .context("listing the test Valkey's connections")?;
    let field = format!("name={name}");
    Ok(clients
        .lines()
        .filter(|client| client.split(' ').any(|part| part == field))
        .count())
}

/// Whether a connection to this test's database bearing `name` is blocked, waiting for something
/// to read.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from listing its connections; run
/// `scripts/db.sh start` first.
pub async fn is_waiting(name: &str) -> anyhow::Result<bool> {
    let mut connection = test_valkey().await?;
    let clients: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(&mut connection)
        .await
        .context("listing the test Valkey's connections")?;
    let field = format!("name={name}");
    // Every test server names some of its connections alike.
    let database = format!("db={}", test_valkey_url()?.path().trim_start_matches('/'));
    Ok(clients.lines().any(|client| {
        let mut parts = client.split(' ');
        parts.clone().any(|part| part == field)
            && parts.clone().any(|part| part == database)
            && parts.any(|part| {
                part.strip_prefix("flags=")
                    .is_some_and(|flags| flags.contains('b'))
            })
    }))
}

/// The keys the server stores a table under, after `table:<id>:`.
const TABLE_KEYS: [&str; 3] = ["config", "seats", "steps"];

/// Each key of the table `table_id`, with the seconds it has left as Valkey's `TTL` reports them:
/// `-1` for a key that never expires, `-2` for a missing one.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn table_key_ttls(table_id: &str) -> anyhow::Result<Vec<(String, i64)>> {
    let mut connection = test_valkey().await?;
    let mut ttls = Vec::with_capacity(TABLE_KEYS.len());
    for key in TABLE_KEYS.map(|part| format!("table:{table_id}:{part}")) {
        let ttl: i64 = connection
            .ttl(&key)
            .await
            .with_context(|| format!("reading the time {key} has left"))?;
        ttls.push((key, ttl));
    }
    Ok(ttls)
}

/// The seconds the gameflow record of `player` has left, as Valkey's `TTL` reports them: `-1`
/// for a record that never expires, `-2` for a missing one.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn player_record_ttl(player: PlayerId) -> anyhow::Result<i64> {
    let mut connection = test_valkey().await?;
    let key = format!("player:{player}:gameflow");
    connection
        .ttl(&key)
        .await
        .with_context(|| format!("reading the time {key} has left"))
}

/// Sets the gameflow record of `player` to expire after `seconds`.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn set_player_record_ttl(player: PlayerId, seconds: i64) -> anyhow::Result<()> {
    let mut connection = test_valkey().await?;
    let key = format!("player:{player}:gameflow");
    let () = connection
        .expire(&key, seconds)
        .await
        .with_context(|| format!("setting {key} to expire"))?;
    Ok(())
}

/// The seconds the connected presence of `player` has left: its watch and its place in the queue,
/// as Valkey's `TTL` reports them.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn presence_ttls(player: PlayerId) -> anyhow::Result<[i64; 2]> {
    let mut connection = test_valkey().await?;
    let (watch, queue): (i64, i64) = redis::pipe()
        .ttl(format!("player:{player}:watch"))
        .ttl(format!("player:{player}:queue"))
        .query_async(&mut connection)
        .await
        .with_context(|| format!("reading the time the presence of {player} has left"))?;
    Ok([watch, queue])
}

/// The seconds the changes record of `player` has left, as Valkey's `TTL` reports them: `-2` for a
/// missing one.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn changes_ttl(player: PlayerId) -> anyhow::Result<i64> {
    let mut connection = test_valkey().await?;
    let key = format!("player:{player}:changes");
    connection
        .ttl(&key)
        .await
        .with_context(|| format!("reading the time {key} has left"))
}

/// Sets the watch and the place in the queue of `player` to expire after `seconds`.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn set_presence_ttl(player: PlayerId, seconds: i64) -> anyhow::Result<()> {
    let mut connection = test_valkey().await?;
    let () = redis::pipe()
        .expire(format!("player:{player}:watch"), seconds)
        .ignore()
        .expire(format!("player:{player}:queue"), seconds)
        .ignore()
        .query_async(&mut connection)
        .await
        .with_context(|| format!("setting the presence of {player} to expire"))?;
    Ok(())
}

/// Sets every key of the table `table_id` to expire after `seconds`.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn set_table_ttl(table_id: &str, seconds: i64) -> anyhow::Result<()> {
    let mut connection = test_valkey().await?;
    for key in TABLE_KEYS.map(|part| format!("table:{table_id}:{part}")) {
        let () = connection
            .expire(&key, seconds)
            .await
            .with_context(|| format!("setting {key} to expire"))?;
    }
    Ok(())
}

/// Expires the offer `offer_id` at once, as if no one had started its match in time.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn expire_offer(offer_id: &str) -> anyhow::Result<()> {
    let mut connection = test_valkey().await?;
    for key in ["", ":rules", ":seats"].map(|part| format!("offer:{offer_id}{part}")) {
        let () = connection
            .expire(&key, 0)
            .await
            .with_context(|| format!("expiring {key}"))?;
    }
    Ok(())
}

/// Leaves `left` to answer the offer `offer_id`, if it still awaits answers.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn set_time_to_answer(offer_id: &str, left: Duration) -> anyhow::Result<()> {
    set_time_left("offers:deadlines", offer_id, left)
        .await
        .with_context(|| format!("setting the time to answer the offer {offer_id}"))
}

/// Leaves `left` to finish the turn at the table `table_id`, if that turn is timed.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn set_turn_time_left(table_id: &str, left: Duration) -> anyhow::Result<()> {
    set_time_left("turns:deadlines", table_id, left)
        .await
        .with_context(|| format!("setting the time left for the turn at table {table_id}"))
}

/// Moves the deadline of `member` in the sorted set `deadlines`, if it has one, to `left` from
/// now.
async fn set_time_left(deadlines: &str, member: &str, left: Duration) -> anyhow::Result<()> {
    let mut connection = test_valkey().await?;
    let (seconds, microseconds): (u64, u64) = redis::cmd("TIME")
        .query_async(&mut connection)
        .await
        .context("reading the time of the test Valkey")?;
    let deadline = (Duration::from_secs(seconds) + Duration::from_micros(microseconds) + left)
        .as_micros()
        .to_string();
    redis::cmd("ZADD")
        .arg(deadlines)
        .arg("XX")
        .arg(deadline)
        .arg(member)
        .exec_async(&mut connection)
        .await
        .context("writing the deadline")
}

/// Puts a value that takes no steps where the table `table_id` keeps them, so that storing the
/// table fails.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from answering; run `scripts/db.sh start` first.
pub async fn block_table_steps(table_id: &str) -> anyhow::Result<()> {
    let mut connection = test_valkey().await?;
    connection
        .set(format!("table:{table_id}:steps"), "no stream")
        .await
        .with_context(|| format!("blocking the steps of table {table_id}"))
}

/// Makes the rules of the match `offer_id` unreadable.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from doing so.
pub async fn garble_offer_rules(offer_id: &str) -> anyhow::Result<()> {
    garble(&format!("offer:{offer_id}:rules")).await
}

/// Makes the config of the table `table_id` unreadable.
///
/// # Errors
///
/// Returns the error that kept the test Valkey from doing so.
pub async fn garble_table_config(table_id: &str) -> anyhow::Result<()> {
    garble(&format!("table:{table_id}:config")).await
}

/// Replaces what `key` holds with bytes that decode as nothing, keeping its time to live.
async fn garble(key: &str) -> anyhow::Result<()> {
    let mut connection = test_valkey().await?;
    redis::cmd("SET")
        .arg(key)
        .arg(&[u8::MAX])
        .arg("XX")
        .arg("KEEPTTL")
        .query_async::<String>(&mut connection)
        .await
        .with_context(|| format!("garbling {key}"))?;
    Ok(())
}

/// A connection to the test Valkey.
async fn test_valkey() -> anyhow::Result<MultiplexedConnection> {
    let url = test_valkey_url()?;
    redis::Client::open(url.as_str())
        .with_context(|| format!("reading {url}"))?
        .get_multiplexed_async_connection()
        .await
        .context("connecting to the test Valkey; run `scripts/db.sh start` first")
}

/// The key, in database 0 of the test Valkey, counting the databases handed out to tests.
const DATABASE_COUNTER: &str = "test:databases";

thread_local! {
    /// The database of the test running on this thread: the test runner gives each test a thread
    /// of its own.
    static DATABASE: OnceCell<i64> = const { OnceCell::new() };
}

/// The URL of this test's own database on the test Valkey named in `config/test.toml`.
fn test_valkey_url() -> anyhow::Result<Url> {
    let mut url = configured_valkey_url()?;
    let database = match DATABASE.with(|database| database.get().copied()) {
        Some(database) => database,
        None => {
            let taken = take_database(&url)?;
            DATABASE.with(|database| *database.get_or_init(|| taken))
        }
    };
    url.set_path(&database.to_string());
    Ok(url)
}

/// The URL of the test Valkey named in `config/test.toml`.
fn configured_valkey_url() -> anyhow::Result<Url> {
    let config: TestConfig = toml::from_str(
        &fs::read_to_string(TEST_CONFIG).with_context(|| format!("reading {TEST_CONFIG}"))?,
    )
    .with_context(|| format!("reading {TEST_CONFIG}"))?;
    Ok(config.valkey.url)
}

/// Takes a database no test has used since the Valkey at `url` started.
fn take_database(url: &Url) -> anyhow::Result<i64> {
    let mut connection = redis::Client::open(url.as_str())
        .with_context(|| format!("reading {url}"))?
        .get_connection()
        .context("connecting to the test Valkey; run `scripts/db.sh start` first")?;
    let (_, databases): (String, i64) = redis::cmd("CONFIG")
        .arg("GET")
        .arg("databases")
        .query(&mut connection)
        .context("reading how many databases the test Valkey has")?;
    let database: i64 = redis::cmd("INCR")
        .arg(DATABASE_COUNTER)
        .query(&mut connection)
        .context("taking a test database")?;
    ensure!(
        database < databases,
        "the test Valkey has no unused database left out of {databases}: restart it with \
         `scripts/db.sh stop` then `scripts/db.sh start`. If one test run needs more, raise \
         `VALKEY_DATABASES` in `scripts/db.sh` first"
    );
    Ok(database)
}

/// Runs `future` to completion on a single-threaded runtime of its own, as `#[tokio::test]` does,
/// for property tests, whose bodies are synchronous.
///
/// # Errors
///
/// Fails the test case with the error that kept the runtime from starting or that `future`
/// returned.
pub fn block_on<T>(future: impl Future<Output = anyhow::Result<T>>) -> Result<T, TestCaseError> {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| TestCaseError::fail(error.to_string()))?
        .block_on(future)
        .map_err(|error| TestCaseError::fail(format!("{error:#}")))
}

/// Checks `property` on cases from `strategy` against one server shared by every case, on a
/// single-threaded runtime of its own. `source` is the calling test's `file!()`, where proptest
/// records failing cases.
///
/// # Errors
///
/// Returns the error that kept the server from starting, or the failing case after shrinking.
pub fn check_against_server<S, F>(
    source: &'static str,
    strategy: &S,
    property: impl Fn(SocketAddr, S::Value) -> F,
) -> anyhow::Result<()>
where
    S: Strategy,
    S::Value: Debug,
    F: Future<Output = anyhow::Result<()>>,
{
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let address = runtime.block_on(spawn_server())?;
    let config = Config {
        source_file: Some(source),
        ..Config::default()
    };
    TestRunner::new(config)
        .run(strategy, |value| {
            runtime
                .block_on(property(address, value))
                .map_err(|error| TestCaseError::fail(format!("{error:#}")))
        })
        .map_err(|error| anyhow!("{error}"))
}

/// The content type of gRPC-Web requests and responses carrying protobuf.
pub const GRPC_WEB: &str = "application/grpc-web+proto";

/// A gRPC message frame holding an empty message: no compression flag, then a length of 0.
pub const EMPTY_MESSAGE: [u8; 5] = [0; 5];

/// An HTTP/2 client without TLS, sending raw requests as browsers and proxies do.
#[must_use]
pub fn http2_client<B>() -> Client<HttpConnector, B>
where
    B: Body + Send,
    B::Data: Send,
{
    let mut connector = HttpConnector::new();
    connector.set_nodelay(true);
    Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build(connector)
}

/// The issuer of the test identity provider.
const ISSUER: &str = "https://keycloak.test/realms/shuftle";

/// The audience the test server expects.
const AUDIENCE: &str = "shuftle-server";

/// How long test tokens stay valid.
const TOKEN_LIFETIME: Duration = Duration::from_hours(1);

/// The identity provider the test server trusts, publishing its keys at `jwks_url`.
///
/// # Errors
///
/// Returns the error that kept the settings from being built.
fn test_auth(jwks_url: Url) -> anyhow::Result<Auth> {
    Ok(Auth {
        issuer: Url::parse(ISSUER)?,
        audience: AUDIENCE.to_owned(),
        jwks_url,
    })
}

/// A signing key of the test identity provider, generated once per test binary.
pub struct TestKey {
    /// The private half, signing tokens.
    encoding: EncodingKey,
    /// The public half, as the identity provider publishes it.
    jwk: Jwk,
}

/// The test identity provider's keys, generated on first use: one it publishes, one it does not,
/// and one it publishes later.
static KEYS: LazyLock<Result<[TestKey; 3], String>> = LazyLock::new(|| {
    Ok([
        TestKey::generate("published").map_err(|error| format!("{error:#}"))?,
        TestKey::generate("unpublished").map_err(|error| format!("{error:#}"))?,
        TestKey::generate("rotated").map_err(|error| format!("{error:#}"))?,
    ])
});

impl TestKey {
    /// The key the test identity provider publishes.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the keys from being generated.
    pub fn published() -> anyhow::Result<&'static Self> {
        let [published, _, _] = KEYS.as_ref().map_err(|error| anyhow!("{error}"))?;
        Ok(published)
    }

    /// A key the test identity provider does not publish.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the keys from being generated.
    pub fn unpublished() -> anyhow::Result<&'static Self> {
        let [_, unpublished, _] = KEYS.as_ref().map_err(|error| anyhow!("{error}"))?;
        Ok(unpublished)
    }

    /// A key the test identity provider publishes while the server runs, as in a key rotation.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the keys from being generated.
    pub fn rotated() -> anyhow::Result<&'static Self> {
        let [_, _, rotated] = KEYS.as_ref().map_err(|error| anyhow!("{error}"))?;
        Ok(rotated)
    }

    /// Generates an RSA key named `kid` for RS256, as Keycloak signs by default. jsonwebtoken takes
    /// the PKCS#1 key, which aws-lc-rs exports wrapped in PKCS#8.
    fn generate(kid: &str) -> anyhow::Result<Self> {
        let pair = KeyPair::generate(KeySize::Rsa2048).map_err(|_| anyhow!("generating {kid}"))?;
        let der = pair.as_der().map_err(|_| anyhow!("encoding {kid}"))?;
        let public = pair.public_key();
        let base64url = |bytes: &[u8]| URL_SAFE_NO_PAD.encode(bytes);
        let jwk = Jwk {
            common: CommonParameters {
                public_key_use: Some(PublicKeyUse::Signature),
                key_algorithm: Some(KeyAlgorithm::RS256),
                key_id: Some(kid.to_owned()),
                ..CommonParameters::default()
            },
            algorithm: AlgorithmParameters::RSA(RSAKeyParameters {
                key_type: RSAKeyType::RSA,
                n: base64url(public.modulus().big_endian_without_leading_zero()),
                e: base64url(public.exponent().big_endian_without_leading_zero()),
            }),
        };
        let pkcs8 = PrivateKeyInfoRef::try_from(der.as_ref())
            .map_err(|error| anyhow!("unwrapping {kid} from PKCS#8: {error}"))?;
        Ok(Self {
            encoding: EncodingKey::from_rsa_der(pkcs8.private_key.as_bytes()),
            jwk,
        })
    }

    /// Signs `claims` as RS256, naming this key in the header.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the token from being signed.
    pub fn sign(&self, claims: &Claims) -> anyhow::Result<String> {
        self.sign_naming(self, claims)
    }

    /// Signs `claims` as RS256 without the claim named `claim`, naming this key in the header.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the token from being signed.
    pub fn sign_without(&self, claims: &Claims, claim: &str) -> anyhow::Result<String> {
        let mut claims = serde_json::to_value(claims)?;
        claims
            .as_object_mut()
            .context("claims should serialize to an object")?
            .remove(claim);
        let mut header = Header::new(Algorithm::RS256);
        header.kid.clone_from(&self.jwk.common.key_id);
        Ok(jsonwebtoken::encode(&header, &claims, &self.encoding)?)
    }

    /// Signs `claims` as RS256 with this key, naming `named` in the header.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the token from being signed.
    pub fn sign_naming(&self, named: &Self, claims: &Claims) -> anyhow::Result<String> {
        let mut header = Header::new(Algorithm::RS256);
        header.kid.clone_from(&named.jwk.common.key_id);
        Ok(jsonwebtoken::encode(&header, claims, &self.encoding)?)
    }
}

/// The claims of a test access token.
#[derive(Debug, Clone, Serialize)]
pub struct Claims {
    /// The issuer.
    pub iss: String,
    /// The audience.
    pub aud: String,
    /// The subject: the player's id at the identity provider.
    pub sub: String,
    /// When the token expires, in seconds since the Unix epoch.
    pub exp: u64,
}

impl Claims {
    /// Claims the test server accepts, for the player `sub`.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the current time from being read.
    pub fn valid(sub: &str) -> anyhow::Result<Self> {
        let expiry = SystemTime::now().duration_since(UNIX_EPOCH)? + TOKEN_LIFETIME;
        Ok(Self {
            iss: ISSUER.to_owned(),
            aud: AUDIENCE.to_owned(),
            sub: sub.to_owned(),
            exp: expiry.as_secs(),
        })
    }
}

/// The test identity provider's JWK Set endpoint, on a free port of this machine until the test's
/// runtime shuts down.
pub struct KeyServer {
    /// Where the keys are published.
    url: Url,
    /// The keys published now.
    keys: Arc<RwLock<JwkSet>>,
    /// How many times the keys have been fetched.
    fetches: Arc<AtomicUsize>,
    /// Whether requests go unanswered.
    hanging: Arc<AtomicBool>,
}

impl KeyServer {
    /// Starts publishing `keys`.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the server from listening.
    pub async fn start(keys: &[&TestKey]) -> anyhow::Result<Self> {
        let keys = Arc::new(RwLock::new(JwkSet {
            keys: keys.iter().map(|key| key.jwk.clone()).collect(),
        }));
        let fetches = Arc::new(AtomicUsize::new(0));
        let served = Arc::clone(&keys);
        let counted = Arc::clone(&fetches);
        let hanging = Arc::new(AtomicBool::new(false));
        let hangs = Arc::clone(&hanging);
        let url = listen(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            if hangs.load(Ordering::SeqCst) {
                return Ok(None);
            }
            Ok(Some(Response::new(Full::new(encode(&served)?))))
        })
        .await?;
        Ok(Self {
            url,
            keys,
            fetches,
            hanging,
        })
    }

    /// Where the keys are published.
    #[must_use]
    pub const fn url(&self) -> &Url {
        &self.url
    }

    /// How many times the keys have been fetched.
    #[must_use]
    pub fn fetches(&self) -> usize {
        self.fetches.load(Ordering::SeqCst)
    }

    /// Adds `key` to the published keys.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the keys from being updated.
    pub fn publish(&self, key: &TestKey) -> anyhow::Result<()> {
        self.keys
            .write()
            .map_err(|error| anyhow!("writing the published keys: {error}"))?
            .keys
            .push(key.jwk.clone());
        Ok(())
    }

    /// Leaves every later request unanswered, standing in for an identity provider that hangs. The
    /// requests still count as fetches.
    pub fn hang(&self) {
        self.hanging.store(true, Ordering::SeqCst);
    }
}

/// Starts a JWK Set endpoint that answers every request with 503 Service Unavailable, standing in
/// for an identity provider that cannot serve its keys, and returns where it listens.
///
/// # Errors
///
/// Returns the error that kept the endpoint from listening.
pub async fn failing_key_endpoint() -> anyhow::Result<Url> {
    listen(|| {
        Ok(Some(
            Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(Full::default())?,
        ))
    })
    .await
}

/// Starts a JWK Set endpoint that never answers, standing in for an identity provider that hangs,
/// and returns where it listens.
///
/// # Errors
///
/// Returns the error that kept the endpoint from listening.
pub async fn hanging_key_endpoint() -> anyhow::Result<Url> {
    listen(|| Ok(None)).await
}

/// Serves HTTP/1.1 on a free port of this machine until the test's runtime shuts down, answering
/// every request with what `respond` returns, or never when it returns `None`, and returns the JWK
/// Set URL there.
async fn listen<F>(respond: F) -> anyhow::Result<Url>
where
    F: Fn() -> anyhow::Result<Option<Response<Full<Bytes>>>> + Clone + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("http://{}/jwks", listener.local_addr()?))?;
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let respond = respond.clone();
            let service = service_fn(move |_request| {
                let response = respond();
                async move {
                    match response? {
                        Some(response) => anyhow::Ok(response),
                        None => future::pending().await,
                    }
                }
            });
            tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(stream), service));
        }
    });
    Ok(url)
}

/// The JSON of the key set `keys` holds now.
fn encode(keys: &RwLock<JwkSet>) -> anyhow::Result<Bytes> {
    let keys = keys
        .read()
        .map_err(|error| anyhow!("reading the published keys: {error}"))?;
    Ok(Bytes::from(serde_json::to_vec(&*keys)?))
}

/// Text that is not a UUID: up to 40 printable characters in any script.
pub fn not_a_uuid() -> impl Strategy<Value = String> {
    "\\PC{0,40}".prop_filter("a UUID", |text| Uuid::parse_str(text).is_err())
}

/// The unshuffled deck dealt by north.
///
/// # Errors
///
/// Returns why the deck could not be dealt.
pub fn unshuffled_deal() -> anyhow::Result<Deal> {
    let mut deck = Deck::italian();
    let mut hand = || -> anyhow::Result<[TressetteCard; HAND_SIZE]> {
        deck.draw_n(HAND_SIZE)
            .context("the deck holds a hand for every seat")?
            .map(TressetteCard::from)
            .collect::<Vec<_>>()
            .try_into()
            .map_err(|cards: Vec<_>| anyhow!("drew {} cards, not {HAND_SIZE}", cards.len()))
    };
    let hands = PerSeat {
        north: hand()?,
        east: hand()?,
        south: hand()?,
        west: hand()?,
    };
    Ok(Deal::new(Seat::North, hands)?)
}

/// A table at the game `session` has reached, with `players` seated.
///
/// # Errors
///
/// Returns why the table could not be set up.
pub fn table_at(
    players: &[(Seat, PlayerId)],
    session: &Session<Tressette>,
) -> anyhow::Result<Table<Tressette>> {
    let table = NewTable::new(*session.config(), players.to_vec())?;
    Ok(Table::replay(table, session.log().to_vec())?)
}

/// A table just after the unshuffled deal, with default rules and a random player in every seat.
///
/// # Errors
///
/// Returns why the table could not be set up.
pub fn dealt_table() -> anyhow::Result<Table<Tressette>> {
    let players = Seat::ALL
        .into_iter()
        .map(|seat| Ok((seat, Uuid::new_v4().to_string().parse()?)))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let table = NewTable::<Tressette>::new(tressette::Config::default(), players)?;
    Ok(Table::start(table, unshuffled_deal()?)?)
}

/// What the code running on this thread logged since [`capture_logs`].
#[derive(Clone, Default)]
pub struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    /// The log lines so far.
    ///
    /// # Errors
    ///
    /// Returns why the lines cannot be read.
    pub fn text(&self) -> anyhow::Result<String> {
        let bytes = self
            .0
            .lock()
            .map_err(|error| anyhow!("reading the logs: {error}"))?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }
}

impl io::Write for Logs {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .map_err(|error| io::Error::other(error.to_string()))?
            .extend_from_slice(line);
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Keeps what this thread logs until the returned guard drops. A server started on a
/// single-threaded test runtime runs on this thread, so its logs are kept too.
#[must_use]
pub fn capture_logs() -> (Logs, DefaultGuard) {
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(move || writer.clone())
        .finish();
    (logs, tracing::subscriber::set_default(subscriber))
}

/// Starts a server like [`spawn_server`] and returns its address and the address of its metrics
/// page.
///
/// # Errors
///
/// Returns the error that kept the server from listening or reaching the test Valkey.
pub async fn spawn_server_with_metrics() -> anyhow::Result<(SocketAddr, SocketAddr)> {
    let keys = KeyServer::start(&[TestKey::published()?]).await?;
    let cors = Cors {
        allowed_origins: Vec::new(),
    };
    spawn(cors, keys.url().clone(), future::pending()).await
}

/// The metrics page at `address`.
///
/// # Errors
///
/// Returns the error that kept the page from being read.
pub async fn scrape(address: SocketAddr) -> anyhow::Result<String> {
    let client: Client<HttpConnector, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http();
    let page = client
        .get(format!("http://{address}/metrics").parse()?)
        .await?;
    let status = page.status();
    ensure!(
        status == StatusCode::OK,
        "the metrics page answered {status}"
    );
    Ok(String::from_utf8(
        page.into_body().collect().await?.to_bytes().to_vec(),
    )?)
}

/// Keeps the spans this thread closes until the returned guard drops. A server started on a
/// single-threaded test runtime runs on this thread, so its spans are kept too.
#[must_use]
pub fn capture_spans() -> (InMemorySpanExporter, DefaultGuard) {
    let spans = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(spans.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    (spans, tracing::subscriber::set_default(subscriber))
}

/// A way to the test Valkey that can be cut, as a failing network would.
pub struct ValkeyProxy {
    /// Reaches this test's database through the proxy.
    url: Url,
    /// Accepts and forwards the connections.
    forwarding: JoinHandle<()>,
}

impl ValkeyProxy {
    /// Starts forwarding to the test Valkey.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the proxy from listening.
    pub async fn start() -> anyhow::Result<Self> {
        let mut url = test_valkey_url()?;
        let target = url
            .socket_addrs(|| None)?
            .into_iter()
            .next()
            .with_context(|| format!("{url} should name an address"))?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        url.set_port(Some(port))
            .ok()
            .with_context(|| format!("{url} should take a port"))?;
        let forwarding = tokio::spawn(async move {
            // Dropped with the task, which closes every connection.
            let mut connections = JoinSet::new();
            while let Ok((mut client, _)) = listener.accept().await {
                connections.spawn(async move {
                    if let Ok(mut valkey) = TcpStream::connect(target).await {
                        copy_bidirectional(&mut client, &mut valkey).await.ok();
                    }
                });
            }
        });
        Ok(Self { url, forwarding })
    }

    /// Closes every connection through the proxy and refuses new ones.
    pub async fn cut(&mut self) {
        self.forwarding.abort();
        // Waited for, so that nothing is forwarded once this returns.
        (&mut self.forwarding).await.ok();
    }
}

/// Starts a server like [`spawn_server`] reaching Valkey through `proxy`, and returns its address.
///
/// # Errors
///
/// Returns the error that kept the server from listening or reaching the test Valkey.
pub async fn spawn_server_through(proxy: &ValkeyProxy) -> anyhow::Result<SocketAddr> {
    let keys = KeyServer::start(&[TestKey::published()?]).await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(grpc::serve(
        listener,
        TcpListener::bind("127.0.0.1:0").await?,
        Cors {
            allowed_origins: Vec::new(),
        },
        test_auth(keys.url().clone())?,
        Store::connect(&proxy.url).await?,
        future::pending(),
    ));
    Ok(address)
}
