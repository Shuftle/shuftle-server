//! The server's configuration, read from a TOML file.

use std::{net::SocketAddr, str::FromStr};

use serde::Deserialize;
use thiserror::Error;
use url::Url;

/// Everything the server needs to know about its deployment.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Where the server listens.
    pub listen: SocketAddr,
    /// Which browser pages may call the server.
    pub cors: Cors,
    /// How callers prove who they are.
    pub auth: Auth,
    /// Where live state is kept.
    pub valkey: Valkey,
    /// What the server reports about itself.
    pub telemetry: Telemetry,
}

impl FromStr for Config {
    type Err = toml::de::Error;

    fn from_str(toml: &str) -> Result<Self, Self::Err> {
        toml::from_str(toml)
    }
}

/// What the server reports about itself.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Telemetry {
    /// Where the metrics page is served, apart from the calls.
    pub metrics_listen: SocketAddr,
    /// Where traces are sent.
    pub traces: Traces,
}

/// Where traces are sent. Written as an address, or as `none` so that turning traces off is never
/// an omission.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub enum Traces {
    /// Traces are not sent.
    Off,
    /// Traces are sent over OTLP to this address.
    To(Url),
}

impl TryFrom<String> for Traces {
    type Error = url::ParseError;

    fn try_from(input: String) -> Result<Self, Self::Error> {
        if input == "none" {
            Ok(Self::Off)
        } else {
            Url::parse(&input).map(Self::To)
        }
    }
}

/// The Valkey server holding live state.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Valkey {
    /// The server's address, as a `redis://` URL.
    pub url: Url,
}

/// The identity provider whose access tokens the server accepts.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Auth {
    /// The `iss` every token must carry, exactly.
    pub issuer: Url,
    /// The `aud` every token must include: this server's client id at the identity provider.
    pub audience: String,
    /// Where the identity provider publishes its signing keys as a JWK Set.
    pub jwks_url: Url,
}

/// Cross-origin access for browsers.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cors {
    /// The pages whose scripts may call the server. Empty refuses every browser page.
    pub allowed_origins: Vec<AllowedOrigin>,
}

/// A web origin, written exactly as browsers send it in the `Origin` header.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct AllowedOrigin(String);

impl TryFrom<String> for AllowedOrigin {
    type Error = NotAnOrigin;

    fn try_from(input: String) -> Result<Self, Self::Error> {
        match Self::check(&input) {
            Ok(()) => Ok(Self(input)),
            Err(reason) => Err(NotAnOrigin { input, reason }),
        }
    }
}

impl AllowedOrigin {
    /// The origin as browsers send it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Checks that `input` is exactly the origin of the http or https URL it spells.
    fn check(input: &str) -> Result<(), Reason> {
        let url = HttpUrl::try_from(Url::parse(input).map_err(Reason::Unparsable)?)?;
        let expected = url.origin();
        if input == expected {
            Ok(())
        } else {
            Err(Reason::NotCanonical { expected })
        }
    }
}

/// A URL whose scheme is http or https, so its origin is a scheme, a host and a port.
struct HttpUrl(Url);

impl TryFrom<Url> for HttpUrl {
    type Error = Reason;

    fn try_from(url: Url) -> Result<Self, Self::Error> {
        match url.scheme() {
            "http" | "https" => Ok(Self(url)),
            _ => Err(Reason::UnsupportedScheme),
        }
    }
}

impl HttpUrl {
    /// The origin, written as browsers send it in the `Origin` header.
    fn origin(&self) -> String {
        self.0.origin().ascii_serialization()
    }
}

/// A configured origin is not written exactly as browsers send it.
#[derive(Debug, Error)]
#[error("`{input}` is not an origin: {reason}")]
pub struct NotAnOrigin {
    input: String,
    reason: Reason,
}

/// Why a configured origin was refused.
#[derive(Debug, Error)]
enum Reason {
    #[error(transparent)]
    Unparsable(url::ParseError),
    #[error("the scheme must be http or https")]
    UnsupportedScheme,
    #[error("did you mean `{expected}`?")]
    NotCanonical { expected: String },
}

/// Property-test strategies for configuration values.
#[cfg(feature = "testing")]
pub mod test_utils {
    use proptest::{
        option, prop_oneof,
        strategy::{Just, Strategy},
    };

    /// The parts of an origin as browsers send it: a scheme with its default port, a lowercase host
    /// and a port only when it is not the scheme's default.
    pub fn origin_parts() -> impl Strategy<Value = (&'static str, u16, String, Option<u16>)> {
        let scheme = prop_oneof![(Just("http"), Just(80_u16)), (Just("https"), Just(443_u16))];
        let host = "[a-z][a-z0-9]{0,10}(\\.[a-z][a-z0-9]{0,10}){0,3}";
        (scheme, host, option::of(1_u16..))
            .prop_filter("default port", |((_, default_port), _, port)| {
                *port != Some(*default_port)
            })
            .prop_map(|((scheme, default_port), host, port)| (scheme, default_port, host, port))
    }

    /// Origins written as browsers send them.
    pub fn canonical_origin() -> impl Strategy<Value = String> {
        origin_parts().prop_map(|(scheme, _, host, port)| match port {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        })
    }
}
