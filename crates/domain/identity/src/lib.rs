//! Players: who is calling.

use std::{fmt, str::FromStr};

use uuid::Uuid;

/// A player, identified by the subject of its access token at the identity provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PlayerId(Uuid);

impl FromStr for PlayerId {
    type Err = uuid::Error;

    /// Reads the player id `text`, a UUID.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(text).map(Self)
    }
}

impl fmt::Display for PlayerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}
