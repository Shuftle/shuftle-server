//! Players: who is calling.

use std::str::FromStr;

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
