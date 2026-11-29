//! Tables: games in progress and who sits at them.

use std::{fmt, str::FromStr};

use uuid::Uuid;

/// A table, identified by a random UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableId(Uuid);

impl FromStr for TableId {
    type Err = uuid::Error;

    /// Reads the table id `text`, a UUID.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(text).map(Self)
    }
}

impl fmt::Display for TableId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}
