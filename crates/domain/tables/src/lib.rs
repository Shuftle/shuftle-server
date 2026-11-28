//! Tables: games in progress and who sits at them.

use std::{fmt, str::FromStr};

use identity::PlayerId;
use shuftlib::engine::Game;
use thiserror::Error;
use uuid::Uuid;

/// A table, identified by a random UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableId(Uuid);

impl TableId {
    /// A new table id, random so it is unique without coordination.
    #[must_use]
    pub fn random() -> Self {
        Self(Uuid::new_v4())
    }
}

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

/// A table about to start: the rules of its game and a player in every seat. Only built by
/// [`NewTable::new`], so holding one proves the seating is complete.
pub struct NewTable<G: Game> {
    config: G::Config,
    seats: Vec<(G::Seat, PlayerId)>,
}

impl<G: Game> NewTable<G> {
    /// A table playing `G` with `config`, seating `players`.
    ///
    /// # Errors
    ///
    /// Returns why `players` does not fill every seat of the game exactly once.
    pub fn new(config: G::Config, players: Vec<(G::Seat, PlayerId)>) -> Result<Self, SeatingError> {
        for &seat in G::new(&config).seats() {
            match players.iter().filter(|&&(given, _)| given == seat).count() {
                0 => return Err(SeatingError(format!("seat {seat:?} is missing"))),
                1 => {}
                _ => return Err(SeatingError(format!("seat {seat:?} is taken twice"))),
            }
        }
        for (index, &(_, player)) in players.iter().enumerate() {
            if players[..index]
                .iter()
                .any(|&(_, earlier)| earlier == player)
            {
                return Err(SeatingError(format!("player {player} holds two seats")));
            }
        }
        Ok(Self {
            config,
            seats: players,
        })
    }

    /// The rules of the game.
    pub fn config(&self) -> &G::Config {
        &self.config
    }

    /// Who sits in each seat.
    pub fn seats(&self) -> &[(G::Seat, PlayerId)] {
        &self.seats
    }
}

/// Players do not fill every seat of a game exactly once: the reason says how.
#[derive(Debug, Error)]
#[error("{0}")]
pub struct SeatingError(String);

/// A table in play.
pub struct Table<G: Game> {
    seats: Vec<(G::Seat, PlayerId)>,
}

impl<G: Game> From<NewTable<G>> for Table<G> {
    fn from(table: NewTable<G>) -> Self {
        Self { seats: table.seats }
    }
}

impl<G: Game> Table<G> {
    /// The seat `player` holds.
    ///
    /// # Errors
    ///
    /// Returns [`NotSeated`] when `player` holds no seat at this table.
    pub fn seat_of(&self, player: PlayerId) -> Result<G::Seat, NotSeated> {
        self.seats
            .iter()
            .find(|&&(_, seated)| seated == player)
            .map(|&(seat, _)| seat)
            .ok_or(NotSeated)
    }
}

/// The player holds no seat at the table.
#[derive(Debug, Error)]
#[error("the player holds no seat at this table")]
pub struct NotSeated;
