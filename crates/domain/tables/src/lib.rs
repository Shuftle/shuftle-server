//! Tables: games in progress and who sits at them.

use std::{fmt, str::FromStr};

use anyhow::anyhow;
use identity::PlayerId;
use shuftlib::{
    engine::{
        self, ChanceError, Game, ReplayErrorOf, Session, Status, Step, StepOf, UpdateSeenOf, Viewer,
    },
    rand::Rng,
};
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
        for &seat in G::seats(&config) {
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
}

/// Players do not fill every seat of a game exactly once: the reason says how.
#[derive(Debug, Error)]
#[error("{0}")]
pub struct SeatingError(String);

/// A table in play.
pub struct Table<G: Game> {
    seats: Vec<(G::Seat, PlayerId)>,
    session: Session<G>,
}

impl<G: Game> Table<G> {
    /// Starts the game at `table` with `chance`, its first chance outcome, such as the first deal.
    ///
    /// # Errors
    ///
    /// Returns why the new game does not accept `chance`.
    pub fn start(table: NewTable<G>, chance: G::Chance) -> Result<Self, ChanceError<G::Error>> {
        let mut session = Session::new(table.config);
        session.apply_chance(chance)?;
        Ok(Self {
            seats: table.seats,
            session,
        })
    }

    /// Starts the game at `table`, drawing from `rng` every chance outcome it waits for before the
    /// first move, such as the first deal.
    ///
    /// # Errors
    ///
    /// Returns why an outcome could not be drawn.
    pub fn deal(table: NewTable<G>, rng: &mut impl Rng) -> anyhow::Result<Self> {
        let mut session = Session::new(table.config);
        draw_chances(&mut session, rng)?;
        Ok(Self {
            seats: table.seats,
            session,
        })
    }

    /// The game at `table` after `steps`, the steps taken since it was created.
    ///
    /// # Errors
    ///
    /// Returns why a step cannot be applied.
    pub fn replay(
        table: NewTable<G>,
        steps: impl IntoIterator<Item = StepOf<G>>,
    ) -> Result<Self, ReplayErrorOf<G>> {
        Ok(Self {
            seats: table.seats,
            session: Session::replay(table.config, steps)?,
        })
    }

    /// The rules of the game.
    pub fn config(&self) -> &G::Config {
        self.session.config()
    }

    /// Who sits in each seat.
    pub fn seats(&self) -> &[(G::Seat, PlayerId)] {
        &self.seats
    }

    /// Every step taken since the table was created, hidden information included.
    pub fn log(&self) -> &[StepOf<G>] {
        self.session.log()
    }

    /// What `seat` may see of the game.
    pub fn observe(&self, seat: G::Seat) -> G::Observation {
        self.session.observe(seat)
    }

    /// Whether the game has ended.
    pub fn is_over(&self) -> bool {
        matches!(self.session.status(), Status::Over(_))
    }

    /// What `seat` saw of every step after the first `since`.
    ///
    /// # Errors
    ///
    /// Returns why the log cannot be replayed.
    pub fn updates_for(
        &self,
        seat: G::Seat,
        since: usize,
    ) -> Result<Vec<UpdateSeenOf<G>>, ReplayErrorOf<G>> {
        self.session.updates_for(Viewer::Seat(seat), since)
    }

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

    /// Takes `request.action` for `request.player`, then draws from `rng` every chance outcome the
    /// game waits for, such as the next deal. Returns the steps taken, or that the table already
    /// took this move right after `request.step_no`.
    ///
    /// # Errors
    ///
    /// Returns [`ActError::Stale`] when the player has not seen the last step,
    /// [`ActError::NotSeated`] when the player holds no seat at this table, and
    /// [`ActError::Refused`] when the game does not accept the action.
    pub fn act(&mut self, request: Move<G>, rng: &mut impl Rng) -> Result<Acted<G>, ActErrorOf<G>> {
        let seen = usize::try_from(request.step_no.0).ok();
        if seen != Some(self.log().len()) {
            let taken = self.seat_of(request.player).is_ok_and(|seat| {
                seen.and_then(|seen| self.log().get(seen))
                    == Some(&Step::Act {
                        seat,
                        action: request.action,
                    })
            });
            return if taken {
                Ok(Acted::AlreadyTaken)
            } else {
                Err(ActError::Stale)
            };
        }
        let seat = self
            .seat_of(request.player)
            .map_err(|NotSeated| ActError::NotSeated)?;
        let before = self.log().len();
        self.session
            .act(seat, request.action)
            .map_err(|error| match error {
                engine::ActError::AwaitingChance => ActError::Internal(anyhow!(
                    "a stored table should never wait for a chance outcome. This is a bug."
                )),
                error => ActError::Refused(error),
            })?;
        draw_chances(&mut self.session, rng).map_err(ActError::Internal)?;
        Ok(Acted::Taken(self.log()[before..].to_vec()))
    }
}

/// Draws from `rng` every chance outcome `session` waits for.
fn draw_chances<G: Game>(session: &mut Session<G>, rng: &mut impl Rng) -> anyhow::Result<()> {
    while matches!(session.status(), Status::Chance) {
        session.resolve_chance(rng).map_err(|error| {
            anyhow!(
                "the game waits for a chance outcome, so drawing one should succeed, but {error}. \
                 This is a bug."
            )
        })?;
    }
    Ok(())
}

/// What a move did to the table.
pub enum Acted<G: Game> {
    /// The table took the move: these steps follow it.
    Taken(Vec<StepOf<G>>),
    /// The table had already taken this move from this step, so nothing changed.
    AlreadyTaken,
}

/// The number of a step: the count of steps taken up to and including it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepNo(pub u64);

/// A player's request to act at a table.
pub struct Move<G: Game> {
    /// Who asks to act.
    pub player: PlayerId,
    /// The last step the player has seen.
    pub step_no: StepNo,
    /// The action to take.
    pub action: G::Action,
}

/// Why a move was refused: one variant per thing the caller must do. Each carries the chain of
/// causes.
#[derive(Debug, Error)]
pub enum ActError<S: fmt::Debug, E> {
    /// The table has moved past the last step the player has seen.
    #[error("the table has moved past the step the player has seen")]
    Stale,
    /// The player holds no seat at the table.
    #[error("the player holds no seat at this table")]
    NotSeated,
    /// The game does not accept the action.
    #[error("the game does not accept the action")]
    Refused(#[source] engine::ActError<S, E>),
    /// The table is in a state the server should never store, or a chance outcome failed.
    #[error("internal error")]
    Internal(#[source] anyhow::Error),
}

/// Why a move was refused at a table playing `G`.
pub type ActErrorOf<G> = ActError<<G as Game>::Seat, <G as Game>::Error>;

/// The player holds no seat at the table.
#[derive(Debug, Error)]
#[error("the player holds no seat at this table")]
pub struct NotSeated;
