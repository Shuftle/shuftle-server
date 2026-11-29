//! Live state in Valkey: the tables being played.

use std::collections::HashMap;

use anyhow::{Context, bail};
use prost::Message;
use proto::shuftle::table::v1alpha1::{self as wire, config::Game};
use redis::{Client, aio::ConnectionManager};
use shuftlib::tressette::{self, Seat, Tressette};
use tables::{NewTable, Table, TableId};
use thiserror::Error;
use url::Url;

/// A connection to Valkey, shared by every call and reconnecting on its own.
#[derive(Clone)]
pub struct Store {
    connection: ConnectionManager,
}

impl Store {
    /// Connects to the Valkey server at `url`.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the connection from opening.
    pub async fn connect(url: &Url) -> anyhow::Result<Self> {
        let client = Client::open(url.as_str()).with_context(|| format!("reading {url}"))?;
        let connection = ConnectionManager::new(client)
            .await
            .with_context(|| format!("connecting to {url}"))?;
        Ok(Self { connection })
    }

    /// Stores `table` under a new id, which it returns.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from storing the table.
    pub async fn create_table(&self, table: AnyNewTable) -> anyhow::Result<TableId> {
        let id = TableId::random();
        let (game, seats) = match &table {
            AnyNewTable::Tressette(table) => (
                Game::Tressette((*table.config()).into()),
                table
                    .seats()
                    .iter()
                    .map(|&(seat, player)| (player.to_string(), tressette_seat_name(seat)))
                    .collect::<Vec<_>>(),
            ),
        };
        let config = wire::Config {
            game: Some(game),
            time_control: None,
        };
        let mut connection = self.connection.clone();
        redis::pipe()
            .atomic()
            .set(config_key(id), config.encode_to_vec())
            .ignore()
            .hset_multiple(seats_key(id), &seats)
            .ignore()
            .query_async::<()>(&mut connection)
            .await
            .with_context(|| format!("storing table {id}"))?;
        Ok(id)
    }

    /// Loads the table `id`.
    ///
    /// # Errors
    ///
    /// Returns [`LoadError::NotFound`] when no such table exists, and [`LoadError::Internal`] when
    /// Valkey fails or holds a table the server cannot read.
    pub async fn load_table(&self, id: TableId) -> Result<AnyTable, LoadError> {
        let mut connection = self.connection.clone();
        let (config, seats): (Option<Vec<u8>>, HashMap<String, String>) = redis::pipe()
            .atomic()
            .get(config_key(id))
            .hgetall(seats_key(id))
            .query_async(&mut connection)
            .await
            .with_context(|| format!("loading table {id}"))
            .map_err(LoadError::Internal)?;
        let config = config.ok_or(LoadError::NotFound)?;
        read_table(&config, seats)
            .with_context(|| format!("reading table {id}"))
            .map_err(LoadError::Internal)
    }
}

/// The key holding the config of the table `id`.
fn config_key(id: TableId) -> String {
    format!("table:{id}:config")
}

/// The key holding which seat each player holds at the table `id`.
fn seats_key(id: TableId) -> String {
    format!("table:{id}:seats")
}

/// The table stored as the encoded `config` and `seats`, by player.
fn read_table(config: &[u8], seats: HashMap<String, String>) -> anyhow::Result<AnyTable> {
    let config = wire::Config::decode(config).context("decoding the config")?;
    match config.game.context("the config names no game")? {
        Game::Tressette(config) => {
            let config =
                tressette::Config::try_from(config).context("reading the tressette config")?;
            let players = seats
                .into_iter()
                .map(|(player, seat)| {
                    let player = player
                        .parse()
                        .with_context(|| format!("{player:?} is not a player id"))?;
                    Ok((tressette_seat(&seat)?, player))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let table = NewTable::new(config, players).context("seating the players")?;
            Ok(AnyTable::Tressette(table.into()))
        }
    }
}

/// How a tressette seat is stored.
fn tressette_seat_name(seat: Seat) -> &'static str {
    match seat {
        Seat::North => "north",
        Seat::East => "east",
        Seat::South => "south",
        Seat::West => "west",
    }
}

/// The tressette seat stored as `name`.
fn tressette_seat(name: &str) -> anyhow::Result<Seat> {
    match name {
        "north" => Ok(Seat::North),
        "east" => Ok(Seat::East),
        "south" => Ok(Seat::South),
        "west" => Ok(Seat::West),
        _ => bail!("{name:?} is not a tressette seat"),
    }
}

/// Why a table could not be loaded: one variant per thing the caller must do. Each carries the
/// chain of causes.
#[derive(Debug, Error)]
pub enum LoadError {
    /// No table has the requested id.
    #[error("no such table")]
    NotFound,
    /// Valkey failed or holds data the server cannot read.
    #[error("internal error")]
    Internal(#[source] anyhow::Error),
}

/// A table about to start, in any game the server plays.
pub enum AnyNewTable {
    /// A game of tressette.
    Tressette(NewTable<Tressette>),
}

/// A table in play, in any game the server plays.
pub enum AnyTable {
    /// A game of tressette.
    Tressette(Table<Tressette>),
}
