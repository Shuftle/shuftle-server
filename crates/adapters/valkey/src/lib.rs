//! Live state in Valkey: the tables being played and what each player is doing.

mod notes;
mod queue;
mod start;
mod turns;

use std::{collections::HashMap, fmt::Display, time::Duration};

use anyhow::{Context, bail};
use identity::PlayerId;
use prost::Message;
use proto::shuftle::table::v1alpha1::{self as wire, config::Game};
use redis::{
    AsyncCommands, AsyncConnectionConfig, Client, Pipeline, RedisError,
    aio::{ConnectionManager, MultiplexedConnection},
    streams::{StreamId, StreamMaxlen, StreamRangeReply, StreamReadOptions, StreamReadReply},
};
use shuftlib::{
    engine::{Step, StepOf},
    tressette::{self, Action, Seat, Tressette},
};
use tables::{NewTable, StepNo, Table, TableId};
use thiserror::Error;
use url::Url;
use uuid::Uuid;

pub use queue::{AnswerError, EnqueueError, LeaveError, LineFollower, MATCH_PLAYERS, Offer};
pub use start::{AnyNewTable, ReadyFollower, ReadyMatch};
pub use turns::NextTurn;
use turns::Turn;

/// The part of Valkey's refusal of an `XADD` whose entry ID is not above the last one. The refusal
/// carries only the generic `ERR` code, so the text is what identifies it.
const ID_NOT_ABOVE_LAST: &str = "equal or smaller than the target stream top item";

/// How long a follower's connection waits for Valkey to answer, beyond the time a read blocks,
/// before counting the read as failed.
const FOLLOW_REPLY_MARGIN: Duration = Duration::from_secs(5);

/// How long, in seconds, a table and its players' records stay in Valkey after their last write.
/// Games in progress write far more often, and a player who lost their connection near the end
/// has time to come back and see the result.
const TABLE_TTL_SECONDS: i64 = 10 * 60;

/// How many entries a player's gameflow stream keeps: only the latest one is current.
const PLAYER_ENTRIES: usize = 1;

/// The field of a player's gameflow entry naming the table the player is seated at.
const TABLE_FIELD: &str = "table";

/// How many of a follower's reads a player's presence outlasts, so that one slow round trip does
/// not count the player as gone.
const PRESENCE_READS: u64 = 3;

/// The field of an entry in a player's changes stream. Only the entry's arrival matters.
const CHANGE_FIELD: &str = "change";

/// The answer of a player who accepted an offer, in the offer's record.
const ACCEPTED: &str = "accepted";

/// The answer of a player who declined an offer, in the offer's record.
const DECLINED: &str = "declined";

/// The key of the set of matches every player has accepted whose game has not started.
const READY_KEY: &str = "matches:ready";

/// The key of the stream announcing that a match is ready to start.
const READY_CHANGES_KEY: &str = "matches:ready:changes";

/// The key of the set of offers awaiting answers, each scored by its deadline.
const DEADLINES_KEY: &str = "offers:deadlines";

/// The stream entry id below every real one, to read a stream from its start.
const NO_ENTRY: &str = "0-0";

/// A connection to Valkey, shared by every call and reconnecting on its own.
#[derive(Clone)]
pub struct Store {
    client: Client,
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
        let connection = ConnectionManager::new(client.clone())
            .await
            .with_context(|| format!("connecting to {url}"))?;
        Ok(Self { client, connection })
    }

    /// Opens a connection of its own, named `follow:<id>`, for waiting on new steps at the table
    /// `id`. Each read blocks for up to `block`, so a dead connection shows as a read that gets
    /// no answer in time.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the connection from opening, or why Valkey cannot block for
    /// `block`.
    pub async fn follower(&self, id: TableId, block: Duration) -> anyhow::Result<Follower> {
        let (connection, block_ms) = self.blocking_connection(id, block).await?;
        Ok(Follower {
            connection,
            id,
            block_ms,
        })
    }

    /// Makes the caller the one follower of `player`, ending any other, and opens a connection of
    /// its own, named `follow:<player>`, for following what `player` does. Each read blocks for up
    /// to `block`, so a dead connection shows as a read that gets no answer in time. The player
    /// counts as connected while the follower is waited on.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the connection from opening or Valkey from answering, or why
    /// Valkey cannot block for `block`.
    pub async fn player_follower(
        &self,
        player: PlayerId,
        block: Duration,
    ) -> anyhow::Result<PlayerFollower> {
        let (mut connection, block_ms) = self.blocking_connection(player, block).await?;
        let presence_ms = u64::try_from(block.as_millis())
            .ok()
            .and_then(|block_ms| block_ms.checked_mul(PRESENCE_READS))
            .with_context(|| format!("blocking for {block:?} is too long for a presence"))?;
        let watch = Uuid::new_v4().to_string();
        let (last_change,): (String,) = redis::pipe()
            .atomic()
            .cmd("SET")
            .arg(watch_key(player))
            .arg(&watch)
            .arg("PX")
            .arg(presence_ms)
            .ignore()
            .xadd_maxlen(
                changes_key(player),
                StreamMaxlen::Equals(PLAYER_ENTRIES),
                "*",
                &[(CHANGE_FIELD, "watch")],
            )
            .cmd("PEXPIRE")
            .arg(changes_key(player))
            .arg(presence_ms)
            .ignore()
            .query_async(&mut connection)
            .await
            .with_context(|| format!("registering a follower of player {player}"))?;
        let mut follower = PlayerFollower {
            connection,
            shared: self.connection.clone(),
            player,
            watch,
            block_ms,
            presence_ms,
            last_change,
            last_entry: NO_ENTRY.to_owned(),
            table: None,
        };
        if let Some(entry) = latest_seating(&mut follower.connection, player).await? {
            follower.take(&entry)?;
        }
        Ok(follower)
    }

    /// The table `player` was last seated at, if any.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering, or why its record cannot be read.
    pub async fn seated_table(&self, player: PlayerId) -> anyhow::Result<Option<TableId>> {
        let mut connection = self.connection.clone();
        latest_seating(&mut connection, player)
            .await?
            .map(|entry| seating_table(player, &entry))
            .transpose()
    }

    /// Opens a connection named `follow:<followed>` for blocking reads, which hold up every other
    /// call on their connection, and returns it with `block` in milliseconds.
    async fn blocking_connection(
        &self,
        followed: impl Display,
        block: Duration,
    ) -> anyhow::Result<(MultiplexedConnection, usize)> {
        let block_ms = usize::try_from(block.as_millis())
            .with_context(|| format!("blocking for {block:?} is too long for Valkey"))?;
        let reply_timeout = block
            .checked_add(FOLLOW_REPLY_MARGIN)
            .with_context(|| format!("blocking for {block:?} is too long for a reply timeout"))?;
        let config = AsyncConnectionConfig::new().set_response_timeout(Some(reply_timeout));
        let mut connection = self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .with_context(|| format!("opening a connection to follow {followed}"))?;
        redis::cmd("CLIENT")
            .arg("SETNAME")
            .arg(format!("follow:{followed}"))
            .query_async::<()>(&mut connection)
            .await
            .with_context(|| format!("naming the connection following {followed}"))?;
        Ok((connection, block_ms))
    }

    /// Stores `table` under a new id, which it returns.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from storing the table.
    pub async fn create_table(&self, table: AnyTable) -> anyhow::Result<TableId> {
        let id = TableId::random();
        let (pipe, ..) = table_writes(id, &table);
        let mut connection = self.connection.clone();
        pipe.query_async::<()>(&mut connection)
            .await
            .with_context(|| format!("storing table {id}"))?;
        Ok(id)
    }

    /// Saves the steps `table`, stored under `id`, took after step `after`.
    ///
    /// # Errors
    ///
    /// Returns [`AppendError::Conflict`] when the table has moved past step `after`, and
    /// [`AppendError::Internal`] when Valkey fails.
    pub async fn append(
        &self,
        id: TableId,
        after: StepNo,
        table: &AnyTable,
    ) -> Result<(), AppendError> {
        let (records, turn) = match table {
            AnyTable::Tressette(table) => {
                let steps = usize::try_from(after.0)
                    .ok()
                    .and_then(|after| table.log().get(after..))
                    .with_context(|| {
                        format!(
                            "table {id} should hold the step {} it was loaded at. This is a bug.",
                            after.0
                        )
                    })
                    .map_err(AppendError::Internal)?;
                // A declaration leaves the seat its turn, with the time it had left.
                let played = steps.iter().any(|step| {
                    matches!(
                        step,
                        Step::Act {
                            action: Action::Play(_) | Action::Lead { .. },
                            ..
                        }
                    )
                });
                let turn = if table.is_over() {
                    Turn::End
                } else if played {
                    Turn::Start
                } else {
                    Turn::Keep
                };
                let records = steps
                    .iter()
                    .cloned()
                    .map(tressette_record)
                    .collect::<Vec<_>>();
                (records, turn)
            }
        };
        let mut pipe = redis::pipe();
        pipe.atomic()
            .add_command(turns::save_steps(id, after, &records, turn))
            .ignore();
        let AnyTable::Tressette(table) = table;
        expire_later(
            &mut pipe,
            id,
            table.seats().iter().map(|&(_, player)| player),
        );
        let mut connection = self.connection.clone();
        pipe.query_async::<()>(&mut connection)
            .await
            .map_err(|error| {
                if is_entry_refused(&error) {
                    AppendError::Conflict
                } else {
                    AppendError::Internal(
                        anyhow::Error::new(error).context(format!("appending to table {id}")),
                    )
                }
            })
    }

    /// Checks that Valkey answers.
    ///
    /// # Errors
    ///
    /// Returns the error that kept it from answering.
    pub async fn ping(&self) -> anyhow::Result<()> {
        let mut connection = self.connection.clone();
        redis::cmd("PING")
            .query_async::<String>(&mut connection)
            .await
            .context("pinging Valkey")?;
        Ok(())
    }

    /// Loads the table `id`.
    ///
    /// # Errors
    ///
    /// Returns [`LoadError::NotFound`] when no such table exists, and [`LoadError::Internal`] when
    /// Valkey fails or holds a table the server cannot read.
    pub async fn load_table(&self, id: TableId) -> Result<AnyTable, LoadError> {
        let mut connection = self.connection.clone();
        let (config, seats, steps): (Option<Vec<u8>>, HashMap<String, String>, StreamRangeReply) =
            redis::pipe()
                .atomic()
                .get(config_key(id))
                .hgetall(seats_key(id))
                .xrange_all(steps_key(id))
                .query_async(&mut connection)
                .await
                .with_context(|| format!("loading table {id}"))
                .map_err(LoadError::Internal)?;
        let config = config.ok_or(LoadError::NotFound)?;
        read_table(&config, seats, &steps)
            .with_context(|| format!("reading table {id}"))
            .map_err(LoadError::Internal)
    }
}

/// A connection waiting for new steps at a table.
pub struct Follower {
    connection: MultiplexedConnection,
    /// The table followed.
    id: TableId,
    /// How long each read blocks, in milliseconds.
    block_ms: usize,
}

impl Follower {
    /// Waits until the table holds steps after step `after`.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn wait_after(&mut self, after: StepNo) -> anyhow::Result<()> {
        let options = StreamReadOptions::default().block(self.block_ms);
        loop {
            let reply: Option<StreamReadReply> = self
                .connection
                .xread_options(&[steps_key(self.id)], &[format!("{}-0", after.0)], &options)
                .await
                .with_context(|| format!("waiting for steps at table {}", self.id))?;
            if reply.is_some_and(|reply| !reply.keys.is_empty()) {
                return Ok(());
            }
        }
    }
}

/// A connection following the tables a player is seated at.
pub struct PlayerFollower {
    connection: MultiplexedConnection,
    /// The connection every call shares, free while `connection` blocks.
    shared: ConnectionManager,
    /// The player followed.
    player: PlayerId,
    /// Tells this follower apart from others of the same player.
    watch: String,
    /// How long each read blocks, in milliseconds.
    block_ms: usize,
    /// How long the player counts as connected after the follower last read, in milliseconds.
    presence_ms: u64,
    /// The id of the last changes entry read.
    last_change: String,
    /// The id of the last gameflow entry read.
    last_entry: String,
    /// The table that entry names.
    table: Option<TableId>,
}

impl PlayerFollower {
    /// The table the player was last seated at, if any.
    #[must_use]
    pub const fn table(&self) -> Option<TableId> {
        self.table
    }

    /// Waits until something about the player changes or, when `after` is given, until the current
    /// table holds steps after it.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn wait_for_change(&mut self, after: Option<StepNo>) -> anyhow::Result<()> {
        let options = StreamReadOptions::default().block(self.block_ms);
        let player_stream = player_key(self.player);
        let changes_stream = changes_key(self.player);
        let mut keys = vec![player_stream.clone(), changes_stream.clone()];
        let mut ids = vec![self.last_entry.clone(), self.last_change.clone()];
        if let Some((table, after)) = self.table.zip(after) {
            keys.push(steps_key(table));
            ids.push(format!("{}-0", after.0));
        }
        loop {
            self.stay_present().await?;
            let reply: Option<StreamReadReply> = self
                .connection
                .xread_options(&keys, &ids, &options)
                .await
                .with_context(|| format!("waiting on the gameflow of player {}", self.player))?;
            let Some(reply) = reply.filter(|reply| !reply.keys.is_empty()) else {
                continue;
            };
            for stream in reply.keys {
                let Some(entry) = stream.ids.last() else {
                    continue;
                };
                if stream.key == player_stream {
                    self.take(entry)?;
                } else if stream.key == changes_stream {
                    self.last_change.clone_from(&entry.id);
                }
            }
            return Ok(());
        }
    }

    /// Whether this is still the player's follower and, if so, what the player is queued for. Moves
    /// on to the table the player is seated at, read at the same moment.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering, or why the queued rules cannot be read.
    pub async fn standing(&mut self) -> anyhow::Result<Standing> {
        let player = self.player;
        let (watch, queued, offer, seatings): (
            Option<String>,
            Option<Vec<u8>>,
            Option<String>,
            StreamRangeReply,
        ) = redis::pipe()
            .atomic()
            .get(watch_key(player))
            .get(queue_key(player))
            .get(offer_key(player))
            .xrevrange_count(player_key(player), "+", "-", PLAYER_ENTRIES)
            .query_async(&mut self.connection)
            .await
            .with_context(|| format!("reading the standing of player {player}"))?;
        if watch.is_some_and(|watch| watch != self.watch) {
            return Ok(Standing::Replaced);
        }
        if let Some(entry) = seatings.ids.first() {
            self.take(entry)?;
        }
        let offer = match offer {
            Some(id) => Some(self.offer_standing(id).await?),
            None => None,
        };
        let queued = queued
            .map(|config| {
                wire::Config::decode(config.as_slice()).context(
                    "the queued config should decode, as the server wrote it. This is a bug.",
                )
            })
            .transpose()?;
        Ok(Standing::Current { queued, offer })
    }

    /// The offer `id` and how many of its players have accepted it.
    async fn offer_standing(&mut self, id: String) -> anyhow::Result<OfferStanding> {
        let answers: Vec<String> = self
            .connection
            .hvals(offer_record_key(&id))
            .await
            .with_context(|| format!("reading the answers to the offer {id}"))?;
        let accepted = answers.iter().filter(|&answer| answer == ACCEPTED).count();
        let time_left = queue::time_left(&mut self.connection, &id).await?;
        Ok(OfferStanding {
            id,
            accepted,
            time_left,
        })
    }

    /// Ends the following: unless a newer follower has taken over, the player counts as gone and
    /// leaves the queue.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn close(mut self) -> anyhow::Result<()> {
        queue::end_watch(&mut self.shared, self.player, &self.watch).await
    }

    /// Keeps the player counted as connected.
    async fn stay_present(&mut self) -> anyhow::Result<()> {
        let player = self.player;
        let mut pipe = redis::pipe();
        for key in [watch_key(player), queue_key(player), changes_key(player)] {
            pipe.cmd("PEXPIRE").arg(key).arg(self.presence_ms).ignore();
        }
        pipe.query_async(&mut self.connection)
            .await
            .with_context(|| format!("keeping player {player} connected"))
    }

    /// Moves on to `entry`, the latest of the player's gameflow.
    fn take(&mut self, entry: &StreamId) -> anyhow::Result<()> {
        self.table = Some(seating_table(self.player, entry)?);
        self.last_entry.clone_from(&entry.id);
        Ok(())
    }
}

/// What a follower's player is doing besides sitting at a table.
pub enum Standing {
    /// A newer follower has taken over.
    Replaced,
    /// This is still the player's follower.
    Current {
        /// The game and rules the player is queued for, if queued.
        queued: Option<wire::Config>,
        /// The last match offered to the player, which stands only while the player is queued.
        offer: Option<OfferStanding>,
    },
}

/// A match offered to a player, as it stands.
pub struct OfferStanding {
    /// The offer's id.
    pub id: String,
    /// How many of its players have accepted it.
    pub accepted: usize,
    /// How long its players still have to answer, unless none is awaited.
    pub time_left: Option<Duration>,
}

/// The latest entry of the gameflow of `player`, if any.
async fn latest_seating(
    connection: &mut impl AsyncCommands,
    player: PlayerId,
) -> anyhow::Result<Option<StreamId>> {
    let latest: StreamRangeReply = connection
        .xrevrange_count(player_key(player), "+", "-", PLAYER_ENTRIES)
        .await
        .with_context(|| format!("reading the gameflow of player {player}"))?;
    Ok(latest.ids.into_iter().next())
}

/// The table the gameflow `entry` of `player` names.
fn seating_table(player: PlayerId, entry: &StreamId) -> anyhow::Result<TableId> {
    let table = entry.get::<String>(TABLE_FIELD).with_context(|| {
        format!("the gameflow of player {player} should name a table. This is a bug.")
    })?;
    table
        .parse()
        .with_context(|| format!("the stored table {table:?} should be a table id. This is a bug."))
}

/// The writes storing `table` under `id`, with its players seated at it, as one transaction, and
/// the rules and players of the table.
fn table_writes(id: TableId, table: &AnyTable) -> (Pipeline, wire::Config, Vec<PlayerId>) {
    let (game, players, seats, records, turn) = match table {
        AnyTable::Tressette(table) => (
            Game::Tressette((*table.config()).into()),
            table
                .seats()
                .iter()
                .map(|&(_, player)| player)
                .collect::<Vec<_>>(),
            table
                .seats()
                .iter()
                .map(|&(seat, player)| (player.to_string(), tressette_seat_name(seat)))
                .collect::<Vec<_>>(),
            table
                .log()
                .iter()
                .cloned()
                .map(tressette_record)
                .collect::<Vec<_>>(),
            if table.is_over() {
                Turn::End
            } else {
                Turn::Start
            },
        ),
    };
    let config = wire::Config {
        game: Some(game),
        time_control: None,
    };
    let mut pipe = redis::pipe();
    pipe.atomic()
        .set(config_key(id), config.encode_to_vec())
        .ignore()
        .hset_multiple(seats_key(id), &seats)
        .ignore();
    pipe.add_command(turns::save_steps(id, StepNo(0), &records, turn))
        .ignore();
    for &player in &players {
        pipe.xadd_maxlen(
            player_key(player),
            StreamMaxlen::Equals(PLAYER_ENTRIES),
            "*",
            &[(TABLE_FIELD, id.to_string())],
        )
        .ignore();
    }
    expire_later(&mut pipe, id, players.iter());
    (pipe, config, players)
}

/// Whether `error` is Valkey refusing a stream entry because the stream already holds it.
fn is_entry_refused(error: &RedisError) -> bool {
    error.clone().into_server_errors().is_some_and(|errors| {
        errors.iter().any(|(_, error)| {
            error
                .details()
                .is_some_and(|detail| detail.contains(ID_NOT_ABOVE_LAST))
        })
    })
}

/// Adds to `pipe` the commands setting every key of the table `id` and the records of its
/// `players` to expire `TABLE_TTL_SECONDS` from now.
fn expire_later(pipe: &mut Pipeline, id: TableId, players: impl Iterator<Item = impl Display>) {
    let table_keys = [config_key(id), seats_key(id), steps_key(id)];
    for key in table_keys.into_iter().chain(players.map(player_key)) {
        pipe.expire(key, TABLE_TTL_SECONDS).ignore();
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

/// The key of the stream holding the steps of the table `id`: one entry per request, its ID being
/// the number of its first step and its fields the steps, named by step number.
fn steps_key(id: TableId) -> String {
    format!("table:{id}:steps")
}

/// The key of the stream holding what `player` is doing: each entry replaces the one before.
fn player_key(player: impl Display) -> String {
    format!("player:{player}:gameflow")
}

/// The key naming the follower of `player`, present while the player is connected.
fn watch_key(player: impl Display) -> String {
    format!("player:{player}:watch")
}

/// The key holding the game and rules `player` is queued for.
fn queue_key(player: impl Display) -> String {
    format!("player:{player}:queue")
}

/// The key holding the id of the match offered to `player`.
fn offer_key(player: impl Display) -> String {
    format!("player:{player}:offer")
}

/// The key of the record of the offer `id`: each of its players and their answer.
fn offer_record_key(id: &str) -> String {
    format!("offer:{id}")
}

/// The key holding the seat each player of the offer `id` is to take.
fn offer_seats_key(id: &str) -> String {
    format!("offer:{id}:seats")
}

/// The key holding the game and rules the players of the offer `id` queued for.
fn offer_rules_key(id: &str) -> String {
    format!("offer:{id}:rules")
}

/// The key of the stream announcing that the follower or the queue of `player` changed.
fn changes_key(player: impl Display) -> String {
    format!("player:{player}:changes")
}

/// The table stored as the encoded `config`, `seats` by player, and `steps`.
fn read_table(
    config: &[u8],
    seats: HashMap<String, String>,
    steps: &StreamRangeReply,
) -> anyhow::Result<AnyTable> {
    let config = wire::Config::decode(config)
        .context("the stored config should decode, as the server wrote it. This is a bug.")?;
    let mut records = Vec::new();
    for entry in &steps.ids {
        let mut fields = entry
            .map
            .keys()
            .map(|name| {
                let step_no = name.parse::<u64>().with_context(|| {
                    format!(
                        "the stored field {name:?} of entry {} should be a step number. This is \
                         a bug.",
                        entry.id
                    )
                })?;
                Ok((step_no, name))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        fields.sort_unstable();
        for (step_no, name) in fields {
            let step = entry.get::<Vec<u8>>(name).with_context(|| {
                format!("the stored step {step_no} should be encoded bytes. This is a bug.")
            })?;
            records.push(wire::StepRecord::decode(step.as_slice()).with_context(|| {
                format!(
                    "the stored step {step_no} should decode, as the server wrote it. This is a \
                     bug."
                )
            })?);
        }
    }
    match config
        .game
        .context("the stored config should name a game. This is a bug.")?
    {
        Game::Tressette(config) => {
            let table = tressette_table(config, seats)?;
            let steps = records
                .into_iter()
                .map(|record| match record.game {
                    Some(wire::step_record::Game::Tressette(step)) => {
                        StepOf::<Tressette>::try_from(step)
                            .context("the stored tressette step should be valid. This is a bug.")
                    }
                    None => bail!("the stored step should name a game. This is a bug."),
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let table = Table::replay(table, steps)
                .context("the stored steps should replay. This is a bug.")?;
            Ok(AnyTable::Tressette(table))
        }
    }
}

/// The tressette table seating `seats`, stored by player, under the stored rules `config`.
fn tressette_table(
    config: proto::shuftle::tressette::v1alpha1::Config,
    seats: HashMap<String, String>,
) -> anyhow::Result<NewTable<Tressette>> {
    let config = tressette::Config::try_from(config)
        .context("the stored tressette config should be valid. This is a bug.")?;
    let players = seats
        .into_iter()
        .map(|(player, seat)| {
            let player = player.parse().with_context(|| {
                format!("the stored player {player:?} should be a player id. This is a bug.")
            })?;
            Ok((tressette_seat(&seat)?, player))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    NewTable::new(config, players)
        .context("the stored players should fill every seat once. This is a bug.")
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
        _ => bail!("the stored seat {name:?} should be a tressette seat. This is a bug."),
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

/// A table in play, in any game the server plays.
pub enum AnyTable {
    /// A game of tressette.
    Tressette(Table<Tressette>),
}

/// The command appending `records` to the table `id`, right after step `after`, as one entry
/// whose ID is the number of its first step and whose fields are named by step number. Valkey
/// refuses it when the stream already holds that step.
/// How the tressette `step` is stored.
fn tressette_record(step: StepOf<Tressette>) -> wire::StepRecord {
    wire::StepRecord {
        game: Some(wire::step_record::Game::Tressette(step.into())),
    }
}

/// Why steps could not be appended: one variant per thing the caller must do. Each carries the
/// chain of causes.
#[derive(Debug, Error)]
pub enum AppendError {
    /// The table has moved past the step the steps follow.
    #[error("the table has moved on")]
    Conflict,
    /// Valkey failed.
    #[error("internal error")]
    Internal(#[source] anyhow::Error),
}

/// The key of the line for the game and rules `config`: its players, scored by when they joined.
fn line_key(config: &wire::Config) -> Vec<u8> {
    line_key_of(&config.encode_to_vec())
}

/// The key of the line for the encoded game and rules `rules`.
fn line_key_of(rules: &[u8]) -> Vec<u8> {
    [b"line:".as_slice(), rules].concat()
}
