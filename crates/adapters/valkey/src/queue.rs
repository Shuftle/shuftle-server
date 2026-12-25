//! The public queue.

use std::{sync::LazyLock, time::Duration};

use anyhow::{Context, anyhow};
use identity::PlayerId;
use prost::Message;
use proto::shuftle::table::v1alpha1 as wire;
use redis::{Script, aio::ConnectionManager};
use thiserror::Error;

use redis::{
    AsyncCommands,
    aio::MultiplexedConnection,
    streams::{StreamRangeReply, StreamReadOptions, StreamReadReply},
};
use shuftlib::tressette::Seat;
use uuid::Uuid;

use crate::{
    CHANGE_FIELD, NO_ENTRY, PLAYER_ENTRIES, Store, changes_key, offer_key, queue_key, watch_key,
};

/// How many players a match takes: one per seat.
pub const MATCH_PLAYERS: usize = Seat::ALL.len();

/// How long, in seconds, an offer stays in Valkey.
const OFFER_TTL_SECONDS: i64 = 10 * 60;

/// The key of the set of rules that players have queued for, one line each.
const LINES_KEY: &str = "lines";

/// The key of the stream announcing that a line has changed. Only an entry's arrival matters.
const LINE_CHANGES_KEY: &str = "lines:changes";

/// How many entries the line changes stream keeps: one is enough to wake those waiting.
const LINE_ENTRIES: usize = 1;

/// Queues the player `ARGV[4]` for the config `ARGV[1]` while their watch lasts. A player newly
/// queued goes to the back of its line. `KEYS`: watch, queue, changes, line, lines, line changes.
/// `ARGV`: config, entries the changes stream keeps, change field, player, entries the line
/// changes stream keeps.
static ENQUEUE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        local left = redis.call('PTTL', KEYS[1])
        if left < 0 then
            return 'not watching'
        end
        local queued = redis.call('GET', KEYS[2])
        if queued and queued ~= ARGV[1] then
            return 'elsewhere'
        end
        redis.call('SET', KEYS[2], ARGV[1], 'PX', left)
        if not queued then
            local now = redis.call('TIME')
            redis.call('ZADD', KEYS[4], now[1] * 1000000 + now[2], ARGV[4])
            redis.call('SADD', KEYS[5], ARGV[1])
            redis.call('XADD', KEYS[6], 'MAXLEN', ARGV[5], '*', ARGV[3], 'line')
        end
        redis.call('XADD', KEYS[3], 'MAXLEN', ARGV[2], '*', ARGV[3], 'queue')
        redis.call('PEXPIRE', KEYS[3], left)
        return 'queued'
        ",
    )
});

/// Takes the players `ARGV[6..]` out of the line `KEYS[1]` and offers them the match `ARGV[2]`, if
/// they are still the first in line and all still queued for the config `ARGV[1]`. Those who are
/// not queued for it anymore are dropped from the line. `KEYS`: line, then each player's queue,
/// then each one's offer, then each one's changes. `ARGV`: config, offer, seconds the offer lasts,
/// entries a changes stream keeps, change field, players.
static CLAIM: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        local players = #ARGV - 5
        local first = redis.call('ZRANGE', KEYS[1], 0, players - 1)
        for i = 1, players do
            if first[i] ~= ARGV[5 + i] then
                return 'again'
            end
        end
        local gone = {}
        for i = 1, players do
            if redis.call('GET', KEYS[1 + i]) ~= ARGV[1] then
                gone[#gone + 1] = ARGV[5 + i]
            end
        end
        if #gone > 0 then
            redis.call('ZREM', KEYS[1], unpack(gone))
            return 'again'
        end
        redis.call('ZREM', KEYS[1], unpack(ARGV, 6))
        for i = 1, players do
            redis.call('SET', KEYS[1 + players + i], ARGV[2], 'EX', ARGV[3])
            local changes = KEYS[1 + 2 * players + i]
            redis.call('XADD', changes, 'NOMKSTREAM', 'MAXLEN', ARGV[4], '*', ARGV[5], 'offer')
        end
        return 'claimed'
        ",
    )
});

/// Forgets the watch `ARGV[1]` and leaves the queue, unless another watch has taken over. `KEYS`:
/// watch, queue.
static END_WATCH: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            redis.call('DEL', KEYS[1], KEYS[2])
        end
        ",
    )
});

impl Store {
    /// Queues `player` for the game and rules `config`. Queuing again for the same ones changes
    /// nothing.
    ///
    /// # Errors
    ///
    /// Returns [`EnqueueError::NotWatching`] when the player is not connected,
    /// [`EnqueueError::QueuedElsewhere`] when the player is queued for something else, and
    /// [`EnqueueError::Internal`] when Valkey fails.
    pub async fn enqueue(
        &self,
        player: PlayerId,
        config: &wire::Config,
    ) -> Result<(), EnqueueError> {
        let mut connection = self.connection.clone();
        let outcome: String = ENQUEUE
            .key(watch_key(player))
            .key(queue_key(player))
            .key(changes_key(player))
            .key(line_key(config))
            .key(LINES_KEY)
            .key(LINE_CHANGES_KEY)
            .arg(config.encode_to_vec())
            .arg(PLAYER_ENTRIES)
            .arg(CHANGE_FIELD)
            .arg(player.to_string())
            .arg(LINE_ENTRIES)
            .invoke_async(&mut connection)
            .await
            .with_context(|| format!("queuing player {player}"))
            .map_err(EnqueueError::Internal)?;
        match outcome.as_str() {
            "queued" => Ok(()),
            "not watching" => Err(EnqueueError::NotWatching),
            "elsewhere" => Err(EnqueueError::QueuedElsewhere),
            _ => Err(EnqueueError::Internal(anyhow!(
                "queuing player {player} should not answer {outcome:?}. This is a bug."
            ))),
        }
    }

    /// Takes `player` out of the queue, if queued.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn leave_queue(&self, player: PlayerId) -> anyhow::Result<()> {
        let mut connection = self.connection.clone();
        redis::pipe()
            .atomic()
            .del(queue_key(player))
            .ignore()
            // Only a watcher creates the stream: with none, there is nothing to tell.
            .cmd("XADD")
            .arg(changes_key(player))
            .arg("NOMKSTREAM")
            .arg("MAXLEN")
            .arg(PLAYER_ENTRIES)
            .arg("*")
            .arg(CHANGE_FIELD)
            .arg("queue")
            .ignore()
            .query_async(&mut connection)
            .await
            .with_context(|| format!("taking player {player} out of the queue"))
    }
}

impl Store {
    /// Offers a match to the players first in line for the game and rules `config`, if enough are
    /// waiting.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn offer_match(&self, config: &wire::Config) -> anyhow::Result<Option<Offer>> {
        let mut connection = self.connection.clone();
        let line = line_key(config);
        let rules = config.encode_to_vec();
        // Each turn that claims nothing follows a change to the line.
        loop {
            let first: Vec<String> = redis::cmd("ZRANGE")
                .arg(&line)
                .arg(0)
                .arg(MATCH_PLAYERS - 1)
                .query_async(&mut connection)
                .await
                .context("reading the players first in line")?;
            if first.len() < MATCH_PLAYERS {
                return Ok(None);
            }
            let players = first
                .iter()
                .map(|player| {
                    player.parse().with_context(|| {
                        format!(
                            "the player {player:?} in line should be a player id. This is a bug."
                        )
                    })
                })
                .collect::<anyhow::Result<Vec<PlayerId>>>()?;
            let mut claim = CLAIM.prepare_invoke();
            claim
                .key(&line)
                .arg(&rules)
                .arg(Uuid::new_v4().to_string())
                .arg(OFFER_TTL_SECONDS)
                .arg(PLAYER_ENTRIES)
                .arg(CHANGE_FIELD);
            for &player in &players {
                claim.key(queue_key(player)).arg(player.to_string());
            }
            for &player in &players {
                claim.key(offer_key(player));
            }
            for &player in &players {
                claim.key(changes_key(player));
            }
            let outcome: String = claim
                .invoke_async(&mut connection)
                .await
                .context("claiming the players first in line")?;
            match outcome.as_str() {
                "claimed" => return Ok(Some(Offer { players })),
                "again" => {}
                _ => {
                    return Err(anyhow!(
                        "claiming a match should not answer {outcome:?}. This is a bug."
                    ));
                }
            }
        }
    }
}

impl Store {
    /// Opens a connection of its own for waiting on changes to the lines. Each read blocks for up
    /// to `block`, so a dead connection shows as a read that gets no answer in time.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the connection from opening or Valkey from answering, or why
    /// Valkey cannot block for `block`.
    pub async fn line_follower(&self, block: Duration) -> anyhow::Result<LineFollower> {
        let (mut connection, block_ms) = self.blocking_connection("lines", block).await?;
        // Read before the lines are: a change in between then ends the first wait.
        let latest: StreamRangeReply = connection
            .xrevrange_count(LINE_CHANGES_KEY, "+", "-", LINE_ENTRIES)
            .await
            .context("reading the last change to the lines")?;
        let last_change = latest
            .ids
            .into_iter()
            .next()
            .map_or_else(|| NO_ENTRY.to_owned(), |entry| entry.id);
        Ok(LineFollower {
            connection,
            block_ms,
            last_change,
        })
    }
}

/// A connection waiting for changes to the lines.
pub struct LineFollower {
    connection: MultiplexedConnection,
    /// How long each read blocks, in milliseconds.
    block_ms: usize,
    /// The id of the last line change read.
    last_change: String,
}

impl LineFollower {
    /// The game and rules of every line players have joined.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering, or why a line's rules cannot be read.
    pub async fn lines(&mut self) -> anyhow::Result<Vec<wire::Config>> {
        let lines: Vec<Vec<u8>> = self
            .connection
            .smembers(LINES_KEY)
            .await
            .context("reading the lines")?;
        lines
            .iter()
            .map(|config| {
                wire::Config::decode(config.as_slice()).context(
                    "the rules of a line should decode, as the server wrote them. This is a bug.",
                )
            })
            .collect()
    }

    /// Waits until a player joins a line.
    ///
    /// # Errors
    ///
    /// Returns the error that kept Valkey from answering.
    pub async fn wait(&mut self) -> anyhow::Result<()> {
        let options = StreamReadOptions::default().block(self.block_ms);
        loop {
            let reply: Option<StreamReadReply> = self
                .connection
                .xread_options(&[LINE_CHANGES_KEY], &[&self.last_change], &options)
                .await
                .context("waiting for a change to the lines")?;
            let latest = reply
                .and_then(|reply| reply.keys.into_iter().next())
                .and_then(|stream| stream.ids.into_iter().next_back());
            if let Some(entry) = latest {
                self.last_change = entry.id;
                return Ok(());
            }
        }
    }
}

/// A match offered to players in line.
#[derive(Debug)]
pub struct Offer {
    /// The players offered the match, first in line first.
    pub players: Vec<PlayerId>,
}

/// The key of the line for the game and rules `config`: its players, scored by when they joined.
fn line_key(config: &wire::Config) -> Vec<u8> {
    [b"line:".as_slice(), &config.encode_to_vec()].concat()
}

/// Ends the watch `watch` of `player`.
pub(super) async fn end_watch(
    connection: &mut ConnectionManager,
    player: PlayerId,
    watch: &str,
) -> anyhow::Result<()> {
    END_WATCH
        .key(watch_key(player))
        .key(queue_key(player))
        .arg(watch)
        .invoke_async(connection)
        .await
        .with_context(|| format!("ending the watch of player {player}"))
}

/// Why a player could not be queued: one variant per thing the caller must do. Each carries the
/// chain of causes.
#[derive(Debug, Error)]
pub enum EnqueueError {
    /// The player is not connected.
    #[error("the player has no open watch")]
    NotWatching,
    /// The player is queued for another game or rules.
    #[error("the player is queued for something else")]
    QueuedElsewhere,
    /// Valkey failed.
    #[error("internal error")]
    Internal(#[source] anyhow::Error),
}
