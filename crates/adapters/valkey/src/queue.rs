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
    ACCEPTED, CHANGE_FIELD, DECLINED, NO_ENTRY, PLAYER_ENTRIES, Store, changes_key, offer_key,
    offer_record_key, offer_rules_key, queue_key, watch_key,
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

/// What a player's score in a line grows by while offered a match, putting them behind every player
/// still waiting without losing their place. A score is when the player joined, in microseconds
/// since 1970: about 2e15. Adding this stays below 2^53, up to which scores are exact.
const OFFERED_MARK: u64 = 4_000_000_000_000_000;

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

/// Marks the players `ARGV[7..]` in the line `KEYS[1]` with `ARGV[6]` and offers them the match
/// `ARGV[2]`, if they are still the first waiting in line and all still queued for the config
/// `ARGV[1]`. Those who are not queued for it anymore are dropped from the line. `KEYS`: line, then
/// each player's queue, then each one's offer, then each one's changes, then the offer's record,
/// holding each player's answer, then the offer's rules. `ARGV`: config, offer, seconds the offer
/// lasts, entries a changes stream keeps, change field, mark, players.
static CLAIM: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        local players = #ARGV - 6
        local first = redis.call('ZRANGE', KEYS[1], '-inf', '(' .. ARGV[6], 'BYSCORE', 'LIMIT', 0, players)
        for i = 1, players do
            if first[i] ~= ARGV[6 + i] then
                return 'again'
            end
        end
        local gone = {}
        for i = 1, players do
            if redis.call('GET', KEYS[1 + i]) ~= ARGV[1] then
                gone[#gone + 1] = ARGV[6 + i]
            end
        end
        if #gone > 0 then
            redis.call('ZREM', KEYS[1], unpack(gone))
            return 'again'
        end
        for i = 1, players do
            redis.call('ZINCRBY', KEYS[1], ARGV[6], ARGV[6 + i])
            redis.call('SET', KEYS[1 + players + i], ARGV[2], 'EX', ARGV[3])
            redis.call('HSET', KEYS[2 + 3 * players], ARGV[6 + i], '')
            local changes = KEYS[1 + 2 * players + i]
            redis.call('XADD', changes, 'NOMKSTREAM', 'MAXLEN', ARGV[4], '*', ARGV[5], 'offer')
        end
        redis.call('EXPIRE', KEYS[2 + 3 * players], ARGV[3])
        redis.call('SET', KEYS[3 + 3 * players], ARGV[1], 'EX', ARGV[3])
        return 'claimed'
        ",
    )
});

/// Records that the player `ARGV[1]` answered `ARGV[2]` to the offer and tells every player offered
/// it, unless the player is not one of them or someone has declined.
/// `KEYS`: the offer's record, then each player's changes. `ARGV`: player, answer, entries a
/// changes stream keeps, change field, the answer that closes an offer.
static ANSWER: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then
            return 'closed'
        end
        for _, answer in ipairs(redis.call('HVALS', KEYS[1])) do
            if answer == ARGV[5] then
                return 'closed'
            end
        end
        redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
        for i = 2, #KEYS do
            redis.call('XADD', KEYS[i], 'NOMKSTREAM', 'MAXLEN', ARGV[3], '*', ARGV[4], 'offer')
        end
        return 'answered'
        ",
    )
});

/// Has the player `ARGV[1]` decline the offer `ARGV[2]`, unless not one of its players, someone
/// else has declined or the player has accepted, which binds them. Declining again changes nothing.
/// The decliner leaves the queue and the line, and the others go back to their places, except those
/// no longer watching, who leave too. Given a watch in `ARGV[8]`, does nothing unless it is still
/// the player's, and forgets it if they have accepted. `KEYS`: the offer's record, the line, line
/// changes, the decliner's queue and watch, then each player's offer, then each one's changes, watch
/// and queue. `ARGV`: player, offer, answer, entries a changes stream keeps, change field, mark,
/// entries the line changes stream keeps, watch, the answer that binds a player, players.
static DECLINE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        if ARGV[8] ~= '' and redis.call('GET', KEYS[5]) ~= ARGV[8] then
            return 'answered'
        end
        local mine = redis.call('HGET', KEYS[1], ARGV[1])
        if not mine then
            return 'closed'
        end
        if mine == ARGV[3] then
            return 'answered'
        end
        for _, answer in ipairs(redis.call('HVALS', KEYS[1])) do
            if answer == ARGV[3] then
                return 'closed'
            end
        end
        if mine == ARGV[9] then
            if ARGV[8] ~= '' then
                redis.call('DEL', KEYS[5])
            end
            return 'accepted'
        end
        redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
        redis.call('DEL', KEYS[4])
        redis.call('ZREM', KEYS[2], ARGV[1])
        local players = #ARGV - 9
        for i = 1, players do
            local player = ARGV[9 + i]
            if redis.call('GET', KEYS[5 + i]) == ARGV[2] then
                redis.call('DEL', KEYS[5 + i])
                local score = redis.call('ZSCORE', KEYS[2], player)
                if score and tonumber(score) >= tonumber(ARGV[6]) then
                    redis.call('ZINCRBY', KEYS[2], -ARGV[6], player)
                end
            end
            if player ~= ARGV[1] and redis.call('EXISTS', KEYS[5 + 2 * players + i]) == 0 then
                redis.call('DEL', KEYS[5 + 3 * players + i])
                redis.call('ZREM', KEYS[2], player)
            end
            local changes = KEYS[5 + players + i]
            redis.call('XADD', changes, 'NOMKSTREAM', 'MAXLEN', ARGV[4], '*', ARGV[5], 'offer')
        end
        redis.call('XADD', KEYS[3], 'MAXLEN', ARGV[7], '*', ARGV[5], 'line')
        return 'answered'
        ",
    )
});

/// Takes a player out of the queue, unless offered a match, which has to be declined instead: then
/// answers the offer and changes nothing. `KEYS`: queue, offer, changes. `ARGV`: entries the changes
/// stream keeps, change field.
static LEAVE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        local offer = redis.call('GET', KEYS[2])
        if offer and redis.call('EXISTS', KEYS[1]) == 1 then
            return offer
        end
        redis.call('DEL', KEYS[1])
        redis.call('XADD', KEYS[3], 'NOMKSTREAM', 'MAXLEN', ARGV[1], '*', ARGV[2], 'queue')
        return false
        ",
    )
});

/// Forgets the watch `ARGV[1]` and leaves the queue, unless another watch has taken over. A player
/// offered a match has to decline it first: then answers the offer and changes nothing. `KEYS`:
/// watch, queue, offer.
static END_WATCH: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
        if redis.call('GET', KEYS[1]) ~= ARGV[1] then
            return false
        end
        local offer = redis.call('GET', KEYS[3])
        if offer and redis.call('EXISTS', KEYS[2]) == 1 then
            return offer
        end
        redis.call('DEL', KEYS[1], KEYS[2])
        return false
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

    /// Takes `player` out of the queue, if queued. A player offered a match declines it.
    ///
    /// # Errors
    ///
    /// Returns [`LeaveError::Accepted`] when the player has accepted a match, and
    /// [`LeaveError::Internal`] when Valkey fails.
    pub async fn leave_queue(&self, player: PlayerId) -> Result<(), LeaveError> {
        let mut connection = self.connection.clone();
        // Another turn follows an offer that closed on its own, which no longer points at the player.
        loop {
            let offer: Option<String> = LEAVE
                .key(queue_key(player))
                .key(offer_key(player))
                .key(changes_key(player))
                .arg(PLAYER_ENTRIES)
                .arg(CHANGE_FIELD)
                .invoke_async(&mut connection)
                .await
                .with_context(|| format!("taking player {player} out of the queue"))
                .map_err(LeaveError::Internal)?;
            let Some(offer) = offer else {
                return Ok(());
            };
            match self.decline_offer(player, &offer).await {
                Ok(()) => return Ok(()),
                Err(AnswerError::Closed) => {}
                Err(AnswerError::Accepted) => return Err(LeaveError::Accepted),
                Err(AnswerError::Internal(error)) => return Err(LeaveError::Internal(error)),
            }
        }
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
                .arg("-inf")
                .arg(format!("({OFFERED_MARK}"))
                .arg("BYSCORE")
                .arg("LIMIT")
                .arg(0)
                .arg(MATCH_PLAYERS)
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
            let offer = Uuid::new_v4().to_string();
            let mut claim = CLAIM.prepare_invoke();
            claim
                .key(&line)
                .arg(&rules)
                .arg(&offer)
                .arg(OFFER_TTL_SECONDS)
                .arg(PLAYER_ENTRIES)
                .arg(CHANGE_FIELD)
                .arg(OFFERED_MARK);
            for &player in &players {
                claim.key(queue_key(player)).arg(player.to_string());
            }
            for &player in &players {
                claim.key(offer_key(player));
            }
            for &player in &players {
                claim.key(changes_key(player));
            }
            claim.key(offer_record_key(&offer));
            claim.key(offer_rules_key(&offer));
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

    /// Accepts the match `offer` for `player`. Accepting again changes nothing.
    ///
    /// # Errors
    ///
    /// Returns [`AnswerError::Closed`] when the player has no open offer with that id, and
    /// [`AnswerError::Internal`] when Valkey fails.
    pub async fn accept_offer(&self, player: PlayerId, offer: &str) -> Result<(), AnswerError> {
        let mut connection = self.connection.clone();
        let record = offer_record_key(offer);
        let players: Vec<String> = connection
            .hkeys(&record)
            .await
            .with_context(|| format!("reading the players of the offer {offer}"))
            .map_err(AnswerError::Internal)?;
        let mut answer = ANSWER.prepare_invoke();
        answer
            .key(record)
            .arg(player.to_string())
            .arg(ACCEPTED)
            .arg(PLAYER_ENTRIES)
            .arg(CHANGE_FIELD)
            .arg(DECLINED);
        for player in players {
            answer.key(changes_key(player));
        }
        let outcome: String = answer
            .invoke_async(&mut connection)
            .await
            .with_context(|| format!("accepting the offer {offer} as player {player}"))
            .map_err(AnswerError::Internal)?;
        answer_outcome(offer, &outcome)
    }

    /// Declines the match `offer` for `player`, who leaves the queue. The other players keep their
    /// places in line.
    ///
    /// # Errors
    ///
    /// Returns [`AnswerError::Closed`] when the player has no open offer with that id,
    /// [`AnswerError::Accepted`] when the player has accepted it, and [`AnswerError::Internal`]
    /// when Valkey fails.
    pub async fn decline_offer(&self, player: PlayerId, offer: &str) -> Result<(), AnswerError> {
        decline(&mut self.connection.clone(), player, offer, None).await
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
    line_key_of(&config.encode_to_vec())
}

/// The key of the line for the encoded game and rules `rules`.
fn line_key_of(rules: &[u8]) -> Vec<u8> {
    [b"line:".as_slice(), rules].concat()
}

/// What the script answering the offer `offer` came to.
fn answer_outcome(offer: &str, outcome: &str) -> Result<(), AnswerError> {
    match outcome {
        "answered" => Ok(()),
        "closed" => Err(AnswerError::Closed),
        "accepted" => Err(AnswerError::Accepted),
        _ => Err(AnswerError::Internal(anyhow!(
            "answering the offer {offer} should not give {outcome:?}. This is a bug."
        ))),
    }
}

/// Declines the offer `offer` for `player`. Given a `watch`, only while it is still the player's.
async fn decline(
    connection: &mut ConnectionManager,
    player: PlayerId,
    offer: &str,
    watch: Option<&str>,
) -> Result<(), AnswerError> {
    let record = offer_record_key(offer);
    let (players, rules): (Vec<String>, Option<Vec<u8>>) = redis::pipe()
        .hkeys(&record)
        .get(offer_rules_key(offer))
        .query_async(connection)
        .await
        .with_context(|| format!("reading the offer {offer}"))
        .map_err(AnswerError::Internal)?;
    // An offer that is gone has no rules.
    let rules = rules.ok_or(AnswerError::Closed)?;
    let mut decline = DECLINE.prepare_invoke();
    decline
        .key(record)
        .key(line_key_of(&rules))
        .key(LINE_CHANGES_KEY)
        .key(queue_key(player))
        .key(watch_key(player))
        .arg(player.to_string())
        .arg(offer)
        .arg(DECLINED)
        .arg(PLAYER_ENTRIES)
        .arg(CHANGE_FIELD)
        .arg(OFFERED_MARK)
        .arg(LINE_ENTRIES)
        .arg(watch.unwrap_or_default())
        .arg(ACCEPTED);
    for player in &players {
        decline.key(offer_key(player)).arg(player);
    }
    for player in &players {
        decline.key(changes_key(player));
    }
    for player in &players {
        decline.key(watch_key(player));
    }
    for player in &players {
        decline.key(queue_key(player));
    }
    let outcome: String = decline
        .invoke_async(connection)
        .await
        .with_context(|| format!("declining the offer {offer} as player {player}"))
        .map_err(AnswerError::Internal)?;
    answer_outcome(offer, &outcome)
}

/// Ends the watch `watch` of `player`.
pub(super) async fn end_watch(
    connection: &mut ConnectionManager,
    player: PlayerId,
    watch: &str,
) -> anyhow::Result<()> {
    // Another turn follows an offer to decline, after which there is none left.
    loop {
        let offer: Option<String> = END_WATCH
            .key(watch_key(player))
            .key(queue_key(player))
            .key(offer_key(player))
            .arg(watch)
            .invoke_async(connection)
            .await
            .with_context(|| format!("ending the watch of player {player}"))?;
        let Some(offer) = offer else {
            return Ok(());
        };
        match decline(connection, player, &offer, Some(watch)).await {
            Ok(()) | Err(AnswerError::Closed) => {}
            // The player stays in the match, and their queue entry expires with their presence.
            Err(AnswerError::Accepted) => return Ok(()),
            Err(AnswerError::Internal(error)) => return Err(error),
        }
    }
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

/// Why an answer to an offer was not taken: one variant per thing the caller must do. Each carries
/// the chain of causes.
#[derive(Debug, Error)]
pub enum AnswerError {
    /// The player has no open offer with that id.
    #[error("no such open offer")]
    Closed,
    /// The player has accepted the offer, which binds them.
    #[error("the player has accepted the offer")]
    Accepted,
    /// Valkey failed.
    #[error("internal error")]
    Internal(#[source] anyhow::Error),
}

/// Why a player could not leave the queue: one variant per thing the caller must do. Each carries
/// the chain of causes.
#[derive(Debug, Error)]
pub enum LeaveError {
    /// The player has accepted a match, which binds them.
    #[error("the player has accepted a match")]
    Accepted,
    /// Valkey failed.
    #[error("internal error")]
    Internal(#[source] anyhow::Error),
}
