//! The public queue.

use std::sync::LazyLock;

use anyhow::{Context, anyhow};
use identity::PlayerId;
use prost::Message;
use proto::shuftle::table::v1alpha1 as wire;
use redis::{Script, aio::ConnectionManager};
use thiserror::Error;

use crate::{CHANGE_FIELD, PLAYER_ENTRIES, Store, changes_key, queue_key, watch_key};

/// Queues the player for the config `ARGV[1]` while their watch lasts. `KEYS`: watch, queue,
/// changes. `ARGV`: config, entries the changes stream keeps, change field.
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
        redis.call('XADD', KEYS[3], 'MAXLEN', ARGV[2], '*', ARGV[3], 'queue')
        redis.call('PEXPIRE', KEYS[3], left)
        return 'queued'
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
            .arg(config.encode_to_vec())
            .arg(PLAYER_ENTRIES)
            .arg(CHANGE_FIELD)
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
