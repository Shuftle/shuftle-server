//! Gameflow: players follow what they are doing.

use std::time::Duration;

use anyhow::Context;
use identity::PlayerId;
use proto::shuftle::{
    gameflow::v1alpha1::{
        Gameflow, Heartbeat, Idle, InGame, WatchGameflowRequest, WatchGameflowResponse,
        gameflow::Phase, gameflow_service_server::GameflowService, watch_gameflow_response::Kind,
    },
    table::v1alpha1::{self as table_wire, config, seat},
    tressette::v1alpha1 as tressette_wire,
};
use tables::{StepNo, TableId};
use tokio::{
    sync::mpsc,
    time::{Instant, interval_at},
};
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, codegen::BoxStream};
use valkey::{AnyTable, LoadError, PlayerFollower, Store};

use crate::{
    FOLLOW_BLOCK, SUBSCRIBER_BUFFER, caller, internal_status, shutting_down_status, step_no,
};

/// How often a watch sends a keep-alive: well within the 5 minutes after which a proxy such as
/// Envoy ends a stream that carries nothing.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Answers gameflow calls from the tables kept in `store`.
pub struct Gameflows {
    /// Where the tables are kept.
    pub store: Store,
    /// Cancelled when the server shuts down.
    pub shutdown: CancellationToken,
}

#[tonic::async_trait]
impl GameflowService for Gameflows {
    type WatchGameflowStream = BoxStream<WatchGameflowResponse>;

    async fn watch_gameflow(
        &self,
        request: Request<WatchGameflowRequest>,
    ) -> Result<Response<Self::WatchGameflowStream>, Status> {
        let player = caller(&request)?;
        let follower = self
            .store
            .player_follower(player, FOLLOW_BLOCK)
            .await
            .map_err(internal_status)?;
        let first = phase(&self.store, player, follower.table()).await?;
        let (sender, receiver) = mpsc::channel(SUBSCRIBER_BUFFER);
        tokio::spawn(watch(
            self.store.clone(),
            follower,
            player,
            first,
            sender,
            self.shutdown.clone(),
        ));
        Ok(Response::new(Box::pin(keep_alive(ReceiverStream::new(
            receiver,
        )))))
    }
}

/// The `messages`, with a keep-alive each time they have been quiet for
/// [`KEEP_ALIVE_INTERVAL`].
fn keep_alive(
    messages: impl Stream<Item = Result<WatchGameflowResponse, Status>>,
) -> impl Stream<Item = Result<WatchGameflowResponse, Status>> {
    let quiet = interval_at(Instant::now() + KEEP_ALIVE_INTERVAL, KEEP_ALIVE_INTERVAL);
    messages.timeout_repeating(quiet).map(|message| {
        message.unwrap_or_else(|_quiet| {
            Ok(WatchGameflowResponse {
                kind: Some(Kind::Heartbeat(Heartbeat {})),
            })
        })
    })
}

/// Sends `next` to the watcher at `sender`, then every later phase of `player`, until one cannot
/// be sent.
async fn watch(
    store: Store,
    mut follower: PlayerFollower,
    player: PlayerId,
    mut next: Seen,
    sender: mpsc::Sender<Result<WatchGameflowResponse, Status>>,
    shutdown: CancellationToken,
) {
    let mut sent = None;
    loop {
        if sent.as_ref() != Some(&next.phase) {
            let message = WatchGameflowResponse {
                kind: Some(Kind::Gameflow(Gameflow {
                    phase: Some(next.phase.clone()),
                })),
            };
            if sender.send(Ok(message)).await.is_err() {
                return;
            }
            sent = Some(next.phase);
        }
        let waited = tokio::select! {
            () = sender.closed() => return,
            () = shutdown.cancelled() => {
                // The watcher may have left already: there is no one else to tell.
                sender.send(Err(shutting_down_status())).await.ok();
                return;
            }
            waited = follower.wait_for_change(next.steps) => waited,
        };
        let changed = match waited {
            Ok(()) => phase(&store, player, follower.table()).await,
            Err(error) => Err(internal_status(error)),
        };
        match changed {
            Ok(changed) => next = changed,
            Err(status) => {
                // The watcher may have left already: there is no one else to tell.
                sender.send(Err(status)).await.ok();
                return;
            }
        }
    }
}

/// What a player is doing, and how far into their game that was read.
struct Seen {
    /// What the player is doing.
    phase: Phase,
    /// The last step of the game in progress, if the player is in one.
    steps: Option<StepNo>,
}

impl Seen {
    /// A player neither queued nor at a table.
    const IDLE: Self = Self {
        phase: Phase::Idle(Idle {
            queue_lockout: None,
        }),
        steps: None,
    };
}

/// What `player`, last seated at `table`, is doing now.
async fn phase(store: &Store, player: PlayerId, table: Option<TableId>) -> Result<Seen, Status> {
    let Some(id) = table else {
        return Ok(Seen::IDLE);
    };
    let table = match store.load_table(id).await {
        Ok(table) => table,
        Err(LoadError::NotFound) => return Ok(Seen::IDLE),
        Err(LoadError::Internal(error)) => return Err(internal_status(error)),
    };
    match table {
        AnyTable::Tressette(table) => {
            if table.is_over() {
                return Ok(Seen::IDLE);
            }
            let seat = table
                .seat_of(player)
                .ok()
                .with_context(|| {
                    format!("player {player} should hold a seat at table {id}. This is a bug.")
                })
                .map_err(internal_status)?;
            let phase = Phase::InGame(InGame {
                table_id: Some(table_wire::TableId {
                    value: id.to_string(),
                }),
                seat: Some(table_wire::Seat {
                    game: Some(seat::Game::Tressette(
                        tressette_wire::Seat::from(seat).into(),
                    )),
                }),
                config: Some(table_wire::Config {
                    game: Some(config::Game::Tressette((*table.config()).into())),
                    time_control: None,
                }),
                time_until_free_leave: None,
            });
            Ok(Seen {
                phase,
                steps: Some(StepNo(step_no(table.log().len())?)),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use anyhow::{Context, ensure};
    use tokio::time::timeout;

    use super::*;

    /// Longer than the keep-alive interval: a stream silent for this long sends none.
    const SILENCE_GUARD: Duration = Duration::from_mins(1);

    #[tokio::test(start_paused = true)]
    async fn a_quiet_stream_is_kept_alive() -> anyhow::Result<()> {
        let (_sender, receiver) = mpsc::channel(1);
        let messages = keep_alive(ReceiverStream::new(receiver));
        tokio::pin!(messages);
        let heartbeat = WatchGameflowResponse {
            kind: Some(Kind::Heartbeat(Heartbeat {})),
        };

        for _ in 0..2 {
            let quiet_since = Instant::now();
            let next = timeout(SILENCE_GUARD, messages.next())
                .await
                .context("nothing was sent")?
                .transpose()?;
            let waited = quiet_since.elapsed();
            ensure!(
                next.as_ref() == Some(&heartbeat) && waited == KEEP_ALIVE_INTERVAL,
                "got {next:?} after {waited:?}, expected a keep-alive after \
                 {KEEP_ALIVE_INTERVAL:?}"
            );
        }
        Ok(())
    }
}
