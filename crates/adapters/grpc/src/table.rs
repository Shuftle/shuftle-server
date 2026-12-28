//! Tables: seated players follow and play their games.

use std::fmt;
#[cfg(feature = "testing")]
use std::sync::Arc;

use anyhow::{Context, anyhow};
#[cfg(feature = "testing")]
use fail_parallel::FailPointRegistry;
use identity::PlayerId;
use proto::shuftle::table::v1alpha1::{
    ActRequest, ActResponse, Clock, LeaveTableRequest, LeaveTableResponse, PerMoveClock,
    RejoinTableRequest, RejoinTableResponse, Snapshot, Step, SubscribeRequest, SubscribeResponse,
    Update, View, action, clock, subscribe_response::Kind, table_service_server::TableService,
    update, view::Game,
};
use shuftlib::{
    rand::{
        SeedableRng,
        rngs::{StdRng, SysRng},
    },
    tressette::{Seat, Tressette},
};
use tables::{ActError, Acted, Move, NotSeated, StepNo, Table, TableId};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    codegen::{BoxStream, tokio_stream::wrappers::ReceiverStream},
};
use valkey::{AnyTable, AppendError, Follower, LoadError, Store};

use crate::{
    FOLLOW_BLOCK, SUBSCRIBER_BUFFER, caller, internal_status, shutting_down_status, step_no,
};

/// Answers table calls from the tables kept in `store`.
pub struct Tables {
    /// Where the tables are kept.
    pub store: Store,
    /// Cancelled when the server shuts down.
    pub shutdown: CancellationToken,
    /// The fail points tests can pause these calls at.
    #[cfg(feature = "testing")]
    pub failpoints: Arc<FailPointRegistry>,
}

#[tonic::async_trait]
impl TableService for Tables {
    type SubscribeStream = BoxStream<SubscribeResponse>;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let player = caller(&request)?;
        let request = request.into_inner();
        let id = table_id(request.table_id)?;
        let (seat, mut first) = match self.store.load_table(id).await.map_err(load_status)? {
            AnyTable::Tressette(table) => {
                let seat = table.seat_of(player).map_err(not_seated_status)?;
                let last = step_no(table.log().len())?;
                let messages = if request.since_step == 0 {
                    vec![Kind::Snapshot(Box::new(Snapshot {
                        step_no: last,
                        view: Some(View {
                            game: Some(Game::Tressette(
                                table.observe(seat).try_into().map_err(internal_status)?,
                            )),
                        }),
                    }))]
                } else {
                    tressette_steps(&table, seat, request.since_step)?
                };
                let first = NewSteps {
                    messages,
                    last,
                    over: table.is_over(),
                };
                (seat, first)
            }
        };
        first.messages.extend(clock_message(&self.store, id).await?);
        let follower = self
            .store
            .follower(id, FOLLOW_BLOCK)
            .await
            .map_err(internal_status)?;
        let (sender, receiver) = mpsc::channel(SUBSCRIBER_BUFFER);
        tokio::spawn(follow(
            self.store.clone(),
            follower,
            id,
            seat,
            first,
            sender,
            self.shutdown.clone(),
        ));
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    async fn act(&self, request: Request<ActRequest>) -> Result<Response<ActResponse>, Status> {
        let player = caller(&request)?;
        let request = request.into_inner();
        let id = table_id(request.table_id)?;
        let action = request
            .action
            .ok_or_else(|| Status::invalid_argument("action is missing"))?
            .game
            .ok_or_else(|| Status::invalid_argument("action names no game"))?;
        let step_no = StepNo(request.step_no);
        if let Attempt::Overtaken = self.attempt(id, player, step_no, action).await? {
            // The reloaded table is past `step_no`, so the second answer is final.
            if let Attempt::Overtaken = self.attempt(id, player, step_no, action).await? {
                return Err(internal_status(anyhow!(
                    "a table past step {} should refuse or recognise the move without saving. \
                     This is a bug.",
                    step_no.0
                )));
            }
        }
        Ok(Response::new(ActResponse {}))
    }

    async fn leave_table(
        &self,
        _request: Request<LeaveTableRequest>,
    ) -> Result<Response<LeaveTableResponse>, Status> {
        Err(Status::unimplemented("LeaveTable is not implemented yet"))
    }

    async fn rejoin_table(
        &self,
        _request: Request<RejoinTableRequest>,
    ) -> Result<Response<RejoinTableResponse>, Status> {
        Err(Status::unimplemented("RejoinTable is not implemented yet"))
    }
}

/// What one attempt at a move came to.
enum Attempt {
    /// The table took the move, now or in an earlier request.
    Done,
    /// Another request saved steps after the table was loaded, so nothing was saved.
    Overtaken,
}

impl Tables {
    /// Loads the table `id`, takes `action` for `player` after `step_no` and saves the steps
    /// taken.
    async fn attempt(
        &self,
        id: TableId,
        player: PlayerId,
        step_no: StepNo,
        action: action::Game,
    ) -> Result<Attempt, Status> {
        match self.store.load_table(id).await.map_err(load_status)? {
            AnyTable::Tressette(mut table) => {
                let action::Game::Tressette(action) = action;
                let action = action
                    .try_into()
                    .map_err(|_| Status::invalid_argument("action is not a tressette action"))?;
                let mut rng = StdRng::try_from_rng(&mut SysRng)
                    .context("seeding a generator from the system")
                    .map_err(internal_status)?;
                let acted = table
                    .act(
                        Move {
                            player,
                            step_no,
                            action,
                        },
                        &mut rng,
                    )
                    .map_err(act_status)?;
                #[cfg(feature = "testing")]
                fail_parallel::fail_point_async!(
                    Arc::clone(&self.failpoints),
                    crate::test_utils::ACT_BEFORE_SAVE
                );
                match acted {
                    Acted::Taken(_) => {
                        match self
                            .store
                            .append(id, step_no, &AnyTable::Tressette(table))
                            .await
                        {
                            Ok(()) => Ok(Attempt::Done),
                            Err(AppendError::Conflict) => Ok(Attempt::Overtaken),
                            Err(AppendError::Internal(error)) => Err(internal_status(error)),
                        }
                    }
                    Acted::AlreadyTaken => Ok(Attempt::Done),
                }
            }
        }
    }
}

/// Sends `steps` to the subscriber at `sender`, then every later step taken at the table `id`, as
/// `seat` sees it, until the game ends, the subscriber leaves or a step cannot be sent.
async fn follow(
    store: Store,
    mut follower: Follower,
    id: TableId,
    seat: Seat,
    mut steps: NewSteps,
    sender: mpsc::Sender<Result<SubscribeResponse, Status>>,
    shutdown: CancellationToken,
) {
    loop {
        for kind in steps.messages {
            if sender
                .send(Ok(SubscribeResponse { kind: Some(kind) }))
                .await
                .is_err()
            {
                return;
            }
        }
        if steps.over {
            return;
        }
        let next = tokio::select! {
            () = sender.closed() => return,
            () = shutdown.cancelled() => {
                // The subscriber may have left already: there is no one else to tell.
                sender.send(Err(shutting_down_status())).await.ok();
                return;
            }
            next = next_steps(&store, &mut follower, id, seat, steps.last) => next,
        };
        match next {
            Ok(next) => steps = next,
            Err(status) => {
                // The subscriber may have left already: there is no one else to tell.
                sender.send(Err(status)).await.ok();
                return;
            }
        }
    }
}

/// Steps a subscriber has yet to receive.
struct NewSteps {
    /// The steps, as the subscriber's seat sees them.
    messages: Vec<Kind>,
    /// The number of the table's last step once they are taken.
    last: u64,
    /// Whether they end the game.
    over: bool,
}

/// Waits for steps at the table `id` after step `last`, and returns them as `seat` sees them.
async fn next_steps(
    store: &Store,
    follower: &mut Follower,
    id: TableId,
    seat: Seat,
    last: u64,
) -> Result<NewSteps, Status> {
    follower
        .wait_after(StepNo(last))
        .await
        .map_err(internal_status)?;
    let AnyTable::Tressette(table) = store.load_table(id).await.map_err(load_status)?;
    let mut messages = tressette_steps(&table, seat, last)?;
    messages.extend(clock_message(store, id).await?);
    Ok(NewSteps {
        messages,
        last: step_no(table.log().len())?,
        over: table.is_over(),
    })
}

/// The time left for the turn at the table `id`, unless no turn is timed there.
async fn clock_message(store: &Store, id: TableId) -> Result<Option<Kind>, Status> {
    store
        .turn_left(id)
        .await
        .map_err(internal_status)?
        .map(|left| {
            let left = left
                .try_into()
                .context("the time left should fit a protocol duration. This is a bug.")
                .map_err(internal_status)?;
            Ok(Kind::Clock(Clock {
                kind: Some(clock::Kind::PerMove(PerMoveClock { left: Some(left) })),
            }))
        })
        .transpose()
}

/// The steps of `table` after step `since`, as `seat` sees them.
fn tressette_steps(table: &Table<Tressette>, seat: Seat, since: u64) -> Result<Vec<Kind>, Status> {
    // A step past what usize holds is past the end of any log: nothing to send.
    let after = usize::try_from(since).unwrap_or(usize::MAX);
    let updates = table
        .updates_for(seat, after)
        .context("the stored log should replay, as loading it did. This is a bug.")
        .map_err(internal_status)?;
    // Saturates only when there are no updates to number.
    Ok((since.saturating_add(1)..)
        .zip(updates)
        .map(|(step_no, update)| {
            Kind::Step(Step {
                step_no,
                update: Some(Update {
                    game: Some(update::Game::Tressette(update.into())),
                }),
            })
        })
        .collect())
}

/// The gRPC status telling the caller what to do about `error`.
fn load_status(error: LoadError) -> Status {
    match error {
        LoadError::NotFound => Status::not_found("no such table"),
        LoadError::Internal(error) => internal_status(error),
    }
}

/// The table named by `id`, as the caller sent it.
fn table_id(id: Option<proto::shuftle::table::v1alpha1::TableId>) -> Result<TableId, Status> {
    id.ok_or_else(|| Status::invalid_argument("table_id is missing"))?
        .value
        .parse()
        .map_err(|_| Status::invalid_argument("table_id is not a table id"))
}

/// The gRPC status telling the caller what to do about `error`.
fn act_status<S: fmt::Debug, E: fmt::Display>(error: ActError<S, E>) -> Status {
    match error {
        ActError::Stale => stale_status(),
        ActError::NotSeated => not_seated_status(NotSeated),
        ActError::Refused(error) => Status::failed_precondition(error.to_string()),
        ActError::Internal(error) => internal_status(error),
    }
}

/// The gRPC status telling the caller the table has moved past the step it has seen.
fn stale_status() -> Status {
    Status::aborted("the table has moved on: catch up and decide again")
}

/// The gRPC status telling the caller it holds no seat at the table.
fn not_seated_status(NotSeated: NotSeated) -> Status {
    Status::permission_denied("you hold no seat at this table")
}
