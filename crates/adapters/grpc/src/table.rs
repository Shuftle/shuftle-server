//! Tables: seated players follow and play their games.

#[cfg(feature = "testing")]
use std::sync::Arc;
use std::{fmt, time::Duration};

use anyhow::{Context, anyhow};
#[cfg(feature = "testing")]
use fail_parallel::FailPointRegistry;
use identity::PlayerId;
use proto::shuftle::table::v1alpha1::{
    ActRequest, ActResponse, ForfeitRequest, ForfeitResponse, ListActiveTablesRequest,
    ListActiveTablesResponse, Snapshot, Step, SubscribeRequest, SubscribeResponse, Update, View,
    action, subscribe_response::Kind, table_service_server::TableService, update, view::Game,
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
use tonic::{
    Request, Response, Status,
    codegen::{BoxStream, tokio_stream::wrappers::ReceiverStream},
};
use valkey::{AnySteps, AnyTable, AppendError, Follower, LoadError, Store};

/// How long one wait for new steps blocks in Valkey. A finite wait lets a dead connection show
/// as a read that gets no answer in time.
const FOLLOW_BLOCK: Duration = Duration::from_secs(10);

/// How many messages wait for a subscriber to read them before the server waits too.
const SUBSCRIBER_BUFFER: usize = 16;

/// Answers table calls from the tables kept in `store`.
pub struct Tables {
    /// Where the tables are kept.
    pub store: Store,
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
        let (seat, first) = match self.store.load_table(id).await.map_err(load_status)? {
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

    async fn forfeit(
        &self,
        _request: Request<ForfeitRequest>,
    ) -> Result<Response<ForfeitResponse>, Status> {
        Err(Status::unimplemented("Forfeit is not implemented yet"))
    }

    async fn list_active_tables(
        &self,
        _request: Request<ListActiveTablesRequest>,
    ) -> Result<Response<ListActiveTablesResponse>, Status> {
        Err(Status::unimplemented(
            "ListActiveTables is not implemented yet",
        ))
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
                    Acted::Taken(steps) => {
                        match self
                            .store
                            .append(id, step_no, AnySteps::Tressette(steps))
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
    Ok(NewSteps {
        messages: tressette_steps(&table, seat, last)?,
        last: step_no(table.log().len())?,
        over: table.is_over(),
    })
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

/// The gRPC status for `error`, a failure the caller can do nothing about.
fn internal_status(_error: anyhow::Error) -> Status {
    Status::internal("internal server error")
}

/// The player making `request`, as the authentication layer found it in the access token.
fn caller<T>(request: &Request<T>) -> Result<PlayerId, Status> {
    request
        .extensions()
        .get::<PlayerId>()
        .copied()
        .context(
            "the authentication layer should have stored the caller's player id. This is a bug.",
        )
        .map_err(internal_status)
}

/// The number of the last of `steps` steps.
fn step_no(steps: usize) -> Result<u64, Status> {
    u64::try_from(steps)
        .with_context(|| format!("{steps} steps should fit a u64. This is a bug."))
        .map_err(internal_status)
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
