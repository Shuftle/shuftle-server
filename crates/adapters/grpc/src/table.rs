//! Tables: seated players follow and play their games.

use std::fmt;

use anyhow::Context;
use identity::PlayerId;
use proto::shuftle::table::v1alpha1::{
    ActRequest, ActResponse, ForfeitRequest, ForfeitResponse, ListActiveTablesRequest,
    ListActiveTablesResponse, Snapshot, SubscribeRequest, SubscribeResponse, View, action,
    subscribe_response::Kind, table_service_server::TableService, view::Game,
};
use shuftlib::rand::{
    SeedableRng,
    rngs::{StdRng, SysRng},
};
use tables::{ActError, Move, NotSeated, StepNo, TableId};
use tonic::{
    Request, Response, Status,
    codegen::tokio_stream::{self, Once},
};
use valkey::{AnySteps, AnyTable, AppendError, LoadError, Store};

/// Answers table calls from the tables kept in `store`.
pub struct Tables {
    /// Where the tables are kept.
    pub store: Store,
}

#[tonic::async_trait]
impl TableService for Tables {
    type SubscribeStream = Once<Result<SubscribeResponse, Status>>;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let player = caller(&request)?;
        let request = request.into_inner();
        let id = table_id(request.table_id)?;
        if request.since_step != 0 {
            return Err(Status::unimplemented(
                "resuming from since_step above 0 is not implemented yet",
            ));
        }
        let snapshot = match self.store.load_table(id).await.map_err(load_status)? {
            AnyTable::Tressette(table) => {
                let seat = table.seat_of(player).map_err(not_seated_status)?;
                Snapshot {
                    step_no: step_no(table.log().len())?,
                    view: Some(View {
                        game: Some(Game::Tressette(
                            table.observe(seat).try_into().map_err(internal_status)?,
                        )),
                    }),
                }
            }
        };
        Ok(Response::new(tokio_stream::once(Ok(SubscribeResponse {
            kind: Some(Kind::Snapshot(Box::new(snapshot))),
        }))))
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
        match self.store.load_table(id).await.map_err(load_status)? {
            AnyTable::Tressette(mut table) => {
                let action::Game::Tressette(action) = action;
                let action = action
                    .try_into()
                    .map_err(|_| Status::invalid_argument("action is not a tressette action"))?;
                let step_no = StepNo(request.step_no);
                let mut rng = StdRng::try_from_rng(&mut SysRng)
                    .context("seeding a generator from the system")
                    .map_err(internal_status)?;
                let steps = table
                    .act(
                        Move {
                            player,
                            step_no,
                            action,
                        },
                        &mut rng,
                    )
                    .map_err(act_status)?;
                self.store
                    .append(id, step_no, AnySteps::Tressette(steps))
                    .await
                    .map_err(append_status)?;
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

/// The gRPC status telling the caller what to do about `error`.
fn append_status(error: AppendError) -> Status {
    match error {
        AppendError::Conflict => stale_status(),
        AppendError::Internal(error) => internal_status(error),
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
