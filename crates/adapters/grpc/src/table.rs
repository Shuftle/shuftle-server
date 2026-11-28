//! Tables: seated players follow and play their games.

use identity::PlayerId;
use proto::shuftle::table::v1alpha1::{
    ActRequest, ActResponse, ForfeitRequest, ForfeitResponse, ListActiveTablesRequest,
    ListActiveTablesResponse, SubscribeRequest, SubscribeResponse,
    table_service_server::TableService,
};
use tables::{NotSeated, TableId};
use tonic::{
    Request, Response, Status,
    codegen::tokio_stream::{self, Empty},
};
use valkey::{AnyTable, LoadError, Store};

/// Answers table calls from the tables kept in `store`.
pub struct Tables {
    /// Where the tables are kept.
    pub store: Store,
}

#[tonic::async_trait]
impl TableService for Tables {
    type SubscribeStream = Empty<Result<SubscribeResponse, Status>>;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let player = caller(&request)?;
        let id: TableId = request
            .into_inner()
            .table_id
            .ok_or_else(|| Status::invalid_argument("table_id is missing"))?
            .value
            .parse()
            .map_err(|_| Status::invalid_argument("table_id is not a table id"))?;
        match self.store.load_table(id).await.map_err(load_status)? {
            AnyTable::Tressette(table) => {
                table.seat_of(player).map_err(not_seated_status)?;
            }
        }
        Ok(Response::new(tokio_stream::empty()))
    }

    async fn act(&self, _request: Request<ActRequest>) -> Result<Response<ActResponse>, Status> {
        Err(Status::unimplemented("Act is not implemented yet"))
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
        LoadError::Internal(_) => Status::internal("internal server error"),
    }
}

/// The player making `request`, as the authentication layer found it in the access token.
fn caller<T>(request: &Request<T>) -> Result<PlayerId, Status> {
    request
        .extensions()
        .get::<PlayerId>()
        .copied()
        .ok_or_else(|| Status::internal("internal server error"))
}

/// The gRPC status telling the caller it holds no seat at the table.
fn not_seated_status(NotSeated: NotSeated) -> Status {
    Status::permission_denied("you hold no seat at this table")
}
