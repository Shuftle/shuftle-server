//! Matchmaking: players queue for a table.

use proto::shuftle::{
    matchmaking::v1alpha1::{
        AcceptMatchRequest, AcceptMatchResponse, DeclineMatchRequest, DeclineMatchResponse,
        EnqueueRequest, EnqueueResponse, LeaveQueueRequest, LeaveQueueResponse,
        matchmaking_service_server::MatchmakingService,
    },
    table::v1alpha1::{self as table_wire, config::Game},
};
use shuftlib::tressette;
use tonic::{Request, Response, Status};
use valkey::{EnqueueError, Store};

use crate::{caller, internal_status, unfinished_game};

/// Answers matchmaking calls with the queue kept in `store`.
pub struct Matchmaking {
    /// Where the queue is kept.
    pub store: Store,
}

#[tonic::async_trait]
impl MatchmakingService for Matchmaking {
    async fn enqueue(
        &self,
        request: Request<EnqueueRequest>,
    ) -> Result<Response<EnqueueResponse>, Status> {
        let player = caller(&request)?;
        let config = queued_rules(request.into_inner().config)?;
        let seated = self
            .store
            .seated_table(player)
            .await
            .map_err(internal_status)?;
        if let Some(table) = seated
            && unfinished_game(&self.store, table).await?.is_some()
        {
            return Err(Status::failed_precondition(
                "you are in a game that is not over",
            ));
        }
        self.store
            .enqueue(player, &config)
            .await
            .map_err(|error| match error {
                EnqueueError::NotWatching => {
                    Status::failed_precondition("open a gameflow stream before joining a queue")
                }
                EnqueueError::QueuedElsewhere => Status::failed_precondition(
                    "you are queued for other rules, leave that queue first",
                ),
                EnqueueError::Internal(error) => internal_status(error),
            })?;
        Ok(Response::new(EnqueueResponse {}))
    }

    async fn leave_queue(
        &self,
        request: Request<LeaveQueueRequest>,
    ) -> Result<Response<LeaveQueueResponse>, Status> {
        let player = caller(&request)?;
        self.store
            .leave_queue(player)
            .await
            .map_err(internal_status)?;
        Ok(Response::new(LeaveQueueResponse {}))
    }

    async fn accept_match(
        &self,
        _request: Request<AcceptMatchRequest>,
    ) -> Result<Response<AcceptMatchResponse>, Status> {
        Err(Status::unimplemented("AcceptMatch is not implemented yet"))
    }

    async fn decline_match(
        &self,
        _request: Request<DeclineMatchRequest>,
    ) -> Result<Response<DeclineMatchResponse>, Status> {
        Err(Status::unimplemented("DeclineMatch is not implemented yet"))
    }
}

/// The `config` a player asks to queue for, in the one form that equal rules share, so that equal
/// rules meet in the same queue.
fn queued_rules(config: Option<table_wire::Config>) -> Result<table_wire::Config, Status> {
    let config = config.ok_or_else(|| Status::invalid_argument("the request has no config"))?;
    if config.time_control.is_some() {
        return Err(Status::invalid_argument(
            "time controls are not supported yet",
        ));
    }
    let game = match config
        .game
        .ok_or_else(|| Status::invalid_argument("the config names no game"))?
    {
        Game::Tressette(rules) => {
            let rules = tressette::Config::try_from(rules)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            Game::Tressette(rules.into())
        }
    };
    Ok(table_wire::Config {
        game: Some(game),
        time_control: None,
    })
}
