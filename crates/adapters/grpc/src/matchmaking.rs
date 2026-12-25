//! Matchmaking: players queue for a table.

use std::time::Duration;

use proto::shuftle::{
    matchmaking::v1alpha1::{
        AcceptMatchRequest, AcceptMatchResponse, DeclineMatchRequest, DeclineMatchResponse,
        EnqueueRequest, EnqueueResponse, LeaveQueueRequest, LeaveQueueResponse, ProposalId,
        matchmaking_service_server::MatchmakingService,
    },
    table::v1alpha1::{self as table_wire, config::Game},
};
use shuftlib::tressette;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use valkey::{AnswerError, EnqueueError, LeaveError, Store};

use crate::{FOLLOW_BLOCK, caller, internal_status, unfinished_game};

/// How long matchmaking pauses after Valkey failed it, before trying again.
const RETRY_PAUSE: Duration = Duration::from_secs(1);

/// Offers matches to the players in the lines of `store` as they fill, until `shutdown` is
/// cancelled.
pub async fn matchmake(store: Store, shutdown: CancellationToken) {
    let offering = async {
        loop {
            // Returns only when Valkey fails: the lines are all checked again after the pause.
            offer_as_lines_fill(&store).await.ok();
            sleep(RETRY_PAUSE).await;
        }
    };
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = offering => {}
    }
}

/// Offers every match the lines of `store` hold, then those they come to hold.
async fn offer_as_lines_fill(store: &Store) -> anyhow::Result<()> {
    let mut lines = store.line_follower(FOLLOW_BLOCK).await?;
    loop {
        for config in lines.lines().await? {
            while store.offer_match(&config).await?.is_some() {}
        }
        lines.wait().await?;
    }
}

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
            .map_err(|error| match error {
                LeaveError::Accepted => Status::failed_precondition(
                    "you accepted a match, so you can no longer leave the queue",
                ),
                LeaveError::Internal(error) => internal_status(error),
            })?;
        Ok(Response::new(LeaveQueueResponse {}))
    }

    async fn accept_match(
        &self,
        request: Request<AcceptMatchRequest>,
    ) -> Result<Response<AcceptMatchResponse>, Status> {
        let player = caller(&request)?;
        let offer = proposal_id(request.into_inner().proposal_id)?;
        self.store
            .accept_offer(player, &offer)
            .await
            .map_err(answer_status)?;
        Ok(Response::new(AcceptMatchResponse {}))
    }

    async fn decline_match(
        &self,
        request: Request<DeclineMatchRequest>,
    ) -> Result<Response<DeclineMatchResponse>, Status> {
        let player = caller(&request)?;
        let offer = proposal_id(request.into_inner().proposal_id)?;
        self.store
            .decline_offer(player, &offer)
            .await
            .map_err(answer_status)?;
        Ok(Response::new(DeclineMatchResponse {}))
    }
}

/// The id of the proposal a request answers.
fn proposal_id(proposal_id: Option<ProposalId>) -> Result<String, Status> {
    proposal_id
        .map(|id| id.value)
        .ok_or_else(|| Status::invalid_argument("the request has no proposal id"))
}

/// The status telling a player why their answer to a proposal was not taken.
fn answer_status(error: AnswerError) -> Status {
    match error {
        AnswerError::Closed => Status::failed_precondition("this proposal is not open to you"),
        AnswerError::Accepted => {
            Status::failed_precondition("you accepted this proposal, so you cannot decline it")
        }
        AnswerError::Internal(error) => internal_status(error),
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
