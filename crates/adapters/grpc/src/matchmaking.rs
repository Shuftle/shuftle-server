//! Matchmaking: players queue for a table.

use proto::shuftle::matchmaking::v1alpha1::{
    AcceptMatchRequest, AcceptMatchResponse, DeclineMatchRequest, DeclineMatchResponse,
    EnqueueRequest, EnqueueResponse, LeaveQueueRequest, LeaveQueueResponse,
    matchmaking_service_server::MatchmakingService,
};
use tonic::{Request, Response, Status};

/// Answers matchmaking calls. Not implemented yet.
pub struct Matchmaking;

#[tonic::async_trait]
impl MatchmakingService for Matchmaking {
    async fn enqueue(
        &self,
        _request: Request<EnqueueRequest>,
    ) -> Result<Response<EnqueueResponse>, Status> {
        Err(Status::unimplemented("Enqueue is not implemented yet"))
    }

    async fn leave_queue(
        &self,
        _request: Request<LeaveQueueRequest>,
    ) -> Result<Response<LeaveQueueResponse>, Status> {
        Err(Status::unimplemented("LeaveQueue is not implemented yet"))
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
