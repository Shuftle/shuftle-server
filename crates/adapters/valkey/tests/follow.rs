//! Following stored tables for new steps, and players for what they do.

use std::time::Duration;

use anyhow::ensure;
use identity::PlayerId;
use tables::StepNo;
use test_utils::{dealt_table, is_waiting, test_store};
use tokio::time::timeout;
use uuid::Uuid;
use valkey::AnyTable;

/// How long each read blocks in Valkey: short, so several pass quickly.
const BLOCK: Duration = Duration::from_millis(100);

/// How long the test leaves the table without new steps: several blocking reads.
const QUIET: Duration = Duration::from_secs(1);

#[tokio::test]
async fn a_follower_keeps_waiting_while_no_step_comes() -> anyhow::Result<()> {
    let after_the_deal = StepNo(1);
    let store = test_store().await?;
    let id = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    let mut follower = store.follower(id, BLOCK).await?;

    let waited = timeout(QUIET, follower.wait_after(after_the_deal)).await;

    ensure!(waited.is_err(), "got {waited:?}, expected it still waiting");
    Ok(())
}

#[tokio::test]
async fn a_player_follower_with_nothing_new_waits() -> anyhow::Result<()> {
    // Long enough that no read ends while the test runs.
    let block = Duration::from_secs(10);
    let store = test_store().await?;
    let player: PlayerId = Uuid::new_v4().to_string().parse()?;
    let other: PlayerId = Uuid::new_v4().to_string().parse()?;
    let mut follower = store.player_follower(player, block).await?;
    store.leave_queue(player).await?;
    follower.wait_for_change(None).await?;
    store.leave_queue(other).await?;

    let waiting = tokio::spawn(async move { follower.wait_for_change(None).await });

    let name = format!("follow:{player}");
    while !is_waiting(&name).await? {
        ensure!(!waiting.is_finished(), "the follower woke with nothing new");
        tokio::task::yield_now().await;
    }
    waiting.abort();
    Ok(())
}
