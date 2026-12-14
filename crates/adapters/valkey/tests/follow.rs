//! Following stored tables for new steps.

use std::time::Duration;

use anyhow::ensure;
use tables::StepNo;
use test_utils::{dealt_table, test_store};
use tokio::time::timeout;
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
