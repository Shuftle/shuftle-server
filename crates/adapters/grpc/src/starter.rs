//! The game starter: turns the matches every player has accepted into games.

use anyhow::Context;
use shuftlib::rand::{
    SeedableRng,
    rngs::{StdRng, SysRng},
};
use tables::Table;
use tokio_util::sync::CancellationToken;
use valkey::{AnyNewTable, AnyTable, Store};

use crate::{FOLLOW_BLOCK, until_shutdown};

/// Starts the game of every match in `store` as its players accept it, until `shutdown` is
/// cancelled.
pub async fn start_games(store: Store, shutdown: CancellationToken) {
    until_shutdown(shutdown, || start_as_matches_are_accepted(&store)).await;
}

/// Starts the games of the matches waiting in `store`, then of those that come to wait.
async fn start_as_matches_are_accepted(store: &Store) -> anyhow::Result<()> {
    let mut ready = store.ready_follower(FOLLOW_BLOCK).await?;
    loop {
        for accepted in ready.matches().await? {
            let mut rng = StdRng::try_from_rng(&mut SysRng).context("seeding the deal")?;
            let table = match accepted.table {
                AnyNewTable::Tressette(table) => AnyTable::Tressette(Table::deal(table, &mut rng)?),
            };
            store.start_match(accepted.id, &table).await?;
        }
        ready.wait().await?;
    }
}
