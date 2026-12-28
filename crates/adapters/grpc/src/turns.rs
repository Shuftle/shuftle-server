//! Turns: plays for the seats that run out of time.

use anyhow::Context;
use shuftlib::{
    engine::Observation,
    rand::{
        SeedableRng,
        rngs::{StdRng, SysRng},
        seq::IndexedRandom,
    },
    tressette::{Action, Seat},
};
use tables::{Move, StepNo, TableId};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use valkey::{AnyTable, AppendError, NextTurn, Store};

use crate::until_shutdown;

/// Plays for every seat of `store` whose turn runs out, until `shutdown` is cancelled.
pub async fn play_overdue_turns(store: Store, shutdown: CancellationToken) {
    until_shutdown(shutdown, || play_as_turns_run_out(&store)).await;
}

/// Plays the turns of `store` already overdue, then each as it becomes so.
async fn play_as_turns_run_out(store: &Store) -> anyhow::Result<()> {
    loop {
        match store.next_turn().await? {
            NextTurn::Overdue { id, table } => play_random_card(store, id, table).await?,
            NextTurn::Due(left) => sleep(left).await,
        }
    }
}

/// Plays one of the cards the seat to act at `table` may play, at random.
async fn play_random_card(store: &Store, id: TableId, table: AnyTable) -> anyhow::Result<()> {
    let AnyTable::Tressette(mut table) = table;
    let mut rng = StdRng::try_from_rng(&mut SysRng).context("seeding the card to play")?;
    // Every seat knows whose turn it is.
    let seat = *table
        .observe(Seat::North)
        .status()
        .to_act()
        .first()
        .with_context(|| {
            format!("table {id} has a timed turn, so a seat to act. This is a bug.")
        })?;
    let card = *table
        .observe(seat)
        .legal_cards()
        .choose(&mut rng)
        .with_context(|| format!("the seat to act at table {id} holds a card. This is a bug."))?;
    let &(_, player) = table
        .seats()
        .iter()
        .find(|&&(held, _)| held == seat)
        .with_context(|| format!("every seat of table {id} is taken. This is a bug."))?;
    let step_no = StepNo(
        u64::try_from(table.log().len()).context("the steps should fit a u64. This is a bug.")?,
    );
    table.act(
        Move {
            player,
            step_no,
            action: Action::Play(card),
        },
        &mut rng,
    )?;
    match store.append(id, step_no, &AnyTable::Tressette(table)).await {
        // The seat moved just in time.
        Ok(()) | Err(AppendError::Conflict) => Ok(()),
        Err(AppendError::Internal(error)) => Err(error),
    }
}
