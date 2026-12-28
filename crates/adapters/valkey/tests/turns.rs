//! How long the turns of stored tables have left.

use std::time::Duration;

use anyhow::{Context, ensure};
use shuftlib::{
    engine::{Observation, Session, Status},
    rand::{SeedableRng, rngs::StdRng},
    tressette::{Action, Config, Seat, Tressette},
};
use tables::{Acted, Move, StepNo, Table, TableId};
use test_utils::{
    dealt_table, set_table_ttl, set_turn_time_left, table_at, test_store, unshuffled_deal,
};
use valkey::{AnyTable, AppendError, NextTurn, Store};

/// Time left on a turn before something happens to it: far from a full turn.
const LITTLE: Duration = Duration::from_secs(5);

/// More than [`LITTLE`], so only a turn that was started again has this long.
const RESTARTED: Duration = Duration::from_secs(25);

/// Takes at `table` the action `pick` chooses for the seat to act, and returns the step it
/// followed.
fn act(
    table: &mut Table<Tressette>,
    pick: impl Fn(&Table<Tressette>, Seat) -> Option<Action>,
) -> anyhow::Result<StepNo> {
    let seat = *table
        .observe(Seat::North)
        .status()
        .to_act()
        .first()
        .context("nobody to act")?;
    let action = pick(table, seat).context("no such action")?;
    let &(_, player) = table
        .seats()
        .iter()
        .find(|&&(held, _)| held == seat)
        .context("every seat is taken")?;
    let step_no = StepNo(u64::try_from(table.log().len())?);
    let acted = table.act(
        Move {
            player,
            step_no,
            action,
        },
        &mut StdRng::seed_from_u64(0),
    )?;
    ensure!(matches!(acted, Acted::Taken(_)), "the move was not taken");
    Ok(step_no)
}

/// Takes at the table `id` the action `pick` chooses for the seat to act, and saves it.
async fn take(
    store: &Store,
    id: TableId,
    pick: impl Fn(&Table<Tressette>, Seat) -> Option<Action>,
) -> anyhow::Result<()> {
    let AnyTable::Tressette(mut table) = store.load_table(id).await?;
    let step_no = act(&mut table, pick)?;
    store
        .append(id, step_no, &AnyTable::Tressette(table))
        .await?;
    Ok(())
}

/// The first card `seat` may play at `table`.
fn a_card(table: &Table<Tressette>, seat: Seat) -> Option<Action> {
    table
        .observe(seat)
        .legal_cards()
        .first()
        .copied()
        .map(Action::Play)
}

/// How long until the store's next turn runs out.
async fn time_left(store: &Store) -> anyhow::Result<Duration> {
    Ok(match store.next_turn().await? {
        NextTurn::Due(left) => left,
        NextTurn::Overdue { .. } => Duration::ZERO,
    })
}

#[tokio::test]
async fn playing_a_card_starts_the_turn_again() -> anyhow::Result<()> {
    let store = test_store().await?;
    let id = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    set_turn_time_left(&id.to_string(), LITTLE).await?;

    take(&store, id, a_card).await?;

    let left = time_left(&store).await?;
    ensure!(left > RESTARTED, "got {left:?}, expected a new turn");
    Ok(())
}

#[tokio::test]
async fn declaring_adds_no_time() -> anyhow::Result<()> {
    let store = test_store().await?;
    let id = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    set_turn_time_left(&id.to_string(), LITTLE).await?;

    take(&store, id, |table, seat| {
        table
            .observe(seat)
            .declarable()
            .first()
            .copied()
            .map(Action::Declare)
    })
    .await?;

    let left = time_left(&store).await?;
    ensure!(left <= LITTLE, "got {left:?}, expected no more time");
    Ok(())
}

/// A game one card from its end.
fn before_the_last_card() -> anyhow::Result<Session<Tressette>> {
    let mut rng = StdRng::seed_from_u64(0);
    let mut session = Session::<Tressette>::new(Config::default());
    session.apply_chance(unshuffled_deal()?)?;
    loop {
        match session.status() {
            Status::Chance => {
                session.resolve_chance(&mut rng)?;
            }
            Status::ToAct(waiting) => {
                let seat = *waiting.first().context("nobody to act")?;
                let card = *session
                    .observe(seat)
                    .legal_cards()
                    .first()
                    .context("no card to play")?;
                let before = session.clone();
                session.act(seat, Action::Play(card))?;
                if matches!(session.status(), Status::Over(_)) {
                    return Ok(before);
                }
            }
            Status::Over(_) => anyhow::bail!("the game ended without a card"),
        }
    }
}

#[tokio::test]
async fn a_finished_game_has_no_turn_to_run_out() -> anyhow::Result<()> {
    let store = test_store().await?;
    let players = dealt_table()?.seats().to_vec();
    let table = table_at(&players, &before_the_last_card()?)?;
    let id = store.create_table(AnyTable::Tressette(table)).await?;

    take(&store, id, a_card).await?;

    set_turn_time_left(&id.to_string(), Duration::ZERO).await?;
    let left = time_left(&store).await?;
    ensure!(!left.is_zero(), "the finished game still has a turn");
    Ok(())
}

#[tokio::test]
async fn a_table_that_is_gone_does_not_hold_up_the_others() -> anyhow::Result<()> {
    let store = test_store().await?;
    let gone = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    let waiting = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    // The gone table's turn ran out first.
    set_turn_time_left(&gone.to_string(), Duration::ZERO).await?;
    set_turn_time_left(&waiting.to_string(), Duration::ZERO).await?;
    set_table_ttl(&gone.to_string(), 0).await?;

    let next = store.next_turn().await;

    ensure!(
        matches!(next, Ok(NextTurn::Overdue { id, .. }) if id == waiting),
        "expected the turn at the table still there"
    );
    Ok(())
}

#[tokio::test]
async fn a_refused_move_leaves_the_turn_as_it_was() -> anyhow::Result<()> {
    let store = test_store().await?;
    let id = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    // Loaded before the card is played, so its own move comes too late.
    let AnyTable::Tressette(mut late) = store.load_table(id).await?;
    take(&store, id, a_card).await?;
    set_turn_time_left(&id.to_string(), LITTLE).await?;

    let step_no = act(&mut late, a_card)?;
    let refused = store.append(id, step_no, &AnyTable::Tressette(late)).await;

    ensure!(
        matches!(refused, Err(AppendError::Conflict)),
        "got {refused:?}, expected a conflict"
    );
    let left = time_left(&store).await?;
    ensure!(left <= LITTLE, "got {left:?}, expected no more time");
    Ok(())
}
