//! Appending steps to stored tables.

use anyhow::{Context, ensure};
use shuftlib::{
    engine::{Observation, Session},
    tressette::{Config, Tressette},
};
use tables::StepNo;
use test_utils::{dealt_table, table_at, test_store, unshuffled_deal};
use valkey::{AnyTable, AppendError};

#[tokio::test]
async fn a_second_append_after_the_same_step_is_a_conflict() -> anyhow::Result<()> {
    let deal = unshuffled_deal()?;
    let mut session = Session::<Tressette>::new(Config::default());
    session.apply_chance(deal)?;
    let seat = *session
        .status()
        .to_act()
        .first()
        .context("a seat acts after the deal")?;
    let action = *session
        .observe(seat)
        .legal_actions()
        .first()
        .context("the seat to act has a legal action")?;
    session.act(seat, action)?;
    let mut further = Session::<Tressette>::replay(*session.config(), session.log().to_vec())?;
    let seat = *further
        .status()
        .to_act()
        .first()
        .context("a seat acts after the first action")?;
    let action = *further
        .observe(seat)
        .legal_actions()
        .first()
        .context("the seat to act has a legal action")?;
    further.act(seat, action)?;
    let after_the_deal = StepNo(1);
    let store = test_store().await?;
    let table = dealt_table()?;
    let players = table.seats().to_vec();
    let id = store.create_table(AnyTable::Tressette(table)).await?;
    let first = AnyTable::Tressette(table_at(&players, &session)?);
    store.append(id, after_the_deal, &first).await?;

    let longer = AnyTable::Tressette(table_at(&players, &further)?);
    let second = store.append(id, after_the_deal, &longer).await;

    ensure!(
        matches!(second, Err(AppendError::Conflict)),
        "got {second:?}, expected a conflict"
    );
    let AnyTable::Tressette(stored) = store.load_table(id).await?;
    ensure!(
        stored.log() == session.log(),
        "stored {:?}, expected {:?}",
        stored.log(),
        session.log()
    );
    Ok(())
}
