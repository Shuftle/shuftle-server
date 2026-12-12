//! Appending steps to stored tables.

use anyhow::{Context, bail, ensure};
use shuftlib::{
    engine::{Observation, Session},
    tressette::{Config, Tressette},
};
use tables::StepNo;
use test_utils::{dealt_table, test_store, unshuffled_deal};
use valkey::{AnySteps, AnyTable, AppendError};

#[tokio::test]
async fn a_second_append_after_the_same_step_is_a_conflict() -> anyhow::Result<()> {
    let deal = unshuffled_deal()?;
    let mut session = Session::<Tressette>::new(Config::default());
    session.resolve_chance_with(deal)?;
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
    let [_, step] = session.log() else {
        bail!("got {:?}, expected the deal and one action", session.log());
    };
    let after_the_deal = StepNo(1);
    let store = test_store().await?;
    let id = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    store
        .append(id, after_the_deal, AnySteps::Tressette(vec![step.clone()]))
        .await?;

    let second = store
        .append(
            id,
            after_the_deal,
            AnySteps::Tressette(vec![step.clone(), step.clone()]),
        )
        .await;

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
