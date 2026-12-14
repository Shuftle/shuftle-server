//! Stored tables leave Valkey once nothing has happened at them for a while.

use anyhow::{Context, bail, ensure};
use shuftlib::{
    engine::{Observation, Session},
    tressette::{Config, Tressette},
};
use tables::StepNo;
use test_utils::{dealt_table, set_table_ttl, table_key_ttls, test_store, unshuffled_deal};
use valkey::{AnySteps, AnyTable};

#[tokio::test]
async fn a_new_table_expires() -> anyhow::Result<()> {
    let store = test_store().await?;

    let id = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;

    let ttls = table_key_ttls(&id.to_string()).await?;
    ensure!(
        ttls.iter().all(|&(_, ttl)| ttl > 0),
        "got {ttls:?}, expected every key of the table to expire"
    );
    Ok(())
}

#[tokio::test]
async fn storing_steps_pushes_the_expiry_back() -> anyhow::Result<()> {
    let shortened = 100;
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
    let [_, step] = session.log() else {
        bail!("got {:?}, expected the deal and one action", session.log());
    };
    let store = test_store().await?;
    let id = store
        .create_table(AnyTable::Tressette(dealt_table()?))
        .await?;
    set_table_ttl(&id.to_string(), shortened).await?;

    store
        .append(id, StepNo(1), AnySteps::Tressette(vec![step.clone()]))
        .await?;

    let ttls = table_key_ttls(&id.to_string()).await?;
    ensure!(
        ttls.iter().all(|&(_, ttl)| ttl > shortened),
        "got {ttls:?}, expected every key of the table to expire later than {shortened} s"
    );
    Ok(())
}
