//! Stored tables leave Valkey once nothing has happened at them for a while.

use anyhow::{Context, ensure};
use shuftlib::{
    engine::{Observation, Session},
    tressette::{Config, Tressette},
};
use tables::StepNo;
use test_utils::{
    dealt_table, player_record_ttl, set_player_record_ttl, set_table_ttl, table_at, table_key_ttls,
    test_store, unshuffled_deal,
};
use valkey::AnyTable;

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
    let store = test_store().await?;
    let table = dealt_table()?;
    let players = table.seats().to_vec();
    let id = store.create_table(AnyTable::Tressette(table)).await?;
    set_table_ttl(&id.to_string(), shortened).await?;

    let moved = AnyTable::Tressette(table_at(&players, &session)?);
    store.append(id, StepNo(1), &moved).await?;

    let ttls = table_key_ttls(&id.to_string()).await?;
    ensure!(
        ttls.iter().all(|&(_, ttl)| ttl > shortened),
        "got {ttls:?}, expected every key of the table to expire later than {shortened} s"
    );
    Ok(())
}

#[tokio::test]
async fn the_records_of_seated_players_expire() -> anyhow::Result<()> {
    let table = dealt_table()?;
    let players = table.seats().to_vec();
    let store = test_store().await?;

    store.create_table(AnyTable::Tressette(table)).await?;

    for (seat, player) in players {
        let ttl = player_record_ttl(player).await?;
        ensure!(ttl > 0, "got {ttl} for {seat:?}, expected it to expire");
    }
    Ok(())
}

#[tokio::test]
async fn storing_steps_pushes_the_expiry_of_the_player_records_back() -> anyhow::Result<()> {
    let shortened = 100;
    let mut session = Session::<Tressette>::new(Config::default());
    session.apply_chance(unshuffled_deal()?)?;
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
    let store = test_store().await?;
    let table = dealt_table()?;
    let players = table.seats().to_vec();
    let id = store.create_table(AnyTable::Tressette(table)).await?;
    for &(_, player) in &players {
        set_player_record_ttl(player, shortened).await?;
    }

    let moved = AnyTable::Tressette(table_at(&players, &session)?);
    store.append(id, StepNo(1), &moved).await?;

    for (seat, player) in players {
        let ttl = player_record_ttl(player).await?;
        ensure!(
            ttl > shortened,
            "got {ttl} for {seat:?}, expected it to expire later than {shortened} s"
        );
    }
    Ok(())
}
