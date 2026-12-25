//! Stored tables leave Valkey once nothing has happened at them for a while.

use std::time::Duration;

use anyhow::{Context, ensure};
use identity::PlayerId;
use proto::shuftle::table::v1alpha1 as wire;
use shuftlib::{
    engine::{Observation, Session},
    tressette::{Config, Tressette},
};
use tables::StepNo;
use test_utils::{
    changes_ttl, dealt_table, player_record_ttl, presence_ttls, set_player_record_ttl,
    set_presence_ttl, set_table_ttl, table_at, table_key_ttls, test_store, unshuffled_deal,
};
use uuid::Uuid;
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

#[tokio::test]
async fn following_a_player_keeps_them_connected() -> anyhow::Result<()> {
    let store = test_store().await?;
    let player: PlayerId = Uuid::new_v4().to_string().parse()?;
    let mut follower = store
        .player_follower(player, Duration::from_secs(10))
        .await?;
    store.enqueue(player, &wire::Config::default()).await?;
    set_presence_ttl(player, 5).await?;

    // The place in the queue was taken after the follower started, so this returns at once.
    follower.wait_for_change(None).await?;

    let ttls = presence_ttls(player).await?;
    ensure!(
        ttls.iter().all(|&ttl| ttl > 5),
        "got {ttls:?}, expected the watch and the queue to last longer again"
    );
    Ok(())
}

#[tokio::test]
async fn leaving_the_queue_while_away_stores_nothing() -> anyhow::Result<()> {
    let store = test_store().await?;
    let player: PlayerId = Uuid::new_v4().to_string().parse()?;

    store.leave_queue(player).await?;

    let ttl = changes_ttl(player).await?;
    ensure!(ttl == -2, "got {ttl}, expected no record of the player");
    Ok(())
}
