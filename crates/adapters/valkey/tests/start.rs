//! Starting the games of accepted matches.

use std::time::Duration;

use anyhow::{Context, ensure};
use identity::PlayerId;
use proto::shuftle::table::v1alpha1::{self as wire, config::Game};
use shuftlib::{
    rand::{SeedableRng, rngs::StdRng},
    tressette,
};
use tables::{Table, TableId};
use test_utils::{block_table_steps, expire_offer, is_waiting, test_store};
use tokio::time::{sleep, timeout};
use uuid::Uuid;
use valkey::{AnyNewTable, AnyTable, PlayerFollower, ReadyFollower, ReadyMatch, Standing, Store};

/// How long a follower's read blocks.
const BLOCK: Duration = Duration::from_secs(10);

/// Only stops a test hanging on something that never happens.
const HANG_GUARD: Duration = Duration::from_mins(1);

/// How often the connection is looked at while waiting for it to block.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// The players of a match everyone has accepted, and their followers, in the same order.
async fn accepted_match(
    store: &Store,
) -> anyhow::Result<(Vec<PlayerId>, Vec<PlayerFollower>, String)> {
    let config = wire::Config {
        game: Some(Game::Tressette(tressette::Config::default().into())),
        time_control: None,
    };
    let mut players = Vec::new();
    let mut followers = Vec::new();
    for _ in 0..4 {
        let player: PlayerId = Uuid::new_v4().to_string().parse()?;
        followers.push(store.player_follower(player, BLOCK).await?);
        store.enqueue(player, &config).await?;
        players.push(player);
    }
    store.offer_match(&config).await?.context("no match")?;
    let first = followers.first_mut().context("four players")?;
    let Standing::Current {
        offer: Some(offer), ..
    } = first.standing().await?
    else {
        anyhow::bail!("expected an offer");
    };
    for &player in &players {
        store.accept_offer(player, &offer.id).await?;
    }
    Ok((players, followers, offer.id))
}

/// The one match waiting to start.
async fn one_match(ready: &mut ReadyFollower) -> anyhow::Result<ReadyMatch> {
    let mut matches = ready.matches().await?;
    ensure!(matches.len() == 1, "got {} matches, not one", matches.len());
    matches.pop().context("one match")
}

/// The game of `accepted`, dealt from `seed`.
fn dealt(accepted: ReadyMatch, seed: u64) -> anyhow::Result<(TableId, AnyTable)> {
    let AnyNewTable::Tressette(table) = accepted.table;
    let table = Table::deal(table, &mut StdRng::seed_from_u64(seed))?;
    Ok((accepted.id, AnyTable::Tressette(table)))
}

#[tokio::test]
async fn a_started_match_is_seen_as_a_game_right_away() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (_, mut followers, _) = accepted_match(&store).await?;
    let mut ready = store.ready_follower(BLOCK).await?;
    let (id, table) = dealt(one_match(&mut ready).await?, 0)?;

    store.start_match(id, &table).await?;

    // Looked at without waiting: the follower may have been woken for something else.
    let follower = followers.first_mut().context("four players")?;
    let standing = follower.standing().await?;
    ensure!(
        matches!(
            standing,
            Standing::Current {
                queued: None,
                offer: None
            }
        ),
        "expected neither queued nor offered a match"
    );
    let seated = follower.table();
    ensure!(seated == Some(id), "got {seated:?}, expected {id}");
    Ok(())
}

#[tokio::test]
async fn a_match_started_twice_keeps_its_first_game() -> anyhow::Result<()> {
    let store = test_store().await?;
    accepted_match(&store).await?;
    // Two servers read the same match before either has started it.
    let mut ready = store.ready_follower(BLOCK).await?;
    let mut other = store.ready_follower(BLOCK).await?;
    let (id, first) = dealt(one_match(&mut ready).await?, 0)?;
    let (_, second) = dealt(one_match(&mut other).await?, 1)?;

    store.start_match(id, &first).await?;
    store.start_match(id, &second).await?;

    let AnyTable::Tressette(stored) = store.load_table(id).await?;
    let AnyTable::Tressette(first) = first;
    ensure!(
        stored.log() == first.log(),
        "expected the first deal to be the one stored"
    );
    Ok(())
}

#[tokio::test]
async fn accepting_again_after_the_start_lists_nothing() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (players, _followers, offer) = accepted_match(&store).await?;
    let mut ready = store.ready_follower(BLOCK).await?;
    let (id, table) = dealt(one_match(&mut ready).await?, 0)?;
    store.start_match(id, &table).await?;

    let player = *players.first().context("four players")?;
    store.accept_offer(player, &offer).await?;

    let listed = ready.matches().await?.len();
    ensure!(listed == 0, "got {listed} matches to start, expected none");
    Ok(())
}

#[tokio::test]
async fn a_match_nobody_started_in_time_is_dropped() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (.., offer) = accepted_match(&store).await?;
    expire_offer(&offer).await?;
    let mut ready = store.ready_follower(BLOCK).await?;

    let listed = ready.matches().await?.len();

    ensure!(listed == 0, "got {listed} matches to start, expected none");
    Ok(())
}

#[tokio::test]
async fn each_waiting_match_starts_with_its_own_players() -> anyhow::Result<()> {
    let store = test_store().await?;
    let mut first = accepted_match(&store).await?;
    let mut second = accepted_match(&store).await?;
    let mut ready = store.ready_follower(BLOCK).await?;

    let matches = ready.matches().await?;
    ensure!(matches.len() == 2, "got {} matches, not two", matches.len());
    for accepted in matches {
        let (id, table) = dealt(accepted, 0)?;
        store.start_match(id, &table).await?;
    }

    let mut tables = Vec::new();
    for followers in [&mut first.1, &mut second.1] {
        let mut seated = Vec::new();
        for follower in followers {
            follower.standing().await?;
            seated.push(follower.table().context("a player has no table")?);
        }
        ensure!(
            seated.iter().all(|table| Some(table) == seated.first()),
            "got {seated:?}, expected one table for a match"
        );
        tables.push(seated.first().copied());
    }
    ensure!(
        tables.first() != tables.last(),
        "got {tables:?}, expected a table for each match"
    );
    Ok(())
}

#[tokio::test]
async fn a_game_that_cannot_be_stored_is_reported() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (.., offer) = accepted_match(&store).await?;
    let mut ready = store.ready_follower(BLOCK).await?;
    let (id, table) = dealt(one_match(&mut ready).await?, 0)?;
    block_table_steps(&offer).await?;

    let started = store.start_match(id, &table).await;

    ensure!(started.is_err(), "expected the start to fail");
    Ok(())
}

#[tokio::test]
async fn a_ready_follower_waits_until_a_match_is_accepted() -> anyhow::Result<()> {
    let store = test_store().await?;
    let mut ready = store.ready_follower(BLOCK).await?;
    let waiting = tokio::spawn(async move { ready.wait().await });
    timeout(HANG_GUARD, async {
        while !is_waiting("follow:ready").await? {
            ensure!(!waiting.is_finished(), "the follower did not wait");
            sleep(POLL_INTERVAL).await;
        }
        Ok(())
    })
    .await??;

    accepted_match(&store).await?;

    timeout(HANG_GUARD, waiting).await???;
    Ok(())
}
