//! Offering matches to the players in line.

use std::time::Duration;

use anyhow::{Context, bail, ensure};
use identity::PlayerId;
use proptest::prelude::*;
use proto::shuftle::table::v1alpha1::{self as wire, config::Game};
use shuftlib::tressette;
use test_utils::{
    block_on, empty_test_store, empty_test_stores, is_waiting, set_time_to_answer, test_store,
};
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};
use uuid::Uuid;
use valkey::{AnswerError, EnqueueError, PlayerFollower, Standing, Store};

/// How many players a match takes.
const MATCH_PLAYERS: usize = 4;

/// How many players come and go: enough to fill a match in either of two lines.
const CROWD: usize = 10;

/// Two different sets of rules.
fn two_rules() -> [wire::Config; 2] {
    let tressette = Game::Tressette(tressette::Config::default().into());
    [
        wire::Config::default(),
        wire::Config {
            game: Some(tressette),
            time_control: None,
        },
    ]
}

/// What one player does: joins the line of one of the two rules, or leaves.
fn moves() -> impl Strategy<Value = Vec<(usize, Option<usize>)>> {
    let choice = prop_oneof![4 => (0..2_usize).prop_map(Some), 1 => Just(None)];
    prop::collection::vec((0..CROWD, choice), 0..=4 * CROWD)
}

/// Only stops a test hanging on something that never happens.
const HANG_GUARD: Duration = Duration::from_mins(1);

/// How often the connection is looked at while waiting for it to block.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Puts a new connected player in line for `config`. The player stays connected while the
/// returned follower lives.
async fn join(store: &Store, config: &wire::Config) -> anyhow::Result<(PlayerId, PlayerFollower)> {
    let player: PlayerId = Uuid::new_v4().to_string().parse()?;
    let follower = store
        .player_follower(player, Duration::from_secs(10))
        .await?;
    store.enqueue(player, config).await?;
    Ok((player, follower))
}

/// The players of every match offered until no more can be, stopping after `most` offers.
async fn offers(
    store: &Store,
    config: &wire::Config,
    most: usize,
) -> anyhow::Result<Vec<Vec<PlayerId>>> {
    let mut offers = Vec::new();
    while offers.len() <= most {
        let Some(offer) = store.offer_match(config).await? else {
            break;
        };
        offers.push(offer.players);
    }
    Ok(offers)
}

proptest! {
    #[test]
    fn players_are_offered_matches_in_the_order_they_joined(count in 0..=3 * MATCH_PLAYERS) {
        block_on(async {
            let store = empty_test_store().await?;
            let config = wire::Config::default();
            let mut players = Vec::new();
            let mut followers = Vec::new();
            for _ in 0..count {
                let (player, follower) = join(&store, &config).await?;
                players.push(player);
                followers.push(follower);
            }

            let offered = offers(&store, &config, count).await?;

            let (full, left_over) = players.as_chunks::<MATCH_PLAYERS>();
            ensure!(offered == full, "got {offered:?}, expected {full:?}");

            // Those left over are still in line, ahead of any newcomer.
            let mut waiting = left_over.to_vec();
            if !waiting.is_empty() {
                while waiting.len() < MATCH_PLAYERS {
                    let (player, follower) = join(&store, &config).await?;
                    waiting.push(player);
                    followers.push(follower);
                }
                let offered = offers(&store, &config, 1).await?;
                ensure!(
                    offered == [waiting.clone()],
                    "got {offered:?}, expected {waiting:?}"
                );
            }
            Ok(())
        })?;
    }

    #[test]
    fn matches_follow_each_players_current_place(moves in moves()) {
        block_on(async {
            let store = empty_test_store().await?;
            let rules = two_rules();
            let mut players = Vec::new();
            let mut followers = Vec::new();
            for _ in 0..CROWD {
                let player: PlayerId = Uuid::new_v4().to_string().parse()?;
                followers.push(store.player_follower(player, Duration::from_secs(10)).await?);
                players.push(player);
            }

            // Who should be in each line, first come first.
            let mut lines: [Vec<PlayerId>; 2] = Default::default();
            for (who, choice) in moves {
                let player = *players.get(who).context("a player of the crowd")?;
                let Some(chosen) = choice else {
                    store.leave_queue(player).await?;
                    lines.iter_mut().for_each(|line| line.retain(|&other| other != player));
                    continue;
                };
                let config = rules.get(chosen).context("one of the two rules")?;
                let current = lines.iter().position(|line| line.contains(&player));
                match store.enqueue(player, config).await {
                    Ok(()) if current.is_none() => {
                        lines.get_mut(chosen).context("one of the two lines")?.push(player);
                    }
                    Ok(()) if current == Some(chosen) => {}
                    Err(EnqueueError::QueuedElsewhere) if current.is_some() => {}
                    other => bail!("got {other:?} joining {chosen} while in {current:?}"),
                }
            }

            for (config, line) in rules.iter().zip(&lines) {
                let offered = offers(&store, config, CROWD).await?;
                let (full, _) = line.as_chunks::<MATCH_PLAYERS>();
                ensure!(offered == full, "got {offered:?}, expected {full:?}");
            }
            Ok(())
        })?;
    }
}

proptest! {
    #[test]
    fn steps_running_at_once_offer_each_player_one_match(
        leaves in prop::collection::vec(prop::bool::weighted(0.2), 0..=4 * MATCH_PLAYERS),
        servers in 2..=4_usize,
    ) {
        block_on(async {
            let stores = empty_test_stores(servers).await?;
            let store = stores.first().context("at least one server")?;
            let config = wire::Config::default();
            let mut staying = Vec::new();
            let mut followers = Vec::new();
            for &leaves in &leaves {
                let (player, follower) = join(store, &config).await?;
                followers.push(follower);
                if leaves {
                    store.leave_queue(player).await?;
                } else {
                    staying.push(player);
                }
            }

            let most = leaves.len();
            let mut steps = JoinSet::new();
            for store in stores.clone() {
                let config = config.clone();
                steps.spawn(async move { offers(&store, &config, most).await });
            }
            let mut offered = Vec::new();
            while let Some(made) = steps.join_next().await {
                offered.extend(made??);
            }

            // The offers are made in no particular order: put them back in the line's.
            offered.sort_by_key(|offer| {
                offer
                    .first()
                    .and_then(|first| staying.iter().position(|player| player == first))
            });
            let (full, _) = staying.as_chunks::<MATCH_PLAYERS>();
            ensure!(offered == full, "got {offered:?}, expected {full:?}");
            Ok(())
        })?;
    }
}

#[tokio::test]
async fn an_offered_player_joining_again_is_not_back_in_line() -> anyhow::Result<()> {
    let store = test_store().await?;
    let config = wire::Config::default();
    let mut players = Vec::new();
    let mut followers = Vec::new();
    for _ in 0..MATCH_PLAYERS {
        let (player, follower) = join(&store, &config).await?;
        players.push(player);
        followers.push(follower);
    }
    store
        .offer_match(&config)
        .await?
        .context("no match was offered")?;

    for &player in &players {
        store.enqueue(player, &config).await?;
    }

    let offered = store.offer_match(&config).await?;
    ensure!(offered.is_none(), "got {offered:?}, expected no offer");
    Ok(())
}

#[tokio::test]
async fn a_line_follower_waits_until_a_player_joins() -> anyhow::Result<()> {
    let store = test_store().await?;
    let mut lines = store.line_follower(Duration::from_secs(10)).await?;
    let waiting = tokio::spawn(async move { lines.wait().await });
    timeout(HANG_GUARD, async {
        while !is_waiting("follow:lines").await? {
            ensure!(!waiting.is_finished(), "the follower did not wait");
            sleep(POLL_INTERVAL).await;
        }
        Ok(())
    })
    .await??;

    let _player = join(&store, &wire::Config::default()).await?;

    timeout(HANG_GUARD, waiting).await???;
    Ok(())
}

#[tokio::test]
async fn a_decline_frees_the_others_in_their_own_line() -> anyhow::Result<()> {
    let store = test_store().await?;
    let [config, other] = two_rules();
    let mut players = Vec::new();
    let mut followers = Vec::new();
    for rules in [&config, &other] {
        for _ in 0..MATCH_PLAYERS {
            let (player, follower) = join(&store, rules).await?;
            players.push(player);
            followers.push(follower);
        }
        store
            .offer_match(rules)
            .await?
            .context("no match was offered")?;
    }
    let (newcomer, _follower) = join(&store, &config).await?;
    let decliner = *players.first().context("a first player")?;
    let follower = followers.first_mut().context("a first follower")?;
    let Standing::Current {
        offer: Some(offer), ..
    } = follower.standing().await?
    else {
        bail!("the first player should have been offered a match");
    };

    store.decline_offer(decliner, &offer.id).await?;

    let offered = store.offer_match(&config).await?.map(|offer| offer.players);
    let mut expected: Vec<PlayerId> = players
        .get(1..MATCH_PLAYERS)
        .context("the three others")?
        .to_vec();
    expected.push(newcomer);
    ensure!(
        offered.as_ref() == Some(&expected),
        "got {offered:?}, expected {expected:?}"
    );
    Ok(())
}

/// A match offered to four players new to the line for `config`, and its id.
async fn offered(
    store: &Store,
    config: &wire::Config,
) -> anyhow::Result<(Vec<(PlayerId, PlayerFollower)>, String)> {
    let mut players = Vec::new();
    for _ in 0..MATCH_PLAYERS {
        players.push(join(store, config).await?);
    }
    store
        .offer_match(config)
        .await?
        .context("no match was offered")?;
    let (_, follower) = players.first_mut().context("a first player")?;
    let Standing::Current {
        offer: Some(offer), ..
    } = follower.standing().await?
    else {
        bail!("the first player should have been offered a match");
    };
    Ok((players, offer.id))
}

/// Whether each player is queued, and whether it is offered a match.
async fn standings(
    players: &mut [(PlayerId, PlayerFollower)],
) -> anyhow::Result<Vec<(bool, bool)>> {
    let mut standings = Vec::new();
    for (_, follower) in players {
        let Standing::Current { queued, offer } = follower.standing().await? else {
            bail!("no newer follower took over");
        };
        standings.push((queued.is_some(), offer.is_some()));
    }
    Ok(standings)
}

#[tokio::test]
async fn an_unanswered_offer_keeps_only_those_who_accepted_in_line() -> anyhow::Result<()> {
    let store = test_store().await?;
    let config = wire::Config::default();
    let (mut players, offer) = offered(&store, &config).await?;
    let accepter = players.first().context("a first player")?.0;
    store.accept_offer(accepter, &offer).await?;
    set_time_to_answer(&offer, Duration::ZERO).await?;

    store.close_overdue_offers().await?;

    let standings = standings(&mut players).await?;
    ensure!(
        standings
            == [
                (true, false),
                (false, false),
                (false, false),
                (false, false)
            ],
        "got {standings:?}, expected only the first player queued, and no offer"
    );
    let mut expected = vec![accepter];
    let mut newcomers = Vec::new();
    while expected.len() < MATCH_PLAYERS {
        let (newcomer, follower) = join(&store, &config).await?;
        expected.push(newcomer);
        newcomers.push(follower);
    }
    let next = store.offer_match(&config).await?.map(|offer| offer.players);
    ensure!(
        next.as_ref() == Some(&expected),
        "got {next:?}, expected {expected:?}"
    );
    Ok(())
}

#[tokio::test]
async fn an_offer_stays_open_until_its_time_to_answer_ends() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (mut players, _) = offered(&store, &wire::Config::default()).await?;

    store.close_overdue_offers().await?;

    let standings = standings(&mut players).await?;
    ensure!(
        standings == [(true, true); MATCH_PLAYERS],
        "got {standings:?}, expected all four still offered the match"
    );
    Ok(())
}

#[tokio::test]
async fn a_declined_offer_does_not_time_out() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (mut players, offer) = offered(&store, &wire::Config::default()).await?;
    let decliner = players.first().context("a first player")?.0;
    store.decline_offer(decliner, &offer).await?;
    set_time_to_answer(&offer, Duration::ZERO).await?;

    store.close_overdue_offers().await?;

    let standings = standings(&mut players).await?;
    ensure!(
        standings == [(false, false), (true, false), (true, false), (true, false)],
        "got {standings:?}, expected the three others still queued"
    );
    Ok(())
}

#[tokio::test]
async fn an_offer_accepted_by_all_does_not_time_out() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (mut players, offer) = offered(&store, &wire::Config::default()).await?;
    for &(player, _) in &players {
        store.accept_offer(player, &offer).await?;
    }
    set_time_to_answer(&offer, Duration::ZERO).await?;

    store.close_overdue_offers().await?;

    let standings = standings(&mut players).await?;
    ensure!(
        standings == [(true, true); MATCH_PLAYERS],
        "got {standings:?}, expected all four still in their match"
    );
    Ok(())
}

#[tokio::test]
async fn an_acceptance_after_the_time_to_answer_is_refused() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (players, offer) = offered(&store, &wire::Config::default()).await?;
    let late = players.first().context("a first player")?.0;
    set_time_to_answer(&offer, Duration::ZERO).await?;

    let answer = store.accept_offer(late, &offer).await;

    ensure!(
        matches!(answer, Err(AnswerError::Closed)),
        "got {answer:?}, expected the offer closed"
    );
    Ok(())
}

#[tokio::test]
async fn a_late_decline_times_out_everyone_who_has_not_answered() -> anyhow::Result<()> {
    let store = test_store().await?;
    let (mut players, offer) = offered(&store, &wire::Config::default()).await?;
    let late = players.first().context("a first player")?.0;
    set_time_to_answer(&offer, Duration::ZERO).await?;

    let answer = store.decline_offer(late, &offer).await;

    ensure!(
        matches!(answer, Err(AnswerError::Closed)),
        "got {answer:?}, expected the offer closed"
    );
    let standings = standings(&mut players).await?;
    ensure!(
        standings == [(false, false); MATCH_PLAYERS],
        "got {standings:?}, expected none of the four still queued"
    );
    Ok(())
}

#[tokio::test]
async fn closing_overdue_offers_tells_how_long_until_the_next_one_can_be() -> anyhow::Result<()> {
    let store = test_store().await?;
    let without_offers = store.close_overdue_offers().await?;
    let (_players, offer) = offered(&store, &wire::Config::default()).await?;
    let left = Duration::from_secs(5);
    set_time_to_answer(&offer, left).await?;

    let with_an_offer = store.close_overdue_offers().await?;

    ensure!(
        without_offers == Duration::from_secs(20),
        "got {without_offers:?}, expected the whole time to answer"
    );
    ensure!(
        with_an_offer > Duration::ZERO && with_an_offer <= left,
        "got {with_an_offer:?}, expected at most {left:?}"
    );
    Ok(())
}
