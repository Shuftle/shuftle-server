//! Gameflow: players follow what they are doing.

use std::{net::SocketAddr, time::Duration};

use anyhow::{Context, ensure};
use identity::PlayerId;
use proto::shuftle::gameflow::v1alpha1::{
    Gameflow, Idle, InGame, MatchProposed, Queued, WatchGameflowRequest, WatchGameflowResponse,
    gameflow::Phase, gameflow_service_client::GameflowServiceClient, watch_gameflow_response::Kind,
};
use proto::shuftle::matchmaking::v1alpha1::{
    EnqueueRequest, LeaveQueueRequest, matchmaking_service_client::MatchmakingServiceClient,
};
use proto::shuftle::{
    table::v1alpha1::{
        self as table_wire, ActRequest, TableId, config, seat,
        table_service_client::TableServiceClient,
    },
    tressette::v1alpha1 as tressette_wire,
};
use shuftlib::{
    engine::Observation,
    rand::{SeedableRng, rngs::StdRng},
    testing::{config_strategy, seat_strategy},
    tressette::{
        Config, Seat, Tressette,
        signal::{Signal, Signals},
    },
};
use tables::{Move, NewTable, StepNo, Table};
use test_utils::{
    Claims, TestKey, check_against_server, connections_named, dealt_table, set_table_ttl,
    spawn_server, spawn_server_until, test_store, unshuffled_deal,
};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use tonic::{Code, Request, Status, Streaming, metadata::MetadataValue};
use uuid::Uuid;
use valkey::AnyTable;

/// How long a watcher waits for a message before the test counts it as missing.
const MESSAGE_WAIT: Duration = Duration::from_secs(5);

/// How long a watcher is given to receive a message that should not come.
const QUIET_WAIT: Duration = Duration::from_secs(1);

/// How long the server is given to close the connection of a watcher who left.
const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// How often the connections are counted while waiting for one to close.
const POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Watches the gameflow of `player` on the server at `address`.
async fn watch(
    address: SocketAddr,
    player: &str,
) -> anyhow::Result<Streaming<WatchGameflowResponse>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = GameflowServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(WatchGameflowRequest {});
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.watch_gameflow(request).await?.into_inner())
}

/// The message reporting that the player is in `phase`.
fn gameflow(phase: Phase) -> WatchGameflowResponse {
    WatchGameflowResponse {
        kind: Some(Kind::Gameflow(Gameflow { phase: Some(phase) })),
    }
}

#[tokio::test]
async fn a_player_with_no_game_is_idle() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let mut watcher = watch(address, &Uuid::new_v4().to_string()).await?;

    let first = timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no message")??;

    let expected = gameflow(Phase::Idle(Idle {
        queue_lockout: None,
    }));
    ensure!(
        first.as_ref() == Some(&expected),
        "got {first:?}, expected {expected:?}"
    );
    Ok(())
}

/// Stores a table just after the unshuffled deal, played with `config`, with `player` in `seat`
/// and other players elsewhere, and returns its id.
async fn table_seating(player: PlayerId, seat: Seat, config: Config) -> anyhow::Result<TableId> {
    let players = Seat::ALL
        .into_iter()
        .map(|held| {
            let holder = if held == seat {
                player
            } else {
                Uuid::new_v4().to_string().parse()?
            };
            Ok((held, holder))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let table = NewTable::<Tressette>::new(config, players)?;
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(Table::start(
            table,
            unshuffled_deal()?,
        )?))
        .await?;
    Ok(TableId {
        value: id.to_string(),
    })
}

#[test]
fn a_seated_player_is_in_game() -> anyhow::Result<()> {
    check_against_server(
        file!(),
        &(seat_strategy(), config_strategy()),
        |address, (seat, config)| async move {
            let player = Uuid::new_v4().to_string();
            let table_id = table_seating(player.parse()?, seat, config).await?;
            let mut watcher = watch(address, &player).await?;

            let first = timeout(MESSAGE_WAIT, watcher.message())
                .await
                .context("no message")??;

            let expected = gameflow(Phase::InGame(InGame {
                table_id: Some(table_id),
                seat: Some(table_wire::Seat {
                    game: Some(seat::Game::Tressette(
                        tressette_wire::Seat::from(seat).into(),
                    )),
                }),
                config: Some(table_wire::Config {
                    game: Some(config::Game::Tressette(config.into())),
                    time_control: None,
                }),
                time_until_free_leave: None,
            }));
            ensure!(
                first.as_ref() == Some(&expected),
                "got {first:?}, expected {expected:?}"
            );
            Ok(())
        },
    )
}

#[tokio::test]
async fn a_watching_player_hears_about_being_seated() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let mut watcher = watch(address, &player).await?;
    timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no first message")??;

    let table_id = table_seating(player.parse()?, Seat::North, Config::default()).await?;

    let next = timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no message after being seated")??;
    ensure!(
        matches!(
            &next,
            Some(WatchGameflowResponse {
                kind: Some(Kind::Gameflow(Gameflow {
                    phase: Some(Phase::InGame(in_game)),
                })),
            }) if in_game.table_id.as_ref() == Some(&table_id)
        ),
        "got {next:?}, expected to be in game at {table_id:?}"
    );
    Ok(())
}

/// A move the seat to act at `table` may make.
fn next_move(table: &Table<Tressette>) -> anyhow::Result<Move<Tressette>> {
    let (player, action) = table
        .seats()
        .iter()
        .find_map(|&(seat, player)| {
            let action = *table.observe(seat).legal_actions().first()?;
            Some((player, action))
        })
        .context("a seat acts while the game is on")?;
    Ok(Move {
        player,
        step_no: StepNo(u64::try_from(table.log().len())?),
        action,
    })
}

/// A table one move before the end of its game, and that move.
fn table_before_the_last_move() -> anyhow::Result<(Table<Tressette>, Move<Tressette>)> {
    let mut table = dealt_table()?;
    let mut rng = StdRng::seed_from_u64(0);
    loop {
        let next = next_move(&table)?;
        let steps = table.log().len();
        table.act(
            Move {
                player: next.player,
                step_no: next.step_no,
                action: next.action,
            },
            &mut rng,
        )?;
        if table.is_over() {
            let seated = NewTable::new(*table.config(), table.seats().to_vec())?;
            let before = Table::replay(seated, table.log()[..steps].to_vec())?;
            return Ok((before, next));
        }
    }
}

/// Makes `last` at `table_id` on the server at `address`, as its player.
async fn make(address: SocketAddr, table_id: TableId, last: Move<Tressette>) -> anyhow::Result<()> {
    let player = last.player.to_string();
    let token = TestKey::published()?.sign(&Claims::valid(&player)?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(ActRequest {
        table_id: Some(table_id),
        step_no: last.step_no.0,
        action: Some(table_wire::Action {
            game: Some(table_wire::action::Game::Tressette(
                tressette_wire::Action::from(last.action),
            )),
        }),
    });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    client.act(request).await?;
    Ok(())
}

#[tokio::test]
async fn a_watching_player_hears_that_the_game_ended() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let (table, last) = table_before_the_last_move()?;
    let player = last.player.to_string();
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(table))
        .await?;
    let table_id = TableId {
        value: id.to_string(),
    };
    let mut watcher = watch(address, &player).await?;
    timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no first message")??;

    make(address, table_id, last).await?;

    let next = timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no message after the game ended")??;
    let expected = gameflow(Phase::Idle(Idle {
        queue_lockout: None,
    }));
    ensure!(
        next.as_ref() == Some(&expected),
        "got {next:?}, expected {expected:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_move_that_does_not_end_the_game_sends_nothing() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let table = dealt_table()?;
    let first_move = next_move(&table)?;
    let player = first_move.player.to_string();
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(table))
        .await?;
    let mut watcher = watch(address, &player).await?;
    timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no first message")??;

    let table_id = TableId {
        value: id.to_string(),
    };
    make(address, table_id, first_move).await?;

    let next = timeout(QUIET_WAIT, watcher.message()).await;
    ensure!(next.is_err(), "got {next:?}, expected no message");
    Ok(())
}

#[tokio::test]
async fn a_player_whose_table_expired_is_idle() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let table_id = table_seating(player.parse()?, Seat::North, Config::default()).await?;
    // Expiring at once deletes the table and leaves the player's record.
    set_table_ttl(&table_id.value, 0).await?;
    let mut watcher = watch(address, &player).await?;

    let first = timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no message")??;

    let expected = gameflow(Phase::Idle(Idle {
        queue_lockout: None,
    }));
    ensure!(
        first.as_ref() == Some(&expected),
        "got {first:?}, expected {expected:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_watcher_who_leaves_frees_its_connection() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let name = format!("follow:{player}");
    let mut watcher = watch(address, &player).await?;
    timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no first message")??;
    let following = connections_named(&name).await?;
    ensure!(
        following == 1,
        "{following} connections follow the player, expected 1"
    );

    drop(watcher);
    let deadline = Instant::now() + CLOSE_WAIT;
    let mut left = following;
    while left > 0 && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
        left = connections_named(&name).await?;
    }

    ensure!(left == 0, "{left} connections still follow the player");
    Ok(())
}

#[tokio::test]
async fn a_watch_ends_as_unavailable_when_the_server_shuts_down() -> anyhow::Result<()> {
    let (shut_down, shutdown) = oneshot::channel::<()>();
    let address = spawn_server_until(async {
        // A dropped sender shuts the server down too.
        shutdown.await.ok();
    })
    .await?;
    let mut watcher = watch(address, &Uuid::new_v4().to_string()).await?;
    timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no first message")??;

    shut_down
        .send(())
        .ok()
        .context("the server stopped on its own")?;

    let next = timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("the watch stayed open")?;
    ensure!(
        next.as_ref()
            .is_err_and(|status| status.code() == Code::Unavailable),
        "got {next:?}, expected UNAVAILABLE"
    );
    Ok(())
}

/// The rules queued for.
fn rules(config: Config) -> table_wire::Config {
    table_wire::Config {
        game: Some(config::Game::Tressette(config.into())),
        time_control: None,
    }
}

/// Queues `player` for `config` on the server at `address`.
async fn enqueue(
    address: SocketAddr,
    player: &str,
    config: table_wire::Config,
) -> anyhow::Result<Result<(), Status>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = MatchmakingServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(EnqueueRequest {
        config: Some(config),
    });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.enqueue(request).await.map(|_| ()))
}

/// The next message of `watcher`.
async fn next_message(
    watcher: &mut Streaming<WatchGameflowResponse>,
) -> anyhow::Result<Option<WatchGameflowResponse>> {
    Ok(timeout(MESSAGE_WAIT, watcher.message())
        .await
        .context("no message")??)
}

#[tokio::test]
async fn a_player_who_joins_a_queue_is_queued() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let config = rules(Config::default());
    let mut watcher = watch(address, &player).await?;
    next_message(&mut watcher).await?;

    enqueue(address, &player, config.clone()).await??;

    let next = next_message(&mut watcher).await?;
    let expected = gameflow(Phase::Queued(Queued {
        config: Some(config),
    }));
    ensure!(
        next.as_ref() == Some(&expected),
        "got {next:?}, expected {expected:?}"
    );
    Ok(())
}

/// Takes `player` out of the queue on the server at `address`.
async fn leave_queue(address: SocketAddr, player: &str) -> anyhow::Result<Result<(), Status>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = MatchmakingServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(LeaveQueueRequest {});
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.leave_queue(request).await.map(|_| ()))
}

/// Rules other than the default ones.
fn other_rules() -> Config {
    Config {
        signals: Signals::only([Signal::Busso]),
        ..Config::default()
    }
}

/// A watch of `player`, past its first message.
async fn open_watch(
    address: SocketAddr,
    player: &str,
) -> anyhow::Result<Streaming<WatchGameflowResponse>> {
    let mut watcher = watch(address, player).await?;
    next_message(&mut watcher).await?;
    Ok(watcher)
}

/// The phase of a player queued for `config`.
fn queued(config: table_wire::Config) -> Option<WatchGameflowResponse> {
    Some(gameflow(Phase::Queued(Queued {
        config: Some(config),
    })))
}

/// The phase of a player neither queued nor at a table.
fn idle() -> Option<WatchGameflowResponse> {
    Some(gameflow(Phase::Idle(Idle {
        queue_lockout: None,
    })))
}

/// Fails unless `result` is a refusal with `code`.
fn ensure_code(result: &Result<(), Status>, code: Code) -> anyhow::Result<()> {
    ensure!(
        result.as_ref().is_err_and(|status| status.code() == code),
        "got {result:?}, expected {code:?}"
    );
    Ok(())
}

#[tokio::test]
async fn joining_without_a_watch_is_refused() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();

    let result = enqueue(address, &player, rules(Config::default())).await?;

    ensure_code(&result, Code::FailedPrecondition)
}

#[tokio::test]
async fn joining_from_a_game_is_refused() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    table_seating(player.parse()?, Seat::North, Config::default()).await?;
    let _watcher = open_watch(address, &player).await?;

    let result = enqueue(address, &player, rules(Config::default())).await?;

    ensure_code(&result, Code::FailedPrecondition)
}

#[tokio::test]
async fn joining_a_second_queue_is_refused() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let _watcher = open_watch(address, &player).await?;
    enqueue(address, &player, rules(Config::default())).await??;

    let again = enqueue(address, &player, rules(Config::default())).await?;
    let other = enqueue(address, &player, rules(other_rules())).await?;

    ensure!(again.is_ok(), "joining the same queue again gave {again:?}");
    ensure_code(&other, Code::FailedPrecondition)
}

#[tokio::test]
async fn joining_without_usable_rules_is_refused() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let _watcher = open_watch(address, &player).await?;
    let no_game = table_wire::Config {
        game: None,
        time_control: None,
    };
    let timed = table_wire::Config {
        time_control: Some(table_wire::TimeControl::default()),
        ..rules(Config::default())
    };

    for config in [no_game, timed] {
        let result = enqueue(address, &player, config).await?;
        ensure_code(&result, Code::InvalidArgument)?;
    }
    Ok(())
}

#[tokio::test]
async fn a_player_who_leaves_the_queue_is_idle() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let mut watcher = open_watch(address, &player).await?;
    enqueue(address, &player, rules(Config::default())).await??;
    next_message(&mut watcher).await?;

    leave_queue(address, &player).await??;

    let next = next_message(&mut watcher).await?;
    ensure!(next == idle(), "got {next:?}, expected idle");
    Ok(())
}

#[tokio::test]
async fn closing_the_watch_leaves_the_queue() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let name = format!("follow:{player}");
    let mut watcher = open_watch(address, &player).await?;
    enqueue(address, &player, rules(Config::default())).await??;
    next_message(&mut watcher).await?;

    drop(watcher);
    let deadline = Instant::now() + CLOSE_WAIT;
    while connections_named(&name).await? > 0 && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
    }
    // The queue is left before the connection closes, so the next watch sees it.
    let mut watcher = watch(address, &player).await?;

    let first = next_message(&mut watcher).await?;
    ensure!(first == idle(), "got {first:?}, expected idle");
    Ok(())
}

#[tokio::test]
async fn a_newer_watch_ends_the_older_and_keeps_the_place() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let config = rules(Config::default());
    let mut older = open_watch(address, &player).await?;
    enqueue(address, &player, config.clone()).await??;
    next_message(&mut older).await?;

    let mut newer = watch(address, &player).await?;

    let first = next_message(&mut newer).await?;
    ensure!(first == queued(config), "got {first:?}, expected queued");
    let ended = timeout(MESSAGE_WAIT, older.message())
        .await
        .context("the older watch stayed open")?;
    ensure!(
        ended
            .as_ref()
            .is_err_and(|status| status.code() == Code::Aborted),
        "got {ended:?}, expected ABORTED"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_shutting_down_keeps_the_place_in_the_queue() -> anyhow::Result<()> {
    let (shut_down, shutdown) = oneshot::channel::<()>();
    let stopping = spawn_server_until(async {
        // A dropped sender shuts the server down too.
        shutdown.await.ok();
    })
    .await?;
    let running = spawn_server().await?;
    let player = Uuid::new_v4().to_string();
    let name = format!("follow:{player}");
    let config = rules(Config::default());
    let mut watcher = open_watch(stopping, &player).await?;
    enqueue(stopping, &player, config.clone()).await??;
    next_message(&mut watcher).await?;

    shut_down
        .send(())
        .ok()
        .context("the server stopped on its own")?;
    let deadline = Instant::now() + CLOSE_WAIT;
    while connections_named(&name).await? > 0 && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
    }
    let mut watcher = watch(running, &player).await?;

    let first = next_message(&mut watcher).await?;
    ensure!(first == queued(config), "got {first:?}, expected queued");
    Ok(())
}

/// Only stops a test hanging on a message that never comes.
const HANG_GUARD: Duration = Duration::from_mins(1);

/// The next match offered to `watcher`, a player queued for `config`.
async fn next_proposal(
    watcher: &mut Streaming<WatchGameflowResponse>,
    config: &table_wire::Config,
) -> anyhow::Result<MatchProposed> {
    // The offer may arrive before the watch has reported the player as queued.
    let mut next = timeout(HANG_GUARD, watcher.message()).await??;
    if next == queued(config.clone()) {
        next = timeout(HANG_GUARD, watcher.message()).await??;
    }
    let Some(Kind::Gameflow(Gameflow {
        phase: Some(Phase::MatchProposed(proposal)),
    })) = next.and_then(|message| message.kind)
    else {
        anyhow::bail!("expected a proposed match");
    };
    Ok(proposal)
}

#[tokio::test]
async fn four_queued_players_are_offered_a_match() -> anyhow::Result<()> {
    // Two players per server, so that whichever server makes the offer, the other hears of it.
    let servers = [spawn_server().await?, spawn_server().await?];
    let config = rules(Config::default());
    let players: [(SocketAddr, String); 4] = std::array::from_fn(|index| {
        let [first, second] = servers;
        let server = if index % 2 == 0 { first } else { second };
        (server, Uuid::new_v4().to_string())
    });
    let mut watchers = Vec::new();
    for (server, player) in &players {
        watchers.push(open_watch(*server, player).await?);
    }

    for (server, player) in &players {
        enqueue(*server, player, config.clone()).await??;
    }

    let mut proposals = Vec::new();
    for watcher in &mut watchers {
        let proposal = next_proposal(watcher, &config).await?;
        ensure!(
            proposal.accepted == 0 && proposal.needed == 4,
            "got {proposal:?}, expected 0 accepted of 4"
        );
        proposals.push(proposal.proposal_id);
    }
    ensure!(
        proposals
            .iter()
            .all(|id| id.is_some() && Some(id) == proposals.first()),
        "got {proposals:?}, expected one proposal for all four"
    );
    Ok(())
}

#[tokio::test]
async fn a_reconnecting_player_sees_its_own_match() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 8] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposals = Vec::new();
    for watcher in &mut watchers {
        proposals.push(next_proposal(watcher, &config).await?.proposal_id);
    }

    // Both matches are offered by now: the first player's is the older one.
    let first_player = players.first().context("eight players")?;
    let mut watcher = watch(address, first_player).await?;
    let again = next_proposal(&mut watcher, &config).await?.proposal_id;

    ensure!(
        proposals.first() == Some(&again) && proposals.last() != Some(&again),
        "got {again:?} of {proposals:?}, expected the first of two matches"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_starting_up_offers_the_matches_already_waiting() -> anyhow::Result<()> {
    // The players line up with no server running to hear of it.
    let store = test_store().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut followers = Vec::new();
    for player in &players {
        let id: PlayerId = player.parse()?;
        followers.push(store.player_follower(id, Duration::from_secs(10)).await?);
        store.enqueue(id, &config).await?;
    }

    let address = spawn_server().await?;

    for player in &players {
        let mut watcher = watch(address, player).await?;
        next_proposal(&mut watcher, &config).await?;
    }
    Ok(())
}
