//! Gameflow: players follow what they are doing.

use std::{net::SocketAddr, time::Duration};

use anyhow::{Context, ensure};
use identity::PlayerId;
use proto::shuftle::gameflow::v1alpha1::{
    Gameflow, Idle, InGame, MatchProposed, Queued, WatchGameflowRequest, WatchGameflowResponse,
    gameflow::Phase, gameflow_service_client::GameflowServiceClient, watch_gameflow_response::Kind,
};
use proto::shuftle::matchmaking::v1alpha1::{
    AcceptMatchRequest, DeclineMatchRequest, EnqueueRequest, LeaveQueueRequest, ProposalId,
    matchmaking_service_client::MatchmakingServiceClient,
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
    Claims, TestKey, capture_logs, check_against_server, connections_named, dealt_table,
    garble_offer_rules, set_table_ttl, set_time_to_answer, spawn_server, spawn_server_until,
    test_store, unshuffled_deal,
};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use tonic::{Code, Request, Status, Streaming, metadata::MetadataValue};
use uuid::Uuid;
use valkey::{AnyTable, Standing};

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
async fn an_offered_player_sees_the_time_left_to_answer() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }

    let watcher = watchers.first_mut().context("four players")?;
    let left = next_proposal(watcher, &config).await?.time_to_answer;

    let left = left.map(Duration::try_from).transpose()?;
    ensure!(
        left.is_some_and(|left| left > Duration::from_secs(10) && left <= Duration::from_secs(20)),
        "got {left:?}, expected most of 20 s left"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_starting_up_times_out_the_offers_already_overdue() -> anyhow::Result<()> {
    // The offer is made and runs out with no server running.
    let store = test_store().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut followers = Vec::new();
    for player in &players {
        let id: PlayerId = player.parse()?;
        followers.push(store.player_follower(id, MESSAGE_WAIT).await?);
        store.enqueue(id, &config).await?;
    }
    store
        .offer_match(&config)
        .await?
        .context("no match was offered")?;
    let Standing::Current {
        offer: Some(offer), ..
    } = followers
        .first_mut()
        .context("four players")?
        .standing()
        .await?
    else {
        anyhow::bail!("the first player should have been offered a match");
    };
    set_time_to_answer(&offer.id, Duration::ZERO).await?;

    let address = spawn_server().await?;

    let player = players.first().context("four players")?;
    let mut watcher = watch(address, player).await?;
    timeout(HANG_GUARD, async {
        while next_message(&mut watcher).await? != idle() {}
        anyhow::Ok(())
    })
    .await??;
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

    // Closing a watch would decline the match for the others.
    let mut watchers = Vec::new();
    for player in &players {
        let mut watcher = watch(address, player).await?;
        next_proposal(&mut watcher, &config).await?;
        watchers.push(watcher);
    }
    Ok(())
}

/// Accepts the match `proposal_id` as `player` on the server at `address`.
async fn accept(
    address: SocketAddr,
    player: &str,
    proposal_id: Option<ProposalId>,
) -> anyhow::Result<Result<(), Status>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = MatchmakingServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(AcceptMatchRequest { proposal_id });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.accept_match(request).await.map(|_| ()))
}

#[tokio::test]
async fn every_player_sees_how_many_have_accepted() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal_id = None;
    for watcher in &mut watchers {
        proposal_id = next_proposal(watcher, &config).await?.proposal_id;
    }

    // The fourth player does not answer, so the proposal stays open.
    let [first, second, third, fourth] = &players;
    for (player, accepted) in [(first, 1), (second, 2), (third, 3)] {
        accept(address, player, proposal_id.clone()).await??;

        for watcher in &mut watchers {
            let seen = next_proposal(watcher, &config).await?;
            ensure!(
                seen.proposal_id == proposal_id && seen.accepted == accepted,
                "got {seen:?}, expected {accepted} accepted of {proposal_id:?}"
            );
        }
    }

    accept(address, first, proposal_id.clone()).await??;

    let mut watcher = watch(address, fourth).await?;
    let seen = next_proposal(&mut watcher, &config).await?;
    ensure!(
        seen.accepted == 3,
        "got {seen:?}, expected accepting again to change nothing"
    );
    Ok(())
}

#[tokio::test]
async fn an_acceptance_counts_only_in_its_own_match() -> anyhow::Result<()> {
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

    let first_player = players.first().context("eight players")?;
    let first_proposal = proposals.first().context("eight proposals")?;
    accept(address, first_player, first_proposal.clone()).await??;

    let last_player = players.last().context("eight players")?;
    let mut watcher = watch(address, last_player).await?;
    let seen = next_proposal(&mut watcher, &config).await?;
    ensure!(
        seen.accepted == 0,
        "got {seen:?}, expected no acceptance in the other match"
    );
    Ok(())
}

#[tokio::test]
async fn accepting_a_match_not_offered_to_the_player_is_refused() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal_id = None;
    for watcher in &mut watchers {
        proposal_id = next_proposal(watcher, &config).await?.proposal_id;
    }

    let outsider = Uuid::new_v4().to_string();
    let others = accept(address, &outsider, proposal_id).await?;
    let unknown = Some(ProposalId {
        value: Uuid::new_v4().to_string(),
    });
    let first_player = players.first().context("four players")?;
    let none = accept(address, first_player, unknown).await?;

    ensure_code(&others, Code::FailedPrecondition)?;
    ensure_code(&none, Code::FailedPrecondition)
}

/// Declines the match `proposal_id` as `player` on the server at `address`.
async fn decline(
    address: SocketAddr,
    player: &str,
    proposal_id: Option<ProposalId>,
) -> anyhow::Result<Result<(), Status>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = MatchmakingServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(DeclineMatchRequest { proposal_id });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.decline_match(request).await.map(|_| ()))
}

#[tokio::test]
async fn declining_leaves_the_queue_and_the_others_keep_their_place() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 6] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let [first, second, third, fourth, fifth, sixth] = &players;
    let mut watchers = Vec::new();
    for player in [first, second, third, fourth] {
        watchers.push(open_watch(address, player).await?);
    }
    for player in [first, second, third, fourth] {
        enqueue(address, player, config.clone()).await??;
    }
    let mut declined = None;
    for watcher in &mut watchers {
        declined = next_proposal(watcher, &config).await?.proposal_id;
    }
    // Two more join while the match is proposed.
    for player in [fifth, sixth] {
        watchers.push(open_watch(address, player).await?);
        enqueue(address, player, config.clone()).await??;
    }

    decline(address, first, declined.clone()).await??;

    let mut decliner = watch(address, first).await?;
    let seen = next_message(&mut decliner).await?;
    ensure!(seen == idle(), "got {seen:?}, expected the decliner idle");
    // The three others are matched again, with whoever joined next.
    let mut proposals = Vec::new();
    for watcher in watchers.iter_mut().skip(1).take(4) {
        proposals.push(next_proposal(watcher, &config).await?.proposal_id);
    }
    ensure!(
        proposals
            .iter()
            .all(|id| *id != declined && Some(id) == proposals.first()),
        "got {proposals:?}, expected one new match instead of {declined:?}"
    );
    let mut last = watch(address, sixth).await?;
    let seen = next_message(&mut last).await?;
    ensure!(
        seen == queued(config),
        "got {seen:?}, expected the last to join still queued"
    );
    Ok(())
}

#[tokio::test]
async fn a_declined_match_takes_no_more_answers_but_the_same_decline() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal = None;
    for watcher in &mut watchers {
        proposal = next_proposal(watcher, &config).await?.proposal_id;
    }
    let [first, second, ..] = &players;
    decline(address, first, proposal.clone()).await??;

    let again = decline(address, first, proposal.clone()).await?;
    let after_declining = accept(address, first, proposal.clone()).await?;
    let another_accepting = accept(address, second, proposal.clone()).await?;
    let another_declining = decline(address, second, proposal).await?;

    ensure!(again.is_ok(), "declining again gave {again:?}");
    ensure_code(&after_declining, Code::FailedPrecondition)?;
    ensure_code(&another_accepting, Code::FailedPrecondition)?;
    ensure_code(&another_declining, Code::FailedPrecondition)
}

#[tokio::test]
async fn leaving_the_queue_declines_the_proposed_match() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    for watcher in &mut watchers {
        next_proposal(watcher, &config).await?;
    }
    let [first, second, ..] = &players;

    leave_queue(address, first).await??;

    let mut watcher = watch(address, second).await?;
    let seen = next_message(&mut watcher).await?;
    ensure!(
        seen == queued(config),
        "got {seen:?}, expected the others back in the queue"
    );
    Ok(())
}

#[tokio::test]
async fn closing_the_watch_declines_the_proposed_match() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    for watcher in &mut watchers {
        next_proposal(watcher, &config).await?;
    }
    let [first, second, ..] = &players;
    let name = format!("follow:{first}");

    drop(watchers.remove(0));
    let deadline = Instant::now() + CLOSE_WAIT;
    while connections_named(&name).await? > 0 && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
    }

    // The match is declined before the connection closes, so the next watch sees it.
    let mut watcher = watch(address, second).await?;
    let seen = next_message(&mut watcher).await?;
    ensure!(
        seen == queued(config),
        "got {seen:?}, expected the others back in the queue"
    );
    Ok(())
}

#[tokio::test]
async fn an_accepted_match_cannot_be_declined() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal = None;
    for watcher in &mut watchers {
        proposal = next_proposal(watcher, &config).await?.proposal_id;
    }
    let [first, second, ..] = &players;
    accept(address, first, proposal.clone()).await??;

    let declining = decline(address, first, proposal.clone()).await?;

    ensure_code(&declining, Code::FailedPrecondition)?;
    // The match is still open to the others.
    accept(address, second, proposal).await??;
    Ok(())
}

#[tokio::test]
async fn a_player_who_accepted_cannot_leave_the_queue() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal = None;
    for watcher in &mut watchers {
        proposal = next_proposal(watcher, &config).await?.proposal_id;
    }
    let [first, second, ..] = &players;
    accept(address, first, proposal.clone()).await??;

    let leaving = leave_queue(address, first).await?;

    ensure_code(&leaving, Code::FailedPrecondition)?;
    // The match is still open to the others.
    accept(address, second, proposal).await??;
    Ok(())
}

#[tokio::test]
async fn closing_the_watch_after_accepting_keeps_the_match() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal = None;
    for watcher in &mut watchers {
        proposal = next_proposal(watcher, &config).await?.proposal_id;
    }
    let [first, second, ..] = &players;
    accept(address, first, proposal.clone()).await??;
    let name = format!("follow:{first}");

    drop(watchers.remove(0));
    let deadline = Instant::now() + CLOSE_WAIT;
    while connections_named(&name).await? > 0 && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
    }

    accept(address, second, proposal.clone()).await??;
    let mut watcher = watch(address, second).await?;
    let seen = next_proposal(&mut watcher, &config).await?;
    ensure!(
        seen.proposal_id == proposal && seen.accepted == 2,
        "got {seen:?}, expected 2 accepted of {proposal:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_decline_takes_an_accepter_who_left_out_of_the_queue() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal = None;
    for watcher in &mut watchers {
        proposal = next_proposal(watcher, &config).await?.proposal_id;
    }
    let [first, second, third, _] = &players;
    accept(address, first, proposal.clone()).await??;
    let name = format!("follow:{first}");
    drop(watchers.remove(0));
    let deadline = Instant::now() + CLOSE_WAIT;
    while connections_named(&name).await? > 0 && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
    }

    decline(address, second, proposal).await??;

    let mut staying = watch(address, third).await?;
    let seen = next_message(&mut staying).await?;
    ensure!(
        seen == queued(config),
        "got {seen:?}, expected the third still queued"
    );
    let mut gone = watch(address, first).await?;
    let seen = next_message(&mut gone).await?;
    ensure!(
        seen == idle(),
        "got {seen:?}, expected the one who left idle"
    );
    Ok(())
}

#[tokio::test]
async fn a_match_accepted_by_all_becomes_a_game() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let config = rules(other_rules());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut watchers = Vec::new();
    for player in &players {
        watchers.push(open_watch(address, player).await?);
    }
    for player in &players {
        enqueue(address, player, config.clone()).await??;
    }
    let mut proposal = None;
    for watcher in &mut watchers {
        proposal = next_proposal(watcher, &config).await?.proposal_id;
    }

    for player in &players {
        accept(address, player, proposal.clone()).await??;
    }

    let mut games = Vec::new();
    for watcher in &mut watchers {
        // The acceptances come first, one message or several.
        let game = loop {
            let next = next_message(watcher).await?;
            match next.and_then(|message| message.kind) {
                Some(Kind::Gameflow(Gameflow {
                    phase: Some(Phase::MatchProposed(_)),
                })) => {}
                Some(Kind::Gameflow(Gameflow {
                    phase: Some(Phase::InGame(game)),
                })) => break game,
                other => anyhow::bail!("expected a game, got {other:?}"),
            }
        };
        games.push(game);
    }
    let tables: Vec<_> = games.iter().map(|game| &game.table_id).collect();
    ensure!(
        tables.iter().all(|table| Some(table) == tables.first()),
        "got {tables:?}, expected one table for all four"
    );
    let seats: Vec<_> = games.iter().map(|game| &game.seat).collect();
    ensure!(
        seats
            .iter()
            .enumerate()
            .all(|(index, seat)| seat.is_some() && !seats[..index].contains(seat)),
        "got {seats:?}, expected a different seat each"
    );
    ensure!(
        games
            .iter()
            .all(|game| game.config.as_ref() == Some(&config)),
        "got {games:?}, expected the rules queued for"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_starting_up_starts_the_matches_already_accepted() -> anyhow::Result<()> {
    // The players accept with no server running to hear of it.
    let store = test_store().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut followers = Vec::new();
    for player in &players {
        let id: PlayerId = player.parse()?;
        followers.push(store.player_follower(id, Duration::from_secs(10)).await?);
        store.enqueue(id, &config).await?;
    }
    store.offer_match(&config).await?.context("no match")?;
    let Standing::Current {
        offer: Some(offer), ..
    } = followers
        .first_mut()
        .context("four players")?
        .standing()
        .await?
    else {
        anyhow::bail!("expected an offer");
    };
    for player in &players {
        store.accept_offer(player.parse()?, &offer.id).await?;
    }

    let address = spawn_server().await?;

    let first_player = players.first().context("four players")?;
    let mut watcher = watch(address, first_player).await?;
    let mut next = next_message(&mut watcher).await?;
    // The watch may see the match before its game has started.
    if let Some(Kind::Gameflow(Gameflow {
        phase: Some(Phase::MatchProposed(_)),
    })) = next.as_ref().and_then(|message| message.kind.as_ref())
    {
        next = next_message(&mut watcher).await?;
    }
    ensure!(
        matches!(
            next.as_ref().and_then(|message| message.kind.as_ref()),
            Some(Kind::Gameflow(Gameflow {
                phase: Some(Phase::InGame(_)),
            }))
        ),
        "got {next:?}, expected a game"
    );
    Ok(())
}

/// Queues four new players and has them all accept the match they make, with no server running.
/// Returns the match's id and its first player.
async fn accepted_without_a_server() -> anyhow::Result<(String, String)> {
    let store = test_store().await?;
    let config = rules(Config::default());
    let players: [String; 4] = std::array::from_fn(|_| Uuid::new_v4().to_string());
    let mut followers = Vec::new();
    for player in &players {
        let id: PlayerId = player.parse()?;
        followers.push(store.player_follower(id, Duration::from_secs(10)).await?);
        store.enqueue(id, &config).await?;
    }
    store.offer_match(&config).await?.context("no match")?;
    let Standing::Current {
        offer: Some(offer), ..
    } = followers
        .first_mut()
        .context("four players")?
        .standing()
        .await?
    else {
        anyhow::bail!("expected an offer");
    };
    for player in &players {
        store.accept_offer(player.parse()?, &offer.id).await?;
    }
    let first = players.into_iter().next().context("four players")?;
    Ok((offer.id, first))
}

#[tokio::test]
async fn a_match_that_cannot_be_read_does_not_hold_up_the_others() -> anyhow::Result<()> {
    let (logs, _guard) = capture_logs();
    let (broken, _) = accepted_without_a_server().await?;
    garble_offer_rules(&broken).await?;
    let (_, player) = accepted_without_a_server().await?;

    let address = spawn_server().await?;

    let mut watcher = watch(address, &player).await?;
    let mut next = next_message(&mut watcher).await?;
    // The watch may see the match before its game has started.
    if let Some(Kind::Gameflow(Gameflow {
        phase: Some(Phase::MatchProposed(_)),
    })) = next.as_ref().and_then(|message| message.kind.as_ref())
    {
        next = next_message(&mut watcher).await?;
    }
    ensure!(
        matches!(
            next.as_ref().and_then(|message| message.kind.as_ref()),
            Some(Kind::Gameflow(Gameflow {
                phase: Some(Phase::InGame(_)),
            }))
        ),
        "got {next:?}, expected a game"
    );
    let logged = logs.text()?;
    ensure!(
        logged.contains(&format!("cannot read the match {broken}")),
        "expected the broken match to be logged: {logged}"
    );
    Ok(())
}
