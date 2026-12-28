//! Tables: seated players follow their games.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, bail, ensure};
use fail_parallel::FailPointRegistry;
use grpc::test_utils::ACT_BEFORE_SAVE;
use identity::PlayerId;
use proptest::{
    prelude::{Strategy, any},
    sample::Index,
};
use proto::shuftle::{
    table::v1alpha1::{
        self as table_wire, ActRequest, Snapshot, SubscribeRequest, SubscribeResponse, TableId,
        View, subscribe_response::Kind, table_service_client::TableServiceClient, view::Game,
    },
    tressette::v1alpha1 as tressette_wire,
};
use shuftlib::{
    engine::{self, Observation, Session, Viewer},
    testing::{config_strategy, deal_strategy, played_session_strategy, seat_strategy},
    tressette::{Action, Config, Deal, HAND_SIZE, Seat, Tressette},
};
use tables::{NewTable, Table};
use test_utils::{
    Claims, TestKey, capture_logs, check_against_server, connections_named, dealt_table,
    garble_table_config, not_a_uuid, set_turn_time_left, spawn_server, spawn_server_until,
    spawn_server_with_failpoints, test_store, unshuffled_deal,
};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use tonic::{Code, Request, Response, Status, Streaming, metadata::MetadataValue};
use uuid::Uuid;
use valkey::AnyTable;

/// A player id as the identity provider issues it.
const PLAYER: &str = "6f1c7c4e-0b7a-4b5e-9d2a-3f8e2c1d5a90";

/// How long a subscriber waits for a message before the test counts it as missing.
const STEP_WAIT: Duration = Duration::from_secs(5);

/// Subscribes to `table_id` from the start on the server at `address`, as `PLAYER`, returning the
/// stream or the status refusing it.
async fn subscription(
    address: SocketAddr,
    table_id: TableId,
) -> anyhow::Result<Result<Streaming<SubscribeResponse>, Status>> {
    subscription_as(address, PLAYER, table_id).await
}

/// Subscribes to `table_id` from the start on the server at `address`, as `player`, returning the
/// stream or the status refusing it.
async fn subscription_as(
    address: SocketAddr,
    player: &str,
    table_id: TableId,
) -> anyhow::Result<Result<Streaming<SubscribeResponse>, Status>> {
    subscription_since(address, player, table_id, 0).await
}

/// Subscribes to `table_id` after step `since_step` on the server at `address`, as `player`,
/// returning the stream or the status refusing it.
async fn subscription_since(
    address: SocketAddr,
    player: &str,
    table_id: TableId,
    since_step: u64,
) -> anyhow::Result<Result<Streaming<SubscribeResponse>, Status>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(SubscribeRequest {
        table_id: Some(table_id),
        since_step,
    });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.subscribe(request).await.map(Response::into_inner))
}

/// Subscribes to `table_id` from the start on the server at `address`, as `PLAYER`, returning the
/// call's outcome without reading the stream.
async fn subscribe(address: SocketAddr, table_id: TableId) -> anyhow::Result<Result<(), Status>> {
    Ok(subscription(address, table_id).await?.map(|_| ()))
}

#[tokio::test]
async fn subscribing_to_an_unknown_table_is_not_found() -> anyhow::Result<()> {
    let address = spawn_server().await?;

    let result = subscribe(
        address,
        TableId {
            value: Uuid::new_v4().to_string(),
        },
    )
    .await?;

    ensure!(
        result
            .as_ref()
            .is_err_and(|status| status.code() == Code::NotFound),
        "got {result:?}, expected NOT_FOUND"
    );
    Ok(())
}

#[test]
fn subscribing_with_a_malformed_table_id_is_an_invalid_argument() -> anyhow::Result<()> {
    check_against_server(file!(), &not_a_uuid(), |address, value| async move {
        let result = subscribe(address, TableId { value }).await?;

        ensure!(
            result
                .as_ref()
                .is_err_and(|status| status.code() == Code::InvalidArgument),
            "got {result:?}, expected INVALID_ARGUMENT"
        );
        Ok(())
    })
}

/// A player other than `PLAYER`, as the identity provider issues ids.
fn other_player() -> anyhow::Result<PlayerId> {
    Ok(Uuid::new_v4().to_string().parse()?)
}

/// Stores a table where other players hold every seat, just after the unshuffled deal, and
/// returns its id.
async fn table_without_player() -> anyhow::Result<TableId> {
    stored(dealt_table()?).await
}

/// Stores `table` and returns its id.
async fn stored(table: Table<Tressette>) -> anyhow::Result<TableId> {
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(table))
        .await?;
    Ok(TableId {
        value: id.to_string(),
    })
}

/// The snapshot of `session` as `seat` sees it.
fn snapshot(session: &Session<Tressette>, seat: Seat) -> anyhow::Result<SubscribeResponse> {
    Ok(SubscribeResponse {
        kind: Some(Kind::Snapshot(Box::new(Snapshot {
            step_no: u64::try_from(session.log().len())?,
            view: Some(View {
                game: Some(Game::Tressette(session.observe(seat).try_into()?)),
            }),
        }))),
    })
}

#[tokio::test]
async fn subscribing_to_a_table_without_a_seat_is_permission_denied() -> anyhow::Result<()> {
    let table_id = table_without_player().await?;
    let address = spawn_server().await?;

    let result = subscribe(address, table_id).await?;

    ensure!(
        result
            .as_ref()
            .is_err_and(|status| status.code() == Code::PermissionDenied),
        "got {result:?}, expected PERMISSION_DENIED"
    );
    Ok(())
}

/// Every seat taken, `PLAYER` in `seat` and other players elsewhere.
fn seating(seat: Seat) -> anyhow::Result<Vec<(Seat, PlayerId)>> {
    Seat::ALL
        .into_iter()
        .map(|held| {
            let player = if held == seat {
                PLAYER.parse()?
            } else {
                other_player()?
            };
            Ok((held, player))
        })
        .collect()
}

/// Stores `table`, subscribes to it as `PLAYER` from `seat` on the server at `address`, and
/// checks the stream starts with the snapshot of `session` as `seat` sees it.
async fn ensure_first_snapshot(
    address: SocketAddr,
    table: Table<Tressette>,
    session: &Session<Tressette>,
    seat: Seat,
) -> anyhow::Result<()> {
    let table_id = stored(table).await?;
    let expected = snapshot(session, seat)?;

    let first = subscription(address, table_id).await??.message().await?;

    ensure!(
        first.as_ref() == Some(&expected),
        "got {first:?}, expected {expected:?}"
    );
    Ok(())
}

#[test]
fn a_seated_player_first_sees_the_table_after_the_deal() -> anyhow::Result<()> {
    let cases = (config_strategy(), deal_strategy(), seat_strategy());
    check_against_server(
        file!(),
        &cases,
        |address, (config, deal, seat)| async move {
            let table = Table::start(
                NewTable::<Tressette>::new(config, seating(seat)?)?,
                deal.clone(),
            )?;
            let mut session = Session::<Tressette>::new(config);
            session.apply_chance(deal)?;
            ensure_first_snapshot(address, table, &session, seat).await
        },
    )
}

#[test]
fn a_seated_player_first_sees_the_table_after_every_step_so_far() -> anyhow::Result<()> {
    let cases = (played_session_strategy(), seat_strategy());
    check_against_server(file!(), &cases, |address, (session, seat)| async move {
        let table = NewTable::<Tressette>::new(*session.config(), seating(seat)?)?;
        let table = Table::replay(table, session.log().to_vec())?;
        ensure_first_snapshot(address, table, &session, seat).await
    })
}

/// Asks the server at `address`, as `PLAYER`, to take `action` at `table_id` after step `step_no`,
/// returning the call's outcome.
async fn act(
    address: SocketAddr,
    table_id: TableId,
    step_no: u64,
    action: Action,
) -> anyhow::Result<Result<(), Status>> {
    act_as(address, PLAYER, table_id, step_no, action).await
}

/// Asks the server at `address`, as `player`, to take `action` at `table_id` after step `step_no`,
/// returning the call's outcome.
async fn act_as(
    address: SocketAddr,
    player: &str,
    table_id: TableId,
    step_no: u64,
    action: Action,
) -> anyhow::Result<Result<(), Status>> {
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(ActRequest {
        table_id: Some(table_id),
        step_no,
        action: Some(table_wire::Action {
            game: Some(table_wire::action::Game::Tressette(
                tressette_wire::Action::from(action),
            )),
        }),
    });
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}"))?,
    );
    Ok(client.act(request).await.map(|_| ()))
}

#[tokio::test]
async fn acting_at_a_table_without_a_seat_is_permission_denied() -> anyhow::Result<()> {
    let table_id = table_without_player().await?;
    let after_the_deal = 1;
    let card = unshuffled_deal()?.hands().north[0];
    let address = spawn_server().await?;

    let result = act(address, table_id, after_the_deal, Action::Play(card)).await?;

    ensure!(
        result
            .as_ref()
            .is_err_and(|status| status.code() == Code::PermissionDenied),
        "got {result:?}, expected PERMISSION_DENIED"
    );
    Ok(())
}

/// Stores a table playing with `config`, just after `deal`, where `PLAYER` holds `seat` and other
/// players the rest, and returns its id.
async fn table_with_player(config: Config, deal: Deal, seat: Seat) -> anyhow::Result<TableId> {
    stored(Table::start(
        NewTable::<Tressette>::new(config, seating(seat)?)?,
        deal,
    )?)
    .await
}

#[test]
fn acting_after_a_step_other_than_the_last_is_aborted() -> anyhow::Result<()> {
    let after_the_deal = 1;
    let steps = any::<u64>().prop_filter("not the last step", move |&step_no| {
        step_no != after_the_deal
    });
    check_against_server(file!(), &steps, |address, step_no| async move {
        let deal = unshuffled_deal()?;
        let mut session = Session::<Tressette>::new(Config::default());
        session.apply_chance(deal.clone())?;
        let seat = *session
            .status()
            .to_act()
            .first()
            .context("a seat acts after the deal")?;
        let card = deal.hands()[seat][0];
        let table_id = table_with_player(Config::default(), deal, seat).await?;

        let result = act(address, table_id, step_no, Action::Play(card)).await?;

        ensure!(
            result
                .as_ref()
                .is_err_and(|status| status.code() == Code::Aborted),
            "got {result:?}, expected ABORTED"
        );
        Ok(())
    })
}

/// Whether `seat` may act once `deal` starts a game with `config`.
fn acts_after(config: Config, deal: &Deal, seat: Seat) -> anyhow::Result<bool> {
    let mut session = Session::<Tressette>::new(config);
    session.apply_chance(deal.clone())?;
    Ok(session.status().to_act().contains(&seat))
}

#[test]
fn acting_out_of_turn_is_a_failed_precondition() -> anyhow::Result<()> {
    let cases = (config_strategy(), deal_strategy(), seat_strategy())
        .prop_filter("a seat whose turn it is not", |(config, deal, seat)| {
            matches!(acts_after(*config, deal, *seat), Ok(false))
        });
    check_against_server(
        file!(),
        &cases,
        |address, (config, deal, seat)| async move {
            let card = deal.hands()[seat][0];
            let after_the_deal = 1;
            let table_id = table_with_player(config, deal, seat).await?;

            let result = act(address, table_id, after_the_deal, Action::Play(card)).await?;

            ensure!(
                result
                    .as_ref()
                    .is_err_and(|status| status.code() == Code::FailedPrecondition),
                "got {result:?}, expected FAILED_PRECONDITION"
            );
            Ok(())
        },
    )
}

/// The seat whose turn it is in `session`, the legal action `index` picks for it, and the game
/// after that action; `None` when no seat may act.
fn turn(session: &Session<Tressette>, index: Index) -> Option<(Seat, Action, Session<Tressette>)> {
    let seat = *session.status().to_act().first()?;
    let legal = session.observe(seat).legal_actions();
    let action = *legal.get(index.index(legal.len()))?;
    let mut after = session.clone();
    after.act(seat, action).ok()?;
    Some((seat, action, after))
}

/// A game in progress, the seat whose turn it is, a legal action for it that does not end the
/// hand, and the game after that action.
fn legal_turn_strategy()
-> impl Strategy<Value = (Session<Tressette>, Seat, Action, Session<Tressette>)> {
    (played_session_strategy(), any::<Index>()).prop_filter_map(
        "a legal turn that does not end the hand",
        |(session, index)| {
            let (seat, action, after) = turn(&session, index)?;
            (after.status() != engine::Status::Chance).then_some((session, seat, action, after))
        },
    )
}

#[test]
fn a_legal_action_shows_in_the_next_snapshot() -> anyhow::Result<()> {
    check_against_server(
        file!(),
        &legal_turn_strategy(),
        |address, (session, seat, action, after)| async move {
            let table = NewTable::<Tressette>::new(*session.config(), seating(seat)?)?;
            let table = Table::replay(table, session.log().to_vec())?;
            let table_id = stored(table).await?;
            let expected = snapshot(&after, seat)?;

            act(
                address,
                table_id.clone(),
                u64::try_from(session.log().len())?,
                action,
            )
            .await??;
            let next = subscription(address, table_id).await??.message().await?;

            ensure!(
                next.as_ref() == Some(&expected),
                "got {next:?}, expected {expected:?}"
            );
            Ok(())
        },
    )
}

#[test]
fn retrying_a_move_the_table_took_succeeds() -> anyhow::Result<()> {
    let cases = (played_session_strategy(), any::<Index>()).prop_filter_map(
        "a seat whose turn it is",
        |(session, index)| {
            let (seat, action, _) = turn(&session, index)?;
            Some((session, seat, action))
        },
    );
    check_against_server(
        file!(),
        &cases,
        |address, (session, seat, action)| async move {
            let table = NewTable::<Tressette>::new(*session.config(), seating(seat)?)?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let step_no = u64::try_from(session.log().len())?;
            act(address, table_id.clone(), step_no, action).await??;

            let retry = act(address, table_id, step_no, action).await?;

            ensure!(retry.is_ok(), "got {retry:?}, expected OK");
            Ok(())
        },
    )
}

#[test]
fn a_different_move_from_a_step_already_moved_past_is_aborted() -> anyhow::Result<()> {
    let cases = (played_session_strategy(), any::<Index>(), any::<Index>()).prop_filter_map(
        "a seat whose turn it is, with two different legal moves",
        |(session, first, second)| {
            let (seat, taken, _) = turn(&session, first)?;
            let (_, other, _) = turn(&session, second)?;
            (other != taken).then_some((session, seat, taken, other))
        },
    );
    check_against_server(
        file!(),
        &cases,
        |address, (session, seat, taken, other)| async move {
            let table = NewTable::<Tressette>::new(*session.config(), seating(seat)?)?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let step_no = u64::try_from(session.log().len())?;
            act(address, table_id.clone(), step_no, taken).await??;

            let result = act(address, table_id, step_no, other).await?;

            ensure!(
                result
                    .as_ref()
                    .is_err_and(|status| status.code() == Code::Aborted),
                "got {result:?}, expected ABORTED"
            );
            Ok(())
        },
    )
}

#[tokio::test]
async fn a_retry_racing_the_original_move_succeeds() -> anyhow::Result<()> {
    let deal = unshuffled_deal()?;
    let mut session = Session::<Tressette>::new(Config::default());
    session.apply_chance(deal.clone())?;
    let seat = *session
        .status()
        .to_act()
        .first()
        .context("a seat acts after the deal")?;
    let action = *session
        .observe(seat)
        .legal_actions()
        .first()
        .context("the seat to act has a legal move")?;
    let table_id = table_with_player(Config::default(), deal, seat).await?;
    let failpoints = Arc::new(FailPointRegistry::new());
    fail_parallel::cfg(Arc::clone(&failpoints), ACT_BEFORE_SAVE, "1*pause")
        .map_err(anyhow::Error::msg)?;
    let address = spawn_server_with_failpoints(Arc::clone(&failpoints)).await?;
    let after_the_deal = 1;
    let mut original = Box::pin(act(address, table_id.clone(), after_the_deal, action));
    let mut retry = Box::pin(act(address, table_id, after_the_deal, action));

    let (unpaused, paused) = timeout(STEP_WAIT, async {
        tokio::select! {
            result = &mut original => (result, retry),
            result = &mut retry => (result, original),
        }
    })
    .await?;
    unpaused??;
    fail_parallel::cfg(Arc::clone(&failpoints), ACT_BEFORE_SAVE, "off")
        .map_err(anyhow::Error::msg)?;
    let result = timeout(STEP_WAIT, paused).await??;

    ensure!(result.is_ok(), "got {result:?}, expected OK");
    Ok(())
}

/// A game in progress where the seat whose turn it is can end the hand, without ending the game,
/// with the action it takes to do so.
fn hand_ending_turn_strategy() -> impl Strategy<Value = (Session<Tressette>, Seat, Action)> {
    (played_session_strategy(), any::<Index>()).prop_filter_map(
        "a hand that ends without ending the game",
        |(mut session, index)| {
            loop {
                let (seat, action, after) = turn(&session, index)?;
                match after.status() {
                    engine::Status::Chance => return Some((session, seat, action)),
                    engine::Status::ToAct(_) => session = after,
                    engine::Status::Over(_) => return None,
                }
            }
        },
    )
}

#[test]
fn ending_a_hand_deals_the_next() -> anyhow::Result<()> {
    check_against_server(
        file!(),
        &hand_ending_turn_strategy(),
        |address, (session, seat, action)| async move {
            let players = seating(seat)?;
            let table = NewTable::<Tressette>::new(*session.config(), players.clone())?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let before = u64::try_from(session.log().len())?;
            let after_the_deal = before + 2;

            act(address, table_id.clone(), before, action).await??;

            for (held, player) in players {
                let first = subscription_as(address, &player.to_string(), table_id.clone())
                    .await??
                    .message()
                    .await?;
                let Some(SubscribeResponse {
                    kind: Some(Kind::Snapshot(snapshot)),
                }) = first
                else {
                    bail!("{held:?} got {first:?}, expected a snapshot");
                };
                let Some(View {
                    game: Some(Game::Tressette(view)),
                }) = &snapshot.view
                else {
                    bail!("{held:?} got {snapshot:?}, expected a tressette view");
                };
                ensure!(
                    snapshot.step_no == after_the_deal && view.hand.len() == HAND_SIZE,
                    "{held:?} got {snapshot:?}, expected step {after_the_deal} and a full hand"
                );
            }
            Ok(())
        },
    )
}

/// A game in progress, a seat, and a step before its last one.
fn resumed_session_strategy() -> impl Strategy<Value = (Session<Tressette>, Seat, u64)> {
    (played_session_strategy(), seat_strategy(), any::<Index>()).prop_filter_map(
        "a game with a step after the first",
        |(session, seat, index)| {
            let earlier_steps = session.log().len().checked_sub(1).filter(|&n| n > 0)?;
            let since_step = 1 + index.index(earlier_steps);
            Some((session, seat, u64::try_from(since_step).ok()?))
        },
    )
}

#[test]
fn a_resuming_player_gets_the_steps_it_missed() -> anyhow::Result<()> {
    check_against_server(
        file!(),
        &resumed_session_strategy(),
        |address, (session, seat, since_step)| async move {
            let table = NewTable::<Tressette>::new(*session.config(), seating(seat)?)?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let mut expected = steps(&session, seat, since_step)?;
            if !matches!(session.status(), engine::Status::Over(_)) {
                expected.push(time_left()?);
            }

            let mut stream = subscription_since(address, PLAYER, table_id, since_step).await??;
            let received = next_messages(&mut stream, expected.len()).await?;

            ensure!(
                received == expected,
                "got {received:?}, expected {expected:?}"
            );
            Ok(())
        },
    )
}

/// The longest a seat can have left for its turn.
const TURN_TIME: Duration = Duration::from_secs(30);

/// The time left message as `next_message` reports it, whatever time it carried.
fn time_left() -> anyhow::Result<SubscribeResponse> {
    Ok(SubscribeResponse {
        kind: Some(Kind::Clock(table_wire::Clock {
            kind: Some(table_wire::clock::Kind::PerMove(table_wire::PerMoveClock {
                left: Some(TURN_TIME.try_into()?),
            })),
        })),
    })
}

/// The next message on `stream`, failing if none arrives in time. The time left is never the same
/// twice, so it is checked to fit a turn and reported as `time_left`.
async fn next_message(
    stream: &mut Streaming<SubscribeResponse>,
) -> anyhow::Result<Option<SubscribeResponse>> {
    let message = timeout(STEP_WAIT, stream.message())
        .await
        .context("no message arrived")??;
    let Some(SubscribeResponse {
        kind:
            Some(Kind::Clock(table_wire::Clock {
                kind: Some(table_wire::clock::Kind::PerMove(table_wire::PerMoveClock { left })),
            })),
    }) = message
    else {
        return Ok(message);
    };
    let left = left.map(Duration::try_from).transpose()?;
    ensure!(
        left.is_some_and(|left| left <= TURN_TIME),
        "got {left:?} left, expected at most {TURN_TIME:?}"
    );
    time_left().map(Some)
}

/// The next `count` messages on `stream`, failing if one does not arrive in time.
async fn next_messages(
    stream: &mut Streaming<SubscribeResponse>,
    count: usize,
) -> anyhow::Result<Vec<SubscribeResponse>> {
    let mut received = Vec::with_capacity(count);
    while received.len() < count {
        let message = next_message(stream)
            .await?
            .with_context(|| format!("the stream ended after {received:?}"))?;
        received.push(message);
    }
    Ok(received)
}

/// The steps of `session` after the first `since`, as `seat` receives them.
fn steps(
    session: &Session<Tressette>,
    seat: Seat,
    since: u64,
) -> anyhow::Result<Vec<SubscribeResponse>> {
    Ok((since + 1..)
        .zip(session.updates_for(Viewer::Seat(seat), usize::try_from(since)?)?)
        .map(|(step_no, update)| SubscribeResponse {
            kind: Some(Kind::Step(table_wire::Step {
                step_no,
                update: Some(table_wire::Update {
                    game: Some(table_wire::update::Game::Tressette(update.into())),
                }),
            })),
        })
        .collect())
}

#[test]
fn a_subscriber_gets_a_step_taken_after_its_snapshot() -> anyhow::Result<()> {
    let cases = (legal_turn_strategy(), seat_strategy());
    check_against_server(
        file!(),
        &cases,
        |address, ((session, seat, action, after), watcher)| async move {
            let players = seating(seat)?;
            let table = NewTable::<Tressette>::new(*session.config(), players.clone())?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let watching = player_in(&players, watcher)?;
            let before = u64::try_from(session.log().len())?;
            let mut expected = steps(&after, watcher, before)?;
            if !matches!(after.status(), engine::Status::Over(_)) {
                expected.push(time_left()?);
            }

            let mut stream = subscription_as(address, &watching, table_id.clone()).await??;
            let first = stream.message().await?;
            ensure!(
                first.as_ref() == Some(&snapshot(&session, watcher)?),
                "got {first:?}, expected the snapshot before the action"
            );
            next_messages(&mut stream, 1).await?;
            act(address, table_id, before, action).await??;
            let received = next_messages(&mut stream, expected.len()).await?;

            ensure!(
                received == expected,
                "got {received:?}, expected {expected:?}"
            );
            Ok(())
        },
    )
}

/// How long the test gives a connection to close before counting it as leaked.
const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// How often the test checks Valkey while waiting for a connection to close.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

#[tokio::test]
async fn a_leaving_subscriber_frees_its_valkey_connection() -> anyhow::Result<()> {
    let address = spawn_server().await?;
    let table_id = table_with_player(Config::default(), unshuffled_deal()?, Seat::North).await?;
    let name = format!("follow:{}", table_id.value);
    let mut stream = subscription(address, table_id).await??;
    next_messages(&mut stream, 1).await?;
    let following = connections_named(&name).await?;
    ensure!(
        following == 1,
        "{following} connections follow the table, expected 1"
    );

    drop(stream);
    let deadline = Instant::now() + CLOSE_WAIT;
    let mut left = following;
    while left > 0 && Instant::now() < deadline {
        sleep(POLL_INTERVAL).await;
        left = connections_named(&name).await?;
    }

    ensure!(left == 0, "{left} connections still follow the table");
    Ok(())
}

/// The player holding `seat` among `players`.
fn player_in(players: &[(Seat, PlayerId)], seat: Seat) -> anyhow::Result<String> {
    players
        .iter()
        .find(|&&(held, _)| held == seat)
        .map(|(_, player)| player.to_string())
        .context("every seat is taken")
}

#[test]
fn a_move_and_the_deal_it_causes_reach_a_subscriber_as_two_steps() -> anyhow::Result<()> {
    let cases = (hand_ending_turn_strategy(), seat_strategy());
    check_against_server(
        file!(),
        &cases,
        |address, ((session, seat, action), watcher)| async move {
            let players = seating(seat)?;
            let table = NewTable::<Tressette>::new(*session.config(), players.clone())?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let watching = player_in(&players, watcher)?;
            let before = u64::try_from(session.log().len())?;
            let mut live = subscription_as(address, &watching, table_id.clone()).await??;
            next_messages(&mut live, 2).await?;

            act(address, table_id.clone(), before, action).await??;
            let received = next_messages(&mut live, 3).await?;
            let mut resumed = subscription_since(address, &watching, table_id, before).await??;
            let expected = next_messages(&mut resumed, 3).await?;

            ensure!(
                received == expected,
                "got {received:?}, expected {expected:?}"
            );
            Ok(())
        },
    )
}

/// A game in progress where the seat whose turn it is can end the game, with the action it takes
/// to do so and the game after it.
fn game_ending_turn_strategy()
-> impl Strategy<Value = (Session<Tressette>, Seat, Action, Session<Tressette>)> {
    (played_session_strategy(), any::<Index>()).prop_filter_map(
        "a hand that ends the game",
        |(mut session, index)| {
            loop {
                let (seat, action, after) = turn(&session, index)?;
                match after.status() {
                    engine::Status::Over(_) => return Some((session, seat, action, after)),
                    engine::Status::ToAct(_) => session = after,
                    engine::Status::Chance => return None,
                }
            }
        },
    )
}

#[test]
fn a_subscriber_gets_the_last_step_then_the_stream_ends() -> anyhow::Result<()> {
    let cases = (game_ending_turn_strategy(), seat_strategy());
    check_against_server(
        file!(),
        &cases,
        |address, ((session, seat, action, after), watcher)| async move {
            let players = seating(seat)?;
            let table = NewTable::<Tressette>::new(*session.config(), players.clone())?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let watching = player_in(&players, watcher)?;
            let before = u64::try_from(session.log().len())?;
            let expected = steps(&after, watcher, before)?;
            let mut stream = subscription_as(address, &watching, table_id.clone()).await??;
            next_messages(&mut stream, 2).await?;

            act(address, table_id, before, action).await??;
            let received = next_messages(&mut stream, expected.len()).await?;
            let end = timeout(STEP_WAIT, stream.message()).await;

            ensure!(
                received == expected,
                "got {received:?}, expected {expected:?}"
            );
            ensure!(
                matches!(end, Ok(Ok(None))),
                "got {end:?}, expected the stream to end"
            );
            Ok(())
        },
    )
}

/// A seat and the action it takes on its turn.
type Turn = (Seat, Action);

/// A game in progress, two turns in a row that end neither the hand nor the game, and the game
/// after both.
fn two_turns_strategy()
-> impl Strategy<Value = (Session<Tressette>, Turn, Turn, Session<Tressette>)> {
    (legal_turn_strategy(), any::<Index>()).prop_filter_map(
        "a second turn that does not end the hand",
        |((session, first_seat, first_action, between), index)| {
            let (second_seat, second_action, after) = turn(&between, index)?;
            (after.status() != engine::Status::Chance).then_some((
                session,
                (first_seat, first_action),
                (second_seat, second_action),
                after,
            ))
        },
    )
}

#[test]
fn a_subscriber_gets_steps_taken_one_after_the_other() -> anyhow::Result<()> {
    let cases = (two_turns_strategy(), seat_strategy());
    check_against_server(
        file!(),
        &cases,
        |address, ((session, (first_seat, first), (second_seat, second), after), watcher)| async move {
            let players = seating(first_seat)?;
            let table = NewTable::<Tressette>::new(*session.config(), players.clone())?;
            let table_id = stored(Table::replay(table, session.log().to_vec())?).await?;
            let watching = player_in(&players, watcher)?;
            let second_player = player_in(&players, second_seat)?;
            let before = u64::try_from(session.log().len())?;
            let mut expected = steps(&after, watcher, before)?;
            expected.insert(1, time_left()?);
            let mut last = 1;
            if !matches!(after.status(), engine::Status::Over(_)) {
                expected.push(time_left()?);
                last = 2;
            }
            let mut stream = subscription_as(address, &watching, table_id.clone()).await??;
            next_messages(&mut stream, 2).await?;

            act(address, table_id.clone(), before, first).await??;
            let mut received = next_messages(&mut stream, 2).await?;
            act_as(address, &second_player, table_id, before + 1, second).await??;
            received.extend(next_messages(&mut stream, last).await?);

            ensure!(
                received == expected,
                "got {received:?}, expected {expected:?}"
            );
            Ok(())
        },
    )
}

#[test]
fn subscribing_to_a_finished_game_ends_after_what_was_missed() -> anyhow::Result<()> {
    let cases = (game_ending_turn_strategy(), seat_strategy(), any::<Index>());
    check_against_server(
        file!(),
        &cases,
        |address, ((_, _, _, finished), seat, index)| async move {
            let table = NewTable::<Tressette>::new(*finished.config(), seating(seat)?)?;
            let table_id = stored(Table::replay(table, finished.log().to_vec())?).await?;
            let since_step = u64::try_from(index.index(finished.log().len()))?;
            let expected = if since_step == 0 {
                vec![snapshot(&finished, seat)?]
            } else {
                steps(&finished, seat, since_step)?
            };

            let mut stream = subscription_since(address, PLAYER, table_id, since_step).await??;
            let received = next_messages(&mut stream, expected.len()).await?;
            let end = timeout(STEP_WAIT, stream.message()).await;

            ensure!(
                received == expected,
                "got {received:?}, expected {expected:?}"
            );
            ensure!(
                matches!(end, Ok(Ok(None))),
                "got {end:?}, expected the stream to end"
            );
            Ok(())
        },
    )
}

#[tokio::test]
async fn a_subscription_ends_as_unavailable_when_the_server_shuts_down() -> anyhow::Result<()> {
    let (shut_down, shutdown) = oneshot::channel::<()>();
    let address = spawn_server_until(async {
        // A dropped sender shuts the server down too.
        shutdown.await.ok();
    })
    .await?;
    let table = NewTable::<Tressette>::new(Config::default(), seating(Seat::North)?)?;
    let table_id = stored(Table::start(table, unshuffled_deal()?)?).await?;
    let mut stream = subscription(address, table_id).await??;
    next_messages(&mut stream, 2).await?;

    shut_down
        .send(())
        .ok()
        .context("the server stopped on its own")?;

    let next = timeout(STEP_WAIT, stream.message())
        .await
        .context("the stream stayed open")?;
    ensure!(
        next.as_ref()
            .is_err_and(|status| status.code() == Code::Unavailable),
        "got {next:?}, expected UNAVAILABLE"
    );
    Ok(())
}

#[tokio::test]
async fn a_server_starting_up_plays_a_card_for_a_late_player() -> anyhow::Result<()> {
    let table = NewTable::<Tressette>::new(Config::default(), seating(Seat::North)?)?;
    let table = Table::start(table, unshuffled_deal()?)?;
    let session = Session::<Tressette>::replay(Config::default(), table.log().to_vec())?;
    let table_id = stored(table).await?;
    set_turn_time_left(&table_id.value, Duration::ZERO).await?;

    let address = spawn_server().await?;
    let before = u64::try_from(session.log().len())?;
    let mut stream = subscription_since(address, PLAYER, table_id, before).await??;
    let mut received = next_messages(&mut stream, 1).await?;
    // The time left comes first when the card is not yet played.
    if received == [time_left()?] {
        received = next_messages(&mut stream, 1).await?;
    }

    // Any card the player to act may play.
    let seat = *session.status().to_act().first().context("nobody to act")?;
    let mut expected = Vec::new();
    for &card in session.observe(seat).legal_cards() {
        let mut after = session.clone();
        after.act(seat, Action::Play(card))?;
        expected.push(steps(&after, Seat::North, before)?);
    }
    ensure!(
        expected.contains(&received),
        "got {received:?}, expected one of {expected:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_subscriber_sees_the_time_left_for_the_turn() -> anyhow::Result<()> {
    let table = NewTable::<Tressette>::new(Config::default(), seating(Seat::North)?)?;
    let table_id = stored(Table::start(table, unshuffled_deal()?)?).await?;
    let little = Duration::from_secs(5);
    set_turn_time_left(&table_id.value, little).await?;
    let address = spawn_server().await?;

    let mut stream = subscription(address, table_id).await??;
    timeout(STEP_WAIT, stream.message())
        .await
        .context("no snapshot")??;
    let next = timeout(STEP_WAIT, stream.message())
        .await
        .context("no time left arrived")??;

    let left = match next.and_then(|message| message.kind) {
        Some(Kind::Clock(table_wire::Clock {
            kind: Some(table_wire::clock::Kind::PerMove(table_wire::PerMoveClock { left })),
        })) => left.map(Duration::try_from).transpose()?,
        other => bail!("got {other:?}, expected the time left"),
    };
    ensure!(
        left.is_some_and(|left| !left.is_zero() && left <= little),
        "got {left:?}, expected at most {little:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_table_that_cannot_be_read_does_not_stop_other_turns() -> anyhow::Result<()> {
    let (logs, _guard) = capture_logs();
    let start = || -> anyhow::Result<Table<Tressette>> {
        let table = NewTable::<Tressette>::new(Config::default(), seating(Seat::North)?)?;
        Ok(Table::start(table, unshuffled_deal()?)?)
    };
    let broken = stored(start()?).await?;
    garble_table_config(&broken.value).await?;
    set_turn_time_left(&broken.value, Duration::ZERO).await?;
    let table = start()?;
    let before = u64::try_from(table.log().len())?;
    let table_id = stored(table).await?;
    set_turn_time_left(&table_id.value, Duration::ZERO).await?;

    let address = spawn_server().await?;

    let mut stream = subscription_since(address, PLAYER, table_id, before).await??;
    let mut received = next_messages(&mut stream, 1).await?;
    // The time left comes first when the card is not yet played.
    if received == [time_left()?] {
        received = next_messages(&mut stream, 1).await?;
    }
    ensure!(received != [time_left()?], "no card was played");
    let logged = logs.text()?;
    ensure!(
        logged.contains(&format!("cannot read table {}", broken.value)),
        "expected the broken table to be logged: {logged}"
    );
    Ok(())
}
