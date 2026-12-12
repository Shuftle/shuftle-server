//! Tables: seated players follow their games.

use std::net::SocketAddr;

use anyhow::{Context, anyhow, bail, ensure};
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
    cards::deck::Deck,
    engine::{self, Observation, Session},
    testing::{config_strategy, deal_strategy, played_session_strategy, seat_strategy},
    tressette::{Action, Config, Deal, HAND_SIZE, PerSeat, Seat, Tressette, TressetteCard},
};
use tables::{NewTable, Table};
use test_utils::{Claims, TestKey, check_against_server, not_a_uuid, spawn_server, test_store};
use tonic::{Code, Request, Response, Status, Streaming, metadata::MetadataValue};
use uuid::Uuid;
use valkey::AnyTable;

/// A player id as the identity provider issues it.
const PLAYER: &str = "6f1c7c4e-0b7a-4b5e-9d2a-3f8e2c1d5a90";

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
    let token = TestKey::published()?.sign(&Claims::valid(player)?)?;
    let mut client = TableServiceClient::connect(format!("http://{address}")).await?;
    let mut request = Request::new(SubscribeRequest {
        table_id: Some(table_id),
        since_step: 0,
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

/// The unshuffled deck dealt by north.
fn unshuffled_deal() -> anyhow::Result<Deal> {
    let mut deck = Deck::italian();
    let mut hand = || -> anyhow::Result<[TressetteCard; HAND_SIZE]> {
        deck.draw_n(HAND_SIZE)
            .context("the deck holds a hand for every seat")?
            .map(TressetteCard::from)
            .collect::<Vec<_>>()
            .try_into()
            .map_err(|cards: Vec<_>| anyhow!("drew {} cards, not {HAND_SIZE}", cards.len()))
    };
    let hands = PerSeat {
        north: hand()?,
        east: hand()?,
        south: hand()?,
        west: hand()?,
    };
    Ok(Deal::new(Seat::North, hands)?)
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
    let players = vec![
        (Seat::North, other_player()?),
        (Seat::East, other_player()?),
        (Seat::South, other_player()?),
        (Seat::West, other_player()?),
    ];
    let table = NewTable::<Tressette>::new(Config::default(), players)?;
    stored(Table::start(table, unshuffled_deal()?)?).await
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
            session.resolve_chance_with(deal)?;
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
    let token = TestKey::published()?.sign(&Claims::valid(PLAYER)?)?;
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
        session.resolve_chance_with(deal.clone())?;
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
    session.resolve_chance_with(deal.clone())?;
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
