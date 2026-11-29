//! Tables: seated players follow their games.

use std::net::SocketAddr;

use anyhow::{Context, anyhow, ensure};
use identity::PlayerId;
use proto::shuftle::table::v1alpha1::{
    Snapshot, SubscribeRequest, SubscribeResponse, TableId, View, subscribe_response::Kind,
    table_service_client::TableServiceClient, view::Game,
};
use shuftlib::{
    cards::deck::Deck,
    engine::Session,
    testing::{config_strategy, deal_strategy, played_session_strategy, seat_strategy},
    tressette::{Config, Deal, HAND_SIZE, PerSeat, Seat, Tressette, TressetteCard},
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
    let token = TestKey::published()?.sign(&Claims::valid(PLAYER)?)?;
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

#[tokio::test]
async fn subscribing_to_a_table_without_a_seat_is_permission_denied() -> anyhow::Result<()> {
    let players = vec![
        (Seat::North, other_player()?),
        (Seat::East, other_player()?),
        (Seat::South, other_player()?),
        (Seat::West, other_player()?),
    ];
    let table = NewTable::<Tressette>::new(Config::default(), players)?;
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(Table::start(
            table,
            unshuffled_deal()?,
        )?))
        .await?;
    let address = spawn_server().await?;

    let result = subscribe(
        address,
        TableId {
            value: id.to_string(),
        },
    )
    .await?;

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
    let id = test_store()
        .await?
        .create_table(AnyTable::Tressette(table))
        .await?;
    let expected = SubscribeResponse {
        kind: Some(Kind::Snapshot(Box::new(Snapshot {
            step_no: u64::try_from(session.log().len())?,
            view: Some(View {
                game: Some(Game::Tressette(session.observe(seat).try_into()?)),
            }),
        }))),
    };

    let first = subscription(
        address,
        TableId {
            value: id.to_string(),
        },
    )
    .await??
    .message()
    .await?;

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
