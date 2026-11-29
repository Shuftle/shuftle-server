//! Seating: a new table needs a different player in every seat of its game.

use identity::PlayerId;
use proptest::{
    collection::hash_set,
    prelude::{Just, Strategy, any, prop_assert, proptest},
};
use shuftlib::tressette::{Config, Seat, Tressette};
use tables::NewTable;
use uuid::Uuid;

/// The seats of tressette, in an arbitrary order.
fn seats() -> impl Strategy<Value = Vec<Seat>> {
    Just(vec![Seat::North, Seat::East, Seat::South, Seat::West]).prop_shuffle()
}

/// `count` different players.
fn players(count: usize) -> impl Strategy<Value = Vec<PlayerId>> {
    hash_set(any::<u128>(), count).prop_filter_map("players that are not player ids", |bits| {
        bits.into_iter()
            .map(|bits| Uuid::from_u128(bits).to_string().parse())
            .collect::<Result<Vec<PlayerId>, _>>()
            .ok()
    })
}

/// Every seat of tressette, in an arbitrary order, each held by a different player.
fn full_seating() -> impl Strategy<Value = Vec<(Seat, PlayerId)>> {
    (seats(), players(4)).prop_map(|(seats, players)| seats.into_iter().zip(players).collect())
}

proptest! {
    #[test]
    fn refuses_a_seating_missing_a_seat(seating in full_seating(), missing in 0..4usize) {
        let mut seating = seating;
        seating.remove(missing);

        let table = NewTable::<Tressette>::new(Config::default(), seating);

        prop_assert!(table.is_err(), "a seating missing a seat was accepted");
    }

    #[test]
    fn refuses_a_seating_repeating_a_seat(
        seats in seats(),
        players in players(5),
        repeated in 0..4usize,
    ) {
        let mut seating: Vec<_> = seats.iter().copied().zip(players.iter().copied()).collect();
        seating.extend(seats.get(repeated).copied().zip(players.last().copied()));

        let table = NewTable::<Tressette>::new(Config::default(), seating);

        prop_assert!(table.is_err(), "a seating repeating a seat was accepted");
    }

    #[test]
    fn refuses_a_seating_with_a_player_in_two_seats(
        seating in full_seating(),
        twice in 0..4usize,
        other in 1..4usize,
    ) {
        let mut seating = seating;
        let player = seating.get(twice).map(|&(_, player)| player);
        if let (Some(player), Some(entry)) = (player, seating.get_mut((twice + other) % 4)) {
            entry.1 = player;
        }

        let table = NewTable::<Tressette>::new(Config::default(), seating);

        prop_assert!(table.is_err(), "a seating with a player in two seats was accepted");
    }
}
