//! Seating: a new table needs a different player in every seat of its game.

use identity::PlayerId;
use proptest::{
    collection::hash_set,
    prelude::{Just, Strategy, any, prop_assert, proptest},
};
use shuftlib::tressette::{Config, Seat, Tressette};
use tables::NewTable;
use uuid::Uuid;

/// Every seat of tressette, in an arbitrary order, each held by a different player.
fn full_seating() -> impl Strategy<Value = Vec<(Seat, PlayerId)>> {
    let seats = Just(vec![Seat::North, Seat::East, Seat::South, Seat::West]).prop_shuffle();
    (seats, hash_set(any::<u128>(), 4)).prop_filter_map(
        "players that are not player ids",
        |(seats, players)| {
            let players = players
                .into_iter()
                .map(|bits| Uuid::from_u128(bits).to_string().parse())
                .collect::<Result<Vec<PlayerId>, _>>()
                .ok()?;
            Some(seats.into_iter().zip(players).collect())
        },
    )
}

proptest! {
    #[test]
    fn refuses_a_seating_missing_a_seat(seating in full_seating(), missing in 0..4usize) {
        let mut seating = seating;
        seating.remove(missing);

        let table = NewTable::<Tressette>::new(Config::default(), seating);

        prop_assert!(table.is_err(), "a seating missing a seat was accepted");
    }
}
