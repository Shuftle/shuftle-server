//! Tressette messages: converting between the protocol's types and shuftlib's.

use proptest::{
    prelude::{Just, Strategy, prop_assert, prop_assert_eq, prop_oneof, proptest},
    sample::{select, subsequence},
};
use proto::shuftle::tressette::v1alpha1 as wire;
use shuftlib::{
    cards::deck::Deck,
    tressette::{
        Config, Deal, PerSeat, Seat, TressetteCard,
        declaration::{Declarations, Visibility, Window},
        signal::{Signal, Signals},
    },
};

/// Any rules a tressette game can be played with.
fn config() -> impl Strategy<Value = Config> {
    let window = prop_oneof![Just(Window::FirstTrick), Just(Window::FirstThreeTricks)];
    let visibility = prop_oneof![Just(Visibility::Anonymous), Just(Visibility::Exact)];
    let signals = subsequence(Signal::ALL.to_vec(), 0..=Signal::ALL.len());
    (window, visibility, signals).prop_map(|(window, visibility, signals)| Config {
        declarations: Declarations { window, visibility },
        signals: Signals::only(signals),
    })
}

proptest! {
    #[test]
    fn configs_survive_the_protocol(config in config()) {
        let read = Config::try_from(wire::Config::from(config));

        prop_assert_eq!(read.ok(), Some(config));
    }
}

/// Numbers that no protocol enum in a tressette config gives a meaning: the unspecified zero,
/// negatives, and numbers past every enum's last value.
fn meaningless() -> impl Strategy<Value = i32> {
    prop_oneof![Just(0), i32::MIN..0, 6..=i32::MAX]
}

/// Which enum of a config holds a meaningless number.
#[derive(Debug, Clone, Copy)]
enum Field {
    Window,
    Visibility,
    Signal,
}

proptest! {
    #[test]
    fn refuses_meaningless_enum_values(
        config in config(),
        field in prop_oneof![Just(Field::Window), Just(Field::Visibility), Just(Field::Signal)],
        value in meaningless(),
    ) {
        let mut config = wire::Config::from(config);
        match (field, config.declarations.as_mut()) {
            (Field::Window, Some(declarations)) => declarations.window = value,
            (Field::Visibility, Some(declarations)) => declarations.visibility = value,
            (Field::Signal, _) => config.signals.push(value),
            (_, None) => {}
        }

        prop_assert!(Config::try_from(config).is_err(), "a meaningless {field:?} was accepted");
    }
}

proptest! {
    #[test]
    fn refuses_a_signal_listed_twice(config in config(), signal in select(Signal::ALL.to_vec())) {
        let mut config = wire::Config::from(config);
        let value = i32::from(wire::Signal::from(signal));
        config.signals.extend([value, value]);

        prop_assert!(Config::try_from(config).is_err(), "{signal} listed twice was accepted");
    }
}

/// Any deal: a dealer and the whole deck shuffled into four hands.
fn deal() -> impl Strategy<Value = Deal> {
    let deck: Vec<TressetteCard> = Deck::italian()
        .into_iter()
        .map(TressetteCard::from)
        .collect();
    let hand_size = deck.len() / Seat::ALL.len();
    (select(Seat::ALL.to_vec()), Just(deck).prop_shuffle()).prop_filter_map(
        "the whole deck makes a deal",
        move |(dealer, deck)| {
            let mut hands = deck.chunks(hand_size).map(<[TressetteCard]>::to_vec);
            Deal::new(
                dealer,
                PerSeat::from_fn(|_| hands.next().unwrap_or_default()),
            )
            .ok()
        },
    )
}

proptest! {
    #[test]
    fn deals_survive_the_protocol(deal in deal()) {
        let read = Deal::try_from(wire::Deal::from(deal.clone()));

        prop_assert_eq!(read.ok(), Some(deal));
    }
}
