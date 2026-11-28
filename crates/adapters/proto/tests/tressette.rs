//! Tressette messages: converting between the protocol's types and shuftlib's.

use proptest::{
    prelude::{Just, Strategy, prop_assert_eq, prop_oneof, proptest},
    sample::subsequence,
};
use proto::shuftle::tressette::v1alpha1 as wire;
use shuftlib::tressette::{
    Config,
    declaration::{Declarations, Visibility, Window},
    signal::{Signal, Signals},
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
