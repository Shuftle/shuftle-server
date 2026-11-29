//! Tressette messages: converting between the protocol's types and shuftlib's.

use proptest::prelude::{Just, Strategy, prop_assert, prop_assert_eq, prop_oneof, proptest};
use proto::shuftle::tressette::v1alpha1 as wire;
use shuftlib::{
    testing::{action_strategy, config_strategy, deal_strategy, signal_strategy},
    tressette::{Action, Config, Deal},
};

proptest! {
    #[test]
    fn configs_survive_the_protocol(config in config_strategy()) {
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
        config in config_strategy(),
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
    fn refuses_a_signal_listed_twice(config in config_strategy(), signal in signal_strategy()) {
        let mut config = wire::Config::from(config);
        let value = i32::from(wire::Signal::from(signal));
        config.signals.extend([value, value]);

        prop_assert!(Config::try_from(config).is_err(), "{signal} listed twice was accepted");
    }
}

proptest! {
    #[test]
    fn deals_survive_the_protocol(deal in deal_strategy()) {
        let read = Deal::try_from(wire::Deal::from(deal.clone()));

        prop_assert_eq!(read.ok(), Some(deal));
    }
}

proptest! {
    #[test]
    fn actions_survive_the_protocol(action in action_strategy()) {
        let read = Action::try_from(wire::Action::from(action));

        prop_assert_eq!(read.ok(), Some(action));
    }
}
