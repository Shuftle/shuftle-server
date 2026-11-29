//! Tressette messages: converting between the protocol's types and shuftlib's.

use proptest::{
    prelude::{Just, Strategy, prop_assert, prop_assert_eq, prop_oneof, proptest},
    strategy::Union,
};
use proto::shuftle::{cards::v1alpha1 as cards_wire, tressette::v1alpha1 as wire};
use shuftlib::{
    testing::{action_strategy, config_strategy, deal_strategy, signal_strategy},
    tressette::{Action, Config, Deal, declaration::Declaration},
};

proptest! {
    #[test]
    fn configs_survive_the_protocol(config in config_strategy()) {
        let read = Config::try_from(wire::Config::from(config));

        prop_assert_eq!(read.ok(), Some(config));
    }
}

/// Numbers that no protocol enum ending at `last` gives a meaning: the unspecified zero,
/// negatives, and numbers past `last`.
fn meaningless(last: i32) -> impl Strategy<Value = i32> {
    prop_oneof![Just(0), i32::MIN..0, (last + 1)..=i32::MAX]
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
        value in meaningless(i32::from(wire::Signal::Ribusso)),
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

/// One way a client can break a tressette action.
#[derive(Debug, Clone, Copy)]
enum Defect {
    NoKind,
    NoCard,
    NoDeclaration,
    NoDeclarationKind,
    Suit(i32),
    Rank(i32),
    Signal(i32),
    DeclaredSuit(i32),
    DeclarableRank(i32),
}

/// A valid action with one defect that applies to it.
fn defective_action() -> impl Strategy<Value = (Action, Defect)> {
    action_strategy().prop_flat_map(|action| {
        let suit = || meaningless(i32::from(cards_wire::ItalianSuit::Clubs));
        let rank = || meaningless(i32::from(cards_wire::ItalianRank::King));
        let signal = || meaningless(i32::from(wire::Signal::Ribusso));
        let declarable_rank = || meaningless(i32::from(wire::DeclarableRank::Ace));
        let mut defects = vec![Just(Defect::NoKind).boxed()];
        match action {
            Action::Play(_) => defects.extend([
                Just(Defect::NoCard).boxed(),
                suit().prop_map(Defect::Suit).boxed(),
                rank().prop_map(Defect::Rank).boxed(),
            ]),
            Action::Lead { .. } => defects.extend([
                Just(Defect::NoCard).boxed(),
                suit().prop_map(Defect::Suit).boxed(),
                rank().prop_map(Defect::Rank).boxed(),
                signal().prop_map(Defect::Signal).boxed(),
            ]),
            Action::Declare(declaration) => {
                defects.extend([
                    Just(Defect::NoDeclaration).boxed(),
                    Just(Defect::NoDeclarationKind).boxed(),
                ]);
                match declaration {
                    Declaration::Napoli(_) => {
                        defects.push(suit().prop_map(Defect::DeclaredSuit).boxed());
                    }
                    Declaration::ThreeOfAKind { .. } => defects.extend([
                        suit().prop_map(Defect::DeclaredSuit).boxed(),
                        declarable_rank().prop_map(Defect::DeclarableRank).boxed(),
                    ]),
                    Declaration::FourOfAKind(_) => {
                        defects.push(declarable_rank().prop_map(Defect::DeclarableRank).boxed());
                    }
                }
            }
        }
        (Just(action), Union::new(defects))
    })
}

/// The kind of a declare action's declaration, if it has one.
fn declaration_kind(kind: &mut Option<wire::action::Kind>) -> Option<&mut wire::declaration::Kind> {
    match kind {
        Some(wire::action::Kind::Declare(declare)) => declare
            .declaration
            .as_mut()
            .and_then(|declaration| declaration.kind.as_mut()),
        _ => None,
    }
}

/// Applies `defect` to `action`; a defect that doesn't apply leaves it valid.
fn break_action(action: Action, defect: Defect) -> wire::Action {
    use wire::{action::Kind, declaration::Kind as DeclarationKind};

    let mut action = wire::Action::from(action);
    match (defect, &mut action.kind) {
        (Defect::NoKind, kind) => *kind = None,
        (
            Defect::NoCard,
            Some(Kind::Play(wire::Play { card }) | Kind::Lead(wire::Lead { card, .. })),
        ) => {
            *card = None;
        }
        (Defect::NoDeclaration, Some(Kind::Declare(declare))) => declare.declaration = None,
        (Defect::NoDeclarationKind, Some(Kind::Declare(declare))) => {
            if let Some(declaration) = declare.declaration.as_mut() {
                declaration.kind = None;
            }
        }
        (
            Defect::Suit(value),
            Some(
                Kind::Play(wire::Play { card: Some(card) })
                | Kind::Lead(wire::Lead {
                    card: Some(card), ..
                }),
            ),
        ) => card.suit = value,
        (
            Defect::Rank(value),
            Some(
                Kind::Play(wire::Play { card: Some(card) })
                | Kind::Lead(wire::Lead {
                    card: Some(card), ..
                }),
            ),
        ) => card.rank = value,
        (Defect::Signal(value), Some(Kind::Lead(lead))) => lead.signal = value,
        (Defect::DeclaredSuit(value), kind) => match declaration_kind(kind) {
            Some(DeclarationKind::Napoli(napoli)) => napoli.suit = value,
            Some(DeclarationKind::ThreeOfAKind(three)) => three.missing = value,
            _ => {}
        },
        (Defect::DeclarableRank(value), kind) => match declaration_kind(kind) {
            Some(DeclarationKind::ThreeOfAKind(three)) => three.rank = value,
            Some(DeclarationKind::FourOfAKind(four)) => four.rank = value,
            _ => {}
        },
        _ => {}
    }
    action
}

proptest! {
    #[test]
    fn refuses_malformed_actions((action, defect) in defective_action()) {
        let broken = break_action(action, defect);

        prop_assert!(Action::try_from(broken).is_err(), "an action with {defect:?} was accepted");
    }
}
