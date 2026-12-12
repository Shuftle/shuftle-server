//! Tressette messages: converting between the protocol's types and shuftlib's.

use std::num::TryFromIntError;

use anyhow::{Context, bail};
use proptest::{
    prelude::{Just, Strategy, prop_assert, prop_assert_eq, prop_oneof, proptest},
    strategy::Union,
    test_runner::TestCaseError,
};
use proto::shuftle::{cards::v1alpha1 as cards_wire, tressette::v1alpha1 as wire};
use shuftlib::{
    cards::italian::ItalianCard,
    engine::{Notice, Observation, Status, StepOf, UpdateSeenOf, Viewer, Waiting},
    testing::{
        action_strategy, config_strategy, deal_strategy, played_session_strategy, seat_strategy,
        signal_strategy, step_strategy,
    },
    tressette::{
        Action, Config, Deal, Event, Outcome, PerSeat, PerTeam, Seat, Team, Tressette,
        TressetteCard, View,
        declaration::{Declaration, DeclarationSeen},
        signal::Signal,
    },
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

proptest! {
    #[test]
    fn steps_survive_the_protocol(step in step_strategy()) {
        let read = StepOf::<Tressette>::try_from(wire::Step::from(step.clone()));

        prop_assert_eq!(read.ok(), Some(step));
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

/// A view as the protocol carries it, read back into shuftlib's types.
#[derive(Debug, PartialEq)]
struct ReadView {
    status: Status<Seat, Outcome>,
    hand: Vec<TressetteCard>,
    hand_sizes: PerSeat<usize>,
    trick: Option<(Seat, Vec<TressetteCard>, Option<Signal>)>,
    last_trick: Option<(Seat, Vec<TressetteCard>, Seat, Option<Signal>)>,
    tricks_taken: PerTeam<usize>,
    score: PerTeam<u8>,
    dealer: Option<Seat>,
    legal_cards: Vec<TressetteCard>,
    declarable: Vec<Declaration>,
    leads: Vec<(TressetteCard, Signal)>,
    declared: PerSeat<Vec<DeclarationSeen>>,
}

/// What reading `view` back from the protocol must give.
fn expected(view: &View) -> ReadView {
    ReadView {
        status: view.status(),
        hand: view.hand().to_vec(),
        hand_sizes: view.hand_sizes(),
        trick: view.trick().map(|trick| {
            let cards = trick.plays().map(|(_, card)| card).collect();
            (trick.leader(), cards, trick.signal())
        }),
        last_trick: view.last_trick().map(|trick| {
            let cards = trick.plays().map(|(_, card)| card).collect();
            (trick.leader(), cards, trick.taker(), trick.signal())
        }),
        tricks_taken: view.tricks_taken(),
        score: view.score(),
        dealer: view.dealer(),
        legal_cards: view.legal_cards().to_vec(),
        declarable: view.declarable().to_vec(),
        leads: view.leads().to_vec(),
        declared: view.declared().clone(),
    }
}

/// Reads a view the way the protocol documents its fields.
fn read_view(view: wire::View) -> anyhow::Result<ReadView> {
    Ok(ReadView {
        status: read_status(view.status.context("the view has no status")?)?,
        hand: read_cards(view.hand)?,
        hand_sizes: read_per_seat(view.hand_sizes.context("the view has no hand sizes")?)?,
        trick: view
            .trick
            .map(|trick| -> anyhow::Result<_> {
                Ok((
                    read_seat(trick.leader)?,
                    read_cards(trick.cards)?,
                    trick.signal.map(read_signal).transpose()?,
                ))
            })
            .transpose()?,
        last_trick: view
            .last_trick
            .map(|trick| -> anyhow::Result<_> {
                Ok((
                    read_seat(trick.leader)?,
                    read_cards(trick.cards)?,
                    read_seat(trick.taker)?,
                    trick.signal.map(read_signal).transpose()?,
                ))
            })
            .transpose()?,
        tricks_taken: read_per_team(view.tricks_taken.context("the view has no tricks taken")?)?,
        score: read_per_team(view.score.context("the view has no score")?)?,
        dealer: view.dealer.map(read_seat).transpose()?,
        legal_cards: read_cards(view.legal_cards)?,
        declarable: view
            .declarable
            .into_iter()
            .map(Declaration::try_from)
            .collect::<Result<_, _>>()?,
        leads: view
            .leads
            .into_iter()
            .map(|lead| -> anyhow::Result<_> {
                let card = lead.card.context("a lead option has no card")?;
                Ok((read_card(card)?, read_signal(lead.signal)?))
            })
            .collect::<anyhow::Result<_>>()?,
        declared: read_declared(view.declared.context("the view has no declarations")?)?,
    })
}

fn read_status(status: wire::Status) -> anyhow::Result<Status<Seat, Outcome>> {
    Ok(match status.kind.context("the status has no kind")? {
        wire::status::Kind::AwaitingDeal(_) => Status::Chance,
        wire::status::Kind::ToAct(to_act) => {
            let seats = to_act
                .seats
                .into_iter()
                .map(read_seat)
                .collect::<anyhow::Result<Vec<_>>>()?;
            Status::ToAct(Waiting::new(seats).context("no seat is waited on, or one twice")?)
        }
        wire::status::Kind::Over(over) => {
            let outcome = over.outcome.context("the game is over with no outcome")?;
            Status::Over(Outcome {
                winner: read_team(outcome.winner)?,
                score: read_per_team(outcome.score.context("the outcome has no score")?)?,
                forfeited: outcome.forfeited.map(read_seat).transpose()?,
            })
        }
    })
}

fn read_seat(value: i32) -> anyhow::Result<Seat> {
    Ok(Seat::try_from(wire::Seat::try_from(value)?)?)
}

fn read_team(value: i32) -> anyhow::Result<Team> {
    match wire::Team::try_from(value)? {
        wire::Team::Unspecified => bail!("the team is unspecified"),
        wire::Team::NorthSouth => Ok(Team::NorthSouth),
        wire::Team::EastWest => Ok(Team::EastWest),
    }
}

fn read_signal(value: i32) -> anyhow::Result<Signal> {
    Ok(Signal::try_from(wire::Signal::try_from(value)?)?)
}

fn read_card(card: cards_wire::ItalianCard) -> anyhow::Result<TressetteCard> {
    Ok(ItalianCard::try_from(card)?.into())
}

fn read_cards(cards: Vec<cards_wire::ItalianCard>) -> anyhow::Result<Vec<TressetteCard>> {
    cards.into_iter().map(read_card).collect()
}

fn read_per_seat(counts: wire::PerSeat) -> anyhow::Result<PerSeat<usize>> {
    Ok(PerSeat {
        north: counts.north.try_into()?,
        east: counts.east.try_into()?,
        south: counts.south.try_into()?,
        west: counts.west.try_into()?,
    })
}

fn read_per_team<T: TryFrom<u32, Error = TryFromIntError>>(
    counts: wire::PerTeam,
) -> anyhow::Result<PerTeam<T>> {
    Ok(PerTeam {
        north_south: counts.north_south.try_into()?,
        east_west: counts.east_west.try_into()?,
    })
}

fn read_declared(
    declared: wire::DeclarationsPerSeat,
) -> anyhow::Result<PerSeat<Vec<DeclarationSeen>>> {
    let seen = |declarations: Vec<wire::DeclarationSeen>| {
        declarations
            .into_iter()
            .map(read_seen)
            .collect::<anyhow::Result<Vec<_>>>()
    };
    Ok(PerSeat {
        north: seen(declared.north)?,
        east: seen(declared.east)?,
        south: seen(declared.south)?,
        west: seen(declared.west)?,
    })
}

fn read_seen(seen: wire::DeclarationSeen) -> anyhow::Result<DeclarationSeen> {
    Ok(
        match seen.kind.context("the declaration seen has no kind")? {
            wire::declaration_seen::Kind::Exact(declaration) => {
                DeclarationSeen::Exact(declaration.try_into()?)
            }
            wire::declaration_seen::Kind::Hidden(hidden) => DeclarationSeen::Hidden {
                points: hidden.points.try_into()?,
            },
        },
    )
}

/// Anyone looking at a game: one of the seats, or a spectator.
fn viewer() -> impl Strategy<Value = Viewer<Seat>> {
    prop_oneof![
        seat_strategy().prop_map(Viewer::Seat),
        Just(Viewer::Spectator)
    ]
}

proptest! {
    #[test]
    fn views_survive_the_protocol(session in played_session_strategy(), viewer in viewer()) {
        let view = match viewer {
            Viewer::Seat(seat) => session.observe(seat),
            Viewer::Spectator => session.spectate(),
        };
        let expected = expected(&view);
        let read = wire::View::try_from(view)
            .and_then(read_view)
            .map_err(|error| TestCaseError::fail(format!("{error:#}")))?;

        prop_assert_eq!(read.status, expected.status);
        prop_assert_eq!(read.hand, expected.hand);
        prop_assert_eq!(read.hand_sizes, expected.hand_sizes);
        prop_assert_eq!(read.trick, expected.trick);
        prop_assert_eq!(read.last_trick, expected.last_trick);
        prop_assert_eq!(read.tricks_taken, expected.tricks_taken);
        prop_assert_eq!(read.score, expected.score);
        prop_assert_eq!(read.dealer, expected.dealer);
        prop_assert_eq!(read.legal_cards, expected.legal_cards);
        prop_assert_eq!(read.declarable, expected.declarable);
        prop_assert_eq!(read.leads, expected.leads);
        prop_assert_eq!(read.declared, expected.declared);
    }
}

/// An update as read back from the protocol, with completed tricks as their parts.
#[derive(Debug, PartialEq)]
struct ReadUpdate {
    notice: Notice<Seat>,
    events: Vec<ReadEvent>,
}

/// A tressette event as read back from the protocol, with a completed trick as its parts.
#[derive(Debug, PartialEq)]
enum ReadEvent {
    HandDealt {
        dealer: Seat,
    },
    CardsReceived {
        cards: Vec<TressetteCard>,
    },
    CardPlayed {
        seat: Seat,
        card: TressetteCard,
    },
    Signalled {
        seat: Seat,
        signal: Signal,
    },
    Declared {
        seat: Seat,
        declaration: DeclarationSeen,
    },
    TrickTaken {
        leader: Seat,
        cards: Vec<TressetteCard>,
        taker: Seat,
        signal: Option<Signal>,
    },
    HandScored {
        points: PerTeam<u8>,
        score: PerTeam<u8>,
    },
    Forfeited {
        seat: Seat,
    },
    GameWon {
        winner: Team,
    },
}

/// What reading `update` back from the protocol must give.
fn expected_update(update: &UpdateSeenOf<Tressette>) -> ReadUpdate {
    ReadUpdate {
        notice: *update.notice(),
        events: update.events().iter().map(expected_event).collect(),
    }
}

/// What reading `event` back from the protocol must give.
fn expected_event(event: &Event) -> ReadEvent {
    match event {
        &Event::HandDealt { dealer } => ReadEvent::HandDealt { dealer },
        Event::CardsReceived { cards } => ReadEvent::CardsReceived {
            cards: cards.to_vec(),
        },
        &Event::CardPlayed { seat, card } => ReadEvent::CardPlayed { seat, card },
        &Event::Signalled { seat, signal } => ReadEvent::Signalled { seat, signal },
        &Event::Declared { seat, declaration } => ReadEvent::Declared { seat, declaration },
        Event::TrickTaken { trick } => ReadEvent::TrickTaken {
            leader: trick.leader(),
            cards: trick.cards().to_vec(),
            taker: trick.taker(),
            signal: trick.signal(),
        },
        &Event::HandScored { points, score } => ReadEvent::HandScored { points, score },
        &Event::Forfeited { seat } => ReadEvent::Forfeited { seat },
        &Event::GameWon { winner } => ReadEvent::GameWon { winner },
    }
}

/// Reads an update the way the protocol documents its fields.
fn read_update(update: wire::Update) -> anyhow::Result<ReadUpdate> {
    let notice = match update
        .notice
        .context("the update has no notice")?
        .kind
        .context("the notice has no kind")?
    {
        wire::notice::Kind::Chance(_) => Notice::Chance,
        wire::notice::Kind::Acted(acted) => Notice::Acted {
            seat: read_seat(acted.seat)?,
        },
        wire::notice::Kind::Forfeit(forfeit) => Notice::Forfeited {
            seat: read_seat(forfeit.seat)?,
        },
    };
    Ok(ReadUpdate {
        notice,
        events: update
            .events
            .into_iter()
            .map(read_event)
            .collect::<anyhow::Result<_>>()?,
    })
}

/// Reads an event the way the protocol documents its fields.
fn read_event(event: wire::Event) -> anyhow::Result<ReadEvent> {
    use wire::event::Kind;
    Ok(match event.kind.context("the event has no kind")? {
        Kind::HandDealt(dealt) => ReadEvent::HandDealt {
            dealer: read_seat(dealt.dealer)?,
        },
        Kind::CardsReceived(received) => ReadEvent::CardsReceived {
            cards: read_cards(received.cards)?,
        },
        Kind::CardPlayed(played) => ReadEvent::CardPlayed {
            seat: read_seat(played.seat)?,
            card: read_card(played.card.context("the card played is missing")?)?,
        },
        Kind::Signalled(signalled) => ReadEvent::Signalled {
            seat: read_seat(signalled.seat)?,
            signal: read_signal(signalled.signal)?,
        },
        Kind::Declared(declared) => ReadEvent::Declared {
            seat: read_seat(declared.seat)?,
            declaration: read_seen(declared.seen.context("the declaration is missing")?)?,
        },
        Kind::TrickTaken(taken) => {
            let trick = taken.trick.context("the trick taken is missing")?;
            ReadEvent::TrickTaken {
                leader: read_seat(trick.leader)?,
                cards: read_cards(trick.cards)?,
                taker: read_seat(trick.taker)?,
                signal: trick.signal.map(read_signal).transpose()?,
            }
        }
        Kind::HandScored(scored) => ReadEvent::HandScored {
            points: read_per_team(scored.points.context("the hand's points are missing")?)?,
            score: read_per_team(scored.score.context("the game's score is missing")?)?,
        },
        Kind::Forfeited(forfeited) => ReadEvent::Forfeited {
            seat: read_seat(forfeited.seat)?,
        },
        Kind::GameWon(won) => ReadEvent::GameWon {
            winner: read_team(won.winner)?,
        },
    })
}

proptest! {
    #[test]
    fn updates_survive_the_protocol(session in played_session_strategy(), viewer in viewer()) {
        let updates = session
            .updates_for(viewer, 0)
            .map_err(|error| TestCaseError::fail(format!("{error:#}")))?;
        for update in updates {
            let expected = expected_update(&update);
            let read = read_update(wire::Update::from(update))
                .map_err(|error| TestCaseError::fail(format!("{error:#}")))?;
            prop_assert_eq!(read, expected);
        }
    }
}
