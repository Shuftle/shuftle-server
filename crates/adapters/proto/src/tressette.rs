//! Conversions between tressette's protocol messages and shuftlib's types.

use anyhow::Context;
use shuftlib::{
    cards::italian::ItalianCard,
    engine::{Notice, Observation, Status, Step, StepOf, UpdateSeenOf},
    tressette::{
        Action, CompletedTrick, Config, Deal, Event, HAND_SIZE, Outcome, PerSeat, PerTeam, Seat,
        Team, Tressette, TressetteCard, Trick, View,
        declaration::{
            DeclarableRank, Declaration, DeclarationSeen, Declarations, Visibility, Window,
        },
        signal::{Signal, Signals},
    },
};

use crate::{
    Invalid,
    cards::suit,
    shuftle::{cards::v1alpha1 as cards_wire, tressette::v1alpha1 as wire},
};

impl From<Config> for wire::Config {
    fn from(config: Config) -> Self {
        Self {
            declarations: Some(wire::Declarations {
                window: wire::DeclarationWindow::from(config.declarations.window).into(),
                visibility: wire::DeclarationVisibility::from(config.declarations.visibility)
                    .into(),
            }),
            signals: config
                .signals
                .iter()
                .map(|signal| wire::Signal::from(signal).into())
                .collect(),
        }
    }
}

impl TryFrom<wire::Config> for Config {
    type Error = Invalid;

    fn try_from(config: wire::Config) -> Result<Self, Self::Error> {
        let declarations = config
            .declarations
            .ok_or_else(|| Invalid("the tressette config has no declarations".to_owned()))?;
        let mut signals = Vec::with_capacity(config.signals.len());
        for value in config.signals {
            let signal = signal(value)?;
            if signals.contains(&signal) {
                return Err(Invalid(format!("the signal {signal} is listed twice")));
            }
            signals.push(signal);
        }
        Ok(Self {
            declarations: Declarations {
                window: Window::try_from(
                    wire::DeclarationWindow::try_from(declarations.window).map_err(|_| {
                        Invalid(format!(
                            "{} is not a declaration window",
                            declarations.window
                        ))
                    })?,
                )?,
                visibility: Visibility::try_from(
                    wire::DeclarationVisibility::try_from(declarations.visibility).map_err(
                        |_| {
                            Invalid(format!(
                                "{} is not a declaration visibility",
                                declarations.visibility
                            ))
                        },
                    )?,
                )?,
            },
            signals: Signals::only(signals),
        })
    }
}

impl From<Window> for wire::DeclarationWindow {
    fn from(window: Window) -> Self {
        match window {
            Window::FirstTrick => Self::FirstTrick,
            Window::FirstThreeTricks => Self::FirstThreeTricks,
        }
    }
}

impl TryFrom<wire::DeclarationWindow> for Window {
    type Error = Invalid;

    fn try_from(window: wire::DeclarationWindow) -> Result<Self, Self::Error> {
        match window {
            wire::DeclarationWindow::Unspecified => {
                Err(Invalid("the declaration window is unspecified".to_owned()))
            }
            wire::DeclarationWindow::FirstTrick => Ok(Self::FirstTrick),
            wire::DeclarationWindow::FirstThreeTricks => Ok(Self::FirstThreeTricks),
        }
    }
}

impl From<Visibility> for wire::DeclarationVisibility {
    fn from(visibility: Visibility) -> Self {
        match visibility {
            Visibility::Anonymous => Self::Anonymous,
            Visibility::Exact => Self::Exact,
        }
    }
}

impl TryFrom<wire::DeclarationVisibility> for Visibility {
    type Error = Invalid;

    fn try_from(visibility: wire::DeclarationVisibility) -> Result<Self, Self::Error> {
        match visibility {
            wire::DeclarationVisibility::Unspecified => Err(Invalid(
                "the declaration visibility is unspecified".to_owned(),
            )),
            wire::DeclarationVisibility::Anonymous => Ok(Self::Anonymous),
            wire::DeclarationVisibility::Exact => Ok(Self::Exact),
        }
    }
}

impl From<Signal> for wire::Signal {
    fn from(signal: Signal) -> Self {
        match signal {
            Signal::Volo => Self::Volo,
            Signal::Altra => Self::Altra,
            Signal::Striscio => Self::Striscio,
            Signal::Busso => Self::Busso,
            Signal::Ribusso => Self::Ribusso,
        }
    }
}

impl TryFrom<wire::Signal> for Signal {
    type Error = Invalid;

    fn try_from(signal: wire::Signal) -> Result<Self, Self::Error> {
        match signal {
            wire::Signal::Unspecified => Err(Invalid("the signal is unspecified".to_owned())),
            wire::Signal::Volo => Ok(Self::Volo),
            wire::Signal::Altra => Ok(Self::Altra),
            wire::Signal::Striscio => Ok(Self::Striscio),
            wire::Signal::Busso => Ok(Self::Busso),
            wire::Signal::Ribusso => Ok(Self::Ribusso),
        }
    }
}

impl From<Deal> for wire::Deal {
    fn from(deal: Deal) -> Self {
        let (dealer, hands) = deal.into_parts();
        let hand = |cards: [TressetteCard; HAND_SIZE]| wire::Hand {
            cards: cards
                .into_iter()
                .map(|card| ItalianCard::from(card).into())
                .collect(),
        };
        Self {
            dealer: wire::Seat::from(dealer).into(),
            north: Some(hand(hands.north)),
            east: Some(hand(hands.east)),
            south: Some(hand(hands.south)),
            west: Some(hand(hands.west)),
        }
    }
}

impl TryFrom<wire::Deal> for Deal {
    type Error = Invalid;

    fn try_from(deal: wire::Deal) -> Result<Self, Self::Error> {
        let dealer = seat(deal.dealer)?;
        let hands = PerSeat {
            north: cards(Seat::North, deal.north)?,
            east: cards(Seat::East, deal.east)?,
            south: cards(Seat::South, deal.south)?,
            west: cards(Seat::West, deal.west)?,
        };
        Self::new(dealer, hands).map_err(|repeated| Invalid(repeated.to_string()))
    }
}

/// Reads the cards dealt to `seat`; a missing hand holds none.
fn cards(seat: Seat, hand: Option<wire::Hand>) -> Result<[TressetteCard; HAND_SIZE], Invalid> {
    let cards = hand
        .unwrap_or_default()
        .cards
        .into_iter()
        .map(|card| ItalianCard::try_from(card).map(TressetteCard::from))
        .collect::<Result<Vec<_>, _>>()?;
    let held = cards.len();
    cards
        .try_into()
        .map_err(|_| Invalid(format!("{seat} is dealt {held} cards, not {HAND_SIZE}")))
}

impl From<StepOf<Tressette>> for wire::Step {
    fn from(step: StepOf<Tressette>) -> Self {
        let kind = match step {
            Step::Chance(deal) => wire::step::Kind::Deal(deal.into()),
            Step::Act { seat, action } => wire::step::Kind::Act(wire::Act {
                seat: wire::Seat::from(seat).into(),
                action: Some(action.into()),
            }),
            Step::Forfeit { seat } => wire::step::Kind::Forfeit(wire::Forfeit {
                seat: wire::Seat::from(seat).into(),
            }),
        };
        Self { kind: Some(kind) }
    }
}

impl TryFrom<wire::Step> for StepOf<Tressette> {
    type Error = Invalid;

    fn try_from(step: wire::Step) -> Result<Self, Self::Error> {
        match step.kind {
            None => Err(Invalid("the step has no kind".to_owned())),
            Some(wire::step::Kind::Deal(deal)) => Ok(Self::Chance(deal.try_into()?)),
            Some(wire::step::Kind::Act(act)) => Ok(Self::Act {
                seat: seat(act.seat)?,
                action: act
                    .action
                    .ok_or_else(|| Invalid("the act step has no action".to_owned()))?
                    .try_into()?,
            }),
            Some(wire::step::Kind::Forfeit(forfeit)) => Ok(Self::Forfeit {
                seat: seat(forfeit.seat)?,
            }),
        }
    }
}

impl From<Seat> for wire::Seat {
    fn from(seat: Seat) -> Self {
        match seat {
            Seat::North => Self::North,
            Seat::East => Self::East,
            Seat::South => Self::South,
            Seat::West => Self::West,
        }
    }
}

impl TryFrom<wire::Seat> for Seat {
    type Error = Invalid;

    fn try_from(seat: wire::Seat) -> Result<Self, Self::Error> {
        match seat {
            wire::Seat::Unspecified => Err(Invalid("the seat is unspecified".to_owned())),
            wire::Seat::North => Ok(Self::North),
            wire::Seat::East => Ok(Self::East),
            wire::Seat::South => Ok(Self::South),
            wire::Seat::West => Ok(Self::West),
        }
    }
}

impl From<Action> for wire::Action {
    fn from(action: Action) -> Self {
        let kind = match action {
            Action::Play(card) => wire::action::Kind::Play(wire::Play {
                card: Some(ItalianCard::from(card).into()),
            }),
            Action::Declare(declaration) => wire::action::Kind::Declare(wire::Declare {
                declaration: Some(declaration.into()),
            }),
            Action::Lead { card, signal } => wire::action::Kind::Lead(wire::Lead {
                card: Some(ItalianCard::from(card).into()),
                signal: wire::Signal::from(signal).into(),
            }),
        };
        Self { kind: Some(kind) }
    }
}

impl TryFrom<wire::Action> for Action {
    type Error = Invalid;

    fn try_from(action: wire::Action) -> Result<Self, Self::Error> {
        match action.kind {
            None => Err(Invalid("the action has no kind".to_owned())),
            Some(wire::action::Kind::Play(play)) => Ok(Self::Play(card(play.card, "play")?)),
            Some(wire::action::Kind::Declare(declare)) => Ok(Self::Declare(
                declare
                    .declaration
                    .ok_or_else(|| Invalid("the declare action has no declaration".to_owned()))?
                    .try_into()?,
            )),
            Some(wire::action::Kind::Lead(lead)) => Ok(Self::Lead {
                card: card(lead.card, "lead")?,
                signal: signal(lead.signal)?,
            }),
        }
    }
}

/// Reads the card of a `kind` action.
fn card(card: Option<cards_wire::ItalianCard>, kind: &str) -> Result<TressetteCard, Invalid> {
    let card = card.ok_or_else(|| Invalid(format!("the {kind} action has no card")))?;
    Ok(ItalianCard::try_from(card)?.into())
}

/// Reads a protocol seat.
fn seat(value: i32) -> Result<Seat, Invalid> {
    Seat::try_from(
        wire::Seat::try_from(value).map_err(|_| Invalid(format!("{value} is not a seat")))?,
    )
}

/// Reads a protocol signal.
fn signal(value: i32) -> Result<Signal, Invalid> {
    Signal::try_from(
        wire::Signal::try_from(value).map_err(|_| Invalid(format!("{value} is not a signal")))?,
    )
}

impl From<Declaration> for wire::Declaration {
    fn from(declaration: Declaration) -> Self {
        let kind = match declaration {
            Declaration::Napoli(suit) => wire::declaration::Kind::Napoli(wire::Napoli {
                suit: cards_wire::ItalianSuit::from(suit).into(),
            }),
            Declaration::ThreeOfAKind { rank, missing } => {
                wire::declaration::Kind::ThreeOfAKind(wire::ThreeOfAKind {
                    rank: wire::DeclarableRank::from(rank).into(),
                    missing: cards_wire::ItalianSuit::from(missing).into(),
                })
            }
            Declaration::FourOfAKind(rank) => {
                wire::declaration::Kind::FourOfAKind(wire::FourOfAKind {
                    rank: wire::DeclarableRank::from(rank).into(),
                })
            }
        };
        Self { kind: Some(kind) }
    }
}

impl TryFrom<wire::Declaration> for Declaration {
    type Error = Invalid;

    fn try_from(declaration: wire::Declaration) -> Result<Self, Self::Error> {
        match declaration.kind {
            None => Err(Invalid("the declaration has no kind".to_owned())),
            Some(wire::declaration::Kind::Napoli(napoli)) => Ok(Self::Napoli(suit(napoli.suit)?)),
            Some(wire::declaration::Kind::ThreeOfAKind(three)) => Ok(Self::ThreeOfAKind {
                rank: declarable_rank(three.rank)?,
                missing: suit(three.missing)?,
            }),
            Some(wire::declaration::Kind::FourOfAKind(four)) => {
                Ok(Self::FourOfAKind(declarable_rank(four.rank)?))
            }
        }
    }
}

/// Reads a protocol declarable rank.
fn declarable_rank(value: i32) -> Result<DeclarableRank, Invalid> {
    DeclarableRank::try_from(
        wire::DeclarableRank::try_from(value)
            .map_err(|_| Invalid(format!("{value} is not a declarable rank")))?,
    )
}

impl From<DeclarableRank> for wire::DeclarableRank {
    fn from(rank: DeclarableRank) -> Self {
        match rank {
            DeclarableRank::Three => Self::Three,
            DeclarableRank::Two => Self::Two,
            DeclarableRank::Ace => Self::Ace,
        }
    }
}

impl TryFrom<wire::DeclarableRank> for DeclarableRank {
    type Error = Invalid;

    fn try_from(rank: wire::DeclarableRank) -> Result<Self, Self::Error> {
        match rank {
            wire::DeclarableRank::Unspecified => {
                Err(Invalid("the declarable rank is unspecified".to_owned()))
            }
            wire::DeclarableRank::Three => Ok(Self::Three),
            wire::DeclarableRank::Two => Ok(Self::Two),
            wire::DeclarableRank::Ace => Ok(Self::Ace),
        }
    }
}

impl TryFrom<View> for wire::View {
    type Error = anyhow::Error;

    fn try_from(view: View) -> Result<Self, Self::Error> {
        let hand_size = |seat: Seat| {
            let size = view.hand_sizes()[seat];
            u32::try_from(size).with_context(|| {
                format!(
                    "{seat}'s hand size {size} should fit a u32, as a hand holds at most \
                     {HAND_SIZE} cards. This is a bug."
                )
            })
        };
        let tricks_taken = |team: Team| {
            let tricks = view.tricks_taken()[team];
            u32::try_from(tricks).with_context(|| {
                format!(
                    "{team}'s {tricks} tricks taken should fit a u32, as a hand has at most \
                     {HAND_SIZE} tricks. This is a bug."
                )
            })
        };
        let declared = |seat: Seat| {
            view.declared()[seat]
                .iter()
                .map(|&seen| seen.into())
                .collect()
        };
        Ok(Self {
            status: Some(view.status().into()),
            hand: wire_cards(view.hand().iter().copied()),
            hand_sizes: Some(wire::PerSeat {
                north: hand_size(Seat::North)?,
                east: hand_size(Seat::East)?,
                south: hand_size(Seat::South)?,
                west: hand_size(Seat::West)?,
            }),
            trick: view.trick().map(Into::into),
            last_trick: view.last_trick().map(Into::into),
            tricks_taken: Some(wire::PerTeam {
                north_south: tricks_taken(Team::NorthSouth)?,
                east_west: tricks_taken(Team::EastWest)?,
            }),
            score: Some(points(view.score())),
            dealer: view.dealer().map(|seat| wire::Seat::from(seat).into()),
            legal_cards: wire_cards(view.legal_cards().iter().copied()),
            declarable: view
                .declarable()
                .iter()
                .map(|&declaration| declaration.into())
                .collect(),
            leads: view
                .leads()
                .iter()
                .map(|&(card, signal)| wire::LeadOption {
                    card: Some(ItalianCard::from(card).into()),
                    signal: wire::Signal::from(signal).into(),
                })
                .collect(),
            declared: Some(wire::DeclarationsPerSeat {
                north: declared(Seat::North),
                east: declared(Seat::East),
                south: declared(Seat::South),
                west: declared(Seat::West),
            }),
        })
    }
}

/// `cards` as the protocol's cards.
fn wire_cards(cards: impl IntoIterator<Item = TressetteCard>) -> Vec<cards_wire::ItalianCard> {
    cards
        .into_iter()
        .map(|card| ItalianCard::from(card).into())
        .collect()
}

/// Points per team as the protocol carries them.
fn points(points: PerTeam<u8>) -> wire::PerTeam {
    wire::PerTeam {
        north_south: points.north_south.into(),
        east_west: points.east_west.into(),
    }
}

impl From<Status<Seat, Outcome>> for wire::Status {
    fn from(status: Status<Seat, Outcome>) -> Self {
        let kind = match status {
            Status::Chance => wire::status::Kind::AwaitingDeal(wire::AwaitingDeal {}),
            Status::ToAct(seats) => wire::status::Kind::ToAct(wire::ToAct {
                seats: seats
                    .as_slice()
                    .iter()
                    .map(|&seat| wire::Seat::from(seat).into())
                    .collect(),
            }),
            Status::Over(outcome) => wire::status::Kind::Over(wire::Over {
                outcome: Some(outcome.into()),
            }),
        };
        Self { kind: Some(kind) }
    }
}

impl From<Outcome> for wire::Outcome {
    fn from(outcome: Outcome) -> Self {
        Self {
            winner: wire::Team::from(outcome.winner).into(),
            score: Some(points(outcome.score)),
            forfeited: outcome.forfeited.map(|seat| wire::Seat::from(seat).into()),
        }
    }
}

impl From<Team> for wire::Team {
    fn from(team: Team) -> Self {
        match team {
            Team::NorthSouth => Self::NorthSouth,
            Team::EastWest => Self::EastWest,
        }
    }
}

impl From<&Trick> for wire::Trick {
    fn from(trick: &Trick) -> Self {
        Self {
            leader: wire::Seat::from(trick.leader()).into(),
            cards: wire_cards(trick.plays().map(|(_, card)| card)),
            signal: trick
                .signal()
                .map(|signal| wire::Signal::from(signal).into()),
        }
    }
}

impl From<&CompletedTrick> for wire::CompletedTrick {
    fn from(trick: &CompletedTrick) -> Self {
        Self {
            leader: wire::Seat::from(trick.leader()).into(),
            cards: wire_cards(trick.cards()),
            taker: wire::Seat::from(trick.taker()).into(),
            signal: trick
                .signal()
                .map(|signal| wire::Signal::from(signal).into()),
        }
    }
}

impl From<DeclarationSeen> for wire::DeclarationSeen {
    fn from(seen: DeclarationSeen) -> Self {
        let kind = match seen {
            DeclarationSeen::Exact(declaration) => {
                wire::declaration_seen::Kind::Exact(declaration.into())
            }
            DeclarationSeen::Hidden { points } => {
                wire::declaration_seen::Kind::Hidden(wire::HiddenDeclaration {
                    points: points.into(),
                })
            }
        };
        Self { kind: Some(kind) }
    }
}

impl From<UpdateSeenOf<Tressette>> for wire::Update {
    fn from(update: UpdateSeenOf<Tressette>) -> Self {
        Self {
            notice: Some((*update.notice()).into()),
            events: update.events().iter().map(Into::into).collect(),
        }
    }
}

impl From<Notice<Seat>> for wire::Notice {
    fn from(notice: Notice<Seat>) -> Self {
        let kind = match notice {
            Notice::Chance => wire::notice::Kind::Chance(wire::ChanceNotice {}),
            Notice::Acted { seat } => wire::notice::Kind::Acted(wire::ActedNotice {
                seat: wire::Seat::from(seat).into(),
            }),
            Notice::Forfeited { seat } => wire::notice::Kind::Forfeit(wire::ForfeitNotice {
                seat: wire::Seat::from(seat).into(),
            }),
        };
        Self { kind: Some(kind) }
    }
}

impl From<&Event> for wire::Event {
    fn from(event: &Event) -> Self {
        use wire::event::Kind;
        let kind = match event {
            &Event::HandDealt { dealer } => Kind::HandDealt(wire::HandDealt {
                dealer: wire::Seat::from(dealer).into(),
            }),
            Event::CardsReceived { cards } => Kind::CardsReceived(wire::CardsReceived {
                cards: wire_cards(*cards),
            }),
            &Event::CardPlayed { seat, card } => Kind::CardPlayed(wire::CardPlayed {
                seat: wire::Seat::from(seat).into(),
                card: Some(ItalianCard::from(card).into()),
            }),
            &Event::Signalled { seat, signal } => Kind::Signalled(wire::Signalled {
                seat: wire::Seat::from(seat).into(),
                signal: wire::Signal::from(signal).into(),
            }),
            &Event::Declared { seat, declaration } => Kind::Declared(wire::Declared {
                seat: wire::Seat::from(seat).into(),
                seen: Some(declaration.into()),
            }),
            Event::TrickTaken { trick } => Kind::TrickTaken(wire::TrickTaken {
                trick: Some(trick.into()),
            }),
            &Event::HandScored {
                points: hand,
                score,
            } => Kind::HandScored(wire::HandScored {
                points: Some(points(hand)),
                score: Some(points(score)),
            }),
            &Event::Forfeited { seat } => Kind::Forfeited(wire::Forfeited {
                seat: wire::Seat::from(seat).into(),
            }),
            &Event::GameWon { winner } => Kind::GameWon(wire::GameWon {
                winner: wire::Team::from(winner).into(),
            }),
        };
        Self { kind: Some(kind) }
    }
}
