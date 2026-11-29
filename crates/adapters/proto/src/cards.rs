//! Conversions between the protocol's cards and shuftlib's.

use shuftlib::cards::italian::{ItalianCard, ItalianRank, Suit};

use crate::{Invalid, shuftle::cards::v1alpha1 as wire};

impl From<ItalianCard> for wire::ItalianCard {
    fn from(card: ItalianCard) -> Self {
        Self {
            suit: wire::ItalianSuit::from(card.suit()).into(),
            rank: wire::ItalianRank::from(card.rank()).into(),
        }
    }
}

impl TryFrom<wire::ItalianCard> for ItalianCard {
    type Error = Invalid;

    fn try_from(card: wire::ItalianCard) -> Result<Self, Self::Error> {
        let suit = suit(card.suit)?;
        let rank = ItalianRank::try_from(
            wire::ItalianRank::try_from(card.rank)
                .map_err(|_| Invalid(format!("{} is not a rank", card.rank)))?,
        )?;
        Ok(Self::new(rank, suit))
    }
}

impl From<Suit> for wire::ItalianSuit {
    fn from(suit: Suit) -> Self {
        match suit {
            Suit::Coins => Self::Coins,
            Suit::Cups => Self::Cups,
            Suit::Swords => Self::Swords,
            Suit::Clubs => Self::Clubs,
        }
    }
}

impl TryFrom<wire::ItalianSuit> for Suit {
    type Error = Invalid;

    fn try_from(suit: wire::ItalianSuit) -> Result<Self, Self::Error> {
        match suit {
            wire::ItalianSuit::Unspecified => Err(Invalid("the suit is unspecified".to_owned())),
            wire::ItalianSuit::Coins => Ok(Self::Coins),
            wire::ItalianSuit::Cups => Ok(Self::Cups),
            wire::ItalianSuit::Swords => Ok(Self::Swords),
            wire::ItalianSuit::Clubs => Ok(Self::Clubs),
        }
    }
}

impl From<ItalianRank> for wire::ItalianRank {
    fn from(rank: ItalianRank) -> Self {
        match rank {
            ItalianRank::Ace => Self::Ace,
            ItalianRank::Two => Self::Two,
            ItalianRank::Three => Self::Three,
            ItalianRank::Four => Self::Four,
            ItalianRank::Five => Self::Five,
            ItalianRank::Six => Self::Six,
            ItalianRank::Seven => Self::Seven,
            ItalianRank::Jack => Self::Jack,
            ItalianRank::Knight => Self::Knight,
            ItalianRank::King => Self::King,
        }
    }
}

impl TryFrom<wire::ItalianRank> for ItalianRank {
    type Error = Invalid;

    fn try_from(rank: wire::ItalianRank) -> Result<Self, Self::Error> {
        match rank {
            wire::ItalianRank::Unspecified => Err(Invalid("the rank is unspecified".to_owned())),
            wire::ItalianRank::Ace => Ok(Self::Ace),
            wire::ItalianRank::Two => Ok(Self::Two),
            wire::ItalianRank::Three => Ok(Self::Three),
            wire::ItalianRank::Four => Ok(Self::Four),
            wire::ItalianRank::Five => Ok(Self::Five),
            wire::ItalianRank::Six => Ok(Self::Six),
            wire::ItalianRank::Seven => Ok(Self::Seven),
            wire::ItalianRank::Jack => Ok(Self::Jack),
            wire::ItalianRank::Knight => Ok(Self::Knight),
            wire::ItalianRank::King => Ok(Self::King),
        }
    }
}

/// Reads a protocol suit.
pub(crate) fn suit(value: i32) -> Result<Suit, Invalid> {
    Suit::try_from(
        wire::ItalianSuit::try_from(value)
            .map_err(|_| Invalid(format!("{value} is not a suit")))?,
    )
}
