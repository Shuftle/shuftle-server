//! Conversions between tressette's protocol messages and shuftlib's types.

use shuftlib::tressette::{
    Config,
    declaration::{Declarations, Visibility, Window},
    signal::{Signal, Signals},
};

use crate::{Invalid, shuftle::tressette::v1alpha1 as wire};

impl From<Config> for wire::Config {
    fn from(config: Config) -> Self {
        Self {
            declarations: Some(wire::Declarations {
                window: wire::DeclarationWindow::from(config.declarations.window).into(),
                visibility: wire::DeclarationVisibility::from(config.declarations.visibility)
                    .into(),
            }),
            signals: Signal::ALL
                .into_iter()
                .filter(|&signal| config.signals.allows(signal))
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
            let signal = Signal::try_from(
                wire::Signal::try_from(value)
                    .map_err(|_| Invalid(format!("{value} is not a signal")))?,
            )?;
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
