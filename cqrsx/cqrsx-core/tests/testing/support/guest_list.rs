//! A guest list: a guest is admitted once, and once closed the list admits nobody. Its refusals are told apart by their
//! message only, the case of `then_expect_error_message`.
use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::Events};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct GuestList {
    guests: Vec<String>,
    closed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) enum GuestListEvent {
    Admitted { guest: String },
    Closed,
}

impl Events for GuestListEvent {
    fn event_type(&self) -> &'static str {
        match self {
            Self::Admitted { .. } => "admitted",
            Self::Closed => "closed",
        }
    }

    fn event_version(&self) -> &'static str {
        "1"
    }
}

#[derive(Clone, Debug)]
pub(crate) enum GuestListCommand {
    Admit { guest: String },
    Close,
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct Refusal(String);

impl Aggregate for GuestList {
    const TYPE: &'static str = "guest_list";
    type Id = String;
    type Command = GuestListCommand;
    type Event = GuestListEvent;
    type Rejection = Refusal;
    type Rules = ();

    fn apply(&mut self, event: GuestListEvent) {
        match event {
            GuestListEvent::Admitted { guest } => self.guests.push(guest),
            GuestListEvent::Closed => self.closed = true,
        }
    }
}

impl Decide<GuestList> for GuestListCommand {
    fn decide(self, list: &GuestList, _: &()) -> Result<GuestListEvent, Refusal> {
        match self {
            Self::Admit { .. } if list.closed => Err(Refusal("the list is closed".to_owned())),
            Self::Admit { guest } if list.guests.contains(&guest) => Err(Refusal(format!("{guest} is already on the list"))),
            Self::Admit { guest } => Ok(GuestListEvent::Admitted { guest }),
            Self::Close => Ok(GuestListEvent::Closed),
        }
    }
}

/// The event that admits `guest`.
pub(crate) fn admitted(guest: &str) -> GuestListEvent {
    GuestListEvent::Admitted { guest: guest.to_owned() }
}

/// The command that admits `guest`.
pub(crate) fn admit(guest: &str) -> GuestListCommand {
    GuestListCommand::Admit { guest: guest.to_owned() }
}
