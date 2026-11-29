//! The given/when/then test of an aggregate: [`TestFramework`].

use crate::{
    domain::{aggregate::Aggregate, command::Decide},
    testing::validator::AggregateResultValidator,
};
use std::fmt;

/// The given/when/then test of an aggregate's rules: the history it is given, the command that decides on the fold
/// of that history, and the check of the decision ([`AggregateResultValidator`]). No store and no runtime take part,
/// so a test runs the rules alone.
///
/// # Examples
/// ```
/// # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::Events};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Default, Serialize, Deserialize)]
/// # struct Concert {
/// #     booked: Vec<String>,
/// # }
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # enum ConcertEvent {
/// #     SeatBooked { seat: String },
/// # }
/// # impl Events for ConcertEvent {
/// #     fn event_type(&self) -> &'static str {
/// #         "SeatBooked"
/// #     }
/// #     fn event_version(&self) -> &'static str {
/// #         "1.0"
/// #     }
/// # }
/// # struct BookSeat {
/// #     seat: String,
/// # }
/// # #[derive(Debug, PartialEq, thiserror::Error)]
/// # #[error("seat {0} is already booked")]
/// # struct SeatTaken(String);
/// # impl Aggregate for Concert {
/// #     const TYPE: &'static str = "concert";
/// #     type Id = String;
/// #     type Command = BookSeat;
/// #     type Event = ConcertEvent;
/// #     type Rejection = SeatTaken;
/// #     type Rules = ();
/// #     fn apply(&mut self, event: ConcertEvent) {
/// #         let ConcertEvent::SeatBooked { seat } = event;
/// #         self.booked.push(seat);
/// #     }
/// # }
/// # impl Decide<Concert> for BookSeat {
/// #     fn decide(self, concert: &Concert, _: &()) -> Result<ConcertEvent, SeatTaken> {
/// #         if concert.booked.contains(&self.seat) {
/// #             return Err(SeatTaken(self.seat));
/// #         }
/// #         Ok(ConcertEvent::SeatBooked { seat: self.seat })
/// #     }
/// # }
/// # fn booked(seat: &str) -> ConcertEvent {
/// #     ConcertEvent::SeatBooked { seat: seat.into() }
/// # }
/// # fn book(seat: &str) -> BookSeat {
/// #     BookSeat { seat: seat.into() }
/// # }
/// use cqrsx_core::testing::framework::TestFramework;
///
/// // The first booking of a seat succeeds.
/// TestFramework::<Concert>::new(())
///     .given_no_previous_events()
///     .when(book("A1"))
///     .then_expect_event(&booked("A1"));
///
/// // The history is the given events and those added to them.
/// TestFramework::<Concert>::new(())
///     .given(vec![booked("A1")])
///     .and(vec![booked("A2")])
///     .when(book("A2"))
///     .then_expect_error(&SeatTaken("A2".into()));
/// ```
#[must_use = "a test checks nothing until `when` decides a command and its validator checks the result"]
pub struct TestFramework<A: Aggregate> {
    rules: A::Rules,
    events: Vec<A::Event>,
}

// By hand: the rules need not be `Debug`.
impl<A: Aggregate> fmt::Debug for TestFramework<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestFramework")
            .field("aggregate_type", &A::TYPE)
            .field("events", &self.events)
            .finish_non_exhaustive()
    }
}

impl<A: Aggregate> TestFramework<A> {
    /// A test of the aggregate under `rules`, with an empty history.
    pub fn new(rules: A::Rules) -> Self {
        Self {
            rules,
            events: Vec::new(),
        }
    }

    /// Starts from an empty history: the command decides on `A::default()`.
    pub fn given_no_previous_events(self) -> Self {
        self.given(Vec::new())
    }

    /// Sets the history the command decides on, replacing any events given before.
    pub fn given(self, events: Vec<A::Event>) -> Self {
        Self { events, ..self }
    }

    /// Appends `events` to the history.
    pub fn and(mut self, events: Vec<A::Event>) -> Self {
        self.events.extend(events);
        self
    }

    /// Folds the history into a fresh aggregate with [`Aggregate::apply`] and lets `command` decide on it; the
    /// returned validator checks the decision.
    pub fn when(self, command: A::Command) -> AggregateResultValidator<A> {
        let mut state = A::default();
        for event in self.events {
            state.apply(event);
        }
        AggregateResultValidator::new(command.decide(&state, &self.rules))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::tests::{Delta, Ledger, Rejected};

    #[test]
    fn a_command_decides_on_the_aggregate_folded_from_the_given_events() {
        TestFramework::<Ledger>::new(())
            .given(vec![Delta(2)])
            .and(vec![Delta(3)])
            .when(())
            .then_expect_event(&Delta(-5));
        TestFramework::<Ledger>::new(())
            .given(vec![Delta(-1)])
            .when(())
            .then_expect_error(&Rejected);
    }
}
