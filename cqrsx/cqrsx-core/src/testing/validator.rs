//! The checks of [`TestFramework`](crate::testing::framework::TestFramework): a failed check panics (`# Panics` of each method).
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a test tool: a panic is the failed check (rule 8 of .claude/rules/rust-style.md)"
)]
use crate::domain::aggregate::Aggregate;
use std::fmt;

/// The decision of the command a [`TestFramework`](crate::testing::framework::TestFramework) test ran: one event or
/// the rejection, and the checks of it.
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
/// let test = || TestFramework::<Concert>::new(()).given(vec![booked("A1")]);
///
/// test().when(book("A2")).then_expect_event(&booked("A2"));
/// test().when(book("A1")).then_expect_error(&SeatTaken("A1".into()));
/// test().when(book("A1")).then_expect_error_message("seat A1 is already booked");
///
/// // Any other check of the decision.
/// let decision = test().when(book("A3")).into_result();
/// assert!(matches!(decision, Ok(ConcertEvent::SeatBooked { seat }) if seat == "A3"));
/// ```
#[must_use = "the result is checked only by a `then_expect_*` method"]
pub struct AggregateResultValidator<A>
where
    A: Aggregate,
{
    result: Result<A::Event, A::Rejection>,
}

// By hand: a derive would require `A` itself to be `Debug`, not only its event and its error.
impl<A: Aggregate> fmt::Debug for AggregateResultValidator<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AggregateResultValidator")
            .field("result", &self.result)
            .finish()
    }
}

impl<A: Aggregate> AggregateResultValidator<A> {
    /// Checks that the command decided `expected_event`.
    ///
    /// # Panics
    ///
    /// When the command was rejected or decided another event: the check failed.
    pub fn then_expect_event(self, expected_event: &A::Event) {
        match self.result {
            Ok(event) => assert_eq!(&event, expected_event, "the command decided another event"),
            Err(rejection) => panic!("the command was rejected instead of deciding an event: {rejection}"),
        }
    }

    /// Checks that the command was rejected and that the rejection displays as `error_message`: for rejections that
    /// are not `PartialEq`.
    ///
    /// # Panics
    ///
    /// When the command decided an event or was rejected with another message: the check failed.
    pub fn then_expect_error_message(self, error_message: &str) {
        let rejection = match self.result {
            Ok(event) => panic!("the command decided {event:?} instead of being rejected"),
            Err(rejection) => rejection,
        };
        assert_eq!(
            rejection.to_string(),
            error_message,
            "the command was rejected with another message"
        );
    }

    /// The decision itself, for a check the other methods do not make.
    pub fn into_result(self) -> Result<A::Event, A::Rejection> {
        self.result
    }

    pub(crate) fn new(result: Result<A::Event, A::Rejection>) -> Self {
        Self { result }
    }
}

impl<A> AggregateResultValidator<A>
where
    A: Aggregate,
    A::Rejection: PartialEq,
{
    /// Checks that the command was rejected with `expected_error`; available when the rejection is `PartialEq`.
    ///
    /// # Panics
    ///
    /// When the command decided an event or was rejected with another error: the check failed.
    pub fn then_expect_error(self, expected_error: &A::Rejection) {
        let rejection = match self.result {
            Ok(event) => panic!("the command decided {event:?} instead of being rejected"),
            Err(rejection) => rejection,
        };
        assert_eq!(&rejection, expected_error, "the command was rejected with another error");
    }
}

#[cfg(test)]
mod contract_tests {
    use super::*;
    use crate::domain::aggregate::tests::{Delta, Ledger, Rejected};
    use crate::domain::command::Decide;

    #[test]
    #[should_panic(expected = "instead of being rejected")]
    fn typed_error_validator_rejects_success() {
        AggregateResultValidator::<Ledger>::new(Ok(Delta(0))).then_expect_error(&Rejected);
    }
    /// An aggregate whose errors carry a message, so two errors can differ.
    #[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
    struct Messaged;

    #[derive(Debug, PartialEq, thiserror::Error)]
    #[error("{0}")]
    struct Message(&'static str);

    impl Aggregate for Messaged {
        const TYPE: &'static str = "messaged";
        type Id = String;
        type Command = ();
        type Event = Delta;
        type Rejection = Message;
        type Rules = ();
        fn apply(&mut self, _: Delta) {}
    }

    impl Decide<Messaged> for () {
        fn decide(self, _: &Messaged, _: &()) -> Result<Delta, Message> {
            Ok(Delta(0))
        }
    }

    #[test]
    #[should_panic(expected = "assertion `left == right` failed")]
    fn typed_error_validator_checks_expected_payload() {
        AggregateResultValidator::<Messaged>::new(Err(Message("actual error"))).then_expect_error(&Message("expected error"));
    }
    #[test]
    #[should_panic(expected = "assertion `left == right` failed")]
    fn event_validator_checks_payload_not_just_count() {
        AggregateResultValidator::<Ledger>::new(Ok(Delta(2))).then_expect_event(&Delta(1));
    }
    #[test]
    #[should_panic(expected = "assertion `left == right` failed")]
    fn error_message_validator_checks_expected_text() {
        AggregateResultValidator::<Ledger>::new(Err(Rejected)).then_expect_error_message("wrong");
    }
}

#[cfg(test)]
mod inspection_tests {
    use super::*;
    use crate::domain::aggregate::tests::{Ledger, Rejected};
    #[test]
    fn a_validator_prints_its_result() {
        let validator = AggregateResultValidator::<Ledger>::new(Err(Rejected));
        assert_eq!(format!("{validator:?}"), "AggregateResultValidator { result: Err(Rejected) }");
        validator.then_expect_error(&Rejected);
    }

    #[test]
    fn constructor_retains_the_typed_error() {
        assert_eq!(
            AggregateResultValidator::<Ledger>::new(Err(Rejected))
                .into_result()
                .unwrap_err(),
            Rejected
        );
    }
}
