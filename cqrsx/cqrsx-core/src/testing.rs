//! Test tools for the code that uses the library, written on its public API: [`framework::TestFramework`] (an aggregate's
//! given/when/then), [`command_executor::TestCommandExecutor`] (a command executor for use-case tests, over a journal in
//! memory or a store of the test's own) and [`unavailable_store::UnavailableStore`] (a store that is never reachable).
//!
//! `TestFramework` checks the rules of an aggregate without a store: given the events of the history, when a
//! command decides, then one event or the rejection. It is synchronous: no runtime is needed. The stores in memory
//! stand in for the databases: the command executor runs the production
//! [`EventSourcedStore`](crate::journal::store::EventSourcedStore) over the journal in memory,
//! [`MemoryEventRepository`](crate::memory::event_repository::MemoryEventRepository), whose outbox feeds the
//! task queue [`MemoryTaskQueue`](crate::memory::task_queue::MemoryTaskQueue), and the framework in memory
//! (`cqrsx_framework::Cqrsx` with `event_store(InMemory)`) assembles all of them.
//!
//! A failed check is a panic (rule 8 of `.claude/rules/rust-style.md`): the tools say so in `# Panics`.
//!
//! ```
//! # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::Events};
//! # use serde::{Deserialize, Serialize};
//! # #[derive(Default, Serialize, Deserialize)]
//! # struct Concert {
//! #     booked: Vec<String>,
//! # }
//! # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
//! # enum ConcertEvent {
//! #     SeatBooked { seat: String },
//! # }
//! # impl Events for ConcertEvent {
//! #     fn event_type(&self) -> &'static str {
//! #         "SeatBooked"
//! #     }
//! #     fn event_version(&self) -> &'static str {
//! #         "1.0"
//! #     }
//! # }
//! # struct BookSeat {
//! #     seat: String,
//! # }
//! # #[derive(Debug, PartialEq, thiserror::Error)]
//! # #[error("seat {0} is already booked")]
//! # struct SeatTaken(String);
//! # impl Aggregate for Concert {
//! #     const TYPE: &'static str = "concert";
//! #     type Id = String;
//! #     type Command = BookSeat;
//! #     type Event = ConcertEvent;
//! #     type Rejection = SeatTaken;
//! #     type Rules = ();
//! #     fn apply(&mut self, event: ConcertEvent) {
//! #         let ConcertEvent::SeatBooked { seat } = event;
//! #         self.booked.push(seat);
//! #     }
//! # }
//! # impl Decide<Concert> for BookSeat {
//! #     fn decide(self, concert: &Concert, _: &()) -> Result<ConcertEvent, SeatTaken> {
//! #         if concert.booked.contains(&self.seat) {
//! #             return Err(SeatTaken(self.seat));
//! #         }
//! #         Ok(ConcertEvent::SeatBooked { seat: self.seat })
//! #     }
//! # }
//! # fn booked(seat: &str) -> ConcertEvent {
//! #     ConcertEvent::SeatBooked { seat: seat.into() }
//! # }
//! # fn book(seat: &str) -> BookSeat {
//! #     BookSeat { seat: seat.into() }
//! # }
//! use cqrsx_core::testing::framework::TestFramework;
//!
//! // A seat already booked is refused; a free one is booked.
//! TestFramework::<Concert>::new(())
//!     .given(vec![booked("A1")])
//!     .when(book("A1"))
//!     .then_expect_error(&SeatTaken("A1".into()));
//! TestFramework::<Concert>::new(())
//!     .given(vec![booked("A1")])
//!     .when(book("A2"))
//!     .then_expect_event(&booked("A2"));
//! ```

pub mod command_executor;
pub mod framework;
pub mod unavailable_store;
pub mod validator;
