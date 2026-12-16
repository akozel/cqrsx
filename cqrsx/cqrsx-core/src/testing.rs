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
//! The samples of what the journal and the queue store are written as a row keeps them, a type, a version and a payload,
//! and checked without a store: [`stored::stored_event`] reads one through the chain of versions as every reader of the
//! journal does, [`stored::assert_every_format_has_a_sample`] demands a decoding sample of every format the events list and
//! of no other,
//! [`stored::stored_history`] makes the rows of an aggregate's journal of them (for a journal in memory, beside the snapshot
//! of an older release), and [`stored::assert_snapshot_sample`] checks that the events of such a history fold into the state a
//! snapshot sample holds, which reads back as it was written. A task has no chain of versions, every format is read by a
//! type of its own: [`stored::stored_task`] reads a sample as that type, by the decoder every task handler's adapter uses,
//! and [`stored::assert_every_task_format_has_a_sample`] demands, of the formats the handlers are registered for
//! (`TaskDispatcher::formats`), a [`stored::TaskSample`] of each and of no other, which decodes and reads back, written
//! again, as the same JSON.
//!
//! ```
//! # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::{Events, event}};
//! # use serde::{Deserialize, Serialize};
//! # use std::{collections::BTreeMap, convert::Infallible};
//! # #[derive(Clone, Debug, PartialEq, Deserialize)]
//! # #[event(name = "SeatBooked", version = 1)]
//! # struct SeatBookedV1 {
//! #     seat: String,
//! #     price: u32,
//! # }
//! # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
//! # #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
//! # struct SeatBooked {
//! #     seat: String,
//! #     price_cents: u32,
//! # }
//! # impl From<SeatBookedV1> for SeatBooked {
//! #     fn from(v1: SeatBookedV1) -> Self {
//! #         Self { seat: v1.seat, price_cents: v1.price * 100 }
//! #     }
//! # }
//! # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
//! # enum ConcertEvent {
//! #     SeatBooked(SeatBooked),
//! # }
//! # #[derive(Default, Serialize, Deserialize)]
//! # struct Concert {
//! #     booked: BTreeMap<String, u32>,
//! # }
//! # impl Aggregate for Concert {
//! #     const TYPE: &'static str = "concert";
//! #     type Id = String;
//! #     type Command = ();
//! #     type Event = ConcertEvent;
//! #     type Rejection = Infallible;
//! #     type Rules = ();
//! #     fn apply(&mut self, ConcertEvent::SeatBooked(booked): ConcertEvent) {
//! #         self.booked.insert(booked.seat, booked.price_cents);
//! #     }
//! # }
//! # impl Decide<Concert> for () {
//! #     fn decide(self, _: &Concert, _: &()) -> Result<ConcertEvent, Infallible> {
//! #         Ok(ConcertEvent::SeatBooked(SeatBooked { seat: "B4".into(), price_cents: 8000 }))
//! #     }
//! # }
//! # use cqrsx_core::task::task;
//! # #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! # #[task(name = "refund", version = 1)]
//! # struct RefundV1 {
//! #     price: u32,
//! # }
//! # #[derive(Debug, PartialEq, Serialize, Deserialize)]
//! # #[task(name = "refund", version = 2)]
//! # struct RefundV2 {
//! #     cents: u32,
//! # }
//! # impl From<RefundV1> for RefundV2 {
//! #     fn from(v1: RefundV1) -> Self {
//! #         Self { cents: v1.price * 100 }
//! #     }
//! # }
//! use cqrsx_core::{
//!     task::format::TaskFormat,
//!     testing::stored::{
//!         TaskSample, assert_every_format_has_a_sample, assert_every_task_format_has_a_sample, assert_snapshot_sample,
//!         stored_event, stored_task,
//!     },
//! };
//!
//! const SEAT_BOOKED_V1: &str = r#"{"seat":"B4","price":80}"#;
//! const SEAT_BOOKED_V2: &str = r#"{"seat":"B4","price_cents":8000}"#;
//! const REFUND_V1: &str = r#"{"price":80}"#;
//! const REFUND_V2: &str = r#"{"cents":8000}"#;
//!
//! // Every format of the events has a sample, and every sample decodes.
//! assert_every_format_has_a_sample::<ConcertEvent>(&[("SeatBooked", 1, SEAT_BOOKED_V1), ("SeatBooked", 2, SEAT_BOOKED_V2)]);
//! // The meaning of the step: 80 euros are 8000 cents.
//! assert_eq!(
//!     stored_event::<ConcertEvent>("SeatBooked", 1, SEAT_BOOKED_V1).unwrap(),
//!     stored_event::<ConcertEvent>("SeatBooked", 2, SEAT_BOOKED_V2).unwrap(),
//! );
//! // The state a snapshot holds is what the stored events fold into.
//! assert_snapshot_sample::<Concert>(1, &[("SeatBooked", 1, SEAT_BOOKED_V1)], r#"{"booked":{"B4":8000}}"#);
//! // Every format a task handler is registered for has a sample that reads and reads back as it was written.
//! assert_every_task_format_has_a_sample(
//!     &[TaskFormat::of::<RefundV1>(), TaskFormat::of::<RefundV2>()],
//!     &[TaskSample::of::<RefundV1>("refund", 1, REFUND_V1), TaskSample::of::<RefundV2>("refund", 2, REFUND_V2)],
//! );
//! // A task has no chain of versions: the meaning of the step is a test of its own.
//! assert_eq!(
//!     RefundV2::from(stored_task::<RefundV1>("refund", 1, REFUND_V1).unwrap()),
//!     stored_task::<RefundV2>("refund", 2, REFUND_V2).unwrap(),
//! );
//! ```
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
//! #     fn event_version(&self) -> i32 {
//! #         1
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
pub mod stored;
pub mod unavailable_store;
pub mod validator;
