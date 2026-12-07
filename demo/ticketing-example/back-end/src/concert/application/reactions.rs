//! What follows each fact of the box office: the reactions of `Concert`. Two chains start here and
//! continue in the fan's ledger:
//!
//! - ticket delivery: `SeatBooked` → task `record_ticket` → `Fan::TicketRecorded` → task
//!   `send_e_ticket`;
//! - refund: `BookingCancelled` → task `record_cancellation` → `Fan::TicketCancelled` → task
//!   `issue_refund`.
//!
//! A reaction only names the tasks: they commit with the event, and the task runtime runs them
//! later.
use crate::{
    concert::domain::{Concert, ConcertEvent},
    fan::application::{record_cancellation::RecordCancellationV2, record_ticket::RecordTicketV2},
};
use cqrsx_core::reactions::{Decided, Reactions, Then};

/// A booked seat goes into the fan's ledger, and so does a cancelled booking. An announcement
/// starts nothing. Everything a task needs comes from the fact: a reaction reads nothing and calls
/// nobody.
impl Reactions for Concert {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            ConcertEvent::ConcertAnnounced(_) => {}
            ConcertEvent::SeatBooked(booked) => then.task(RecordTicketV2 {
                booking_id: booked.booking_id,
                concert_id: decided.aggregate_id.clone(),
                seat: booked.seat.clone(),
                price_cents: booked.price_cents,
                fan_id: booked.fan_id.clone(),
            }),
            ConcertEvent::BookingCancelled(cancelled) => then.task(RecordCancellationV2 {
                booking_id: cancelled.booking_id,
                cancellation_id: cancelled.cancellation_id,
                fan_id: cancelled.fan_id.clone(),
                refund_cents: cancelled.refund_cents,
            }),
        }
    }
}
