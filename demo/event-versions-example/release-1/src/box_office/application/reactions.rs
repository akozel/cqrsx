//! What follows each fact of the box office: the reactions of `Concert`.
//!
//! A reaction only names the tasks: they commit with the event, and the task runtime runs them
//! later.
use crate::box_office::{
    application::send_receipt::SendReceiptV1,
    domain::{Concert, ConcertEvent},
};
use cqrsx_core::reactions::{Decided, Reactions, Then};

/// A booked seat is followed by its receipt; the other facts start nothing. Everything a task
/// needs comes from the fact: a reaction reads nothing and calls nobody.
impl Reactions for Concert {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        match decided.event {
            ConcertEvent::ConcertAnnounced(_) | ConcertEvent::BookingCancelled(_) => {}
            ConcertEvent::SeatBooked(booked) => then.task(SendReceiptV1 {
                concert: decided.aggregate_id.clone(),
                seat: booked.seat.clone(),
                fan: booked.fan.clone(),
                price: booked.price,
            }),
        }
    }
}
