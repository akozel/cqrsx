//! The given and the when of the rule tests of every `Concert` command.
use crate::{
    concert::domain::{
        ConcertCommand, ConcertEvent, ConcertRules,
        commands::{AnnounceConcert, BookSeat, CancelBooking},
        events::{BookingCancelled, ConcertAnnounced, SeatBooked},
    },
    shared::domain::{
        FanId,
        venue::{SeatId, VENUE},
    },
};
use chrono::NaiveDate;
use uuid::Uuid;

pub fn rules() -> ConcertRules {
    ConcertRules { ticket_limit: 4 }
}

pub fn fan(id: &str) -> FanId {
    id.parse().unwrap()
}

/// The name a fan books under: the id with a capital, `fox` → `Fox`.
pub fn name(id: &str) -> String {
    let mut letters = id.chars();
    letters
        .next()
        .map(|first| first.to_uppercase().chain(letters).collect())
        .unwrap_or_default()
}

pub fn seat(id: &str) -> SeatId {
    VENUE.seat(id).unwrap().id
}

fn date() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 11, 21).unwrap()
}

pub fn announce() -> ConcertCommand {
    ConcertCommand::AnnounceConcert(AnnounceConcert {
        artist: "Radiohead".into(),
        city: "Tbilisi".into(),
        date: date(),
    })
}

pub fn announced() -> ConcertEvent {
    ConcertEvent::ConcertAnnounced(ConcertAnnounced {
        artist: "Radiohead".into(),
        city: "Tbilisi".into(),
        date: date(),
        capacity: 40,
    })
}

pub fn book(seat: &str, fan_id: &str, booking_id: Uuid) -> ConcertCommand {
    ConcertCommand::BookSeat(BookSeat {
        seat: seat.into(),
        fan_id: fan(fan_id),
        fan_name: name(fan_id),
        booking_id,
    })
}

/// The booking of `seat` at the price of its row.
pub fn booked(seat: &str, fan_id: &str, booking_id: Uuid) -> ConcertEvent {
    let seat = VENUE.seat(seat).unwrap();
    ConcertEvent::SeatBooked(SeatBooked {
        seat: seat.id,
        fan_id: fan(fan_id),
        fan_name: name(fan_id),
        booking_id,
        price_cents: seat.price_cents,
    })
}

pub fn cancel(seat: &str, fan_id: &str, cancellation_id: Uuid) -> ConcertCommand {
    ConcertCommand::CancelBooking(CancelBooking {
        seat: seat.into(),
        fan_id: fan(fan_id),
        cancellation_id,
    })
}

/// The cancellation of the booking of `seat`, refunded at the price of its row.
pub fn cancelled(
    seat: &str,
    fan_id: &str,
    booking_id: Uuid,
    cancellation_id: Uuid,
) -> ConcertEvent {
    let seat = VENUE.seat(seat).unwrap();
    ConcertEvent::BookingCancelled(BookingCancelled {
        seat: seat.id,
        fan_id: fan(fan_id),
        booking_id,
        cancellation_id,
        refund_cents: seat.price_cents,
    })
}

/// Every seat booked by a fan of its own, so that the ticket limit never interferes.
pub fn full_house() -> Vec<ConcertEvent> {
    let mut events = vec![announced()];
    for (index, seat) in VENUE.seats().enumerate() {
        events.push(booked(
            &seat.id.to_string(),
            &format!("crowd-{index}"),
            Uuid::now_v7(),
        ));
    }
    events
}
