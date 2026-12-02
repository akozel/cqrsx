//! The stored formats: a sample of the JSON of every event and of the snapshot of every aggregate, as literals. A
//! change of a type that no longer reads or writes its sample fails here, before a release does.
#![allow(clippy::unwrap_used)]
use cqrsx_core::testing::stored::{assert_every_format_has_a_sample, assert_state_sample};
use ticketing_example::{
    concert::domain::{Concert, ConcertEvent},
    fan::domain::{Fan, FanEvent},
};

const CONCERT_ANNOUNCED: &str =
    r#"{"artist":"Radiohead","city":"Tbilisi","date":"2026-11-21","capacity":40}"#;
const SEAT_BOOKED: &str = r#"{"seat":"B4","fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price":80}"#;
const BOOKING_CANCELLED: &str = r#"{"seat":"B4","fan_id":"fox","booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","refund":80}"#;
const TICKET_RECORDED: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price":80}"#;
const TICKET_CANCELLED: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","refund":80}"#;

#[test]
fn every_format_of_the_concert_events_has_a_sample() {
    assert_every_format_has_a_sample::<ConcertEvent>(&[
        ("ConcertAnnounced", 1, CONCERT_ANNOUNCED),
        ("SeatBooked", 1, SEAT_BOOKED),
        ("BookingCancelled", 1, BOOKING_CANCELLED),
    ]);
}

#[test]
fn every_format_of_the_fan_events_has_a_sample() {
    assert_every_format_has_a_sample::<FanEvent>(&[
        ("TicketRecorded", 1, TICKET_RECORDED),
        ("TicketCancelled", 1, TICKET_CANCELLED),
    ]);
}

#[test]
fn the_concert_snapshot_is_what_its_events_fold_into() {
    assert_state_sample::<Concert>(
        1,
        &[
            ("ConcertAnnounced", 1, CONCERT_ANNOUNCED),
            ("SeatBooked", 1, SEAT_BOOKED),
        ],
        r#"{"info":{"artist":"Radiohead","city":"Tbilisi","date":"2026-11-21"},"bookings":{"B4":{"fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price":80}}}"#,
    );
}

#[test]
fn the_fan_snapshot_is_what_its_events_fold_into() {
    assert_state_sample::<Fan>(
        1,
        &[
            ("TicketRecorded", 1, TICKET_RECORDED),
            ("TicketCancelled", 1, TICKET_CANCELLED),
        ],
        r#"{"tickets":{"00000000-0000-0000-0000-000000000001":{"concert_id":"radiohead-2026-11-21","seat":"B4","price":80,"state":"cancelled"}}}"#,
    );
}
