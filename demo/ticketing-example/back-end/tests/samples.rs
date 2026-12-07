//! The stored formats: a sample of the JSON of every event and of the snapshot of every aggregate, as literals. A
//! change of a type that no longer reads or writes its sample fails here, before a release does.
#![allow(clippy::unwrap_used)]
use cqrsx_core::testing::stored::{
    assert_every_format_has_a_sample, assert_state_sample, stored_event,
};
use ticketing_example::{
    concert::domain::{Concert, ConcertEvent},
    fan::domain::{Fan, FanEvent},
};

const CONCERT_ANNOUNCED: &str =
    r#"{"artist":"Radiohead","city":"Tbilisi","date":"2026-11-21","capacity":40}"#;
const SEAT_BOOKED_V1: &str = r#"{"seat":"B4","fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price":80}"#;
const BOOKING_CANCELLED_V1: &str = r#"{"seat":"B4","fan_id":"fox","booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","refund":80}"#;
const TICKET_RECORDED_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price":80}"#;
const TICKET_CANCELLED_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","refund":80}"#;

const SEAT_BOOKED_V2: &str = r#"{"seat":"B4","fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price_cents":8000}"#;
const BOOKING_CANCELLED_V2: &str = r#"{"seat":"B4","fan_id":"fox","booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","refund_cents":8000}"#;
const TICKET_RECORDED_V2: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price_cents":8000}"#;
const TICKET_CANCELLED_V2: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","refund_cents":8000}"#;

#[test]
fn every_format_of_the_concert_events_has_a_sample() {
    assert_every_format_has_a_sample::<ConcertEvent>(&[
        ("ConcertAnnounced", 1, CONCERT_ANNOUNCED),
        ("SeatBooked", 1, SEAT_BOOKED_V1),
        ("SeatBooked", 2, SEAT_BOOKED_V2),
        ("BookingCancelled", 1, BOOKING_CANCELLED_V1),
        ("BookingCancelled", 2, BOOKING_CANCELLED_V2),
    ]);
}

#[test]
fn every_format_of_the_fan_events_has_a_sample() {
    assert_every_format_has_a_sample::<FanEvent>(&[
        ("TicketRecorded", 1, TICKET_RECORDED_V1),
        ("TicketRecorded", 2, TICKET_RECORDED_V2),
        ("TicketCancelled", 1, TICKET_CANCELLED_V1),
        ("TicketCancelled", 2, TICKET_CANCELLED_V2),
    ]);
}

#[test]
fn a_booking_of_release_1_reads_as_the_same_booking_in_cents() {
    let read = |version, sample| stored_event::<ConcertEvent>("SeatBooked", version, sample);
    assert_eq!(
        read(1, SEAT_BOOKED_V1).unwrap(),
        read(2, SEAT_BOOKED_V2).unwrap()
    );
}

#[test]
fn a_cancellation_of_release_1_reads_as_the_same_cancellation_in_cents() {
    let read = |version, sample| stored_event::<ConcertEvent>("BookingCancelled", version, sample);
    assert_eq!(
        read(1, BOOKING_CANCELLED_V1).unwrap(),
        read(2, BOOKING_CANCELLED_V2).unwrap()
    );
}

#[test]
fn a_ticket_of_release_1_reads_as_the_same_ticket_in_cents() {
    let read = |version, sample| stored_event::<FanEvent>("TicketRecorded", version, sample);
    assert_eq!(
        read(1, TICKET_RECORDED_V1).unwrap(),
        read(2, TICKET_RECORDED_V2).unwrap()
    );
}

#[test]
fn a_cancelled_ticket_of_release_1_reads_as_the_same_ticket_in_cents() {
    let read = |version, sample| stored_event::<FanEvent>("TicketCancelled", version, sample);
    assert_eq!(
        read(1, TICKET_CANCELLED_V1).unwrap(),
        read(2, TICKET_CANCELLED_V2).unwrap()
    );
}

#[test]
fn the_concert_snapshot_is_what_its_events_fold_into() {
    assert_state_sample::<Concert>(
        2,
        &[
            ("ConcertAnnounced", 1, CONCERT_ANNOUNCED),
            ("SeatBooked", 1, SEAT_BOOKED_V1),
        ],
        r#"{"info":{"artist":"Radiohead","city":"Tbilisi","date":"2026-11-21"},"bookings":{"B4":{"fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price_cents":8000}}}"#,
    );
}

#[test]
fn the_fan_snapshot_is_what_its_events_fold_into() {
    assert_state_sample::<Fan>(
        2,
        &[
            ("TicketRecorded", 1, TICKET_RECORDED_V1),
            ("TicketCancelled", 2, TICKET_CANCELLED_V2),
        ],
        r#"{"tickets":{"00000000-0000-0000-0000-000000000001":{"concert_id":"radiohead-2026-11-21","seat":"B4","price_cents":8000,"state":"cancelled"}}}"#,
    );
}
