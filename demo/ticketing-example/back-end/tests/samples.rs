//! The stored formats: a sample of the JSON of every event, of every task and of the snapshot of every
//! aggregate, as literals. A change of a type that no longer reads or writes its sample fails here,
//! before a release does.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::testing::stored::{
    TaskSample, assert_every_format_has_a_sample, assert_every_task_format_has_a_sample,
    assert_state_sample, stored_event, stored_task,
};
use support::{Mailbox, box_office};
use ticketing_example::{
    concert::domain::{Concert, ConcertEvent},
    fan::{
        application::{
            issue_refund::{IssueRefundV1, IssueRefundV2},
            record_cancellation::{RecordCancellationV1, RecordCancellationV2},
            record_ticket::{RecordTicketV1, RecordTicketV2},
            send_e_ticket::SendETicketV1,
        },
        domain::{Fan, FanEvent},
    },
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

const RECORD_TICKET_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price":80,"fan_id":"fox"}"#;
const RECORD_TICKET_V2: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price_cents":8000,"fan_id":"fox"}"#;
const RECORD_CANCELLATION_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","fan_id":"fox","refund":80}"#;
const RECORD_CANCELLATION_V2: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","fan_id":"fox","refund_cents":8000}"#;
const ISSUE_REFUND_V1: &str = r#"{"cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","fan_id":"fox","amount":80}"#;
const ISSUE_REFUND_V2: &str = r#"{"cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","fan_id":"fox","amount_cents":8000}"#;
const SEND_E_TICKET_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","fan_id":"fox"}"#;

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

#[tokio::test]
async fn every_format_of_the_tasks_has_a_sample() {
    let cqrsx = box_office(&Mailbox::delivering()).await;
    assert_every_task_format_has_a_sample(
        cqrsx.dispatcher().unwrap().formats(),
        &[
            TaskSample::of::<RecordTicketV1>("record_ticket", 1, RECORD_TICKET_V1),
            TaskSample::of::<RecordTicketV2>("record_ticket", 2, RECORD_TICKET_V2),
            TaskSample::of::<RecordCancellationV1>(
                "record_cancellation",
                1,
                RECORD_CANCELLATION_V1,
            ),
            TaskSample::of::<RecordCancellationV2>(
                "record_cancellation",
                2,
                RECORD_CANCELLATION_V2,
            ),
            TaskSample::of::<IssueRefundV1>("issue_refund", 1, ISSUE_REFUND_V1),
            TaskSample::of::<IssueRefundV2>("issue_refund", 2, ISSUE_REFUND_V2),
            TaskSample::of::<SendETicketV1>("send_e_ticket", 1, SEND_E_TICKET_V1),
        ],
    );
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

#[test]
fn a_refund_of_release_1_reads_as_the_same_refund_in_cents() {
    let v1 = stored_task::<IssueRefundV1>("issue_refund", 1, ISSUE_REFUND_V1).unwrap();
    let v2 = stored_task::<IssueRefundV2>("issue_refund", 2, ISSUE_REFUND_V2).unwrap();
    assert_eq!(IssueRefundV2::from(v1), v2);
}
