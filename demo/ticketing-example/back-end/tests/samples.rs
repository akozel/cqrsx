//! The stored formats of the tasks: a sample of the JSON of every task, as literals. A change of a
//! type that no longer reads its sample fails here, before a release does. The sample of every
//! version of an event lies next to its struct, and the sample of the snapshot of an aggregate next
//! to the aggregate, in the tests of their modules.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::testing::stored::{TaskSample, assert_every_task_format_has_a_sample, stored_task};
use support::{Mailbox, box_office};
use ticketing_example::fan::application::{
    issue_refund::{IssueRefundV1, IssueRefundV2},
    record_cancellation::{RecordCancellationV1, RecordCancellationV2},
    record_ticket::{RecordTicketV1, RecordTicketV2},
    send_e_ticket::SendETicketV1,
};

const RECORD_TICKET_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price":80,"fan_id":"fox"}"#;
const RECORD_TICKET_V2: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price_cents":8000,"fan_id":"fox"}"#;
const RECORD_CANCELLATION_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","fan_id":"fox","refund":80}"#;
const RECORD_CANCELLATION_V2: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","fan_id":"fox","refund_cents":8000}"#;
const ISSUE_REFUND_V1: &str = r#"{"cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","fan_id":"fox","amount":80}"#;
const ISSUE_REFUND_V2: &str = r#"{"cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","fan_id":"fox","amount_cents":8000}"#;
const SEND_E_TICKET_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","fan_id":"fox"}"#;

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
fn a_refund_of_release_1_reads_as_the_same_refund_in_cents() {
    let v1 = stored_task::<IssueRefundV1>("issue_refund", 1, ISSUE_REFUND_V1).unwrap();
    let v2 = stored_task::<IssueRefundV2>("issue_refund", 2, ISSUE_REFUND_V2).unwrap();
    assert_eq!(IssueRefundV2::from(v1), v2);
}
