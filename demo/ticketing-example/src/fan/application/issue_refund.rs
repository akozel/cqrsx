//! Refund, step 2: the task `issue_refund` mails the refund to its fan.
use crate::{
    fan::domain::events::TicketCancelled,
    shared::{
        application::mail::{Mail, Mailer},
        domain::{ConcertId, FanId, venue::SeatId},
    },
};
use cqrsx_core::{
    task::Task,
    worker::{TaskResult, task_handler},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The refund of a ticket the ledger cancelled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "issue_refund", version = 2)]
pub struct IssueRefundV2 {
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub fan_id: FanId,
    /// The sum to give back, in cents.
    pub amount_cents: u64,
}

impl IssueRefundV2 {
    /// The refund of the ticket `cancelled` in the ledger of `fan_id`.
    pub fn of(fan_id: &FanId, cancelled: &TicketCancelled) -> Self {
        Self {
            cancellation_id: cancelled.cancellation_id,
            concert_id: cancelled.concert_id.clone(),
            seat: cancelled.seat.clone(),
            fan_id: fan_id.clone(),
            amount_cents: cancelled.refund_cents,
        }
    }

    /// One refund per cancellation: the id of the cancellation is the idempotency key of the
    /// e-mail.
    pub fn mail(&self) -> Mail {
        Mail {
            id: format!("refund:{}", self.cancellation_id),
            to: self.fan_id.clone(),
            subject: format!(
                "Refund of {}.{:02} EUR for {}, seat {}",
                self.amount_cents / 100,
                self.amount_cents % 100,
                self.concert_id,
                self.seat
            ),
        }
    }
}

/// The refund of a ticket the ledger cancelled, as release 1 planned it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "issue_refund", version = 1)]
pub struct IssueRefundV1 {
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub fan_id: FanId,
    /// The sum to give back, in whole euros.
    pub amount: u32,
}

/// The step from version 1: the sum in whole euros becomes cents.
impl From<IssueRefundV1> for IssueRefundV2 {
    fn from(v1: IssueRefundV1) -> Self {
        Self {
            cancellation_id: v1.cancellation_id,
            concert_id: v1.concert_id,
            seat: v1.seat,
            fan_id: v1.fan_id,
            amount_cents: u64::from(v1.amount) * 100,
        }
    }
}

/// Sends the refund; a refused e-mail is retried like an e-ticket.
#[task_handler]
pub async fn issue_refund(task: IssueRefundV2, mail: &Mailer) -> TaskResult {
    send(task, mail).await
}

/// Sends the refund of a task of version 1: it becomes a task of version 2, so the e-mail is the
/// one version 2 sends. It stays registered while the queue may hold a task of version 1 (pending,
/// in work, or failed and to be requeued): a task of a version without a handler stays pending and
/// nothing reports it.
#[task_handler]
pub async fn issue_refund_v1(task: IssueRefundV1, mail: &Mailer) -> TaskResult {
    send(task.into(), mail).await
}

/// What both versions share: the e-mail goes out, a refused one is retried.
async fn send(refund: IssueRefundV2, mail: &Mailer) -> TaskResult {
    match mail.send(refund.mail()).await {
        Ok(()) => TaskResult::done(),
        Err(refused) => TaskResult::retry(refused.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refund_v1(amount: u32) -> IssueRefundV1 {
        IssueRefundV1 {
            cancellation_id: Uuid::nil(),
            concert_id: "radiohead".parse().unwrap(),
            seat: crate::shared::domain::venue::VENUE.seat("E5").unwrap().id,
            fan_id: "fox".parse().unwrap(),
            amount,
        }
    }

    fn refund_v2(amount_cents: u64) -> IssueRefundV2 {
        let v1 = refund_v1(0);
        IssueRefundV2 {
            cancellation_id: v1.cancellation_id,
            concert_id: v1.concert_id,
            seat: v1.seat,
            fan_id: v1.fan_id,
            amount_cents,
        }
    }

    #[test]
    fn the_mail_of_version_2_shows_euros_and_cents() {
        assert_eq!(
            refund_v2(5_090).mail().subject,
            "Refund of 50.90 EUR for radiohead, seat E5"
        );
    }

    #[test]
    fn a_task_of_version_1_sends_the_mail_of_version_2() {
        let mail = IssueRefundV2::from(refund_v1(50)).mail();
        assert_eq!(mail.subject, "Refund of 50.00 EUR for radiohead, seat E5");
        assert_eq!(mail.id, refund_v2(5_000).mail().id);
    }
}
