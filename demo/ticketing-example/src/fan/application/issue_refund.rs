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
#[task(name = "issue_refund", version = 1)]
pub struct IssueRefundV1 {
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub fan_id: FanId,
    pub amount: u32,
}

impl IssueRefundV1 {
    /// The refund of the ticket `cancelled` in the ledger of `fan_id`.
    pub fn of(fan_id: &FanId, cancelled: &TicketCancelled) -> Self {
        Self {
            cancellation_id: cancelled.cancellation_id,
            concert_id: cancelled.concert_id.clone(),
            seat: cancelled.seat.clone(),
            fan_id: fan_id.clone(),
            amount: cancelled.refund,
        }
    }

    /// One refund per cancellation: the id of the cancellation is the idempotency key of the
    /// e-mail.
    pub fn mail(&self) -> Mail {
        Mail {
            id: format!("refund:{}", self.cancellation_id),
            to: self.fan_id.clone(),
            subject: format!(
                "Refund of {} for {}, seat {}",
                self.amount, self.concert_id, self.seat
            ),
        }
    }
}

/// Sends the refund; a refused e-mail is retried like an e-ticket.
#[task_handler]
pub async fn issue_refund(task: IssueRefundV1, mail: &Mailer) -> TaskResult {
    match mail.send(task.mail()).await {
        Ok(()) => TaskResult::done(),
        Err(refused) => TaskResult::retry(refused.to_string()),
    }
}
