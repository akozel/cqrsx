//! Ticket delivery, step 2: the task `send_e_ticket` mails the ticket to its fan.
use crate::{
    fan::domain::events::TicketRecorded,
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

/// The e-mail of a ticket the ledger recorded.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "send_e_ticket", version = 1)]
pub struct SendETicketV1 {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub fan_id: FanId,
}

impl SendETicketV1 {
    /// The e-ticket of the ticket `recorded` in the ledger of `fan_id`.
    pub fn of(fan_id: &FanId, recorded: &TicketRecorded) -> Self {
        Self {
            booking_id: recorded.booking_id,
            concert_id: recorded.concert_id.clone(),
            seat: recorded.seat.clone(),
            fan_id: fan_id.clone(),
        }
    }

    /// One e-ticket per booking: the id of the booking is the idempotency key of the e-mail.
    pub fn mail(&self) -> Mail {
        Mail {
            id: format!("e_ticket:{}", self.booking_id),
            to: self.fan_id.clone(),
            subject: format!("Your e-ticket: {}, seat {}", self.concert_id, self.seat),
        }
    }
}

/// Sends the e-ticket. A refused e-mail is worth another attempt: the task is retried after the
/// pause of its policy, and the mail service sends a repeated e-mail once.
#[task_handler]
pub async fn send_e_ticket(task: SendETicketV1, mail: &Mailer) -> TaskResult {
    match mail.send(task.mail()).await {
        Ok(()) => TaskResult::done(),
        Err(refused) => TaskResult::retry(refused.to_string()),
    }
}
