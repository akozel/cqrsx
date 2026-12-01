//! Ticket delivery, step 1: the task `record_ticket` runs `RecordTicket` on the fan's ledger. The
//! ledger's `TicketRecorded` plans the e-mail in the same commit ([reactions](super::reactions)).
use crate::{
    fan::domain::{Fan, FanCommand, commands::RecordTicket},
    shared::domain::{ConcertId, FanId, venue::SeatId},
};
use cqrsx_core::{
    task::Task,
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// What the box office asks of a fan's ledger after `SeatBooked`: everything comes from that fact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "record_ticket", version = 1)]
pub struct RecordTicketV1 {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub price: u32,
    pub fan_id: FanId,
}

/// The ledger records the ticket. The command runs under the id of the task, so a task delivered
/// again is answered a duplicate, which `into` turns into done; a conflict and an unavailable
/// ledger are retried.
#[task_handler]
pub async fn record_ticket(task: RecordTicketV1, command: TaskCommand) -> TaskResult {
    let RecordTicketV1 {
        booking_id,
        concert_id,
        seat,
        price,
        fan_id,
    } = task;
    let record = FanCommand::RecordTicket(RecordTicket {
        booking_id,
        concert_id,
        seat,
        price,
    });
    command.execute::<Fan>(&fan_id, record).await.into()
}
