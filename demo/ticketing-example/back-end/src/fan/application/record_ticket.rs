//! Ticket delivery, step 1: the task `record_ticket` runs `RecordTicket` on the fan's ledger. The
//! ledger's `TicketRecorded` plans the e-mail in the same commit ([reactions](super::reactions)).
use crate::{
    fan::domain::{Fan, FanCommand, commands::RecordTicket},
    shared::domain::{ConcertId, FanId, venue::SeatId},
};
use cqrsx_core::{
    task::task,
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// What the box office asks of a fan's ledger after `SeatBooked`: everything comes from that fact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[task(name = "record_ticket", version = 2)]
pub struct RecordTicketV2 {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    /// The price paid, in cents.
    pub price_cents: u64,
    pub fan_id: FanId,
}

/// What the box office asked of a fan's ledger in release 1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[task(name = "record_ticket", version = 1)]
pub struct RecordTicketV1 {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    /// The price paid, in whole euros.
    pub price: u32,
    pub fan_id: FanId,
}

/// The ledger records the ticket. The command runs under the id of the task, so a task delivered
/// again is answered a duplicate, which `into` turns into done; a conflict and an unavailable
/// ledger are retried.
#[task_handler]
pub async fn record_ticket(task: RecordTicketV2, command: TaskCommand) -> TaskResult {
    let RecordTicketV2 {
        booking_id,
        concert_id,
        seat,
        price_cents,
        fan_id,
    } = task;
    record(
        fan_id,
        RecordTicket {
            booking_id,
            concert_id,
            seat,
            price_cents,
        },
        command,
    )
    .await
}

/// Records the ticket of a task of version 1: the price in whole euros becomes cents. It stays
/// registered while the queue may hold a task of version 1 (pending, in work, or failed and to be
/// requeued): a task of a version without a handler stays pending, and the log only warns about it.
#[task_handler]
pub async fn record_ticket_v1(task: RecordTicketV1, command: TaskCommand) -> TaskResult {
    let RecordTicketV1 {
        booking_id,
        concert_id,
        seat,
        price,
        fan_id,
    } = task;
    record(
        fan_id,
        RecordTicket {
            booking_id,
            concert_id,
            seat,
            price_cents: u64::from(price) * 100,
        },
        command,
    )
    .await
}

/// What both versions share: the command runs on the ledger of `fan_id`.
async fn record(fan_id: FanId, ticket: RecordTicket, command: TaskCommand) -> TaskResult {
    let record = FanCommand::RecordTicket(ticket);
    command.execute::<Fan>(&fan_id, record).await.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fan::domain::{FanEvent, events::TicketRecorded};
    use cqrsx_core::{
        journal::AggregateStore, task::attempt::TaskAttempt,
        testing::command_executor::TestCommandExecutor, worker::context::Executors,
    };
    use serde_json::json;
    use std::sync::Arc;

    /// The task of release 1 is handed to its handler as the task runtime would do it, over
    /// ledgers in memory: the ledger records the price in cents. The price is the one the task
    /// carries, 50 euros, not the price of the seat today.
    #[tokio::test]
    async fn a_task_of_version_1_records_the_price_in_cents() {
        let ledgers = Arc::new(TestCommandExecutor::<Fan>::new(()));
        let concert_id: ConcertId = "metallica".parse().unwrap();
        let seat = crate::shared::domain::venue::VENUE.seat("E2").unwrap();
        assert_eq!(seat.price_cents, 5_090, "the price of the seat today");
        let seat = seat.id;
        let booking_id = Uuid::now_v7();
        let task = RecordTicketV1 {
            booking_id,
            concert_id: concert_id.clone(),
            seat: seat.clone(),
            price: 50,
            fan_id: "dino".parse().unwrap(),
        };
        let attempt = TaskAttempt::try_first(&task, json!({})).unwrap();
        let executors = Executors::default()
            .register::<Fan, _>(ledgers.clone())
            .unwrap();
        let answer = record_ticket_v1
            .call(task, TaskCommand::new(&attempt, executors))
            .await;
        assert_eq!(answer, TaskResult::done());
        let events = ledgers.store().load_events("dino").await.unwrap();
        let recorded: Vec<_> = events
            .into_iter()
            .map(|envelope| envelope.payload)
            .collect();
        assert_eq!(
            recorded,
            vec![FanEvent::TicketRecorded(TicketRecorded {
                booking_id,
                concert_id,
                seat,
                price_cents: 5_000,
            })]
        );
    }
}
