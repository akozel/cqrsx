//! Step 1 of refund: task `encore_record_cancellation` → `Fan.RecordCancellation`; the ledger's
//! `TicketCancelled` plans `encore_issue_refund` in the same commit ([reactions](super::reactions)).
use crate::{
    fan::domain::{Fan, FanCommand, FanError, commands::RecordCancellation},
    shared::domain::{ConcertId, FanId, FanLedgerId, venue::SeatId},
};
use cqrsx_core::{
    command::CommandError,
    task::Task,
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// `Concert::BookingCancelled` → `Fan.RecordCancellation`: step one of the refund
/// ([`record_cancellation`](super::record_cancellation)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "encore_record_cancellation", version = 1)]
pub struct RecordCancellationV1 {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub fan_id: FanId,
    pub refund: u32,
}

impl RecordCancellationV1 {
    /// The fan's ledger for the concert (D-14), where the cancellation goes.
    pub fn ledger(&self) -> FanLedgerId {
        FanLedgerId::new(&self.fan_id, &self.concert_id)
    }

    /// The internal `Fan` command the task asks for.
    pub fn command(self) -> FanCommand {
        FanCommand::RecordCancellation(RecordCancellation {
            booking_id: self.booking_id,
            cancellation_id: self.cancellation_id,
            refund: self.refund,
        })
    }
}

/// The ledger records the cancellation (DESIGN.md §1.6): R9 (the cancellation overtook its ticket) means "too early,
/// retry"; a duplicate (the task delivered again) is done; a conflict and an unavailable ledger are retried. The
/// command runs under the id of the task.
#[task_handler]
pub async fn record_cancellation(task: RecordCancellationV1, command: TaskCommand) -> TaskResult {
    let ledger = task.ledger();
    match command.execute::<Fan>(&ledger, task.command()).await {
        Err(CommandError::Rejected(FanError::UnknownTicket { .. })) => TaskResult::retry("unknown_ticket"),
        other => other.into(), // accepted or a duplicate: done; conflict, unavailable: retry
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fan::application::{
        record_ticket::record_ticket,
        test_support::{attempt, command, fans, ledger, ticket},
    };
    use cqrsx_core::{domain::command::CommandId, journal::AggregateStore};
    use uuid::Uuid;

    fn cancellation(booking_id: Uuid) -> RecordCancellationV1 {
        let ticket = ticket();
        RecordCancellationV1 {
            booking_id,
            cancellation_id: Uuid::now_v7(),
            concert_id: ticket.concert_id,
            seat: ticket.seat,
            fan_id: ticket.fan_id,
            refund: ticket.price,
        }
    }

    #[tokio::test]
    async fn a_cancellation_that_overtook_its_ticket_is_retried_later() {
        let (fans, executor) = fans();
        let payload = cancellation(ticket().booking_id);
        let attempt = attempt(&payload, Uuid::now_v7());
        let result = record_cancellation.call(payload.clone(), command(&fans, &attempt)).await;
        match result {
            TaskResult::Retry { reason } => {
                assert_eq!(reason.as_str(), "unknown_ticket");
            }
            other => panic!("expected a retry (R9), got {other:?}"),
        }
        assert!(
            executor.take_published_tasks().is_empty(),
            "a rejected command decided nothing, so nothing was planned or published"
        );
    }

    #[tokio::test]
    async fn a_recorded_ticket_is_cancelled_and_the_refund_mail_task_published() {
        let (fans, executor) = fans();
        let ticket = ticket();
        let recording = attempt(&ticket, Uuid::now_v7());
        assert_eq!(
            record_ticket.call(ticket.clone(), command(&fans, &recording)).await,
            TaskResult::Done
        );
        executor.take_published_tasks();
        let payload = cancellation(ticket.booking_id);
        let delivery = attempt(&payload, Uuid::now_v7());
        assert_eq!(
            record_cancellation.call(payload.clone(), command(&fans, &delivery)).await,
            TaskResult::Done
        );
        let events = executor.store().load_events(ledger().as_str()).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[1].command_id,
            CommandId::from(delivery.task_id()),
            "the step's command has the id of its task"
        );
        let refunds = executor.take_published_tasks();
        assert_eq!(
            refunds.iter().map(|task| task.format().to_string()).collect::<Vec<_>>(),
            ["encore_issue_refund v1"]
        );
        assert_eq!(
            refunds[0].payload()["cancellation_id"],
            serde_json::json!(payload.cancellation_id)
        );
        assert_eq!(refunds[0].payload()["amount"], 80);
        assert_eq!(refunds[0].metadata()["command_id"], serde_json::json!(delivery.task_id()));
        assert_eq!(
            record_cancellation.call(payload, command(&fans, &delivery)).await,
            TaskResult::Done
        );
        assert_eq!(
            executor.store().load_events(ledger().as_str()).await.unwrap().len(),
            2,
            "the second delivery is a duplicate of the first command"
        );
        assert!(executor.take_published_tasks().is_empty(), "and no second refund");
    }
}
