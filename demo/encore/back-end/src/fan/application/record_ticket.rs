//! Step 1 of ticket delivery: task `encore_record_ticket` → `Fan.RecordTicket`; the ledger's
//! `TicketRecorded` plans `encore_send_e_ticket` in the same commit ([reactions](super::reactions)).
use crate::{
    fan::domain::{Fan, FanCommand, commands::RecordTicket},
    shared::domain::{
        ConcertId, FanId, FanLedgerId,
        venue::{SeatId, Zone},
    },
};
use cqrsx_core::{
    task::Task,
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// `Concert::SeatBooked` → `Fan.RecordTicket`: step one of ticket delivery
/// ([`record_ticket`](super::record_ticket)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "encore_record_ticket", version = 1)]
pub struct RecordTicketV1 {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub zone: Zone,
    pub price: u32,
    pub fan_id: FanId,
    pub fan_name: String,
}

impl RecordTicketV1 {
    /// The fan's ledger for the concert (D-14), where the ticket goes.
    pub fn ledger(&self) -> FanLedgerId {
        FanLedgerId::new(&self.fan_id, &self.concert_id)
    }

    /// The internal `Fan` command the task asks for.
    pub fn command(self) -> FanCommand {
        FanCommand::RecordTicket(RecordTicket {
            booking_id: self.booking_id,
            concert_id: self.concert_id,
            seat: self.seat,
            zone: self.zone,
            price: self.price,
            fan_name: self.fan_name,
        })
    }
}

/// The ledger records the ticket (DESIGN.md §1.6). The command runs under the id of the task, so a task delivered
/// again is a duplicate, which is done; a conflict and an unavailable ledger are retried.
#[task_handler]
pub async fn record_ticket(task: RecordTicketV1, command: TaskCommand) -> TaskResult {
    let ledger = task.ledger();
    command.execute::<Fan>(&ledger, task.command()).await.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fan::{
        application::test_support::{attempt, command, fans, ledger, ticket},
        domain::{FanEvent, events::TicketRecorded},
    };
    use cqrsx_core::{domain::command::CommandId, journal::AggregateStore};
    use serde_json::json;

    #[tokio::test]
    async fn records_the_ticket_and_publishes_the_e_ticket_mail_task() {
        let (fans, executor) = fans();
        let (payload, correlation_id) = (ticket(), uuid::Uuid::now_v7());
        let attempt = attempt(&payload, correlation_id);
        assert_eq!(
            record_ticket.call(payload.clone(), command(&fans, &attempt)).await,
            TaskResult::Done
        );
        let events = executor.store().load_events(ledger().as_str()).await.unwrap();
        assert!(
            matches!(&events[0].payload, FanEvent::TicketRecorded(TicketRecorded { booking_id, .. }) if *booking_id == payload.booking_id)
        );
        assert_eq!(
            events[0].correlation_id,
            CommandId::from(correlation_id),
            "the step continues the chain of the task"
        );
        assert_eq!(
            events[0].command_id,
            CommandId::from(attempt.task_id()),
            "the step's command has the id of its task"
        );
        let tasks = executor.take_published_tasks();
        assert_eq!(tasks.len(), 1, "the ledger's decision planned the e-ticket");
        assert_eq!(tasks[0].format().to_string(), "encore_send_e_ticket v1");
        assert_eq!(
            tasks[0].payload(),
            &json!({ "booking_id": payload.booking_id, "concert_id": "radiohead-2026-11-21", "seat": "B4",
                     "fan_id": "fox", "fan_name": "Fox", "price": 80 })
        );
        assert_eq!(tasks[0].metadata()["correlation_id"], json!(correlation_id));
        assert_eq!(tasks[0].metadata()["command_id"], json!(attempt.task_id()));
        assert_eq!(tasks[0].max_attempts().get(), 6);
    }

    #[tokio::test]
    async fn a_redelivered_task_is_done_without_a_second_ticket() {
        let (fans, executor) = fans();
        let attempt = attempt(&ticket(), uuid::Uuid::now_v7());
        assert_eq!(record_ticket.call(ticket(), command(&fans, &attempt)).await, TaskResult::Done);
        assert_eq!(record_ticket.call(ticket(), command(&fans, &attempt)).await, TaskResult::Done);
        assert_eq!(
            executor.store().load_events(ledger().as_str()).await.unwrap().len(),
            1,
            "the second delivery is a duplicate of the first command"
        );
        assert_eq!(executor.take_published_tasks().len(), 1, "and no second e-ticket");
    }
}
