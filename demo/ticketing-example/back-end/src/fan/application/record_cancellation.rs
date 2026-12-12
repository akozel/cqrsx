//! Refund, step 1: the task `record_cancellation` runs `RecordCancellation` on the fan's ledger.
//! The ledger's `TicketCancelled` plans the refund in the same commit
//! ([reactions](super::reactions)).
use crate::{
    fan::domain::{Fan, FanCommand, FanError, commands::RecordCancellation},
    shared::domain::FanId,
};
use cqrsx_core::{
    command::CommandError,
    task::task,
    worker::{TaskResult, context::TaskCommand, task_handler},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// What the box office asks of a fan's ledger after `BookingCancelled`: everything comes from that
/// fact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[task(name = "record_cancellation", version = 2)]
pub struct RecordCancellationV2 {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub fan_id: FanId,
    /// The refund, in cents.
    pub refund_cents: u64,
}

/// What the box office asked of a fan's ledger after `BookingCancelled` in release 1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[task(name = "record_cancellation", version = 1)]
pub struct RecordCancellationV1 {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub fan_id: FanId,
    /// The refund, in whole euros.
    pub refund: u32,
}

/// The ledger records the cancellation. A ticket the ledger does not know yet means "too early":
/// the task tries again after the pause of its policy. Anything else is answered as for every
/// command of a task.
#[task_handler]
pub async fn record_cancellation(task: RecordCancellationV2, command: TaskCommand) -> TaskResult {
    let RecordCancellationV2 {
        booking_id,
        cancellation_id,
        fan_id,
        refund_cents,
    } = task;
    record(
        fan_id,
        RecordCancellation {
            booking_id,
            cancellation_id,
            refund_cents,
        },
        command,
    )
    .await
}

/// Records the cancellation of a task of version 1: the refund in whole euros becomes cents. It
/// stays registered while the queue may hold a task of version 1 (pending, in work, or failed and
/// to be requeued): a task of a version without a handler stays pending, and the log only warns
/// about it.
#[task_handler]
pub async fn record_cancellation_v1(
    task: RecordCancellationV1,
    command: TaskCommand,
) -> TaskResult {
    let RecordCancellationV1 {
        booking_id,
        cancellation_id,
        fan_id,
        refund,
    } = task;
    record(
        fan_id,
        RecordCancellation {
            booking_id,
            cancellation_id,
            refund_cents: u64::from(refund) * 100,
        },
        command,
    )
    .await
}

/// What both versions share: a ticket the ledger does not know yet is retried later.
async fn record(
    fan_id: FanId,
    cancellation: RecordCancellation,
    command: TaskCommand,
) -> TaskResult {
    let cancel = FanCommand::RecordCancellation(cancellation);
    match command.execute::<Fan>(&fan_id, cancel).await {
        Err(CommandError::Rejected(FanError::UnknownTicket { .. })) => {
            TaskResult::retry("unknown_ticket")
        }
        answer => answer.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::{
        task::attempt::TaskAttempt, testing::command_executor::TestCommandExecutor,
        worker::context::Executors,
    };
    use serde_json::json;
    use std::sync::Arc;

    /// The task is handed to its handler as the task runtime would do it, over ledgers in memory
    /// that hold no ticket.
    #[tokio::test]
    async fn a_cancellation_that_overtook_its_ticket_is_retried_later() {
        let ledgers = Arc::new(TestCommandExecutor::<Fan>::new(()));
        let task = RecordCancellationV2 {
            booking_id: Uuid::now_v7(),
            cancellation_id: Uuid::now_v7(),
            fan_id: "fox".parse().unwrap(),
            refund_cents: 8_000,
        };
        let attempt = TaskAttempt::try_first(&task, json!({})).unwrap();
        let executors = Executors::default()
            .register::<Fan, _>(ledgers.clone())
            .unwrap();
        let answer = record_cancellation
            .call(task, TaskCommand::new(&attempt, executors))
            .await;
        assert_eq!(answer, TaskResult::retry("unknown_ticket"));
        assert!(
            ledgers.take_published_tasks().is_empty(),
            "a rejected command plans nothing"
        );
    }

    /// The same for a task of version 1 that is still in the queue.
    #[tokio::test]
    async fn a_cancellation_of_version_1_that_overtook_its_ticket_is_retried_later() {
        let ledgers = Arc::new(TestCommandExecutor::<Fan>::new(()));
        let task = RecordCancellationV1 {
            booking_id: Uuid::now_v7(),
            cancellation_id: Uuid::now_v7(),
            fan_id: "fox".parse().unwrap(),
            refund: 80,
        };
        let attempt = TaskAttempt::try_first(&task, json!({})).unwrap();
        let executors = Executors::default()
            .register::<Fan, _>(ledgers.clone())
            .unwrap();
        let answer = record_cancellation_v1
            .call(task, TaskCommand::new(&attempt, executors))
            .await;
        assert_eq!(answer, TaskResult::retry("unknown_ticket"));
        assert!(
            ledgers.take_published_tasks().is_empty(),
            "a rejected command plans nothing"
        );
    }
}
