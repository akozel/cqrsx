//! The helpers of the feature `test-utils`: what a test does with a framework in memory. Their criterion is the API rule
//! of the framework in [`doc/components.md`](https://github.com/akozel/cqrsx/blob/main/doc/components.md#naming-and-integration-rules).
use crate::{Cqrsx, stores::JournalTaskQueue, views::ViewsError};
use cqrsx_core::{
    domain::aggregate::Aggregate,
    memory::{
        checkpoint_store::MemoryCheckpointStore, event_repository::MemoryEventRepository, task_queue::MemoryTaskQueue,
        view_repository::MemoryViewRepository,
    },
    mutex::lock,
    view::View,
    worker::{
        adapter::boxed::BoxedTaskAdapter,
        dispatcher::TaskDispatcher,
        executor::{TaskExecutor, default_executor::DefaultTaskExecutor},
        queue::{TaskProcessingError, TaskQueue},
    },
};
use std::{sync::Arc, time::Duration};
use thiserror::Error;

/// How long `catch_up` waits for the views before it gives up.
pub const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(30);

/// Every expired lease at once; the queue over PostgreSQL binds the limit as `bigint`.
const RECOVERY_LIMIT: usize = i64::MAX as usize;

/// Why `catch_up` did not see every view at the head of its journal.
#[derive(Debug, Error)]
pub enum CatchUpError {
    #[error(transparent)]
    Views(#[from] ViewsError),
    #[error("the view `{view}` is still {lag} events behind after {timeout:?}")]
    TimedOut { view: String, lag: u64, timeout: Duration },
}

impl Cqrsx {
    /// The journal in memory: the events, the snapshots and the outbox of every aggregate type; `None` when the framework
    /// keeps its journal in PostgreSQL.
    pub fn journal(&self) -> Option<&MemoryEventRepository> {
        self.stores.memory().map(|memory| &memory.journal)
    }

    /// The task queue over the journal's outbox in memory: every task with its delivery; `None` when the framework keeps
    /// its journal, and with it the outbox, in PostgreSQL.
    pub fn outbox(&self) -> Option<&MemoryTaskQueue> {
        self.stores.memory().map(|memory| memory.task_queue.as_ref())
    }

    /// The checkpoints of the processors in memory, e.g. for a test that plays an owner or a store that does not
    /// answer; `None` when the framework keeps its views, and with them the checkpoints, in PostgreSQL or MongoDB, and
    /// when the builder chose no `projections(..)`.
    pub fn checkpoints(&self) -> Option<&MemoryCheckpointStore> {
        self.stores.memory_projections().map(|views| views.checkpoints.as_ref())
    }

    /// The documents of the view `V` of the aggregate `A` in memory, e.g. for a test that writes them by hand; `None`
    /// for a view the framework keeps elsewhere or does not have.
    pub fn documents<V: View<A> + 'static, A: Aggregate + 'static>(&self) -> Option<&MemoryViewRepository<V, A>> {
        self.stores.memory_projections()?.find::<V, A>()
    }

    /// The task handlers of every module in one dispatcher, with their dependencies and the executors of every
    /// aggregate type; `None` without a task type. Its `formats()` are the list a test of the samples of stored tasks
    /// checks against (`assert_every_task_format_has_a_sample`). A test hands it an attempt of its own making (a second
    /// delivery of a task, an attempt number the queue would not give yet). The dispatcher claims nothing and settles
    /// nothing: the row of the task in the outbox stays as it was.
    pub fn dispatcher(&self) -> Option<&TaskDispatcher<BoxedTaskAdapter>> {
        self.dispatcher.as_deref()
    }

    /// Runs the tasks until none is due: every task due now, those they publish included, one at a time, by type in the
    /// order of their registration, then by when they became due, each attempt as the task runtime runs it (the
    /// handler's timeout, the pause of a retry by the policy of its type), on the framework's queue: in memory or in
    /// PostgreSQL. Expired leases return first; a delayed task and a retry wait for their time (in memory, the Tokio
    /// clock). The answer is `Ok(attempts)`. It fails when the lease recovery fails or the queue refuses a claim. An
    /// attempt whose settlement could not be confirmed is still an attempt, not an error: the task runtime treats it so
    /// (the lease returns the task later, at least once).
    pub async fn run_tasks(&self) -> Result<usize, TaskProcessingError> {
        let Some(dispatcher) = &self.dispatcher else {
            return Ok(0);
        };
        self.run_due(&self.stores.task_queue(), dispatcher).await
    }

    async fn run_due(
        &self,
        queue: &Arc<JournalTaskQueue>,
        dispatcher: &TaskDispatcher<BoxedTaskAdapter>,
    ) -> Result<usize, TaskProcessingError> {
        let settings = &self.settings;
        let executor = DefaultTaskExecutor::new(queue.clone(), *settings.task_storage()).with_policies(self.policies.clone());
        let mut attempts = 0;
        loop {
            queue.recover_expired(RECOVERY_LIMIT).await?;
            let before = attempts;
            for format in dispatcher.formats() {
                while let Some(task) = queue.claim(format, &self.owner, 1, settings.task_lease()).await?.pop() {
                    let _ = executor
                        .execute_and_settle(dispatcher, task, settings.handler_timeout())
                        .await;
                    attempts += 1;
                }
            }
            if attempts == before {
                return Ok(attempts);
            }
        }
    }

    /// Starts the projection processors on the first call, then waits until every view has applied the journal of its
    /// aggregate type to its head. It fails at once when a view's lag cannot be read, and after [`CATCH_UP_TIMEOUT`] when
    /// a view stays behind.
    pub async fn catch_up(&self) -> Result<(), CatchUpError> {
        self.catch_up_within(CATCH_UP_TIMEOUT).await
    }

    async fn catch_up_within(&self, timeout: Duration) -> Result<(), CatchUpError> {
        let processors = std::mem::take(&mut *lock(&self.processors, "framework processors"));
        if !processors.is_empty() {
            tokio::spawn(processors.run(self.shutdown.clone()));
        }
        let deadline = tokio::time::Instant::now() + timeout;
        for key in self.views().keys() {
            loop {
                let lag = self.views().lag(key.projection()).await?;
                if lag == 0 {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(CatchUpError::TimedOut {
                        view: key.projection().to_owned(),
                        lag,
                        timeout,
                    });
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CatchUpError;
    use crate::{
        Cqrsx,
        module::Module,
        setup::{Setup, SetupError},
        test_support::*,
    };
    use cqrsx_core::{
        command::causation::{COMMAND_ID, CORRELATION_ID},
        journal::repository::EventRepository,
        memory::task_queue::TaskStatus,
        projection::checkpoint::{CheckpointKey, CheckpointStore},
        task::{Task, policy::TaskPolicy},
        testing::stored::{TaskSample, assert_every_task_format_has_a_sample},
        view::repository::ViewRepository,
        worker::{
            TaskHandler, TaskResult,
            context::{TaskCommand, TaskContext},
        },
    };
    use serde::{Deserialize, Serialize};
    use std::{sync::atomic::Ordering, time::Duration};

    fn statuses(cqrsx: &Cqrsx) -> Vec<(String, TaskStatus, i32)> {
        let tasks = cqrsx.outbox().unwrap().tasks();
        tasks
            .into_iter()
            .map(|task| (task.entry.task.format().to_string(), task.status, task.attempts))
            .collect()
    }

    /// G-14, G-15, G-19: the chain runs to its end across both aggregates, its step runs its command under the id of its
    /// task in the chain of the booking, and a retry waits the pause of its policy.
    #[tokio::test(start_paused = true)]
    async fn run_tasks_runs_a_chain_across_two_aggregates_to_its_end_and_leaves_a_paused_retry_for_the_clock() {
        let (cqrsx, mailbox) = framework().await;
        mailbox.refusals.store(1, Ordering::SeqCst);
        let booked = cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        let _ = cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "panda"))
            .await;
        assert_eq!(
            cqrsx.run_tasks().await.unwrap(),
            2,
            "the step and the first attempt of its e-mail"
        );
        assert_eq!(
            statuses(&cqrsx),
            [
                ("record_ticket v1".to_owned(), TaskStatus::Completed, 1),
                ("mail_ticket v1".to_owned(), TaskStatus::Pending, 1)
            ],
            "only the booking that committed published a task"
        );
        assert!(mailbox.sent().is_empty());
        assert_eq!(
            cqrsx.run_tasks().await.unwrap(),
            0,
            "the retry waits a second (the mail policy)"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(cqrsx.run_tasks().await.unwrap(), 1);
        assert_eq!(mailbox.sent(), ["fox:A1"]);
        let tasks = cqrsx.outbox().unwrap().tasks();
        let (step, mail) = (&tasks[0].entry.task, &tasks[1].entry.task);
        let booking = booked.events[0].command_id;
        let recorded = cqrsx.journal().unwrap().events::<Wallet>("fox").await.unwrap();
        assert_eq!(
            recorded[0].correlation_id, booking,
            "the event of the step continues the chain of the booking"
        );
        assert_eq!(
            recorded[0].command_id,
            CommandId::from(step.id()),
            "the command of the step has the id of its task"
        );
        assert_eq!(
            booked.tasks[0].metadata()[CORRELATION_ID],
            serde_json::json!(booking.to_string()),
            "the step's task carries the chain of the booking"
        );
        assert_eq!(
            (&mail.metadata()[CORRELATION_ID], &mail.metadata()[COMMAND_ID]),
            (&serde_json::json!(booking.to_string()), &serde_json::json!(step.id())),
            "the e-mail's task continues the chain and names the command of the step, which has the id of the step's task"
        );
    }

    /// A handler that panics on every attempt is retried as if it answered retry: after the pauses of its policy
    /// (the mail policy: 1, 2, 4, 8, 8 s), until the policy's budget of six attempts is spent and the task fails. The
    /// runner lives on.
    #[tokio::test(start_paused = true)]
    async fn a_handler_that_always_panics_spends_the_budget_of_its_policy_and_its_task_fails() {
        let (cqrsx, mailbox) = framework().await;
        mailbox.crashes.store(usize::MAX, Ordering::SeqCst);
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        assert_eq!(
            cqrsx.run_tasks().await.unwrap(),
            2,
            "the step and the first attempt of its e-mail"
        );
        for pause in [1, 2, 4, 8, 8] {
            assert_eq!(cqrsx.run_tasks().await.unwrap(), 0, "the retry waits {pause} s");
            tokio::time::advance(Duration::from_secs(pause)).await;
            assert_eq!(cqrsx.run_tasks().await.unwrap(), 1);
        }
        assert_eq!(
            statuses(&cqrsx),
            [
                ("record_ticket v1".to_owned(), TaskStatus::Completed, 1),
                ("mail_ticket v1".to_owned(), TaskStatus::Failed, 6)
            ]
        );
        assert!(mailbox.sent().is_empty());
    }

    /// G-16: the process stops after the effects and before the acknowledgements; both tasks come back once their
    /// leases run out. The step is delivered again, runs its command under the same id, gets a duplicate, which is done, and
    /// publishes nothing twice; the e-mail goes out again.
    #[tokio::test(start_paused = true)]
    async fn a_step_redelivered_after_a_lost_acknowledgement_is_done_and_publishes_nothing_twice() {
        let (cqrsx, mailbox) = framework().await;
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        cqrsx.outbox().unwrap().lose_settlements(true);
        assert_eq!(cqrsx.run_tasks().await.unwrap(), 2);
        cqrsx.outbox().unwrap().lose_settlements(false);
        tokio::time::advance(cqrsx.settings().task_lease()).await;
        assert_eq!(
            cqrsx.run_tasks().await.unwrap(),
            0,
            "returned, they wait the redelivery backoff"
        );
        tokio::time::advance(Duration::from_secs(6)).await;
        assert_eq!(cqrsx.run_tasks().await.unwrap(), 2, "both again");
        assert_eq!(
            statuses(&cqrsx),
            [
                ("record_ticket v1".to_owned(), TaskStatus::Completed, 2),
                ("mail_ticket v1".to_owned(), TaskStatus::Completed, 2)
            ],
            "one e-mail task: one ticket"
        );
        assert_eq!(mailbox.sent(), ["fox:A1", "fox:A1"], "at least once");
        let step = cqrsx.outbox().unwrap().tasks()[0].entry.task.id();
        let recorded = cqrsx.journal().unwrap().events::<Wallet>("fox").await.unwrap();
        assert_eq!(
            recorded.iter().map(|event| event.command_id).collect::<Vec<_>>(),
            [CommandId::from(step)],
            "one event in the wallet, written under the id of the step's task: the second delivery was a duplicate"
        );
        cqrsx.catch_up().await.unwrap();
        let tickets = cqrsx.view::<Tickets>().get(&"fox").await.unwrap().unwrap();
        assert_eq!(tickets.view.seats, ["A1"]);
    }

    #[tokio::test]
    async fn a_framework_without_task_types_runs_none() {
        let cqrsx = memory_builder().module(shows).build().await.unwrap();
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        assert_eq!(cqrsx.run_tasks().await.unwrap(), 0);
        assert_eq!(statuses(&cqrsx), [("record_ticket v1".to_owned(), TaskStatus::Pending, 0)]);
    }

    #[tokio::test]
    async fn a_test_reaches_the_checkpoints_and_the_documents_in_memory() {
        let (cqrsx, _) = framework().await;
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        cqrsx.catch_up().await.unwrap();
        let halls = cqrsx.documents::<Hall, Show>().unwrap();
        assert!(halls.load("s-1").await.unwrap().is_some(), "the processor wrote it");
        assert!(cqrsx.documents::<Tickets, Wallet>().unwrap().list().await.unwrap().is_empty());
        let rows = cqrsx.checkpoints().unwrap().status(None).await.unwrap();
        assert_eq!(rows.len(), 2, "both processors registered their rows");
        let wallets_only = memory_builder().module(wallets).build().await.unwrap();
        assert!(wallets_only.documents::<Hall, Show>().is_none(), "no such view");
    }

    /// The views' store in memory exists only with `projections(InMemory)`: without it there are no checkpoints, as over
    /// PostgreSQL.
    #[tokio::test]
    async fn a_framework_without_views_in_memory_has_no_checkpoint_store() {
        let cqrsx = crate::Cqrsx::with_settings(crate::settings::Settings::default())
            .event_store(crate::memory::InMemory)
            .module(shows_and_wallets_without_views)
            .build()
            .await
            .unwrap();
        assert!(cqrsx.checkpoints().is_none(), "no projections(..), no checkpoints");
        assert!(cqrsx.journal().is_some(), "the journal is in memory all the same");
    }

    /// A store that does not answer fails `catch_up` at once, not after the timeout.
    #[tokio::test]
    async fn catch_up_over_an_unavailable_checkpoint_store_fails_without_waiting() {
        let (cqrsx, _) = framework().await;
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        cqrsx.checkpoints().unwrap().set_unavailable(true);
        let answer = tokio::time::timeout(Duration::from_secs(5), cqrsx.catch_up()).await;
        assert!(matches!(answer, Ok(Err(CatchUpError::Views(_)))), "{answer:?}");
    }

    /// A view whose checkpoint another owner holds cannot advance: `catch_up` gives up and names it.
    #[tokio::test(start_paused = true)]
    async fn catch_up_names_the_view_that_stays_behind_after_its_timeout() {
        let (cqrsx, _) = framework().await;
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        let key = CheckpointKey::of::<Hall, Show>();
        let checkpoints = cqrsx.checkpoints().unwrap();
        checkpoints.register(&key).await.unwrap();
        checkpoints
            .claim(&key, "other", Duration::from_secs(3600))
            .await
            .unwrap()
            .unwrap();
        let answer = cqrsx.catch_up_within(Duration::from_secs(1)).await;
        match answer {
            Err(CatchUpError::TimedOut { view, lag, timeout }) => {
                assert_eq!((view.as_str(), timeout), (key.projection(), Duration::from_secs(1)));
                assert!(lag > 0);
            }
            other => panic!("expected a timeout, got {other:?}"),
        }
    }

    /// The receipt of a ticket: the one task of a module of its own.
    #[derive(Debug, Serialize, Deserialize)]
    struct IssueReceipt {
        seat: String,
    }

    impl Task for IssueReceipt {
        const TYPE: &'static str = "issue_receipt";
        const VERSION: i32 = 1;
    }

    struct Receipts;

    impl TaskHandler<IssueReceipt> for Receipts {
        async fn handle(&self, _: IssueReceipt, _: &TaskContext, _: TaskCommand) -> TaskResult {
            TaskResult::Done
        }
    }

    fn receipts(_: &Setup) -> Result<Module, SetupError> {
        Ok(Module::new("receipts").task(Receipts, TaskPolicy::default()))
    }

    const RECORD_TICKET: &str = r#"{"fan":"fox","seat":"B4"}"#;
    const MAIL_TICKET: &str = r#"{"to":"fox","seat":"B4"}"#;
    const ISSUE_RECEIPT: &str = r#"{"seat":"B4"}"#;

    /// The formats of the dispatcher are the formats of the task handlers of every module: the list a test of the
    /// samples of stored tasks checks against.
    #[tokio::test]
    async fn the_dispatcher_names_the_task_formats_of_every_module_for_the_samples() {
        let cqrsx = memory_builder().module(wallets).module(receipts).build().await.unwrap();
        let formats: Vec<String> = cqrsx
            .dispatcher()
            .unwrap()
            .formats()
            .iter()
            .map(ToString::to_string)
            .collect();
        for format in ["record_ticket v1", "mail_ticket v1", "issue_receipt v1"] {
            assert!(
                formats.iter().any(|actual| actual == format),
                "{format} is not in {formats:?}"
            );
        }
        assert_eq!(formats.len(), 3, "{formats:?}");
        assert_every_task_format_has_a_sample(
            cqrsx.dispatcher().unwrap().formats(),
            &[
                TaskSample::of::<RecordTicket>("record_ticket", 1, RECORD_TICKET),
                TaskSample::of::<MailTicket>("mail_ticket", 1, MAIL_TICKET),
                TaskSample::of::<IssueReceipt>("issue_receipt", 1, ISSUE_RECEIPT),
            ],
        );
    }

    #[tokio::test]
    #[should_panic(expected = "no sample of the task format issue_receipt v1")]
    async fn a_format_of_the_second_module_without_a_sample_is_named() {
        let cqrsx = memory_builder().module(wallets).module(receipts).build().await.unwrap();
        assert_every_task_format_has_a_sample(
            cqrsx.dispatcher().unwrap().formats(),
            &[
                TaskSample::of::<RecordTicket>("record_ticket", 1, RECORD_TICKET),
                TaskSample::of::<MailTicket>("mail_ticket", 1, MAIL_TICKET),
            ],
        );
    }
}
