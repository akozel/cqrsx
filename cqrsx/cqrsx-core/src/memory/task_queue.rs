//! A task queue in memory: the statements of the PostgreSQL queue (`postgres::task_queue`) over the outbox of a
//! [`MemoryEventRepository`], whose rows keep the columns of their delivery. The outbox and the queue are one table, as in
//! PostgreSQL: a task the journal publishes with its event is pending at once.
//!
//! The rules, by meaning:
//! - a task is pending from its write on, available at once, after its delay or at its time;
//! - a claim takes the pending tasks of one format whose time has come, by availability and then id, up to its limit;
//!   it leases them to the owner (a fresh token, the lease from now), counts the attempt and anchors the local
//!   deadline before it reads;
//! - a settlement needs the token of a lease that has not run out, else the ownership is lost; a completion and a
//!   failure close the task, a retry makes it pending again after its pause, and on its last attempt fails it;
//!   a task that did not read as a task of its handler fails on whatever attempt it is;
//!   the reason is kept, at most 2048 characters;
//! - a failed task keeps its cause (`failure_cause`), written by the transition that fails it: `handler_failure` for a
//!   failure the handler answered, `unreadable_task` for an unreadable one, `attempt_limit_reached` for a retry on the
//!   last attempt, `lease_expired` for a recovery on the last attempt; no other task has a cause;
//! - a recovery takes the expired leases, by their end and then id, up to its limit: a task with attempts left is
//!   pending again after the queue's redelivery backoff, the others fail (`worker lease expired`);
//! - the stored formats are the formats of the tasks that may still run, once per state: every pending task whatever
//!   its time, every task in work whatever its lease, and the failed ones that finished within the window and did not
//!   fail by the handler's answer; a completed task is never named. They come in the order of type by bytes, version
//!   and state; nothing changes.
//!
//! Where it differs from PostgreSQL:
//! - the clock is Tokio's (`tokio::time::Instant`), not the server's, so a paused test clock moves the pauses and the
//!   leases; a task due at a time (`TaskSchedule::at`) gets its delay from `Utc::now()` when it is written;
//! - every statement holds the journal's lock: there are no concurrent transactions to skip (`SKIP LOCKED`), and two
//!   claims never overlap, as in PostgreSQL;
//! - a row is always a valid delivery (`NewTask` checked it), so none is left to recovery for that;
//! - nothing keeps when a task was created; when it finished or failed is kept by the clock of Tokio;
//! - [`lose_settlements`](MemoryTaskQueue::lose_settlements) lets a test lose the acknowledgements, as a process that
//!   stops after the effect and before its settlement.
use crate::{
    memory::event_repository::{MemoryEventRepository, OutboxEntry, OutboxRow},
    task::{NewTask, attempt::TaskAttempt, format::TaskFormat, policy::redelivery_backoff},
    worker::queue::{
        QueueRequestError, StoredTaskFormat, StoredTaskStatus, TaskProcessingError, TaskQueue,
        lease::{LeasedTask, TaskLease},
        settlement::{LeaseRecoveryReport, SettlementRequest, SettlementResult, TaskFailure, TaskFailureCause},
    },
};
use chrono::Utc;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;

/// The longest reason a settlement keeps, as the PostgreSQL queue keeps it.
pub(crate) const MAX_REASON_CHARS: usize = 2048;

/// The reason a recovered task keeps.
const LEASE_EXPIRED: &str = "worker lease expired";

/// Where a task is in its delivery: the `status` of the outbox row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskStatus {
    Pending,
    Processing,
    Completed,
    Failed,
}

/// One task of the queue as a test sees it: the outbox entry and its delivery.
#[derive(Clone, Debug, PartialEq)]
pub struct QueuedTask {
    pub aggregate_type: String,
    pub entry: OutboxEntry,
    pub status: TaskStatus,
    /// Claims so far.
    pub attempts: i32,
    /// Who holds the lease of a task in processing.
    pub owner: Option<String>,
    pub last_error: Option<String>,
    /// Why a failed task failed; none for a task in any other state.
    pub failure_cause: Option<TaskFailureCause>,
}

/// The lease of a task in processing: `owner`, `lease_token`, `lease_until`.
#[derive(Debug)]
struct Lease {
    owner: String,
    token: Uuid,
    until: Instant,
}

/// The delivery columns of an outbox row.
#[derive(Debug)]
pub(crate) struct Delivery {
    status: TaskStatus,
    attempts: i32,
    available_at: Instant,
    lease: Option<Lease>,
    last_error: Option<String>,
    failure_cause: Option<TaskFailureCause>,
    /// When the task completed or failed, by the clock of Tokio.
    finished_at: Option<Instant>,
}

impl Delivery {
    /// A task written `now`: pending, available at once, after its delay or at its time.
    pub(crate) fn pending(task: &NewTask, now: Instant) -> Self {
        let delay = match (task.schedule().delay(), task.schedule().time()) {
            (Some(delay), _) => delay,
            (None, Some(at)) => (at - Utc::now()).to_std().unwrap_or(Duration::ZERO),
            (None, None) => Duration::ZERO,
        };
        Self {
            status: TaskStatus::Pending,
            attempts: 0,
            available_at: now + delay,
            lease: None,
            last_error: None,
            failure_cause: None,
            finished_at: None,
        }
    }
}

/// The task queue over the outbox of `journal`: see the [module](self). Clones share the journal and the switch of
/// [`lose_settlements`](Self::lose_settlements).
#[derive(Clone, Debug)]
pub struct MemoryTaskQueue {
    journal: MemoryEventRepository,
    lose: Arc<AtomicBool>,
}

impl MemoryTaskQueue {
    /// The queue of the tasks `journal` publishes.
    pub fn new(journal: MemoryEventRepository) -> Self {
        Self {
            journal,
            lose: Arc::default(),
        }
    }

    /// Every task of the outbox, in the order of the writes, with its delivery.
    pub fn tasks(&self) -> Vec<QueuedTask> {
        self.journal.outbox_rows(|rows| {
            rows.iter()
                .map(|row| QueuedTask {
                    aggregate_type: row.aggregate_type.clone(),
                    entry: row.entry.clone(),
                    status: row.delivery.status,
                    attempts: row.delivery.attempts,
                    owner: row.delivery.lease.as_ref().map(|lease| lease.owner.clone()),
                    last_error: row.delivery.last_error.clone(),
                    failure_cause: row.delivery.failure_cause,
                })
                .collect()
        })
    }

    /// While `lose` holds, a settlement never reaches the queue: the task stays leased until its lease runs out and a
    /// recovery returns it, as when the process stops after the effect and before the acknowledgement. The executor gets
    /// `TaskProcessingError::Unavailable`.
    pub fn lose_settlements(&self, lose: bool) {
        self.lose.store(lose, Ordering::SeqCst);
    }
}

/// A limit the PostgreSQL queue binds as a `bigint`.
fn checked_limit(limit: usize) -> Result<usize, TaskProcessingError> {
    i64::try_from(limit).map_err(|_| QueueRequestError::InvalidLimit)?;
    Ok(limit)
}

/// The `rows` that `selected` keeps, ordered by `key` and cut to `limit`.
fn take<K: Ord>(
    rows: &mut [OutboxRow],
    selected: impl Fn(&OutboxRow) -> bool,
    key: impl Fn(&OutboxRow) -> K,
    limit: usize,
) -> Vec<&mut OutboxRow> {
    let mut taken: Vec<&mut OutboxRow> = rows.iter_mut().filter(|row| selected(row)).collect();
    taken.sort_by_key(|row| key(row));
    taken.truncate(limit);
    taken
}

fn reason(text: &str) -> Option<String> {
    Some(text.chars().take(MAX_REASON_CHARS).collect())
}

/// The transition to `failed`: status, time, text and cause are written together.
fn fail(delivery: &mut Delivery, now: Instant, last_error: Option<String>, cause: TaskFailureCause) {
    delivery.status = TaskStatus::Failed;
    delivery.finished_at = Some(now);
    delivery.last_error = last_error;
    delivery.failure_cause = Some(cause);
}

fn failure(attempt: &TaskAttempt, cause: TaskFailureCause) -> SettlementResult {
    SettlementResult::Failed(TaskFailure {
        task_id: attempt.task_id(),
        format: attempt.format().clone(),
        attempt_number: attempt.number(),
        cause,
    })
}

impl TaskQueue for MemoryTaskQueue {
    async fn claim(
        &self,
        format: &TaskFormat,
        owner: &str,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<LeasedTask>, TaskProcessingError> {
        if lease_duration.is_zero() {
            return Err(QueueRequestError::InvalidLeaseDuration.into());
        }
        let now = Instant::now();
        let until = now
            .checked_add(lease_duration)
            .ok_or(QueueRequestError::InvalidLeaseDuration)?;
        let limit = checked_limit(limit)?;
        self.journal.outbox_rows(|rows| {
            let ready = |row: &OutboxRow| {
                row.delivery.status == TaskStatus::Pending
                    && row.entry.task.format() == format
                    && row.delivery.available_at <= now
            };
            let order = |row: &OutboxRow| (row.delivery.available_at, row.entry.task.id());
            take(rows, ready, order, limit)
                .into_iter()
                .map(|row| {
                    let (task, delivery) = (&row.entry.task, &mut row.delivery);
                    let token = Uuid::new_v4();
                    delivery.status = TaskStatus::Processing;
                    delivery.attempts += 1;
                    delivery.lease = Some(Lease {
                        owner: owner.to_owned(),
                        token,
                        until,
                    });
                    let attempt = TaskAttempt::try_new(
                        task.id(),
                        task.format().clone(),
                        task.payload().clone(),
                        task.metadata().clone(),
                        delivery.attempts,
                    )
                    .map_err(|_| TaskProcessingError::InvalidDelivery)?;
                    Ok(LeasedTask::new(attempt, TaskLease::new(token, until)))
                })
                .collect()
        })
    }

    async fn settle(&self, task: &LeasedTask, request: SettlementRequest) -> Result<SettlementResult, TaskProcessingError> {
        if self.lose.load(Ordering::SeqCst) {
            return Err(TaskProcessingError::Unavailable);
        }
        if let SettlementRequest::Retry { delay, .. } = &request {
            i64::try_from(delay.as_millis()).map_err(|_| QueueRequestError::InvalidRetryDelay)?;
        }
        let now = Instant::now();
        let attempt = task.attempt();
        Ok(self.journal.outbox_rows(|rows| {
            let owned = rows.iter_mut().find(|row| {
                row.entry.task.id() == attempt.task_id()
                    && row
                        .delivery
                        .lease
                        .as_ref()
                        .is_some_and(|lease| lease.token == task.lease().token() && lease.until > now)
            });
            let Some(row) = owned else {
                return SettlementResult::OwnershipLost;
            };
            let delivery = &mut row.delivery;
            delivery.lease = None;
            match request {
                SettlementRequest::Completed => {
                    delivery.status = TaskStatus::Completed;
                    delivery.finished_at = Some(now);
                    delivery.last_error = None;
                    SettlementResult::Completed
                }
                SettlementRequest::Failed { reason: text } => {
                    fail(delivery, now, reason(&text), TaskFailureCause::HandlerFailure);
                    failure(attempt, TaskFailureCause::HandlerFailure)
                }
                SettlementRequest::Unreadable { reason: text } => {
                    fail(delivery, now, reason(&text), TaskFailureCause::UnreadableTask);
                    failure(attempt, TaskFailureCause::UnreadableTask)
                }
                SettlementRequest::Retry { delay, reason: text } => {
                    if delivery.attempts >= i32::from(row.entry.task.max_attempts().get()) {
                        fail(delivery, now, reason(&text), TaskFailureCause::AttemptLimitReached);
                        failure(attempt, TaskFailureCause::AttemptLimitReached)
                    } else {
                        delivery.last_error = reason(&text);
                        delivery.status = TaskStatus::Pending;
                        delivery.available_at = now + delay;
                        SettlementResult::RetryScheduled
                    }
                }
            }
        }))
    }

    async fn recover_expired(&self, limit: usize) -> Result<LeaseRecoveryReport, TaskProcessingError> {
        let limit = checked_limit(limit)?;
        let now = Instant::now();
        Ok(self.journal.outbox_rows(|rows| {
            let expired = |row: &OutboxRow| row.delivery.lease.as_ref().is_some_and(|lease| lease.until <= now);
            let order = |row: &OutboxRow| (row.delivery.lease.as_ref().map(|lease| lease.until), row.entry.task.id());
            let (mut retried, mut failures) = (0, Vec::new());
            let taken = take(rows, expired, order, limit);
            for row in taken {
                let (task, delivery) = (&row.entry.task, &mut row.delivery);
                delivery.lease = None;
                if delivery.attempts >= i32::from(task.max_attempts().get()) {
                    fail(delivery, now, Some(LEASE_EXPIRED.to_owned()), TaskFailureCause::LeaseExpired);
                    failures.push(TaskFailure {
                        task_id: task.id(),
                        format: task.format().clone(),
                        attempt_number: delivery.attempts,
                        cause: TaskFailureCause::LeaseExpired,
                    });
                } else {
                    delivery.last_error = Some(LEASE_EXPIRED.to_owned());
                    delivery.status = TaskStatus::Pending;
                    delivery.available_at = now + redelivery_backoff(delivery.attempts);
                    retried += 1;
                }
            }
            LeaseRecoveryReport::new(retried, failures)
        }))
    }

    async fn stored_formats(&self, failed_within: Duration) -> Result<Vec<StoredTaskFormat>, TaskProcessingError> {
        i64::try_from(failed_within.as_millis()).map_err(|_| QueueRequestError::InvalidFailedWindow)?;
        let now = Instant::now();
        let found: BTreeMap<(String, i32, StoredTaskStatus), TaskFormat> = self.journal.outbox_rows(|rows| {
            let mut found = BTreeMap::new();
            for row in rows.iter() {
                let status = match row.delivery.status {
                    TaskStatus::Pending => StoredTaskStatus::Pending,
                    TaskStatus::Processing => StoredTaskStatus::Processing,
                    TaskStatus::Failed => StoredTaskStatus::Failed,
                    TaskStatus::Completed => continue,
                };
                let recent = row
                    .delivery
                    .finished_at
                    .is_some_and(|finished| now.saturating_duration_since(finished) <= failed_within);
                let counted = row.delivery.failure_cause != Some(TaskFailureCause::HandlerFailure);
                if status == StoredTaskStatus::Failed && !(recent && counted) {
                    continue;
                }
                let format = row.entry.task.format();
                found.insert((format.task_type().to_owned(), format.task_version(), status), format.clone());
            }
            found
        });
        Ok(found
            .into_iter()
            .map(|((_, _, status), format)| StoredTaskFormat { format, status })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::command::CommandId;
    use crate::{
        domain::{
            aggregate::tests::{Delta, Ledger},
            event::EventEnvelope,
        },
        journal::{repository::EventRepository, serialized_event::SerializedEvent},
        task::TaskSchedule,
    };
    use chrono::{SubsecRound, Utc};
    use serde_json::json;
    use std::{collections::HashMap, num::NonZeroU16};

    const LEASE: Duration = Duration::from_secs(60);

    fn format(name: &str) -> TaskFormat {
        TaskFormat::try_new(name, 1).unwrap()
    }

    fn task(name: &str, n: u8) -> NewTask {
        NewTask::from_payload(format(name), json!({ "n": n }))
            .unwrap()
            .with_metadata([("correlation_id", "c-1")])
    }

    /// The journal and its queue, with the tasks published by a write of `aggregate` at `sequence`.
    async fn publish(journal: &MemoryEventRepository, aggregate: &str, sequence: usize, tasks: &[NewTask]) {
        let event = SerializedEvent::try_from(&EventEnvelope::<Ledger> {
            aggregate_id: aggregate.into(),
            sequence,
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now().trunc_subsecs(6),
            payload: Delta(1),
            metadata: HashMap::new(),
        })
        .unwrap();
        journal.persist_with_tasks::<Ledger>(&[event], None, tasks).await.unwrap();
    }

    fn ids(claimed: &[LeasedTask]) -> Vec<Uuid> {
        claimed.iter().map(|task| task.attempt().task_id()).collect()
    }

    fn statuses(queue: &MemoryTaskQueue) -> Vec<(TaskStatus, i32)> {
        queue.tasks().iter().map(|task| (task.status, task.attempts)).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_is_pending_from_its_write_and_a_delayed_one_once_its_time_has_come() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let now = task("notify", 1);
        let after = task("notify", 2).with_schedule(TaskSchedule::after(Duration::from_secs(10)).unwrap());
        let at = task("notify", 3).with_schedule(TaskSchedule::at(Utc::now() + chrono::TimeDelta::seconds(20)));
        let past = task("notify", 4).with_schedule(TaskSchedule::at(Utc::now() - chrono::TimeDelta::hours(1)));
        publish(&journal, "a", 1, &[now.clone(), after.clone(), at.clone(), past.clone()]).await;
        assert_eq!(statuses(&queue), [(TaskStatus::Pending, 0); 4]);
        let mut due = vec![now.id(), past.id()];
        due.sort();
        let claimed = queue.claim(&format("notify"), "w", 10, LEASE).await.unwrap();
        assert_eq!(ids(&claimed), due, "due at once: by availability, then id");
        tokio::time::advance(Duration::from_secs(10)).await;
        let claimed = queue.claim(&format("notify"), "w", 10, LEASE).await.unwrap();
        assert_eq!(ids(&claimed), [after.id()]);
        tokio::time::advance(Duration::from_secs(10)).await;
        let claimed = queue.claim(&format("notify"), "w", 10, LEASE).await.unwrap();
        assert_eq!(ids(&claimed), [at.id()]);
        assert_eq!(statuses(&queue), [(TaskStatus::Processing, 1); 4]);
        let queued = &queue.tasks()[0];
        assert_eq!(
            (
                queued.aggregate_type.as_str(),
                queued.owner.as_deref(),
                &queued.entry,
                &queued.last_error
            ),
            ("ledger", Some("w"), &journal.outbox::<Ledger>()[0], &None)
        );
    }

    fn versioned(name: &str, version: i32, n: u32) -> NewTask {
        NewTask::from_payload(TaskFormat::try_new(name, version).unwrap(), json!({ "n": n })).unwrap()
    }

    /// What the queue names: a format in a state.
    fn named(name: &str, version: i32, status: StoredTaskStatus) -> StoredTaskFormat {
        StoredTaskFormat {
            format: TaskFormat::try_new(name, version).unwrap(),
            status,
        }
    }

    const WINDOW: Duration = Duration::from_secs(100);

    /// A task of `name` version 1 published alone, claimed and settled with `request`.
    async fn finish(journal: &MemoryEventRepository, queue: &MemoryTaskQueue, name: &str, request: SettlementRequest) {
        publish(journal, name, 1, &[task(name, 1)]).await;
        let claimed = queue.claim(&format(name), "w", 1, LEASE).await.unwrap();
        queue.settle(&claimed[0], request).await.unwrap();
    }

    /// A failure the start check counts: the task did not read.
    fn failed() -> SettlementRequest {
        SettlementRequest::Unreadable { reason: "no".into() }
    }

    /// A failure the start check does not count: the handler answered it.
    fn refused() -> SettlementRequest {
        SettlementRequest::Failed { reason: "no".into() }
    }

    fn causes(queue: &MemoryTaskQueue) -> Vec<Option<TaskFailureCause>> {
        queue.tasks().iter().map(|task| task.failure_cause).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_queue_and_a_queue_of_completed_tasks_name_no_format() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        assert!(queue.stored_formats(WINDOW).await.unwrap().is_empty());
        finish(&journal, &queue, "mail", SettlementRequest::Completed).await;
        finish(&journal, &queue, "refund", SettlementRequest::Completed).await;
        assert_eq!(statuses(&queue), [(TaskStatus::Completed, 1); 2]);
        assert!(queue.stored_formats(WINDOW).await.unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_task_is_named_whether_its_time_is_long_past_just_now_or_in_the_future() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let past = task("past", 1).with_schedule(TaskSchedule::at(Utc::now() - chrono::TimeDelta::days(30)));
        let later = task("later", 2).with_schedule(TaskSchedule::after(Duration::from_secs(86_400)).unwrap());
        publish(&journal, "a", 1, &[past, task("now", 3), later]).await;
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [
                named("later", 1, StoredTaskStatus::Pending),
                named("now", 1, StoredTaskStatus::Pending),
                named("past", 1, StoredTaskStatus::Pending),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_in_work_is_named_while_its_lease_holds_and_after_it_ran_out_until_a_recovery() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "a", 1, &[task("mail", 1)]).await;
        queue.claim(&format("mail"), "w", 1, LEASE).await.unwrap();
        let in_work = [named("mail", 1, StoredTaskStatus::Processing)];
        assert_eq!(queue.stored_formats(WINDOW).await.unwrap(), in_work);
        tokio::time::advance(LEASE * 2).await;
        assert_eq!(queue.stored_formats(WINDOW).await.unwrap(), in_work, "no recovery yet");
        queue.recover_expired(10).await.unwrap();
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [named("mail", 1, StoredTaskStatus::Pending)],
            "a recovered task waits again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_task_is_named_within_the_window_with_its_bound_and_not_after_it() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        finish(&journal, &queue, "outside", failed()).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        finish(&journal, &queue, "boundary", failed()).await;
        tokio::time::advance(Duration::from_secs(49)).await;
        finish(&journal, &queue, "inside", failed()).await;
        tokio::time::advance(Duration::from_secs(51)).await;
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [
                named("boundary", 1, StoredTaskStatus::Failed),
                named("inside", 1, StoredTaskStatus::Failed),
            ],
            "the failure 100 s ago is in, the one 101 s ago is out; the fresh one stays"
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [named("inside", 1, StoredTaskStatus::Failed)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_freshest_failure_of_a_format_decides_and_a_format_of_old_failures_leaves_its_neighbours() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "mixed", 1, &[task("mixed", 1), task("mixed", 2)]).await;
        let claimed = queue.claim(&format("mixed"), "w", 1, LEASE).await.unwrap();
        queue.settle(&claimed[0], failed()).await.unwrap();
        finish(&journal, &queue, "b_old", failed()).await;
        tokio::time::advance(Duration::from_secs(90)).await;
        finish(&journal, &queue, "a_fresh", failed()).await;
        finish(&journal, &queue, "c_fresh", failed()).await;
        let claimed = queue.claim(&format("mixed"), "w", 1, LEASE).await.unwrap();
        queue.settle(&claimed[0], failed()).await.unwrap();
        tokio::time::advance(Duration::from_secs(11)).await;
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [
                named("a_fresh", 1, StoredTaskStatus::Failed),
                named("c_fresh", 1, StoredTaskStatus::Failed),
                named("mixed", 1, StoredTaskStatus::Failed),
            ],
            "b_old failed 101 s ago and is out between two fresh ones; mixed has an old failure and a fresh one"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_format_in_two_and_in_three_states_is_named_once_per_state() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(
            &journal,
            "a",
            1,
            &[task("mail", 1), task("mail", 2), task("mail", 3), task("two", 4)],
        )
        .await;
        let claimed = queue.claim(&format("mail"), "w", 1, LEASE).await.unwrap();
        queue.settle(&claimed[0], failed()).await.unwrap();
        queue.claim(&format("mail"), "w", 1, LEASE).await.unwrap();
        queue.claim(&format("two"), "w", 1, LEASE).await.unwrap();
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [
                named("mail", 1, StoredTaskStatus::Pending),
                named("mail", 1, StoredTaskStatus::Processing),
                named("mail", 1, StoredTaskStatus::Failed),
                named("two", 1, StoredTaskStatus::Processing),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_that_waits_again_after_a_retry_is_named_as_pending_only() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "a", 1, &[task("mail", 1)]).await;
        let claimed = queue.claim(&format("mail"), "w", 1, LEASE).await.unwrap();
        let retry = SettlementRequest::Retry {
            delay: Duration::from_secs(3600),
            reason: "busy".into(),
        };
        queue.settle(&claimed[0], retry).await.unwrap();
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [named("mail", 1, StoredTaskStatus::Pending)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_formats_come_by_type_bytes_then_numeric_version_whatever_the_number_of_tasks_or_the_order_of_writes() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let mut tasks = Vec::new();
        for (n, (name, version)) in [("mail_digest", 1), ("mail", 10), ("zeta", 1), ("mail", 2), ("mail", 1)]
            .into_iter()
            .enumerate()
        {
            tasks.push(versioned(name, version, n as u32));
        }
        for (n, name) in ["Mail", "MAIL", "mail_Z", "é", "mail__x", "a"].into_iter().enumerate() {
            tasks.push(versioned(name, 1, 100 + n as u32));
        }
        tasks.extend((0..50).map(|n| versioned("mail", 2, 200 + n)));
        tasks.push(versioned("aaa_only_one", 7, 300));
        publish(&journal, "a", 1, &tasks).await;
        let formats: Vec<(String, i32)> = queue
            .stored_formats(WINDOW)
            .await
            .unwrap()
            .iter()
            .map(|stored| (stored.format.task_type().to_owned(), stored.format.task_version()))
            .collect();
        let expected: Vec<(&str, i32)> = vec![
            ("MAIL", 1),
            ("Mail", 1),
            ("a", 1),
            ("aaa_only_one", 7),
            ("mail", 1),
            ("mail", 2),
            ("mail", 10),
            ("mail_Z", 1),
            ("mail__x", 1),
            ("mail_digest", 1),
            ("zeta", 1),
            ("é", 1),
        ];
        let expected: Vec<(String, i32)> = expected.iter().map(|(name, version)| (name.to_string(), *version)).collect();
        assert_eq!(
            formats, expected,
            "bytes: capitals, `_Z` before `__`, before `_d`, ASCII before é"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn three_hundred_formats_in_each_of_three_states_are_named_once_each_in_order() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let tasks: Vec<NewTask> = (0..300)
            .flat_map(|n| ["p", "q", "r"].map(|prefix| versioned(&format!("{prefix}{n:03}"), 1, n)))
            .collect();
        publish(&journal, "a", 1, &tasks).await;
        for n in 0..300 {
            queue.claim(&format(&format!("q{n:03}")), "w", 1, LEASE).await.unwrap();
            let claimed = queue.claim(&format(&format!("r{n:03}")), "w", 1, LEASE).await.unwrap();
            queue.settle(&claimed[0], failed()).await.unwrap();
        }
        let formats = queue.stored_formats(WINDOW).await.unwrap();
        assert_eq!(formats.len(), 900);
        let mut expected = Vec::new();
        for (prefix, status) in [
            ('p', StoredTaskStatus::Pending),
            ('q', StoredTaskStatus::Processing),
            ('r', StoredTaskStatus::Failed),
        ] {
            expected.extend((0..300).map(|n| named(&format!("{prefix}{n:03}"), 1, status)));
        }
        assert_eq!(formats, expected, "each type has one version and one state: by type bytes");
    }

    #[tokio::test(start_paused = true)]
    async fn the_window_may_be_zero_or_ten_years_and_one_that_does_not_fit_is_refused() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        finish(&journal, &queue, "mail", failed()).await;
        let named_failed = [named("mail", 1, StoredTaskStatus::Failed)];
        assert_eq!(
            queue.stored_formats(Duration::ZERO).await.unwrap(),
            named_failed,
            "the bound is included"
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(queue.stored_formats(Duration::ZERO).await.unwrap().is_empty());
        let ten_years = Duration::from_secs(3650 * 86_400);
        assert_eq!(queue.stored_formats(ten_years).await.unwrap(), named_failed);
        let largest = Duration::from_millis(i64::MAX as u64);
        assert_eq!(queue.stored_formats(largest).await.unwrap(), named_failed);
        let too_long = Duration::from_millis(i64::MAX as u64 + 1);
        let refused = TaskProcessingError::from(QueueRequestError::InvalidFailedWindow);
        assert_eq!(queue.stored_formats(too_long).await.unwrap_err(), refused);
        assert_eq!(queue.stored_formats(Duration::MAX).await.unwrap_err(), refused);
    }

    #[tokio::test(start_paused = true)]
    async fn reading_the_formats_changes_nothing() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "a", 1, &[task("mail", 1), task("refund", 2)]).await;
        queue.claim(&format("refund"), "w", 1, LEASE).await.unwrap();
        finish(&journal, &queue, "audit", failed()).await;
        let before = queue.tasks();
        queue.stored_formats(WINDOW).await.unwrap();
        queue.stored_formats(Duration::ZERO).await.unwrap();
        assert_eq!(queue.tasks(), before);
    }

    mod against_a_direct_walk {
        use super::*;
        use proptest::prelude::*;
        use std::collections::BTreeSet;

        /// How a task of the random queue ends up: pending, in work, failed long ago, failed just now, refused by its
        /// handler just now, completed.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Fate {
            Pending,
            InWork,
            FailedLongAgo,
            FailedNow,
            Refused,
            Completed,
        }

        fn fate() -> impl Strategy<Value = Fate> {
            prop_oneof![
                Just(Fate::Pending),
                Just(Fate::InWork),
                Just(Fate::FailedLongAgo),
                Just(Fate::FailedNow),
                Just(Fate::Refused),
                Just(Fate::Completed),
            ]
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(64))]

            #[test]
            fn the_answer_is_the_set_of_formats_and_states_a_walk_of_the_tasks_finds(
                items in proptest::collection::vec((0..4usize, 1..4i32, fate()), 0..30)
            ) {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
                let day = Duration::from_secs(86_400);
                let types = ["mail", "mail_digest", "Refund", "é"];
                runtime.block_on(async {
                    let journal = MemoryEventRepository::default();
                    let queue = MemoryTaskQueue::new(journal.clone());
                    let mut old_ids = BTreeSet::new();
                    let mut sequence = 0;
                    // The settled and in-work tasks are written one by one and claimed at once, while no task of
                    // their format waits; the pending ones come last.
                    for phase in [
                        Fate::FailedLongAgo,
                        Fate::FailedNow,
                        Fate::Refused,
                        Fate::Completed,
                        Fate::InWork,
                        Fate::Pending,
                    ] {
                        if matches!(phase, Fate::FailedNow) {
                            tokio::time::advance(10 * day).await;
                        }
                        for (kind, version, fate) in &items {
                            if *fate != phase {
                                continue;
                            }
                            sequence += 1;
                            let new = versioned(types[*kind], *version, sequence);
                            let id = new.id();
                            publish(&journal, &format!("agg{sequence}"), 1, &[new]).await;
                            if matches!(phase, Fate::Pending) {
                                continue;
                            }
                            let claimed = queue.claim(&TaskFormat::try_new(types[*kind], *version).unwrap(), "w", 1, LEASE).await.unwrap();
                            let request = match phase {
                                Fate::Completed => SettlementRequest::Completed,
                                Fate::FailedLongAgo | Fate::FailedNow => failed(),
                                Fate::Refused => refused(),
                                _ => continue,
                            };
                            queue.settle(&claimed[0], request).await.unwrap();
                            if matches!(phase, Fate::FailedLongAgo) {
                                old_ids.insert(id);
                            }
                        }
                    }
                    let expected: Vec<StoredTaskFormat> = queue
                        .tasks()
                        .iter()
                        .filter_map(|queued| {
                            let status = match queued.status {
                                TaskStatus::Pending => StoredTaskStatus::Pending,
                                TaskStatus::Processing => StoredTaskStatus::Processing,
                                TaskStatus::Failed
                                    if !old_ids.contains(&queued.entry.task.id())
                                        && queued.failure_cause != Some(TaskFailureCause::HandlerFailure) =>
                                {
                                    StoredTaskStatus::Failed
                                }
                                TaskStatus::Failed | TaskStatus::Completed => return None,
                            };
                            Some((queued.entry.task.format().task_type().to_owned(), queued.entry.task.format().task_version(), status))
                        })
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .map(|(name, version, status)| named(&name, version, status))
                        .collect();
                    let answer = queue.stored_formats(day).await.unwrap();
                    assert_eq!(answer, expected);
                });
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_takes_the_ready_tasks_of_its_format_by_availability_then_id_up_to_its_limit() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let first = task("notify", 1);
        publish(&journal, "a", 1, std::slice::from_ref(&first)).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        let second = task("notify", 2);
        publish(&journal, "b", 1, std::slice::from_ref(&second)).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        let (third, fourth, other) = (task("notify", 3), task("notify", 4), task("other", 5));
        publish(&journal, "c", 1, &[third.clone(), fourth.clone(), other.clone()]).await;
        let claimed = queue.claim(&format("notify"), "w", 2, LEASE).await.unwrap();
        assert_eq!(
            ids(&claimed),
            [first.id(), second.id()],
            "the older first, whatever their ids"
        );
        let mut tied = vec![third.id(), fourth.id()];
        tied.sort();
        let claimed = queue.claim(&format("notify"), "w", 10, LEASE).await.unwrap();
        assert_eq!(ids(&claimed), tied, "written at once: by id");
        assert!(queue.claim(&format("notify"), "w", 10, LEASE).await.unwrap().is_empty());
        assert_eq!(
            ids(&queue.claim(&format("other"), "w", 10, LEASE).await.unwrap()),
            [other.id()]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_leases_its_tasks_counts_the_attempt_and_issues_a_fresh_token() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let published = task("notify", 1);
        publish(&journal, "a", 1, std::slice::from_ref(&published)).await;
        let before = Instant::now();
        let first = &queue.claim(&format("notify"), "w-1", 1, LEASE).await.unwrap().remove(0);
        let attempt = first.attempt();
        assert_eq!(
            (attempt.number(), attempt.format(), attempt.payload(), attempt.metadata()),
            (1, published.format(), published.payload(), published.metadata())
        );
        assert_eq!(first.lease().deadline(), before + LEASE);
        let retry = SettlementRequest::Retry {
            delay: Duration::ZERO,
            reason: "busy".into(),
        };
        assert_eq!(queue.settle(first, retry).await.unwrap(), SettlementResult::RetryScheduled);
        let second = &queue.claim(&format("notify"), "w-2", 1, LEASE).await.unwrap().remove(0);
        assert_eq!(second.attempt().number(), 2);
        assert_ne!(second.lease().token(), first.lease().token());
        assert_eq!(queue.tasks()[0].owner.as_deref(), Some("w-2"));
        assert_eq!(queue.tasks()[0].last_error.as_deref(), Some("busy"));
    }

    #[tokio::test]
    async fn unrepresentable_leases_limits_and_pauses_are_refused() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "a", 1, &[task("notify", 1)]).await;
        let notify = format("notify");
        for lease in [Duration::ZERO, Duration::MAX] {
            assert_eq!(
                queue.claim(&notify, "w", 1, lease).await.unwrap_err(),
                QueueRequestError::InvalidLeaseDuration.into()
            );
        }
        let too_many = usize::MAX;
        assert_eq!(
            queue.claim(&notify, "w", too_many, LEASE).await.unwrap_err(),
            QueueRequestError::InvalidLimit.into()
        );
        assert_eq!(
            queue.recover_expired(too_many).await.unwrap_err(),
            QueueRequestError::InvalidLimit.into()
        );
        let claimed = queue.claim(&notify, "w", 1, LEASE).await.unwrap().remove(0);
        let forever = SettlementRequest::Retry {
            delay: Duration::MAX,
            reason: "later".into(),
        };
        assert_eq!(
            queue.settle(&claimed, forever).await.unwrap_err(),
            QueueRequestError::InvalidRetryDelay.into()
        );
        assert_eq!(statuses(&queue), [(TaskStatus::Processing, 1)], "nothing was settled");
    }

    #[tokio::test(start_paused = true)]
    async fn a_settlement_needs_the_token_of_a_live_lease() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "a", 1, &[task("notify", 1)]).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        publish(&journal, "b", 1, &[task("notify", 2)]).await;
        let claimed = queue.claim(&format("notify"), "w", 2, LEASE).await.unwrap();
        let forged = LeasedTask::new(
            claimed[0].attempt().clone(),
            TaskLease::new(Uuid::new_v4(), claimed[0].lease().deadline()),
        );
        assert_eq!(
            queue.settle(&forged, SettlementRequest::Completed).await.unwrap(),
            SettlementResult::OwnershipLost
        );
        assert_eq!(
            queue.settle(&claimed[0], SettlementRequest::Completed).await.unwrap(),
            SettlementResult::Completed
        );
        assert_eq!(
            queue.settle(&claimed[0], SettlementRequest::Completed).await.unwrap(),
            SettlementResult::OwnershipLost,
            "a settled task has no lease any more"
        );
        tokio::time::advance(LEASE).await;
        assert_eq!(
            queue.settle(&claimed[1], SettlementRequest::Completed).await.unwrap(),
            SettlementResult::OwnershipLost,
            "the lease ran out"
        );
        assert_eq!(statuses(&queue), [(TaskStatus::Completed, 1), (TaskStatus::Processing, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_completion_and_a_permanent_failure_close_the_task() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "a", 1, &[task("notify", 1)]).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        publish(&journal, "b", 1, &[task("notify", 2)]).await;
        let claimed = queue.claim(&format("notify"), "w", 2, LEASE).await.unwrap();
        let retry = SettlementRequest::Retry {
            delay: Duration::ZERO,
            reason: "busy".into(),
        };
        queue.settle(&claimed[0], retry).await.unwrap();
        let again = queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0);
        assert_eq!(
            queue.settle(&again, SettlementRequest::Completed).await.unwrap(),
            SettlementResult::Completed
        );
        let failed = queue
            .settle(
                &claimed[1],
                SettlementRequest::Failed {
                    reason: "x".repeat(3000),
                },
            )
            .await
            .unwrap();
        assert_eq!(
            failed
                .failure()
                .map(|failure| (failure.task_id, failure.attempt_number, failure.cause)),
            Some((claimed[1].attempt().task_id(), 1, TaskFailureCause::HandlerFailure))
        );
        let tasks = queue.tasks();
        let closed: Vec<_> = tasks
            .iter()
            .map(|task| (task.status, task.owner.clone(), task.last_error.as_ref().map(String::len)))
            .collect();
        assert_eq!(
            closed,
            [(TaskStatus::Completed, None, None), (TaskStatus::Failed, None, Some(2048))],
            "a completion clears the last error, a reason keeps 2048 characters"
        );
        assert!(queue.claim(&format("notify"), "w", 2, LEASE).await.unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_waits_its_pause_and_the_last_attempt_fails_the_task() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(
            &journal,
            "a",
            1,
            &[task("notify", 1).with_max_attempts(NonZeroU16::new(2).unwrap())],
        )
        .await;
        let retry = || SettlementRequest::Retry {
            delay: Duration::from_secs(5),
            reason: "busy".into(),
        };
        let first = queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0);
        assert_eq!(queue.settle(&first, retry()).await.unwrap(), SettlementResult::RetryScheduled);
        tokio::time::advance(Duration::from_millis(4999)).await;
        assert!(queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().is_empty());
        tokio::time::advance(Duration::from_millis(1)).await;
        let second = queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0);
        let exhausted = queue.settle(&second, retry()).await.unwrap();
        assert_eq!(
            exhausted.failure().map(|failure| (failure.attempt_number, failure.cause)),
            Some((2, TaskFailureCause::AttemptLimitReached))
        );
        assert_eq!(statuses(&queue), [(TaskStatus::Failed, 2)]);
        assert_eq!(queue.tasks()[0].last_error.as_deref(), Some("busy"));
    }

    #[tokio::test(start_paused = true)]
    async fn expired_leases_come_back_after_the_redelivery_backoff_or_fail_on_the_last_attempt() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let (last, again) = (
            task("notify", 1).with_max_attempts(NonZeroU16::new(1).unwrap()),
            task("notify", 2),
        );
        publish(&journal, "a", 1, std::slice::from_ref(&last)).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        publish(&journal, "b", 1, std::slice::from_ref(&again)).await;
        let late = task("notify", 3);
        tokio::time::advance(Duration::from_secs(1)).await;
        publish(&journal, "c", 1, std::slice::from_ref(&late)).await;
        queue.claim(&format("notify"), "w", 2, LEASE).await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap();
        tokio::time::advance(LEASE - Duration::from_secs(1)).await;
        assert_eq!(
            queue.recover_expired(10).await.unwrap().processed_count(),
            2,
            "the third lease runs a second longer"
        );
        let report = queue.recover_expired(10).await.unwrap();
        assert_eq!(report.processed_count(), 0);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(queue.recover_expired(10).await.unwrap().retry_scheduled_count(), 1);
        let tasks = queue.tasks();
        let recovered: Vec<_> = tasks
            .iter()
            .map(|task| (task.status, task.owner.is_none(), task.last_error.as_deref()))
            .collect();
        assert_eq!(
            recovered,
            [
                (TaskStatus::Failed, true, Some("worker lease expired")),
                (TaskStatus::Pending, true, Some("worker lease expired")),
                (TaskStatus::Pending, true, Some("worker lease expired"))
            ]
        );
        assert!(
            queue.claim(&format("notify"), "w", 2, LEASE).await.unwrap().is_empty(),
            "the backoff of a first attempt is at least 4 s"
        );
        tokio::time::advance(Duration::from_secs(6)).await;
        let redelivered = queue.claim(&format("notify"), "w", 2, LEASE).await.unwrap();
        assert_eq!(redelivered.len(), 2);
        assert!(redelivered.iter().all(|task| task.attempt().number() == 2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_recovery_takes_the_leases_that_ran_out_first_up_to_its_limit_and_reports_the_failures() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let (first, second) = (
            task("notify", 1).with_max_attempts(NonZeroU16::new(1).unwrap()),
            task("notify", 2),
        );
        publish(&journal, "a", 1, std::slice::from_ref(&first)).await;
        tokio::time::advance(Duration::from_secs(1)).await;
        publish(&journal, "b", 1, std::slice::from_ref(&second)).await;
        queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap();
        tokio::time::advance(LEASE).await;
        let report = queue.recover_expired(1).await.unwrap();
        let failed: Vec<_> = report
            .failures()
            .iter()
            .map(|failure| (failure.task_id, failure.attempt_number, failure.cause))
            .collect();
        assert_eq!(
            (report.retry_scheduled_count(), failed),
            (0, vec![(first.id(), 1, TaskFailureCause::LeaseExpired)]),
            "the lease that ran out first"
        );
        assert_eq!(statuses(&queue), [(TaskStatus::Failed, 1), (TaskStatus::Processing, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn lost_settlements_leave_the_task_leased_until_its_lease_runs_out() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        publish(&journal, "a", 1, &[task("notify", 1)]).await;
        let claimed = queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0);
        queue.clone().lose_settlements(true);
        assert_eq!(
            queue.settle(&claimed, SettlementRequest::Completed).await.unwrap_err(),
            TaskProcessingError::Unavailable
        );
        assert_eq!(
            statuses(&queue),
            [(TaskStatus::Processing, 1)],
            "the acknowledgement never arrived"
        );
        queue.lose_settlements(false);
        tokio::time::advance(LEASE).await;
        assert_eq!(queue.recover_expired(10).await.unwrap().retry_scheduled_count(), 1);
        tokio::time::advance(Duration::from_secs(6)).await;
        let again = queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0);
        assert_eq!(again.attempt().number(), 2);
        assert_eq!(
            queue.settle(&again, SettlementRequest::Completed).await.unwrap(),
            SettlementResult::Completed
        );
        assert_eq!(statuses(&queue), [(TaskStatus::Completed, 2)]);
    }

    /// The one task of `queue`, published alone with `max_attempts` and claimed once.
    async fn claimed_with(journal: &MemoryEventRepository, queue: &MemoryTaskQueue, max_attempts: u16) -> LeasedTask {
        let new = task("notify", 1).with_max_attempts(NonZeroU16::new(max_attempts).unwrap());
        publish(journal, "a", 1, &[new]).await;
        queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0)
    }

    fn retry() -> SettlementRequest {
        SettlementRequest::Retry {
            delay: Duration::ZERO,
            reason: "busy".into(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_handler_failure_on_the_first_attempt_keeps_its_cause() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let leased = claimed_with(&journal, &queue, 3).await;
        assert_eq!(causes(&queue), [None], "a task in work has no cause");
        let result = queue.settle(&leased, refused()).await.unwrap();
        assert_eq!(
            result.failure().map(|failure| failure.cause),
            Some(TaskFailureCause::HandlerFailure)
        );
        assert_eq!(statuses(&queue), [(TaskStatus::Failed, 1)]);
        assert_eq!(causes(&queue), [Some(TaskFailureCause::HandlerFailure)]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreadable_task_fails_on_its_first_attempt_whatever_its_budget_and_is_named_by_the_start_check() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let leased = claimed_with(&journal, &queue, 5).await;
        let unreadable = SettlementRequest::Unreadable {
            reason: "x".repeat(3000),
        };
        let result = queue.settle(&leased, unreadable).await.unwrap();
        assert_eq!(
            result.failure().map(|failure| (failure.attempt_number, failure.cause)),
            Some((1, TaskFailureCause::UnreadableTask))
        );
        assert_eq!(
            statuses(&queue),
            [(TaskStatus::Failed, 1)],
            "the other four attempts are not spent"
        );
        assert_eq!(causes(&queue), [Some(TaskFailureCause::UnreadableTask)]);
        assert_eq!(queue.tasks()[0].last_error.as_deref().map(str::len), Some(2048));
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [named("notify", 1, StoredTaskStatus::Failed)]
        );
        assert!(queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_fails_the_task_with_the_attempt_limit_only_on_the_last_attempt() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let first = claimed_with(&journal, &queue, 2).await;
        assert_eq!(queue.settle(&first, retry()).await.unwrap(), SettlementResult::RetryScheduled);
        assert_eq!(statuses(&queue), [(TaskStatus::Pending, 1)]);
        assert_eq!(causes(&queue), [None], "an earlier attempt leaves no cause");
        let second = queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0);
        queue.settle(&second, retry()).await.unwrap();
        assert_eq!(statuses(&queue), [(TaskStatus::Failed, 2)]);
        assert_eq!(causes(&queue), [Some(TaskFailureCause::AttemptLimitReached)]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_lease_fails_the_task_with_lease_expired_only_on_the_last_attempt() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        claimed_with(&journal, &queue, 2).await;
        tokio::time::advance(LEASE).await;
        queue.recover_expired(10).await.unwrap();
        assert_eq!(statuses(&queue), [(TaskStatus::Pending, 1)]);
        assert_eq!(causes(&queue), [None], "an earlier attempt leaves no cause");
        tokio::time::advance(Duration::from_secs(60)).await;
        queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap();
        tokio::time::advance(LEASE).await;
        queue.recover_expired(10).await.unwrap();
        assert_eq!(statuses(&queue), [(TaskStatus::Failed, 2)]);
        assert_eq!(causes(&queue), [Some(TaskFailureCause::LeaseExpired)]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_transition_decides_the_cause_after_leases_expired_on_earlier_attempts() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        claimed_with(&journal, &queue, 2).await;
        tokio::time::advance(LEASE).await;
        queue.recover_expired(10).await.unwrap();
        tokio::time::advance(Duration::from_secs(60)).await;
        let second = queue.claim(&format("notify"), "w", 1, LEASE).await.unwrap().remove(0);
        queue.settle(&second, refused()).await.unwrap();
        assert_eq!(causes(&queue), [Some(TaskFailureCause::HandlerFailure)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_settlement_after_the_lease_was_lost_writes_no_cause() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        let leased = claimed_with(&journal, &queue, 3).await;
        tokio::time::advance(LEASE).await;
        for request in [refused(), failed(), retry(), SettlementRequest::Completed] {
            assert_eq!(queue.settle(&leased, request).await.unwrap(), SettlementResult::OwnershipLost);
        }
        assert_eq!(statuses(&queue), [(TaskStatus::Processing, 1)]);
        assert_eq!(causes(&queue), [None]);
        let completed = {
            let other = MemoryEventRepository::default();
            let other_queue = MemoryTaskQueue::new(other.clone());
            let leased = claimed_with(&other, &other_queue, 3).await;
            other_queue.settle(&leased, SettlementRequest::Completed).await.unwrap();
            causes(&other_queue)
        };
        assert_eq!(completed, [None], "a completed task has no cause");
    }

    #[tokio::test(start_paused = true)]
    async fn a_settlement_and_a_recovery_of_one_last_attempt_make_one_transition_in_either_order() {
        for settle_first in [true, false] {
            let journal = MemoryEventRepository::default();
            let queue = MemoryTaskQueue::new(journal.clone());
            let leased = claimed_with(&journal, &queue, 1).await;
            tokio::time::advance(LEASE - Duration::from_millis(1)).await;
            if settle_first {
                let settled = queue.settle(&leased, retry()).await.unwrap();
                assert_eq!(
                    settled.failure().map(|failure| failure.cause),
                    Some(TaskFailureCause::AttemptLimitReached)
                );
                tokio::time::advance(Duration::from_millis(1)).await;
                assert_eq!(
                    queue.recover_expired(10).await.unwrap().processed_count(),
                    0,
                    "nothing left to recover"
                );
                assert_eq!(causes(&queue), [Some(TaskFailureCause::AttemptLimitReached)]);
            } else {
                tokio::time::advance(Duration::from_millis(1)).await;
                let report = queue.recover_expired(10).await.unwrap();
                assert_eq!(report.failures().len(), 1);
                assert_eq!(queue.settle(&leased, retry()).await.unwrap(), SettlementResult::OwnershipLost);
                assert_eq!(causes(&queue), [Some(TaskFailureCause::LeaseExpired)]);
            }
            assert_eq!(statuses(&queue), [(TaskStatus::Failed, 1)]);
        }
    }

    /// Many tasks on their last attempt, each with a lease that runs out at about the moment a settlement and a
    /// recovery of every one of them start on other threads: whichever wins a task, its row holds that one transition
    /// and its cause.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_settlements_and_recoveries_apply_at_most_one_transition_per_task() {
        const TASKS: usize = 40;
        const LEASE_SHORT: Duration = Duration::from_millis(15);
        for _ in 0..25 {
            let journal = MemoryEventRepository::default();
            let queue = MemoryTaskQueue::new(journal.clone());
            let new: Vec<NewTask> = (0..TASKS)
                .map(|n| task("notify", n as u8).with_max_attempts(NonZeroU16::new(1).unwrap()))
                .collect();
            publish(&journal, "a", 1, &new).await;
            let leased = queue.claim(&format("notify"), "w", TASKS, LEASE_SHORT).await.unwrap();
            assert_eq!(leased.len(), TASKS);
            tokio::time::sleep(LEASE_SHORT - Duration::from_millis(2)).await;
            let mut settlements = Vec::new();
            for task in leased {
                let queue = queue.clone();
                settlements.push(tokio::spawn(async move {
                    let result = queue.settle(&task, retry()).await.unwrap();
                    (task.attempt().task_id(), result)
                }));
            }
            let mut recoveries = Vec::new();
            for _ in 0..2 {
                let queue = queue.clone();
                recoveries.push(tokio::spawn(async move {
                    let mut failed = Vec::new();
                    for _ in 0..40 {
                        failed.extend(queue.recover_expired(TASKS).await.unwrap().failures().to_vec());
                        tokio::task::yield_now().await;
                    }
                    failed
                }));
            }
            let mut transitions: BTreeMap<Uuid, Vec<TaskFailureCause>> = BTreeMap::new();
            for settlement in settlements {
                let (id, result) = settlement.await.unwrap();
                if let Some(failure) = result.failure() {
                    transitions.entry(id).or_default().push(failure.cause);
                }
            }
            for recovery in recoveries {
                for failure in recovery.await.unwrap() {
                    transitions.entry(failure.task_id).or_default().push(failure.cause);
                }
            }
            for queued in queue.tasks() {
                let own = transitions.remove(&queued.entry.task.id()).unwrap_or_default();
                assert!(own.len() <= 1, "two transitions of one task: {own:?}");
                match own.first() {
                    Some(cause) => {
                        assert_eq!((queued.status, queued.failure_cause), (TaskStatus::Failed, Some(*cause)));
                    }
                    None => assert_eq!((queued.status, queued.failure_cause), (TaskStatus::Processing, None)),
                }
            }
            tokio::time::sleep(LEASE_SHORT).await;
            queue.recover_expired(TASKS).await.unwrap();
            for queued in queue.tasks() {
                assert_eq!(queued.status, TaskStatus::Failed);
                assert!(
                    matches!(
                        queued.failure_cause,
                        Some(TaskFailureCause::AttemptLimitReached | TaskFailureCause::LeaseExpired)
                    ),
                    "{:?}",
                    queued.failure_cause
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_start_check_skips_the_formats_that_only_the_handler_refused_and_names_the_other_causes() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        finish(&journal, &queue, "refused", refused()).await;
        finish(&journal, &queue, "unreadable", failed()).await;
        let exhausted = SettlementRequest::Retry {
            delay: Duration::ZERO,
            reason: "busy".into(),
        };
        publish(
            &journal,
            "limit",
            1,
            &[task("limit", 1).with_max_attempts(NonZeroU16::new(1).unwrap())],
        )
        .await;
        let claimed = queue.claim(&format("limit"), "w", 1, LEASE).await.unwrap();
        queue.settle(&claimed[0], exhausted).await.unwrap();
        publish(
            &journal,
            "expired",
            1,
            &[task("expired", 1).with_max_attempts(NonZeroU16::new(1).unwrap())],
        )
        .await;
        queue.claim(&format("expired"), "w", 1, LEASE).await.unwrap();
        tokio::time::advance(LEASE).await;
        queue.recover_expired(10).await.unwrap();
        assert_eq!(
            causes(&queue),
            [
                Some(TaskFailureCause::HandlerFailure),
                Some(TaskFailureCause::UnreadableTask),
                Some(TaskFailureCause::AttemptLimitReached),
                Some(TaskFailureCause::LeaseExpired),
            ]
        );
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [
                named("expired", 1, StoredTaskStatus::Failed),
                named("limit", 1, StoredTaskStatus::Failed),
                named("unreadable", 1, StoredTaskStatus::Failed),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_format_with_a_refusal_and_another_cause_in_the_window_is_named() {
        let journal = MemoryEventRepository::default();
        let queue = MemoryTaskQueue::new(journal.clone());
        finish(&journal, &queue, "mail", refused()).await;
        publish(&journal, "again", 1, &[task("mail", 2)]).await;
        let claimed = queue.claim(&format("mail"), "w", 1, LEASE).await.unwrap();
        queue.settle(&claimed[0], failed()).await.unwrap();
        assert_eq!(
            queue.stored_formats(WINDOW).await.unwrap(),
            [named("mail", 1, StoredTaskStatus::Failed)]
        );
    }
}
