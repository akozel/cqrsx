//! Bounded admission and coordination of polling, worker exits and shutdown.
use super::{poller::Poller, worker_pool::WorkerPool};
use crate::task::format::TaskFormat;
use crate::worker::{
    adapter::TaskAdapter,
    dispatcher::TaskDispatcher,
    executor::TaskExecutor,
    queue::{TaskQueue, lease::LeasedTask},
    runtime::{TaskRuntimeError, handler_check::check_handlers, worker_pool_config::TaskWorkerPoolConfig},
};
use async_channel::Sender;
use std::{collections::VecDeque, sync::Arc};
use tokio::{
    sync::Notify,
    time::{Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};
use uuid::Uuid;

// Expired-lease recovery returns at most this many rows per poller tick, in one statement.
const RECOVERY_BATCH_LIMIT: usize = 32;
/// One producer claims once fewer deliveries than the refill level wait, up to the free capacity of the
/// bounded channel; at most C deliveries run and Q wait.
/// Beside the producer, at its start and then every
/// [`handler_check_interval`](TaskWorkerPoolConfig::handler_check_interval), the runtime asks the queue for the pending
/// tasks of the formats it never claims, due for at least that interval, and logs a `warn` for each format
/// ([`handler_check`](crate::worker::runtime::handler_check)): a task whose handler a release removed, or whose format
/// only a newer release handles, does not wait unseen.
/// Every worker shares the one dispatcher, and a worker restarted after it died (a panic outside every handler, e.g. in
/// an executor of one's own: the executor catches a handler's panic) gets it again. Workers that die
/// [`worker_restart_limit`](TaskWorkerPoolConfig::worker_restart_limit) times within the window stop the runtime as a
/// shutdown does, and it answers [`TaskRuntimeError::WorkerRestartLimit`]. Token cancellation
/// stops admission/dequeue and drains only started invocations for a common H+S budget.
/// A configuration error cancels the supplied token before returning. Pass a
/// child token to isolate a pool; clones share cancellation with the caller. Dropping a
/// token handle does not request shutdown: lifecycle owners should use a drop guard.
/// Dropping/aborting this supervisor cancels the token and aborts its owned workers;
/// asynchronous graceful draining requires cancelling the token and awaiting `run`.
/// Original lease deadlines and database fencing remain authoritative.
pub async fn run<Q: TaskQueue + 'static, E: TaskExecutor + 'static, A: TaskAdapter + 'static>(
    queue: Arc<Q>,
    executor: Arc<E>,
    dispatcher: TaskDispatcher<A>,
    config: TaskWorkerPoolConfig,
    shutdown: CancellationToken,
) -> Result<(), TaskRuntimeError> {
    let _cancel_on_exit = shutdown.clone().drop_guard();
    config.validate_for_storage_timeout(executor.storage_timeout())?;
    run_prepared(
        super::QueueAndExecutor::new(queue, executor),
        config,
        Arc::new(dispatcher),
        shutdown,
    )
    .await
}

/// Shared execution loop for a ready dispatcher and the low-level entry point.
pub(super) async fn run_prepared<Q: TaskQueue + 'static, E: TaskExecutor + 'static, A: TaskAdapter + 'static>(
    context: super::QueueAndExecutor<Q, E>,
    config: TaskWorkerPoolConfig,
    dispatcher: Arc<TaskDispatcher<A>>,
    shutdown: CancellationToken,
) -> Result<(), TaskRuntimeError> {
    let _cancel_on_exit = shutdown.clone().drop_guard();
    if shutdown.is_cancelled() {
        return Ok(());
    }
    let (queue, executor) = context.into_parts();
    let formats = dispatcher.formats().to_vec();
    // Beside the producer, never in its loop: a slow check delays no claim, recovery or restart. The producer cancels
    // `shutdown` when it ends, which ends the check.
    let check = check_handlers(
        queue.clone(),
        formats.clone(),
        executor.storage_timeout(),
        config.handler_check_interval(),
        shutdown.clone(),
    );
    let (result, ()) = tokio::join!(produce(queue, executor, formats, config, dispatcher, shutdown), check);
    result
}

/// The producer and its workers, until `shutdown` or the restart limit; it cancels `shutdown` before it drains.
async fn produce<Q: TaskQueue + 'static, E: TaskExecutor + 'static, A: TaskAdapter + 'static>(
    queue: Arc<Q>,
    executor: Arc<E>,
    formats: Vec<TaskFormat>,
    config: TaskWorkerPoolConfig,
    dispatcher: Arc<TaskDispatcher<A>>,
    shutdown: CancellationToken,
) -> Result<(), TaskRuntimeError> {
    let mut poller = Poller::new(queue, formats, executor.storage_timeout());
    let owner = Uuid::new_v4().to_string();
    let (sender, receiver) = async_channel::bounded(config.buffer_capacity());
    let capacity_available = Arc::new(Notify::new());
    let mut pool = WorkerPool::new(
        executor.clone(),
        receiver,
        capacity_available.clone(),
        config.handler_timeout(),
        shutdown.clone(),
    );
    for index in 0..config.concurrency() {
        pool.spawn(index, dispatcher.clone());
    }
    info!(component = "task", concurrency = config.concurrency(), buffer_capacity = config.buffer_capacity(),
        buffer_refill_percent = config.buffer_refill_percent(),
        lease_seconds = config.lease().as_secs(), owner = %owner, "task runtime started");
    let refill_level = config.buffer_refill_level();
    let mut restarts = Restarts::new(&config);
    let mut failure = None;
    let mut interval = tokio::time::interval(config.poll_interval());
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            Some(exit) = pool.next_exit() => {
                let index = exit.index;
                error!(component = "task", worker_index = index, tokio_task_id = %exit.tokio_task_id,
                    panicked = exit.panicked, cancelled = exit.cancelled,
                    owner = %owner, "task worker stopped; restarting");
                if shutdown.is_cancelled() {
                    break;
                }
                if let Err(error) = restarts.record(Instant::now()) {
                    error!(component = "task", owner = %owner, error = %error, "task runtime stopped");
                    failure = Some(error);
                    break;
                }
                pool.spawn(index, dispatcher.clone());
            }
            _ = interval.tick() => {
                let recovery = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    result = poller.recover_expired(config.concurrency().min(RECOVERY_BATCH_LIMIT)) => result,
                };
                match recovery {
                    Ok(report) => for failure in report.failures() { crate::diagnostics::log_task_failure(failure); },
                    Err(error) => error!(component = "task", operation = "recover_expired", error = %error, "task lease recovery failed"),
                }
            }
            _ = capacity_available.notified() => {},
        }
        // Claim once fewer than the refill level wait: one claim then fills the buffer instead
        // of one claim per freed slot. The level is at most the capacity, so a full buffer waits too.
        if sender.len() >= refill_level {
            continue;
        }
        let limit = config.buffer_capacity() - sender.len();
        // This is the only producer. While claim awaits, consumers can only
        // reduce occupancy, so the returned batch fits without reservations.
        let claimed = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            result = poller.claim(&owner, limit, config.lease()) => result,
        };
        match claimed {
            Ok(tasks) => {
                if shutdown.is_cancelled() {
                    break;
                }
                admit(&sender, tasks, limit);
            }
            Err(error) => error!(component = "task", operation = "claim", error = %error, "task claim failed"),
        }
    }
    // Notify the caller before waiting for healthy workers.
    shutdown.cancel();
    pool.drain().await;
    drop(sender);
    failure.map_or(Ok(()), Err)
}

/// The restarts of died workers within the window of the configuration: the instants of those still inside it.
struct Restarts {
    limit: u32,
    window: std::time::Duration,
    within: VecDeque<Instant>,
}

impl Restarts {
    fn new(config: &TaskWorkerPoolConfig) -> Self {
        Self {
            limit: config.worker_restart_limit(),
            window: config.worker_restart_window(),
            within: VecDeque::new(),
        }
    }

    /// Counts a restart at `now`: the limit reached within the window is the runtime's failure.
    fn record(&mut self, now: Instant) -> Result<(), TaskRuntimeError> {
        while self.within.front().is_some_and(|&at| now.duration_since(at) >= self.window) {
            self.within.pop_front();
        }
        self.within.push_back(now);
        if self.within.len() >= self.limit as usize {
            return Err(TaskRuntimeError::WorkerRestartLimit {
                restarts: self.limit,
                window: self.window,
            });
        }
        Ok(())
    }
}

/// Puts a claimed batch into the bounded channel of the workers. `TaskQueue::claim` returns at most `limit` tasks, and
/// this is the only producer, so the batch fits: while the claim awaited, the workers could only free slots. A queue that
/// breaks the contract (or a broken invariant here) does not stop the runtime: the tasks that do not fit are dropped with
/// an `error`, still leased, and the queue's lease recovery returns them.
fn admit(sender: &Sender<LeasedTask>, tasks: Vec<LeasedTask>, limit: usize) {
    if tasks.len() > limit {
        error!(
            component = "task",
            claimed = tasks.len(),
            limit,
            "TaskQueue::claim broke its contract: more tasks than the limit; the extra tasks wait for lease recovery"
        );
    }
    let admitted = tasks.into_iter().take(limit);
    for task in admitted {
        // The error holds the LeasedTask: never format it, its payload and lease token are private.
        if sender.try_send(task).is_err() {
            error!(
                component = "task",
                "a claimed task did not fit the workers' channel of its single producer; it waits for lease recovery"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::worker::{executor::default_executor::DefaultTaskExecutor, queue::TasksWithoutHandler, test_support::*};
    use std::{sync::atomic::Ordering, time::Duration};
    async fn wait_until(condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
    }
    fn worker_config(c: usize, q: usize, poll: Duration) -> TaskWorkerPoolConfig {
        TaskWorkerPoolConfig::builder()
            .concurrency(c)
            .buffer_capacity(q)
            .poll_interval(poll)
            .handler_timeout(Duration::from_secs(30))
            .lease(Duration::from_secs(120))
            .build()
            .unwrap()
    }

    /// The limit counts the restarts inside the window only: restarts spread wider than the window never reach it.
    #[test]
    fn the_restart_limit_counts_the_restarts_within_the_window() {
        let config = TaskWorkerPoolConfig::builder()
            .worker_restart_limit(3)
            .worker_restart_window(Duration::from_secs(10))
            .build()
            .unwrap();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut spread = Restarts::new(&config);
        for seconds in [0, 10, 20, 30, 40] {
            assert!(spread.record(at(seconds)).is_ok(), "one restart per window at {seconds} s");
        }
        let mut burst = Restarts::new(&config);
        assert!(burst.record(at(0)).is_ok() && burst.record(at(5)).is_ok());
        assert_eq!(
            burst.record(at(9)),
            Err(TaskRuntimeError::WorkerRestartLimit {
                restarts: 3,
                window: Duration::from_secs(10)
            })
        );
    }

    #[tokio::test]
    async fn startup_diagnostics_report_effective_worker_limits_and_owner() {
        let queue = Arc::new(Queue::default());
        let stop = CancellationToken::new();
        let config = worker_config(2, 3, Duration::from_secs(3600));
        let (_, log) = crate::diagnostics::test_support::capture_at(tracing::Level::INFO, async {
            let stopping = async {
                wait_until(|| queue.recovery_calls.load(Ordering::SeqCst) > 0).await;
                stop.cancel();
            };
            let (result, ()) = tokio::join!(
                super::run(
                    queue.clone(),
                    Arc::new(DefaultTaskExecutor::new(
                        queue.clone(),
                        crate::worker::queue::storage_config::TaskStorageConfig::default()
                    )),
                    TaskDispatcher::try_new(vec![adapter()]).unwrap(),
                    config.clone(),
                    stop.clone()
                ),
                stopping
            );
            result.unwrap();
        })
        .await;
        assert_eq!(log.matches("task runtime started").count(), 1);
        assert!(log.contains("component=\"task\""), "{log}");
        assert!(log.contains("concurrency=2 buffer_capacity=3 buffer_refill_percent=25"));
        assert!(log.contains(&format!("lease_seconds={}", config.lease().as_secs())));
        let owner = log.split("owner=").nth(1).unwrap().split_whitespace().next().unwrap();
        assert!(Uuid::parse_str(owner).is_ok());
        assert!(queue.outcomes.lock().unwrap().is_empty());
    }

    /// A queue that claims more than the limit breaks the `TaskQueue` contract: the runtime logs it, admits the limit,
    /// leaves the rest to lease recovery and goes on.
    #[tokio::test]
    async fn a_queue_that_claims_beyond_the_limit_is_logged_and_the_runtime_goes_on() {
        let queue = Arc::new(Queue::default());
        queue.claim_beyond_limit.store(true, Ordering::SeqCst);
        queue.incoming.lock().unwrap().extend([claimed(), claimed(), claimed()]);
        let stop = CancellationToken::new();
        let (_, log) = crate::diagnostics::test_support::capture(async {
            let stopping = async {
                wait_until(|| queue.outcomes.lock().unwrap().len() == 1).await;
                // Another poll round after the broken claim: the supervisor is alive.
                let claims = queue.claim_limits.lock().unwrap().len();
                wait_until(|| queue.claim_limits.lock().unwrap().len() > claims).await;
                stop.cancel();
            };
            let (result, ()) = tokio::join!(
                super::run(
                    queue.clone(),
                    Arc::new(DefaultTaskExecutor::new(
                        queue.clone(),
                        crate::worker::queue::storage_config::TaskStorageConfig::default()
                    )),
                    TaskDispatcher::try_new(vec![adapter()]).unwrap(),
                    worker_config(1, 1, Duration::from_millis(2)),
                    stop.clone()
                ),
                stopping
            );
            result.unwrap();
        })
        .await;
        assert_eq!(queue.claim_limits.lock().unwrap()[0], 1);
        assert_eq!(
            queue.outcomes.lock().unwrap().len(),
            1,
            "the extra tasks wait for lease recovery"
        );
        assert!(
            log.contains("TaskQueue::claim broke its contract") && log.contains("claimed=3 limit=1"),
            "{log}"
        );
    }

    /// A failed claim and a failed lease recovery are logged as lines of the task runtime with their operation, and the
    /// runtime goes on.
    #[tokio::test]
    async fn failed_claims_and_recoveries_are_logged_with_their_operation() {
        let queue = Arc::new(Queue::default());
        queue.claim_error.store(true, Ordering::SeqCst);
        queue.recovery_error.store(true, Ordering::SeqCst);
        let stop = CancellationToken::new();
        let (_, log) = crate::diagnostics::test_support::capture(async {
            let stopping = async {
                wait_until(|| queue.recovery_calls.load(Ordering::SeqCst) > 1).await;
                stop.cancel();
            };
            let (result, ()) = tokio::join!(
                super::run(
                    queue.clone(),
                    Arc::new(DefaultTaskExecutor::new(
                        queue.clone(),
                        crate::worker::queue::storage_config::TaskStorageConfig::default()
                    )),
                    TaskDispatcher::try_new(vec![adapter()]).unwrap(),
                    worker_config(1, 1, Duration::from_millis(2)),
                    stop.clone()
                ),
                stopping
            );
            result.unwrap();
        })
        .await;
        assert!(
            log.contains("component=\"task\" operation=\"recover_expired\"") && log.contains("task lease recovery failed"),
            "{log}"
        );
        assert!(
            log.contains("component=\"task\" operation=\"claim\"") && log.contains("task claim failed"),
            "{log}"
        );
    }

    /// The producer warns about the tasks of a format it has no handler for, at its start and at every interval of the
    /// check, with the format and the counts alone; a format name that is not a plain identifier is not printed.
    #[tokio::test]
    async fn tasks_without_a_handler_are_reported_at_the_start_and_at_every_interval() {
        let queue = Arc::new(Queue::default());
        queue.without_handler.lock().unwrap().extend([
            TasksWithoutHandler {
                format: TaskFormat::try_new("record_ticket", 1).unwrap(),
                tasks: 3,
                waiting: Duration::from_secs(90),
            },
            TasksWithoutHandler {
                format: TaskFormat::try_new("secret\nalice@example.com", 2).unwrap(),
                tasks: 1,
                waiting: Duration::from_millis(1_999),
            },
        ]);
        let stop = CancellationToken::new();
        let config = TaskWorkerPoolConfig::builder()
            .handler_check_interval(Duration::from_millis(2))
            .build()
            .unwrap();
        let (_, log) = crate::diagnostics::test_support::capture_at(tracing::Level::WARN, async {
            let stopping = async {
                wait_until(|| queue.handler_checks.lock().unwrap().len() > 2).await;
                stop.cancel();
            };
            let (result, ()) = tokio::join!(
                super::run(
                    queue.clone(),
                    Arc::new(DefaultTaskExecutor::new(
                        queue.clone(),
                        crate::worker::queue::storage_config::TaskStorageConfig::default()
                    )),
                    TaskDispatcher::try_new(vec![adapter()]).unwrap(),
                    config,
                    stop.clone()
                ),
                stopping
            );
            result.unwrap();
        })
        .await;
        assert_eq!(
            queue.handler_checks.lock().unwrap()[0],
            (vec![format()], Duration::from_millis(2)),
            "the formats of the dispatcher and the interval of the check"
        );
        let known = "WARN cqrsx_core::diagnostics: tasks wait for a handler this process does not have \
                     component=\"task\" task_type=record_ticket task_version=1 tasks=3 waiting_seconds=90";
        assert!(log.matches(known).count() >= 2, "{log}");
        assert!(
            log.contains("task_type=unknown task_version=2 tasks=1 waiting_seconds=1"),
            "{log}"
        );
        assert!(!log.contains("alice"), "{log}");
    }

    /// A check that fails is logged as a line of the task runtime with its operation, and the runtime goes on to the next.
    #[tokio::test]
    async fn a_failed_check_of_the_tasks_without_a_handler_is_logged_and_repeated() {
        let queue = Arc::new(Queue::default());
        queue.handler_check_error.store(true, Ordering::SeqCst);
        let stop = CancellationToken::new();
        let config = TaskWorkerPoolConfig::builder()
            .handler_check_interval(Duration::from_millis(2))
            .build()
            .unwrap();
        let (_, log) = crate::diagnostics::test_support::capture(async {
            let stopping = async {
                wait_until(|| queue.handler_checks.lock().unwrap().len() > 1).await;
                stop.cancel();
            };
            let (result, ()) = tokio::join!(
                super::run(
                    queue.clone(),
                    Arc::new(DefaultTaskExecutor::new(
                        queue.clone(),
                        crate::worker::queue::storage_config::TaskStorageConfig::default()
                    )),
                    TaskDispatcher::try_new(vec![adapter()]).unwrap(),
                    config,
                    stop.clone()
                ),
                stopping
            );
            result.unwrap();
        })
        .await;
        assert!(
            log.contains("component=\"task\" operation=\"without_handler\"")
                && log.contains("check of the tasks without a handler failed"),
            "{log}"
        );
    }

    /// The check runs beside the producer: while it waits for the queue the producer goes on claiming, and a stop ends
    /// the runtime without waiting for the check.
    #[tokio::test]
    async fn a_check_that_waits_for_the_queue_delays_neither_the_claims_nor_the_stop() {
        let queue = Arc::new(Queue::default());
        queue.hang_handler_check.store(true, Ordering::SeqCst);
        let stop = CancellationToken::new();
        let stopping = async {
            wait_until(|| !queue.handler_checks.lock().unwrap().is_empty()).await;
            let claims = queue.requested.lock().unwrap().len();
            wait_until(|| queue.requested.lock().unwrap().len() > claims + 2).await;
            stop.cancel();
        };
        let (result, ()) = tokio::join!(
            super::run(
                queue.clone(),
                Arc::new(DefaultTaskExecutor::new(
                    queue.clone(),
                    crate::worker::queue::storage_config::TaskStorageConfig::default()
                )),
                TaskDispatcher::try_new(vec![adapter()]).unwrap(),
                worker_config(1, 1, Duration::from_millis(2)),
                stop.clone()
            ),
            stopping
        );
        result.unwrap();
        assert_eq!(queue.handler_checks.lock().unwrap().len(), 1);
    }

    /// A batch that does not fit the channel (a broken invariant of the single producer) is dropped with an error, not a
    /// panic.
    #[tokio::test]
    async fn a_task_that_does_not_fit_the_channel_is_logged_and_dropped() {
        let (sender, receiver) = async_channel::bounded(1);
        let (_, log) = crate::diagnostics::test_support::capture(async {
            admit(&sender, vec![claimed(), claimed()], 2);
        })
        .await;
        assert_eq!(receiver.len(), 1);
        assert!(log.contains("did not fit the workers' channel"), "{log}");
        assert!(log.contains("component=\"task\""), "{log}");
        assert!(!log.contains("broke its contract"), "{log}");
    }
}
