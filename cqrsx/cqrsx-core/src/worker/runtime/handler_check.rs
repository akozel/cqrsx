//! The check of the tasks that wait for a handler the process does not have.
//!
//! A process claims only the formats it has handlers for, so a pending task of another format fails nowhere: it waits.
//! The check makes that wait visible. At its start and then every
//! [`handler_check_interval`](crate::worker::runtime::worker_pool_config::TaskWorkerPoolConfig::handler_check_interval)
//! it asks the queue for the pending tasks of the other formats that have been due for at least that interval
//! ([`TaskQueue::without_handler`]) and logs one `warn` per format. The pause keeps out a task that a process with its
//! handler is about to claim, so the line means: a handler was removed too early, was never registered, or runs only
//! in a release that is not there.
use crate::task::format::TaskFormat;
use crate::worker::{
    queue::{TaskProcessingError, TaskQueue},
    runtime::config::TaskRuntimeConfig,
};
use std::{sync::Arc, time::Duration};
use tokio::time::{MissedTickBehavior, timeout};
use tokio_util::sync::CancellationToken;
use tracing::error;

/// The check of a process that has no task handler at all, so runs no worker: every format that waits is reported.
/// It claims nothing and recovers no lease. Returns when `shutdown` is cancelled; a check in flight is not awaited.
pub async fn run_handler_check<Q: TaskQueue>(queue: Arc<Q>, config: TaskRuntimeConfig, shutdown: CancellationToken) {
    let (storage, worker_pool) = config.into_parts();
    let (storage_timeout, interval) = (storage.storage_timeout(), worker_pool.handler_check_interval());
    check_handlers(queue, Vec::new(), storage_timeout, interval, shutdown).await;
}

/// Checks at once and then every `interval` until `shutdown`: a `warn` for every format other than `handled` whose
/// pending tasks have been due for at least `interval`. A check longer than `storage_timeout` and a check the queue
/// refuses are logged at `error` and repeated at the next interval; a check in flight is dropped at the stop.
pub(super) async fn check_handlers<Q: TaskQueue>(
    queue: Arc<Q>,
    handled: Vec<TaskFormat>,
    storage_timeout: Duration,
    interval: Duration,
    shutdown: CancellationToken,
) {
    // The first tick comes at once: what a release left without a handler is reported when the release starts.
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let check = async {
            ticks.tick().await;
            timeout(storage_timeout, queue.without_handler(&handled, interval))
                .await
                .unwrap_or(Err(TaskProcessingError::TimedOut))
        };
        let found = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            found = check => found,
        };
        match found {
            Ok(found) => {
                for tasks in &found {
                    crate::diagnostics::log_tasks_without_handler(tasks);
                }
            }
            Err(error) => {
                error!(component = "task", operation = "without_handler", error = %error, "check of the tasks without a handler failed");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::diagnostics::test_support::capture_at;
    use crate::worker::{
        queue::{TasksWithoutHandler, storage_config::TaskStorageConfig},
        runtime::worker_pool_config::TaskWorkerPoolConfig,
        test_support::*,
    };
    use std::sync::atomic::Ordering;

    async fn wait_until(condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("condition was not reached");
    }

    fn checks(queue: &Queue) -> usize {
        queue.handler_checks.lock().unwrap().len()
    }

    /// A process without a task handler: the check names every format that waits, with the format and the counts alone
    /// (a format name that is not a plain identifier is not printed), asks for no claim and no recovery, goes on after
    /// a check the queue refused and ends with the stop, also while a check waits for the queue.
    #[tokio::test]
    async fn a_process_without_handlers_reports_every_format_and_touches_nothing_else() {
        let queue = Arc::new(Queue::default());
        queue.without_handler.lock().unwrap().extend([
            TasksWithoutHandler {
                format: TaskFormat::try_new("record_ticket", 2).unwrap(),
                tasks: 7,
                waiting: Duration::from_secs(61),
            },
            TasksWithoutHandler {
                format: TaskFormat::try_new("secret\nalice@example.com", 1).unwrap(),
                tasks: 1,
                waiting: Duration::from_millis(1_999),
            },
        ]);
        let worker_pool = TaskWorkerPoolConfig::builder()
            .handler_check_interval(Duration::from_millis(2))
            .build()
            .unwrap();
        let config = TaskRuntimeConfig::try_new(TaskStorageConfig::default(), worker_pool).unwrap();
        let stop = CancellationToken::new();
        let (_, log) = capture_at(tracing::Level::WARN, async {
            let stopping = async {
                wait_until(|| checks(&queue) > 1).await;
                queue.handler_check_error.store(true, Ordering::SeqCst);
                let failed = checks(&queue);
                wait_until(|| checks(&queue) > failed + 1).await;
                queue.hang_handler_check.store(true, Ordering::SeqCst);
                let hanging = checks(&queue);
                wait_until(|| checks(&queue) > hanging).await;
                stop.cancel();
            };
            tokio::join!(run_handler_check(queue.clone(), config, stop.clone()), stopping);
        })
        .await;
        assert_eq!(
            queue.handler_checks.lock().unwrap()[0],
            (Vec::new(), Duration::from_millis(2)),
            "no format is handled, and the pause is the interval of the check"
        );
        let known = "WARN cqrsx_core::diagnostics: tasks wait for a handler this process does not have \
                     component=\"task\" task_type=record_ticket task_version=2 tasks=7 waiting_seconds=61";
        assert!(log.matches(known).count() >= 2, "at the start and at an interval: {log}");
        assert!(
            log.contains("task_type=unknown task_version=1 tasks=1 waiting_seconds=1"),
            "{log}"
        );
        assert!(!log.contains("alice"), "{log}");
        assert!(
            log.contains("component=\"task\" operation=\"without_handler\"")
                && log.contains("check of the tasks without a handler failed"),
            "{log}"
        );
        assert!(queue.requested.lock().unwrap().is_empty(), "no claim");
        assert_eq!(queue.recovery_calls.load(Ordering::SeqCst), 0, "no recovery");
        // A stop before the first check: nothing is asked.
        let idle = Arc::new(Queue::default());
        run_handler_check(idle.clone(), TaskRuntimeConfig::default(), stop).await;
        assert_eq!(checks(&idle), 0);
    }

    /// A check that outlives the storage timeout is given up and logged, and the next one comes at its interval.
    #[tokio::test(start_paused = true)]
    async fn a_check_longer_than_the_storage_timeout_is_logged_and_the_next_one_comes() {
        let queue = Arc::new(Queue::default());
        queue.hang_handler_check.store(true, Ordering::SeqCst);
        let stop = CancellationToken::new();
        let handled = vec![format()];
        let (_, log) = capture_at(tracing::Level::WARN, async {
            let stopping = async {
                // The checks start at 0 s and 60 s; each is given up 3 s later.
                tokio::time::sleep(Duration::from_secs(64)).await;
                stop.cancel();
            };
            let check = check_handlers(
                queue.clone(),
                handled.clone(),
                Duration::from_secs(3),
                Duration::from_secs(60),
                stop.clone(),
            );
            tokio::join!(check, stopping);
        })
        .await;
        assert_eq!(
            *queue.handler_checks.lock().unwrap(),
            [(handled.clone(), Duration::from_secs(60)), (handled, Duration::from_secs(60))],
            "the handled formats and the pause of every check"
        );
        assert_eq!(log.matches("check of the tasks without a handler failed").count(), 2, "{log}");
        assert!(log.contains("error=task queue storage operation timed out"), "{log}");
    }
}
