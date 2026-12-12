//! Token/expiry-fenced settlement and confirmed outcome conversion.
use super::{milliseconds, storage_error};
use crate::postgres::task_queue::PostgresTaskQueue;
use cqrsx_core::{
    task::attempt::TaskAttempt,
    worker::queue::{
        QueueRequestError, TaskProcessingError,
        lease::LeasedTask,
        settlement::{SettlementRequest, SettlementResult, TaskFailure, TaskFailureCause},
    },
};
use sqlx::Row;
use std::time::Duration;
struct SettlementParameters {
    status: &'static str,
    delay: Duration,
    last_error: Option<String>,
    /// The cause of a request that fails the task at once; a retry fails it with the attempt limit only on its last
    /// attempt, which the statement decides.
    failure_cause: Option<TaskFailureCause>,
}

fn settlement_parameters(request: SettlementRequest) -> SettlementParameters {
    match request {
        SettlementRequest::Completed => SettlementParameters {
            status: "completed",
            delay: Duration::ZERO,
            last_error: None,
            failure_cause: None,
        },
        SettlementRequest::Retry { delay, reason } => SettlementParameters {
            status: "pending",
            delay,
            last_error: Some(reason),
            failure_cause: None,
        },
        SettlementRequest::Failed { reason } => SettlementParameters {
            status: "failed",
            delay: Duration::ZERO,
            last_error: Some(reason),
            failure_cause: Some(TaskFailureCause::HandlerFailure),
        },
        SettlementRequest::Unreadable { reason } => SettlementParameters {
            status: "failed",
            delay: Duration::ZERO,
            last_error: Some(reason),
            failure_cause: Some(TaskFailureCause::UnreadableTask),
        },
    }
}

fn settlement_result(
    delivery: &TaskAttempt,
    status: Option<&str>,
    failure_cause: Option<&str>,
) -> Result<SettlementResult, TaskProcessingError> {
    match status {
        None => Ok(SettlementResult::OwnershipLost),
        Some("completed") => Ok(SettlementResult::Completed),
        Some("pending") => Ok(SettlementResult::RetryScheduled),
        Some("failed") => Ok(SettlementResult::Failed(TaskFailure {
            task_id: delivery.task_id(),
            format: delivery.format().clone(),
            attempt_number: delivery.number(),
            cause: failure_cause
                .and_then(TaskFailureCause::from_stored)
                .ok_or(TaskProcessingError::InvalidDelivery)?,
        })),
        _ => Err(TaskProcessingError::InvalidDelivery),
    }
}
pub(super) async fn settle(
    queue: &PostgresTaskQueue,
    task: &LeasedTask,
    request: SettlementRequest,
) -> Result<SettlementResult, TaskProcessingError> {
    let parameters = settlement_parameters(request);
    // Lock first, then check time on the locked row. An UPDATE predicate can
    // be evaluated before waiting on a lock and is not necessarily rechecked
    // when the blocker releases an unchanged tuple after our lease expires.
    // The row is found by its primary key alone: no `status = 'processing'`.
    // The table's CHECK gives only processing rows a lock token, so the token
    // already says it; with the status the predicate of the partial
    // `transactional_outbox_expired_idx` matches, and the planner looks the id
    // up there, through an entry for every task settled since the last VACUUM.
    let row = sqlx::query(r#"
        WITH owned AS MATERIALIZED (
            SELECT id, lease_until FROM transactional_outbox
            WHERE id = $1 AND lease_token = $2
            FOR UPDATE
        )
        UPDATE transactional_outbox AS o
        SET status = CASE WHEN $3 = 'pending' AND attempts >= max_attempts THEN 'failed' ELSE $3 END,
            available_at = CASE WHEN $3 = 'pending' AND attempts < max_attempts THEN statement_timestamp() + $4 * interval '1 millisecond' ELSE available_at END,
            finished_at = CASE WHEN $3 <> 'pending' OR attempts >= max_attempts THEN statement_timestamp() ELSE NULL END,
            failure_cause = CASE WHEN $3 = 'failed' THEN $6::text
                                 WHEN $3 = 'pending' AND attempts >= max_attempts THEN $7::text END,
            last_error = $5, owner = NULL, lease_token = NULL, lease_until = NULL
        FROM owned
        WHERE o.id = owned.id AND owned.lease_until > clock_timestamp()
        RETURNING o.status, o.failure_cause
    "#).bind(task.attempt().task_id()).bind(task.lease().token()).bind(parameters.status).bind(milliseconds(parameters.delay, QueueRequestError::InvalidRetryDelay)?)
        .bind(parameters.last_error.as_deref().map(crate::diagnostics::last_error))
        .bind(parameters.failure_cause.map(TaskFailureCause::as_str))
        .bind(TaskFailureCause::AttemptLimitReached.as_str())
        .fetch_optional(&queue.pool).await.map_err(|error| storage_error(&error, "settle"))?;
    let confirmed = row
        .map(|row| {
            Ok::<_, sqlx::Error>((
                row.try_get::<String, _>("status")?,
                row.try_get::<Option<String>, _>("failure_cause")?,
            ))
        })
        .transpose()
        .map_err(|error| storage_error(&error, "settle"))?;
    let (status, failure_cause) = confirmed.unzip();
    settlement_result(task.attempt(), status.as_deref(), failure_cause.flatten().as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confirmed_settlement_rejects_unknown_status_and_a_missing_or_unknown_failure_cause() {
        let task = crate::postgres::task_queue::test_support::claimed();
        for (status, cause) in [
            (Some("unexpected"), None),
            (Some("failed"), None),
            (Some("failed"), Some("permanent failure")),
            (Some("failed"), Some("")),
        ] {
            assert_eq!(
                settlement_result(task.attempt(), status, cause),
                Err(TaskProcessingError::InvalidDelivery),
                "{status:?} {cause:?}"
            );
        }
    }

    #[test]
    fn a_failed_row_is_confirmed_with_the_cause_it_stores() {
        let task = crate::postgres::task_queue::test_support::claimed();
        for cause in TaskFailureCause::ALL {
            let result = settlement_result(task.attempt(), Some("failed"), Some(cause.as_str())).unwrap();
            let failure = result.failure().unwrap();
            assert_eq!(failure.task_id, task.attempt().task_id());
            assert_eq!(failure.attempt_number, task.attempt().number());
            assert_eq!(failure.cause, cause);
        }
    }

    #[test]
    fn a_request_names_the_cause_it_fails_the_task_with_and_a_retry_leaves_it_to_the_statement() {
        let causes: Vec<Option<TaskFailureCause>> = [
            SettlementRequest::Completed,
            SettlementRequest::Retry {
                delay: Duration::ZERO,
                reason: "retry".into(),
            },
            SettlementRequest::Failed { reason: "no".into() },
            SettlementRequest::Unreadable { reason: "no".into() },
        ]
        .into_iter()
        .map(|request| settlement_parameters(request).failure_cause)
        .collect();
        assert_eq!(
            causes,
            [
                None,
                None,
                Some(TaskFailureCause::HandlerFailure),
                Some(TaskFailureCause::UnreadableTask)
            ]
        );
    }
}
