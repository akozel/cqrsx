//! The check of the formats of the tasks a queue holds: whether this build has a handler for every stored version of
//! the task types it handles. One read of the stored formats; no task is read, claimed or changed.
use crate::{
    task::format::TaskFormat,
    worker::queue::{StoredTaskFormat, TaskProcessingError, TaskQueue},
};
use std::time::Duration;

/// What a build handles of the formats of the tasks that may still run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskFormatCheck {
    /// Every stored format with the state of its tasks, as the queue answered.
    pub stored: Vec<StoredTaskFormat>,
    /// The stored formats of a task type the build handles that have no handler: a version the build lacks.
    pub without_handler: Vec<StoredTaskFormat>,
    /// The stored formats of the task types the build has no handler for at all: another process runs them.
    pub other_types: Vec<StoredTaskFormat>,
}

impl TaskFormatCheck {
    /// `stored` compared with `handled`, the formats the build has handlers for. A format of `handled` is in order; a
    /// format whose task type `handled` names with another version has no handler; the rest belong to other types.
    /// The lists keep the order of `stored`.
    pub fn of(stored: Vec<StoredTaskFormat>, handled: &[TaskFormat]) -> Self {
        let mut without_handler = Vec::new();
        let mut other_types = Vec::new();
        for entry in &stored {
            if handled.contains(&entry.format) {
                continue;
            }
            let own_type = handled.iter().any(|format| format.task_type() == entry.format.task_type());
            if own_type {
                without_handler.push(entry.clone());
            } else {
                other_types.push(entry.clone());
            }
        }
        Self {
            stored,
            without_handler,
            other_types,
        }
    }

    /// Whether the build has a handler for every stored version of the task types it handles.
    pub fn is_handled(&self) -> bool {
        self.without_handler.is_empty()
    }
}

/// Whether this build, with handlers for `handled`, runs the tasks `queue` holds that may still run
/// ([`TaskQueue::stored_formats`]). With no handlers every stored format is of another type.
pub async fn check_task_formats<Q: TaskQueue>(
    queue: &Q,
    handled: &[TaskFormat],
    failed_within: Duration,
) -> Result<TaskFormatCheck, TaskProcessingError> {
    let stored = queue.stored_formats(failed_within).await?;
    Ok(TaskFormatCheck::of(stored, handled))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::{queue::StoredTaskStatus, test_support::Queue};
    use std::sync::atomic::Ordering;

    fn format(name: &str, version: i32) -> TaskFormat {
        TaskFormat::try_new(name, version).unwrap()
    }

    fn stored(name: &str, version: i32, status: StoredTaskStatus) -> StoredTaskFormat {
        StoredTaskFormat {
            format: format(name, version),
            status,
        }
    }

    #[test]
    fn a_stored_format_with_a_handler_is_in_order_and_a_handler_without_tasks_is_no_error() {
        let handled = [format("mail", 1), format("mail", 2), format("refund", 1)];
        let check = TaskFormatCheck::of(vec![stored("mail", 2, StoredTaskStatus::Pending)], &handled);
        assert!(check.is_handled());
        assert_eq!(check.stored, [stored("mail", 2, StoredTaskStatus::Pending)]);
        assert!(check.without_handler.is_empty() && check.other_types.is_empty());
    }

    #[test]
    fn a_version_of_a_handled_type_without_a_handler_is_a_lack_of_the_build() {
        let handled = [format("mail", 1)];
        let check = TaskFormatCheck::of(
            vec![
                stored("mail", 1, StoredTaskStatus::Failed),
                stored("mail", 2, StoredTaskStatus::Pending),
                stored("mail", 2, StoredTaskStatus::Processing),
            ],
            &handled,
        );
        assert!(!check.is_handled());
        assert_eq!(
            check.without_handler,
            [
                stored("mail", 2, StoredTaskStatus::Pending),
                stored("mail", 2, StoredTaskStatus::Processing)
            ]
        );
        assert!(check.other_types.is_empty());
    }

    #[test]
    fn a_task_type_without_any_handler_belongs_to_another_process_and_the_name_must_match_whole() {
        let handled = [format("mail", 1)];
        let check = TaskFormatCheck::of(
            vec![
                stored("mail_digest", 1, StoredTaskStatus::Pending),
                stored("refund", 3, StoredTaskStatus::Failed),
            ],
            &handled,
        );
        assert!(check.is_handled(), "another type is no lack of this build");
        assert_eq!(
            check.other_types,
            [
                stored("mail_digest", 1, StoredTaskStatus::Pending),
                stored("refund", 3, StoredTaskStatus::Failed)
            ]
        );
    }

    #[test]
    fn both_kinds_at_once_keep_the_order_of_the_answer_in_each_list() {
        let handled = [format("mail", 1), format("refund", 1)];
        let answer = vec![
            stored("audit", 1, StoredTaskStatus::Pending),
            stored("mail", 2, StoredTaskStatus::Pending),
            stored("notify", 1, StoredTaskStatus::Failed),
            stored("refund", 3, StoredTaskStatus::Processing),
        ];
        let check = TaskFormatCheck::of(answer.clone(), &handled);
        assert_eq!(check.stored, answer);
        assert_eq!(
            check.without_handler,
            [
                stored("mail", 2, StoredTaskStatus::Pending),
                stored("refund", 3, StoredTaskStatus::Processing)
            ]
        );
        assert_eq!(
            check.other_types,
            [
                stored("audit", 1, StoredTaskStatus::Pending),
                stored("notify", 1, StoredTaskStatus::Failed)
            ]
        );
    }

    #[test]
    fn without_handlers_every_stored_format_is_of_another_type() {
        let answer = vec![stored("mail", 1, StoredTaskStatus::Pending)];
        let check = TaskFormatCheck::of(answer.clone(), &[]);
        assert!(check.is_handled());
        assert_eq!(check.other_types, answer);
    }

    #[tokio::test]
    async fn the_check_reads_the_formats_of_the_queue_and_compares_them() {
        let queue = Queue::default();
        queue
            .stored_formats
            .lock()
            .unwrap()
            .push(stored("mail", 2, StoredTaskStatus::Failed));
        let check = check_task_formats(&queue, &[format("mail", 1)], Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(check.without_handler, [stored("mail", 2, StoredTaskStatus::Failed)]);
    }

    #[tokio::test]
    async fn a_queue_that_does_not_answer_fails_the_check() {
        let queue = Queue::default();
        queue.stored_formats_error.store(true, Ordering::SeqCst);
        let error = check_task_formats(&queue, &[format("mail", 1)], Duration::ZERO)
            .await
            .unwrap_err();
        assert_eq!(error, TaskProcessingError::Unavailable);
    }

    #[test]
    fn a_status_is_named_as_the_column_of_the_outbox_names_it() {
        let named: Vec<String> = [
            StoredTaskStatus::Pending,
            StoredTaskStatus::Processing,
            StoredTaskStatus::Failed,
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        assert_eq!(named, ["pending", "processing", "failed"]);
    }
}
