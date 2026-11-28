//! What a caller may give with a command besides its id: the chain it continues and the application's metadata.
use crate::{
    command::causation::{CORRELATION_ID, Causation},
    domain::command::CommandId,
    task::attempt::TaskAttempt,
};
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

/// What a caller may give with a command besides its id: the chain the command continues and the application's
/// metadata.
///
/// By default the command starts a chain (its correlation id is its own id) and has no metadata. A command a task's
/// handler issues continues the task's chain ([`from_task`](Self::from_task)): same correlation id, caused by the
/// task. The application's entries ([`with_entries`](Self::with_entries)) are stored with every event the command
/// commits; the framework neither reads them nor names their keys. The core stamps the command's causation on the
/// tasks it plans.
///
/// ```
/// use cqrsx::command::metadata::CommandMetadata;
///
/// let metadata = CommandMetadata::default();
/// assert_eq!(metadata.correlation_id(), None);
/// assert!(metadata.entries().is_empty());
///
/// let metadata = metadata.with_entries([("channel", "ui"), ("trace_id", "t-1")]);
/// assert_eq!(metadata.entries()["channel"], "ui");
/// assert_eq!(metadata.entries().len(), 2);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommandMetadata {
    correlation_id: Option<CommandId>,
    /// The task whose handler issues the command: what its tasks name as their cause.
    task_id: Option<Uuid>,
    entries: HashMap<String, String>,
}

impl CommandMetadata {
    /// A command issued while handling `attempt`: continues the task's chain. A task without a valid correlation id
    /// (made by hand, or by a producer outside the convention) starts its chain with its own task id.
    pub fn from_task(attempt: &TaskAttempt) -> Self {
        let correlation_id = attempt
            .metadata()
            .get(CORRELATION_ID)
            .and_then(Value::as_str)
            .and_then(|id| id.parse::<CommandId>().ok())
            .unwrap_or_else(|| CommandId::from(attempt.task_id()));
        Self {
            correlation_id: Some(correlation_id),
            task_id: Some(attempt.task_id()),
            entries: HashMap::new(),
        }
    }

    /// Adds the application's metadata; a key given again replaces the earlier value.
    #[must_use]
    pub fn with_entries<K: Into<String>, V: Into<String>>(mut self, entries: impl IntoIterator<Item = (K, V)>) -> Self {
        self.entries
            .extend(entries.into_iter().map(|(key, value)| (key.into(), value.into())));
        self
    }

    /// The chain the command continues; `None` when it starts one (its correlation id is then its own id).
    pub fn correlation_id(&self) -> Option<CommandId> {
        self.correlation_id
    }

    /// The application's metadata, stored with every event the command commits.
    pub fn entries(&self) -> &HashMap<String, String> {
        &self.entries
    }

    /// The causation of the command `command_id` issued with this metadata.
    pub(crate) fn causation(&self, command_id: CommandId) -> Causation {
        Causation {
            command_id,
            correlation_id: self.correlation_id.unwrap_or(command_id),
            causation_id: self.task_id.unwrap_or_else(|| command_id.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::format::TaskFormat;

    fn attempt(metadata: Value) -> TaskAttempt {
        TaskAttempt::try_new(
            Uuid::new_v4(),
            TaskFormat::try_new("encore_record_ticket", 1).unwrap(),
            serde_json::json!({}),
            metadata,
            1,
        )
        .unwrap()
    }

    #[test]
    fn a_default_command_starts_a_chain_and_has_no_entries() {
        let metadata = CommandMetadata::default();
        assert_eq!(metadata.correlation_id(), None);
        assert!(metadata.entries().is_empty());
        let id = CommandId::generate();
        assert_eq!(
            metadata.causation(id),
            Causation {
                command_id: id,
                correlation_id: id,
                causation_id: id.into(),
            }
        );
    }

    #[test]
    fn entries_add_pairs_replace_a_repeated_key_and_accumulate_over_calls() {
        let metadata = CommandMetadata::default()
            .with_entries([("channel", "ui"), ("trace_id", "t-1")])
            .with_entries([("channel", "api")])
            .with_entries([("tenant".to_owned(), "acme".to_owned())]);
        assert_eq!(
            metadata.entries(),
            &HashMap::from([
                ("channel".to_owned(), "api".to_owned()),
                ("trace_id".to_owned(), "t-1".to_owned()),
                ("tenant".to_owned(), "acme".to_owned()),
            ])
        );
        assert_eq!(metadata.correlation_id(), None, "entries do not touch the chain");
    }

    #[test]
    fn a_command_from_a_task_continues_the_chain_of_the_task_and_is_caused_by_it() {
        let correlation = CommandId::generate();
        let task = attempt(serde_json::json!({ CORRELATION_ID: correlation.to_string(), "tenant": "t-1" }));
        let metadata = CommandMetadata::from_task(&task);
        assert_eq!(metadata.correlation_id(), Some(correlation));
        assert!(metadata.entries().is_empty());
        let command_id = CommandId::generate();
        let causation = metadata.causation(command_id);
        assert_eq!(causation.command_id, command_id);
        assert_eq!(causation.correlation_id, correlation);
        assert_eq!(causation.causation_id, task.task_id());
        assert_ne!(causation.command_id, causation.correlation_id);
    }

    #[test]
    fn a_task_without_a_valid_correlation_id_starts_the_chain_with_its_own_id() {
        for metadata in [
            serde_json::json!({}),
            serde_json::json!({ CORRELATION_ID: 42 }),
            serde_json::json!({ CORRELATION_ID: "not-a-uuid" }),
        ] {
            let task = attempt(metadata);
            let causation = CommandMetadata::from_task(&task).causation(CommandId::generate());
            assert_eq!(
                (Uuid::from(causation.correlation_id), causation.causation_id),
                (task.task_id(), task.task_id())
            );
        }
    }
}
