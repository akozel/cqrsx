//! A command from an entry point of the application ([`Cqrsx::execute`], [`Cqrsx::with_metadata`]) and what became of
//! it ([`CommandResult`]).
use crate::Cqrsx;
use crate::diagnostics;
use cqrsx_core::{
    command::{CommandError, CommandExecutor, CommitReport, metadata::CommandMetadata},
    domain::{aggregate::Aggregate, command::CommandId},
};
use std::fmt;

/// What became of a command: accepted with the tasks committed with its event, rejected by its aggregate, a conflict
/// after every retry, a duplicate (the aggregate's journal already holds an event of its id: nothing was written or
/// published, and the answer names that event), or unavailable (not run, or its outcome unknown). The same answer as the
/// command executors'.
pub type CommandResult<A> = Result<CommitReport<A>, CommandError<<A as Aggregate>::Rejection>>;

impl Cqrsx {
    /// Runs `command` on the aggregate `id` with the executor of `A`, as the command `command_id`.
    ///
    /// The id of a command is given by the entry point of the application: where it takes it from (a header, the body of
    /// a request, its own generator) is its business. A command made this way starts a chain: its correlation id is its
    /// own id. Every event it commits stores the command id, the correlation id and when it was written. A command whose
    /// id the aggregate's journal holds already answers [`CommandError::Duplicate`] with the number of that event, whatever
    /// the command says: nothing is written or published, and a repeat whose event the load read is not even
    /// decided. Without an executor of `A` the command does not run: unavailable, the wiring fault is logged.
    pub async fn execute<A>(&self, id: &A::Id, command_id: CommandId, command: A::Command) -> CommandResult<A>
    where
        A: Aggregate + Clone + 'static,
        A::Command: Clone + 'static,
        A::Rejection: Send + 'static,
    {
        self.run_command(id, command_id, command, CommandMetadata::default()).await
    }

    /// The application's metadata for one command: every event it commits stores `entries` as its metadata, and the
    /// framework neither reads them nor names their keys. A key given twice keeps the last value.
    pub fn with_metadata<K: Into<String>, V: Into<String>>(
        &self,
        entries: impl IntoIterator<Item = (K, V)>,
    ) -> CommandMetadataScope<'_> {
        CommandMetadataScope {
            cqrsx: self,
            metadata: CommandMetadata::default().with_entries(entries),
        }
    }

    async fn run_command<A>(
        &self,
        id: &A::Id,
        command_id: CommandId,
        command: A::Command,
        metadata: CommandMetadata,
    ) -> CommandResult<A>
    where
        A: Aggregate + Clone + 'static,
        A::Command: Clone + 'static,
        A::Rejection: Send + 'static,
    {
        let Some(executor) = self.executor_of::<A>() else {
            diagnostics::log_unregistered_aggregate(A::TYPE);
            return Err(CommandError::Unavailable);
        };
        executor.execute_with_metadata(id, command_id, command, metadata).await
    }
}

/// A command with the application's metadata, made by [`Cqrsx::with_metadata`].
#[must_use]
pub struct CommandMetadataScope<'a> {
    cqrsx: &'a Cqrsx,
    metadata: CommandMetadata,
}

// By hand: the framework is not printed with every entry point, and the values of the metadata are the application's data.
impl fmt::Debug for CommandMetadataScope<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<&str> = self.metadata.entries().keys().map(String::as_str).collect();
        keys.sort_unstable();
        f.debug_struct("CommandMetadataScope")
            .field("keys", &keys)
            .finish_non_exhaustive()
    }
}

impl CommandMetadataScope<'_> {
    /// [`Cqrsx::execute`] with the metadata of the scope; a repeated command id is a duplicate here as there.
    pub async fn execute<A>(self, id: &A::Id, command_id: CommandId, command: A::Command) -> CommandResult<A>
    where
        A: Aggregate + Clone + 'static,
        A::Command: Clone + 'static,
        A::Rejection: Send + 'static,
    {
        self.cqrsx.run_command(id, command_id, command, self.metadata).await
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::*;
    use cqrsx_core::{command::CommandError, journal::repository::EventRepository};
    use std::{
        collections::HashMap,
        time::{Duration, SystemTime},
    };

    #[tokio::test]
    async fn a_command_from_an_entry_point_stores_its_id_its_chain_and_when_it_was_written() {
        let (cqrsx, _) = framework().await;
        let command_id = CommandId::generate();
        let before = SystemTime::now();
        cqrsx
            .execute::<Show>(&"s-1".into(), command_id, book("A1", "fox"))
            .await
            .unwrap();
        let after = SystemTime::now();
        let events = cqrsx.journal().unwrap().events::<Show>("s-1").await.unwrap();
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.command_id, command_id);
        assert_eq!(event.correlation_id, command_id, "the command starts a chain");
        // The time is kept in whole microseconds: it may fall short of `before` by less than that.
        let recorded_at = SystemTime::from(event.recorded_at);
        assert!(recorded_at + Duration::from_micros(1) >= before && recorded_at <= after);
        assert_eq!(
            event.metadata,
            serde_json::json!({}),
            "no metadata unless the application gives some"
        );
    }

    #[tokio::test]
    async fn the_metadata_of_a_scope_is_the_metadata_of_the_event_and_nothing_else() {
        let (cqrsx, _) = framework().await;
        let command_id = CommandId::generate();
        cqrsx
            .with_metadata([("trace_id", "t-1"), ("tenant", "acme")])
            .execute::<Show>(&"s-1".into(), command_id, book("A1", "fox"))
            .await
            .unwrap();
        let events = cqrsx.journal().unwrap().events::<Show>("s-1").await.unwrap();
        let event = &events[0];
        let metadata: HashMap<String, String> = serde_json::from_value(event.metadata.clone()).unwrap();
        assert_eq!(
            metadata,
            HashMap::from([
                ("trace_id".to_owned(), "t-1".to_owned()),
                ("tenant".to_owned(), "acme".to_owned())
            ])
        );
        assert_eq!((event.command_id, event.correlation_id), (command_id, command_id));
    }

    #[tokio::test]
    async fn a_rejection_is_answered_and_an_unregistered_aggregate_is_unavailable_from_both_entries() {
        let (cqrsx, _) = framework().await;
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        assert_eq!(
            cqrsx
                .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "panda"))
                .await
                .unwrap_err(),
            CommandError::Rejected(SeatTaken)
        );
        assert_eq!(
            cqrsx
                .with_metadata([("trace_id", "t-2")])
                .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "wolf"))
                .await
                .unwrap_err(),
            CommandError::Rejected(SeatTaken)
        );
        let shows = memory_builder().module(shows).build().await.unwrap();
        let (answer, log) = crate::test_support::capture(shows.execute::<Wallet>(
            &"fox".into(),
            CommandId::generate(),
            Record { seat: "A1".into() },
        ))
        .await;
        assert_eq!(answer.unwrap_err(), CommandError::Unavailable);
        assert!(log.contains("no module registers the aggregate type of the command"), "{log}");
        assert!(
            log.contains("wallet") && !log.contains("fox"),
            "the type, never the id: {log}"
        );
        let (answer, log) = crate::test_support::capture(shows.with_metadata([("trace_id", "t-3")]).execute::<Wallet>(
            &"fox".into(),
            CommandId::generate(),
            Record { seat: "A1".into() },
        ))
        .await;
        assert_eq!(answer.unwrap_err(), CommandError::Unavailable);
        assert!(log.contains("no module registers the aggregate type of the command"), "{log}");
    }

    /// A12 at the entry of the framework: a repeated command id answers a duplicate through both entry points and
    /// writes nothing, whatever the repeated command says.
    #[tokio::test]
    async fn a_repeated_command_id_is_a_duplicate_through_both_entry_points_and_the_journal_keeps_one_event() {
        let (cqrsx, _) = framework().await;
        let command_id = CommandId::generate();
        cqrsx
            .execute::<Show>(&"s-1".into(), command_id, book("A1", "fox"))
            .await
            .unwrap();
        assert_eq!(
            cqrsx
                .execute::<Show>(&"s-1".into(), command_id, book("A2", "fox"))
                .await
                .unwrap_err(),
            CommandError::Duplicate { sequence: 1 }
        );
        assert_eq!(
            cqrsx
                .with_metadata([("trace_id", "t-1")])
                .execute::<Show>(&"s-1".into(), command_id, book("A3", "fox"))
                .await
                .unwrap_err(),
            CommandError::Duplicate { sequence: 1 }
        );
        let events = cqrsx.journal().unwrap().events::<Show>("s-1").await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].metadata,
            serde_json::json!({}),
            "the repeat's metadata is not written"
        );
    }

    #[tokio::test]
    async fn a_scope_prints_the_keys_of_its_metadata_and_never_the_values() {
        let (cqrsx, _) = framework().await;
        assert_eq!(
            format!("{:?}", cqrsx.with_metadata([("trace_id", "secret"), ("tenant", "acme")])),
            r#"CommandMetadataScope { keys: ["tenant", "trace_id"], .. }"#
        );
    }
}
