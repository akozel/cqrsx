//! What the settings and the modules of a framework gave it, merged and checked, and the framework made of it over its stores.
use super::{BuildError, formats::JournalChecker};
use crate::{
    Cqrsx,
    module::{AggregateEntry, ProjectionObserverFactory, ViewEntry},
    settings::Settings,
    stores::{OpenedStores, StoreChoice},
};
use cqrsx_core::{
    command::observer::AnyCommandObserver,
    projection::runtime::ProjectionRuntime,
    task::{format::TaskFormat, policy::Policies},
    worker::{
        adapter::{TaskAdapter, boxed::BoxedTaskAdapter},
        context::Executors,
        dependencies::Dependencies,
        dispatcher::TaskDispatcher,
    },
};
use std::{
    any::Any,
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio_util::sync::CancellationToken;

/// What the settings and the modules of a framework gave it, merged and checked ([`Builder::assemble`](super::Builder::assemble)), and the stores
/// it is built over: [`open`](Self::open) makes the framework of them.
pub(super) struct Assembly {
    pub(super) settings: Settings,
    /// This node: the owner of the processors' checkpoints and of the claimed tasks.
    pub(super) owner: String,
    pub(super) policies: Policies,
    pub(super) dependencies: Dependencies,
    pub(super) command_observer: Option<Arc<dyn AnyCommandObserver>>,
    pub(super) projection_observer: Option<ProjectionObserverFactory>,
    /// The settings and what the modules read and described when they were set up, by key.
    pub(super) described: BTreeMap<String, String>,
    /// The endpoints of every module in the order the modules were registered.
    pub(super) endpoints: Vec<Box<dyn Any + Send + Sync>>,
    /// The routes of every module, merged in the order the modules were registered.
    #[cfg(feature = "axum")]
    pub(super) routes: ::axum::Router<Arc<Cqrsx>>,
    pub(super) aggregates: Vec<AggregateEntry>,
    pub(super) views: Vec<ViewEntry>,
    pub(super) adapters: Vec<BoxedTaskAdapter>,
    pub(super) store_choice: StoreChoice,
}

impl Assembly {
    /// The framework: its stores opened (or taken from the application), its components installed over them from the
    /// assembly; or the first refusal.
    pub(super) async fn open(mut self) -> Result<Cqrsx, BuildError> {
        let event_store = self.store_choice.ensure_chosen(!self.views.is_empty())?;
        let aggregates = std::mem::take(&mut self.aggregates);
        let views = std::mem::take(&mut self.views);
        let adapters = std::mem::take(&mut self.adapters);
        let choice = std::mem::take(&mut self.store_choice);
        let names: Vec<&'static str> = views.iter().map(|entry| entry.name).collect();
        let checkers = named_journals(&aggregates, &views);
        let handled: Vec<TaskFormat> = adapters.iter().flat_map(|adapter| adapter.formats()).collect();
        // The stores are opened and asked at once: a journal the build does not read, or a queue that holds tasks of a
        // version of its own task types without a handler, refuses the build before anything is installed over them.
        let stores = choice.open(event_store, &self.settings, &names, &checkers, &handled).await?;
        let mut cqrsx = self.over(stores);
        for entry in aggregates {
            (entry.install)(&mut cqrsx)?;
        }
        for entry in views {
            (entry.install)(&mut cqrsx)?;
        }
        // A dispatcher needs a handler: a framework without task types runs none.
        if !adapters.is_empty() {
            let dispatcher = TaskDispatcher::assemble(adapters, cqrsx.dependencies.clone(), cqrsx.executors.clone())?;
            cqrsx.dispatcher = Some(Arc::new(dispatcher));
        }
        Ok(cqrsx)
    }

    /// The framework before its components: the assembly over the opened stores, the one place that makes a [`Cqrsx`].
    fn over(self, stores: OpenedStores) -> Cqrsx {
        let shutdown = CancellationToken::new();
        Cqrsx {
            settings: self.settings,
            owner: self.owner,
            policies: self.policies,
            dependencies: self.dependencies,
            command_observer: self.command_observer,
            projection_observer: self.projection_observer,
            journal_executors: Default::default(),
            executors: Executors::default(),
            wakeups: Default::default(),
            dispatcher: None,
            views: Default::default(),
            described: self.described,
            stores,
            processors: Mutex::new(ProjectionRuntime::new()),
            endpoints: self.endpoints,
            #[cfg(feature = "axum")]
            routes: self.routes,
            _stop: shutdown.clone().drop_guard(),
            shutdown,
        }
    }
}

/// The journal of every aggregate type the modules name, each once: the aggregates in the order of their registration,
/// then the types only a view names.
pub(super) fn named_journals(aggregates: &[AggregateEntry], views: &[ViewEntry]) -> Vec<JournalChecker> {
    let mut checkers: Vec<JournalChecker> = Vec::new();
    let named = aggregates
        .iter()
        .map(|entry| entry.checker)
        .chain(views.iter().map(|entry| entry.checker));
    for checker in named {
        if checkers.iter().all(|known| known.aggregate_type != checker.aggregate_type) {
            checkers.push(checker);
        }
    }
    checkers
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        module::Module,
        setup::{Setup, SetupError},
        test_support::*,
    };
    use cqrsx_core::task::{
        format::TaskFormat,
        policy::{RetryPause, TaskPolicy},
    };
    use cqrsx_core::worker::{TaskResult, dispatcher::TaskDispatcherError};
    use serde_json::json;
    use std::{num::NonZeroU16, time::Duration};

    /// The dispatcher of the assembly's task handlers with its dependencies, as `open` assembles it, without the
    /// command executors.
    fn dispatcher_of(assembly: &mut Assembly) -> Result<TaskDispatcher<BoxedTaskAdapter>, TaskDispatcherError> {
        let adapters = std::mem::take(&mut assembly.adapters);
        TaskDispatcher::assemble(adapters, assembly.dependencies.clone(), Executors::default())
    }

    #[test]
    fn a_task_type_has_the_policy_it_was_registered_with() {
        let slow = TaskPolicy::new(RetryPause::fixed(Duration::from_secs(9)), NonZeroU16::new(2).unwrap());
        let roots = move |_: &Setup| {
            Ok(Module::new("test")
                .provide(Arc::new(Mailbox::default()))
                .task(RecordInWallet, slow))
        };
        let assembly = Cqrsx::with_settings(Settings::default()).module(roots).assemble().unwrap();
        let policies = assembly.policies;
        assert_eq!(policies.policy_for(&TaskFormat::of::<RecordTicket>()), slow);
        let defaults = Cqrsx::with_settings(Settings::default()).module(wallets).assemble().unwrap();
        assert_eq!(
            defaults.policies.policy_for(&TaskFormat::of::<RecordTicket>()),
            TaskPolicy::new(RetryPause::fixed(Duration::from_secs(1)), NonZeroU16::new(3).unwrap())
        );
        assert_eq!(
            defaults.policies.policy_for(&TaskFormat::of::<MailTicket>()),
            TaskPolicy::new(
                RetryPause::backoff(Duration::from_secs(1), Duration::from_secs(8)),
                NonZeroU16::new(6).unwrap()
            )
        );
        let kept = |_: &Setup| {
            Ok(Module::new("test")
                .provide(Arc::new(Mailbox::default()))
                .task(SendMail, TaskPolicy::default()))
        };
        let kept = Cqrsx::with_settings(Settings::default()).module(kept).assemble().unwrap();
        assert_eq!(
            kept.policies.policy_for(&TaskFormat::of::<MailTicket>()),
            TaskPolicy::default()
        );
    }

    #[test]
    fn an_assembly_hands_out_what_the_modules_registered() {
        let observers = |_: &Setup| -> Result<Module, SetupError> {
            Ok(Module::new("feed")
                .observe_commands(Arc::new(Log::default()))
                .observe_projections(|_| Arc::new(Silent)))
        };
        let builder = Cqrsx::with_settings(Settings::default())
            .module(shows)
            .module(wallets)
            .module(observers);
        let mut assembly = builder.provide(Arc::new(String::from("extra"))).assemble().unwrap();
        let aggregates: Vec<_> = assembly.aggregates.iter().map(|entry| entry.name).collect();
        assert_eq!(aggregates, ["show", "wallet"]);
        let views: Vec<_> = assembly.views.iter().map(|entry| entry.name).collect();
        assert_eq!(views, ["halls", "tickets"]);
        assert_eq!(assembly.settings.snapshot_every().get(), 10);
        assert_eq!(assembly.policies.max_attempts(&TaskFormat::of::<MailTicket>()).get(), 6);
        assert_eq!(*assembly.dependencies.shared::<String>().unwrap(), "extra");
        assert!(assembly.dependencies.shared::<u8>().is_none());
        assert!(assembly.command_observer.is_some() && assembly.projection_observer.is_some());
        let dispatcher = dispatcher_of(&mut assembly).unwrap();
        assert_eq!(
            dispatcher.formats(),
            [TaskFormat::of::<RecordTicket>(), TaskFormat::of::<MailTicket>()]
        );
        let mut bare = Cqrsx::with_settings(Settings::default()).module(shows).assemble().unwrap();
        assert!(bare.command_observer.is_none() && bare.projection_observer.is_none());
        assert!(dispatcher_of(&mut bare).is_err(), "no task type");
    }

    #[tokio::test]
    async fn task_handlers_are_the_modules_with_their_dependencies() {
        let mailbox = Arc::new(Mailbox::default());
        let mut assembly = Cqrsx::with_settings(Settings::default())
            .module(shows)
            .module(wallets)
            .provide(mailbox.clone())
            .assemble()
            .unwrap();
        let dispatcher = dispatcher_of(&mut assembly).unwrap();
        assert_eq!(
            dispatcher.formats(),
            [TaskFormat::of::<RecordTicket>(), TaskFormat::of::<MailTicket>()]
        );
        let attempt = cqrsx_core::task::attempt::TaskAttempt::try_first(
            &MailTicket {
                to: "fox".into(),
                seat: "A1".into(),
            },
            json!({}),
        )
        .unwrap();
        assert_eq!(
            dispatcher.dispatch(Arc::new(attempt), Duration::ZERO).await,
            Ok(TaskResult::Done)
        );
        assert_eq!(mailbox.sent(), ["fox:A1"], "the builder's mailbox, not the module's");
        let refused = Cqrsx::with_settings(Settings::default())
            .module(shows)
            .module(shows)
            .assemble()
            .err()
            .unwrap();
        assert!(matches!(refused, BuildError::AggregateTwice("show")));
    }
}
