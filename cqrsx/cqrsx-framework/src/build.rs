//! How a framework is built: its settings are read, its modules set up, their registrations merged and checked into an
//! `Assembly`, its stores opened, and the components installed from the assembly over the stores.
mod assembly;
pub(crate) mod formats;
pub(crate) mod install;

use self::assembly::Assembly;
#[cfg(feature = "projections-mongodb")]
use crate::mongodb::{MongoDb, MongoDbOpenError};
#[cfg(all(feature = "event-store-postgres", feature = "test-utils"))]
use crate::postgres::PostgresPools;
#[cfg(feature = "event-store-postgres")]
use crate::postgres::{Postgres, PostgresOpenError};
use crate::{
    Cqrsx,
    module::Module,
    process::FailureCause,
    settings::{ApplicationDefaults, Settings, SettingsError},
    setup::{Lookup, Setup, SetupError},
    stores::{EventStoreKind, ProjectionStoreKind, StoreChoice},
};
use cqrsx_core::{
    diagnostics::safe_type,
    journal::{PersistenceError, repository::StoredFormat},
    task::{
        format::TaskFormat,
        policy::{Policies, PolicyError},
    },
    worker::{
        dependencies::Dependencies,
        dispatcher::TaskDispatcherError,
        queue::{StoredTaskFormat, TaskProcessingError},
    },
};
use std::{
    collections::{BTreeMap, HashSet, btree_map::Entry},
    fmt,
    sync::Arc,
};
use thiserror::Error;
use uuid::Uuid;

/// Why a framework could not be built: its settings, the first refusal of its modules, or a store it could not open.
#[derive(Debug, Error)]
pub enum BuildError {
    #[error("{0}")]
    Settings(#[from] SettingsError),
    #[error("{0}")]
    Setup(#[from] SetupError),
    #[error("the aggregate type `{0}` is registered twice: one executor per aggregate type")]
    AggregateTwice(&'static str),
    #[error("the view `{0}` is registered twice: one projection per name")]
    ViewTwice(&'static str),
    /// A view type registered for two aggregate types: a query names the view type only, so it could read one of them.
    #[error("the view type `{0}` is registered twice: one view type, one aggregate type")]
    ViewTypeTwice(&'static str),
    #[error("the module `{0}` registers a second observer of the commands or of the processors")]
    ObserverTwice(&'static str),
    /// One key of the framework's description ([`Cqrsx::description`]) with two values: from the framework's settings, a module
    /// (`Setup::describe`, `Setup::env`) or two modules. The same value twice is one entry.
    #[error("the key `{key}` is described twice, as `{first}` and as `{second}`")]
    DescribedTwice { key: String, first: String, second: String },
    #[error("task policies: {0}")]
    Policy(#[from] PolicyError),
    #[error("task handlers: {0}")]
    Tasks(#[from] TaskDispatcherError),
    /// Views in PostgreSQL or MongoDB hold positions of a durable journal in their checkpoints.
    #[error("the views in {0} need the journal in PostgreSQL")]
    ViewsWithoutJournal(&'static str),
    /// No `Builder::event_store(..)`: a framework has no default journal.
    #[error("the framework has no journal: give the builder `event_store(..)`")]
    NoJournal,
    /// Modules registered views and there is no `Builder::projections(..)`: a framework has no default store for them.
    #[error("the views have no store: give the builder `projections(..)`")]
    ViewsWithoutStore,
    /// The journal of an aggregate type the modules name holds formats the events of the type do not list: this build
    /// does not read them (a rollback to a build without a version or an event type, a removed or renamed event type).
    #[error(
        "the journal of `{aggregate_type}` holds formats this build does not read: {}",
        formats_text(formats)
    )]
    UnreadableFormats {
        aggregate_type: &'static str,
        /// In the order of the event type by bytes and then the version.
        formats: Vec<StoredFormat>,
    },
    /// The queue holds tasks that may still run of a version this build has no handler for, of a task type it handles
    /// (a handler removed while its tasks wait, a rollback to a build without the version).
    #[error(
        "the queue holds tasks of formats this build has no handler for: {}",
        task_formats_text(formats)
    )]
    TasksWithoutHandler {
        /// In the order of the task type by bytes, the version and the state.
        formats: Vec<StoredTaskFormat>,
    },
    /// The formats of the tasks in the queue could not be read.
    #[error("the formats of the tasks in the queue could not be read: {source}")]
    StoredTaskFormats {
        #[source]
        source: TaskProcessingError,
    },
    /// The stored formats of the journal of an aggregate type could not be read.
    #[error("the stored formats of the journal of `{aggregate_type}` could not be read: {source}")]
    StoredFormats {
        aggregate_type: &'static str,
        #[source]
        source: PersistenceError,
    },
    /// PostgreSQL did not open: its URL, a pool, the schema.
    #[cfg(feature = "event-store-postgres")]
    #[error(transparent)]
    Postgres(#[from] PostgresOpenError),
    /// MongoDB did not open: its URI or its client.
    #[cfg(feature = "projections-mongodb")]
    #[error(transparent)]
    MongoDb(#[from] MongoDbOpenError),
}

impl BuildError {
    /// What kind of failure it is. The configuration: a setting, a module's variable, a URL or URI that does not parse,
    /// the store choice, a database that refuses the credentials or does not exist, a table missing, lacking a column or
    /// not granted. A defect: a type, a view, an observer or a task type registered twice, one key described with two
    /// values (the code reads one key in two ways, which no value of a variable mends for good), a journal that holds a
    /// format the code does not read, a queue that holds a task of a version of its own task types the code has no
    /// handler for (a new start of the same build does not mend them). The rest is a failure of the moment: a database
    /// not reachable, a module's resource it could not make, the stored formats of the journal or the formats of the
    /// tasks that could not be read.
    pub fn cause(&self) -> FailureCause {
        match self {
            Self::Settings(_)
            | Self::Setup(SetupError::Variable { .. })
            | Self::ViewsWithoutJournal(_)
            | Self::NoJournal
            | Self::ViewsWithoutStore => FailureCause::Configuration,
            Self::AggregateTwice(_)
            | Self::ViewTwice(_)
            | Self::ViewTypeTwice(_)
            | Self::ObserverTwice(_)
            | Self::DescribedTwice { .. }
            | Self::Policy(_)
            | Self::Tasks(_)
            | Self::UnreadableFormats { .. }
            | Self::TasksWithoutHandler { .. } => FailureCause::Defect,
            Self::Setup(SetupError::Failed(_)) | Self::StoredFormats { .. } | Self::StoredTaskFormats { .. } => {
                FailureCause::Runtime
            }
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(error) => error.cause(),
            #[cfg(feature = "projections-mongodb")]
            Self::MongoDb(error) => error.cause(),
        }
    }
}

/// The formats of the tasks of an error, each once with the states of its tasks: `record_ticket v2 (pending, failed),
/// record_ticket v3 (processing)`; a name from the queue is untrusted text, printed through `safe_type`.
pub(crate) fn task_formats_text(formats: &[StoredTaskFormat]) -> String {
    let mut groups: Vec<(&TaskFormat, Vec<String>)> = Vec::new();
    for stored in formats {
        match groups.last_mut() {
            Some((format, states)) if **format == stored.format => states.push(stored.status.to_string()),
            _ => groups.push((&stored.format, vec![stored.status.to_string()])),
        }
    }
    let texts: Vec<String> = groups
        .iter()
        .map(|(format, states)| {
            format!(
                "{} v{} ({})",
                safe_type(format.task_type()),
                format.task_version(),
                states.join(", ")
            )
        })
        .collect();
    texts.join(", ")
}

/// The formats of an error as `seat_booked v3, seat_moved v1`; a name from the journal is untrusted text, printed through
/// `safe_type`.
fn formats_text(formats: &[StoredFormat]) -> String {
    let formats: Vec<String> = formats
        .iter()
        .map(|format| format!("{} v{}", safe_type(&format.event_type), format.event_version))
        .collect();
    formats.join(", ")
}

type ModuleRoot = Box<dyn FnOnce(&Setup) -> Result<Module, SetupError>>;

/// Where the event store of a framework lives (its journal, snapshots, outbox and task queue): `Builder::event_store`
/// takes one of these, `Postgres` (feature `event-store-postgres`) or `InMemory` (feature `test-utils`). There is no default.
pub trait EventStore: sealed::SealedEventStore {}

/// Where the views of a framework live: `Builder::projections` takes one of these, `Postgres` (feature
/// `projections-postgres`), `MongoDb` (feature `projections-mongodb`) or `InMemory` (feature `test-utils`). There is no
/// default.
pub trait ProjectionStore: sealed::SealedProjectionStore {}

mod sealed {
    use crate::stores::{EventStoreKind, ProjectionStoreKind};

    pub trait SealedEventStore {
        const KIND: EventStoreKind;
    }

    pub trait SealedProjectionStore {
        const KIND: ProjectionStoreKind;
    }
}

#[cfg(feature = "test-utils")]
impl sealed::SealedEventStore for crate::memory::InMemory {
    const KIND: EventStoreKind = EventStoreKind::Memory;
}

#[cfg(feature = "test-utils")]
impl EventStore for crate::memory::InMemory {}

#[cfg(feature = "test-utils")]
impl sealed::SealedProjectionStore for crate::memory::InMemory {
    const KIND: ProjectionStoreKind = ProjectionStoreKind::Memory;
}

#[cfg(feature = "test-utils")]
impl ProjectionStore for crate::memory::InMemory {}

#[cfg(feature = "event-store-postgres")]
impl sealed::SealedEventStore for Postgres {
    const KIND: EventStoreKind = EventStoreKind::Postgres;
}

#[cfg(feature = "event-store-postgres")]
impl EventStore for Postgres {}

#[cfg(feature = "projections-postgres")]
impl sealed::SealedProjectionStore for Postgres {
    const KIND: ProjectionStoreKind = ProjectionStoreKind::Postgres;
}

#[cfg(feature = "projections-postgres")]
impl ProjectionStore for Postgres {}

#[cfg(feature = "projections-mongodb")]
impl sealed::SealedProjectionStore for MongoDb {
    const KIND: ProjectionStoreKind = ProjectionStoreKind::MongoDb;
}

#[cfg(feature = "projections-mongodb")]
impl ProjectionStore for MongoDb {}

/// What a framework is built from: its settings (given, or read from the variables when it is built, with the
/// application's defaults), the roots of its modules and the variables they read, its stores, and the dependencies
/// the builder provides instead of theirs (a test replaces a module's by type).
#[must_use = "a framework is made by `build`"]
pub struct Builder {
    settings: Option<Settings>,
    prefix: String,
    lookup: Lookup,
    defaults: ApplicationDefaults,
    store_choice: StoreChoice,
    modules: Vec<ModuleRoot>,
    dependencies: Dependencies,
}

// By hand: the settings hold the database URLs with their passwords, the stores hold pools and clients, the variables
// and the module roots are closures; none of them is printed.
impl fmt::Debug for Builder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("prefix", &self.prefix)
            .field("defaults", &self.defaults)
            .field("projections", &self.store_choice.projections)
            .field("modules", &self.modules.len())
            .field("dependencies", &self.dependencies)
            .finish_non_exhaustive()
    }
}

impl Builder {
    pub(crate) fn new(settings: Option<Settings>, prefix: String, lookup: Lookup) -> Self {
        Self {
            settings,
            prefix,
            lookup,
            defaults: ApplicationDefaults::LIBRARY,
            store_choice: StoreChoice::default(),
            modules: Vec::new(),
            dependencies: Dependencies::default(),
        }
    }

    /// The application's values where a variable is absent, and its name (`Cqrsx::from_env`, `Cqrsx::from_lookup`).
    pub fn defaults(mut self, defaults: ApplicationDefaults) -> Self {
        self.defaults = defaults;
        self
    }

    /// The journal, the snapshots, the outbox and the task queue. With `Postgres` they are in PostgreSQL: three
    /// pools as the settings plan them, opened when the framework is built (one connection each: an unreachable database
    /// fails the build), and the stored formats of the journal asked for (a format the modules' events do not list fails
    /// the build, [`BuildError::UnreadableFormats`]). With `InMemory` (a test) they are in memory, and empty. A framework has no
    /// default: without this call the build is refused ([`BuildError::NoJournal`]).
    pub fn event_store<S: EventStore>(mut self, _: S) -> Self {
        self.store_choice.event_store = Some(S::KIND);
        self
    }

    /// The views and their checkpoints in PostgreSQL (the main pool), MongoDB (the database of the settings) or, in a
    /// test, `InMemory`; the journal of PostgreSQL and MongoDB views must be in PostgreSQL.
    /// A framework has no default: modules with views and no call are refused ([`BuildError::ViewsWithoutStore`]).
    pub fn projections<S: ProjectionStore>(mut self, _: S) -> Self {
        self.store_choice.projections = Some(S::KIND);
        self
    }

    /// The pools of the framework over PostgreSQL as a test opened them (e.g. pools that connect lazily, over a database
    /// nobody listens on): the framework opens none, and the plan of the settings (sizes, the statement timeout, the
    /// ping) does not apply to them. It asks them for nothing: neither the schema nor the stored formats of the journal.
    /// Feature `test-utils`.
    #[cfg(all(feature = "event-store-postgres", feature = "test-utils"))]
    pub fn postgres_pools(mut self, pools: PostgresPools) -> Self {
        self.store_choice.pools = Some(pools);
        self
    }

    /// The client of the views in MongoDB as a test made it: the framework makes none, and the plan of the settings (the
    /// pool, the timeouts, the application's name) does not apply to it. Feature `test-utils`.
    #[cfg(all(feature = "projections-mongodb", feature = "test-utils"))]
    pub fn mongodb_client(mut self, client: ::mongodb::Client) -> Self {
        self.store_choice.client = Some(client);
        self
    }

    /// The module its `root` makes when the framework is built.
    pub fn module(mut self, root: impl FnOnce(&Setup) -> Result<Module, SetupError> + 'static) -> Self {
        self.modules.push(Box::new(root));
        self
    }

    /// `dependency` instead of what a module provides of its type `T`.
    pub fn provide<T: ?Sized + Send + Sync + 'static>(mut self, dependency: Arc<T>) -> Self {
        self.dependencies = self.dependencies.provide(dependency);
        self
    }

    /// The framework: its settings, its modules set up and checked, its stores opened (or taken from the application) and,
    /// for the stores it opened, asked for the stored formats of the journal of every aggregate type the modules name
    /// ([`BuildError::UnreadableFormats`]), its components assembled over them; or the first refusal.
    pub async fn build(self) -> Result<Cqrsx, BuildError> {
        self.assemble()?.open().await
    }

    /// The settings, then what the modules registered, merged and checked as `build` checks them (an aggregate type and
    /// a view name once, a task type once, with its policy, one observer of each kind), before the stores are opened.
    fn assemble(self) -> Result<Assembly, BuildError> {
        let settings = match self.settings {
            Some(settings) => settings,
            None => Settings::from_lookup(&self.prefix, &*self.lookup, &self.defaults)?,
        };
        if let Some(store) = self.store_choice.projections.and_then(ProjectionStoreKind::durable_name)
            && !self.store_choice.event_store.is_some_and(EventStoreKind::is_durable)
        {
            return Err(BuildError::ViewsWithoutJournal(store));
        }
        let setup = Setup::from_parts(self.prefix, self.lookup, settings);
        let modules = self
            .modules
            .into_iter()
            .map(|root| root(&setup))
            .collect::<Result<Vec<_>, _>>()?;
        let settings = setup.settings().clone();
        let described = merge_described(settings.entries().into_iter().chain(setup.described()))?;
        let (mut dependencies, mut command_observer, mut projection_observer) = (Dependencies::default(), None, None);
        let mut endpoints = Vec::new();
        // Merged here, before any store is opened: axum panics on two modules routing one path.
        #[cfg(feature = "axum")]
        let mut routes = ::axum::Router::new();
        let mut policies = Policies::builder();
        let (mut registered, mut named, mut view_types) = (HashSet::new(), HashSet::new(), HashSet::new());
        let (mut aggregates, mut views, mut adapters) = (Vec::new(), Vec::new(), Vec::new());
        for module in modules {
            for entry in module.aggregates {
                registered
                    .insert(entry.id)
                    .then_some(())
                    .ok_or(BuildError::AggregateTwice(entry.name))?;
                aggregates.push(entry);
            }
            for entry in module.views {
                named
                    .insert(entry.name)
                    .then_some(())
                    .ok_or(BuildError::ViewTwice(entry.name))?;
                view_types
                    .insert(entry.id)
                    .then_some(())
                    .ok_or(BuildError::ViewTypeTwice(entry.type_name))?;
                views.push(entry);
            }
            for task in module.tasks {
                adapters.push(task.adapter);
                policies = (task.register)(policies, task.policy);
            }
            dependencies = dependencies.merged(&module.dependencies);
            let twice = BuildError::ObserverTwice(module.name);
            for observer in module.command_observers {
                if command_observer.replace(observer).is_some() {
                    return Err(twice);
                }
            }
            for observers in module.projection_observers {
                if projection_observer.replace(observers).is_some() {
                    return Err(twice);
                }
            }
            endpoints.extend(module.endpoints);
            #[cfg(feature = "axum")]
            for module_routes in module.routes {
                routes = routes.merge(module_routes);
            }
        }
        Ok(Assembly {
            owner: settings.node_name().map_or_else(|| Uuid::new_v4().to_string(), str::to_owned),
            settings,
            policies: policies.build()?,
            dependencies: dependencies.merged(&self.dependencies),
            command_observer,
            projection_observer,
            described,
            endpoints,
            #[cfg(feature = "axum")]
            routes,
            aggregates,
            views,
            adapters,
            store_choice: self.store_choice,
        })
    }
}

/// The framework's description by key from `entries` in the order described: a key given again with its value is one
/// entry, with another value it is refused, naming the value given first and the other one.
fn merge_described(entries: impl IntoIterator<Item = (String, String)>) -> Result<BTreeMap<String, String>, BuildError> {
    let mut described = BTreeMap::new();
    for (key, value) in entries {
        match described.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(value);
            }
            Entry::Occupied(entry) if *entry.get() == value => {}
            Entry::Occupied(entry) => {
                let (key, first) = entry.remove_entry();
                return Err(BuildError::DescribedTwice {
                    key,
                    first,
                    second: value,
                });
            }
        }
    }
    Ok(described)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{memory::InMemory, module::ObservedProcessor, test_support::*};
    use cqrsx_core::{
        projection::processor::observer::ProjectionObserver,
        task::{format::TaskFormat, policy::TaskPolicy},
        view::View,
        worker::dependencies::DependencyId,
    };

    fn refusal(builder: Builder) -> BuildError {
        ready(builder.build()).err().unwrap()
    }

    fn module(root: impl FnOnce(Module) -> Module + 'static) -> impl FnOnce(&Setup) -> Result<Module, SetupError> {
        move |_| Ok(root(Module::new("test")))
    }

    #[test]
    fn a_second_registration_of_an_aggregate_type_is_refused() {
        let twice = refusal(memory_builder().module(shows).module(wallets).module(shows));
        assert!(matches!(twice, BuildError::AggregateTwice("show")), "{twice:?}");
        assert_eq!(
            twice.to_string(),
            "the aggregate type `show` is registered twice: one executor per aggregate type"
        );
        let in_one_module = module(|module| module.aggregate::<Show>(()).aggregate::<Show>(()));
        assert!(matches!(
            Cqrsx::with_settings(Settings::default())
                .module(in_one_module)
                .assemble()
                .err(),
            Some(BuildError::AggregateTwice("show"))
        ));
    }

    /// One view type that is the view of two aggregate types under two names.
    #[derive(Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Totals;

    impl View<Show> for Totals {
        const NAME: &'static str = "show_totals";

        fn apply(&mut self, _: &cqrsx_core::domain::event::EventEnvelope<Show>) {}
    }

    impl View<Wallet> for Totals {
        const NAME: &'static str = "wallet_totals";

        fn apply(&mut self, _: &cqrsx_core::domain::event::EventEnvelope<Wallet>) {}
    }

    #[test]
    fn a_view_type_registered_for_two_aggregate_types_is_refused() {
        let twice = module(|module| module.view::<Totals, Show>().view::<Totals, Wallet>());
        let refused = refusal(memory_builder().module(twice));
        assert!(
            matches!(refused, BuildError::ViewTypeTwice(name) if name.ends_with("Totals")),
            "{refused:?}"
        );
        assert_eq!(refused.cause(), FailureCause::Defect);
        assert!(
            refused
                .to_string()
                .ends_with("is registered twice: one view type, one aggregate type"),
            "{refused}"
        );
    }

    #[test]
    fn a_view_name_registered_twice_is_refused() {
        let twice = module(|module| module.view::<Hall, Show>().view::<Hall, Show>());
        let refused = refusal(memory_builder().module(twice));
        assert!(matches!(refused, BuildError::ViewTwice("halls")), "{refused:?}");
        assert_eq!(
            refused.to_string(),
            "the view `halls` is registered twice: one projection per name"
        );
    }

    #[test]
    fn a_task_type_registered_twice_is_refused() {
        let policy = TaskPolicy::default();
        let in_one_module = module(move |module| module.task(RecordInWallet, policy).task(RecordInWallet, policy));
        let in_two_modules = |_: &Setup| Ok(Module::new("again").task(RecordInWallet, TaskPolicy::default()));
        let refused = [
            refusal(memory_builder().module(in_one_module)),
            refusal(memory_builder().module(wallets).module(in_two_modules)),
        ];
        assert!(
            refused.iter().all(|refused| matches!(refused, BuildError::Policy(_))),
            "{refused:?}"
        );
        let expected = PolicyError::TaskTwice(TaskFormat::of::<RecordTicket>());
        assert_eq!(
            refused.map(|refused| refused.to_string()),
            [format!("task policies: {expected}"), format!("task policies: {expected}")]
        );
        assert_eq!(expected.to_string(), "the task type `record_ticket v1` is registered twice");
    }

    #[test]
    fn a_handler_without_its_dependency_is_refused() {
        let missing = module(|module| module.task(SendMail, TaskPolicy::default()));
        let refused = refusal(memory_builder().module(missing));
        assert!(matches!(refused, BuildError::Tasks(_)), "{refused:?}");
        assert_eq!(
            refused.to_string().replacen("task handlers: ", "", 1),
            TaskDispatcherError::MissingDependency {
                format: TaskFormat::of::<MailTicket>(),
                dependency: DependencyId::of::<Mailbox>().name()
            }
            .to_string()
        );
    }

    /// What `refused` says of a key described twice: the key, the value given first and the other one.
    fn described_twice(refused: &BuildError) -> Option<(&str, &str, &str)> {
        match refused {
            BuildError::DescribedTwice { key, first, second } => Some((key, first, second)),
            _ => None,
        }
    }

    #[test]
    fn a_key_described_with_two_values_fails_the_build() {
        let lookup = || Cqrsx::from_lookup("SHOP", |_| None);
        let snapshots = |setup: &Setup| -> Result<Module, SetupError> {
            setup.describe("SHOP_SNAPSHOT_EVERY", "11");
            Ok(Module::new("snapshots"))
        };
        let refused = refusal(lookup().module(snapshots));
        assert_eq!(
            described_twice(&refused),
            Some(("SHOP_SNAPSHOT_EVERY", "10", "11")),
            "a module against the framework's settings"
        );
        assert_eq!(
            refused.to_string(),
            "the key `SHOP_SNAPSHOT_EVERY` is described twice, as `10` and as `11`"
        );
        let three = |setup: &Setup| setup.env("RETRIES", 3).map(|_| Module::new("three"));
        let four = |setup: &Setup| setup.env("RETRIES", 4).map(|_| Module::new("four"));
        assert_eq!(
            described_twice(&refusal(lookup().module(three).module(four))),
            Some(("SHOP_RETRIES", "3", "4")),
            "two modules reading one variable with two defaults"
        );
        let again = |setup: &Setup| -> Result<Module, SetupError> {
            setup.describe("shop.timeout", "1 s");
            setup.describe("shop.timeout", "2 s");
            Ok(Module::new("again"))
        };
        assert_eq!(
            described_twice(&refusal(lookup().module(again))),
            Some(("shop.timeout", "1 s", "2 s")),
            "one module twice"
        );
    }

    #[test]
    fn a_key_described_again_with_its_value_is_one_entry() {
        let reader = |setup: &Setup| -> Result<Module, SetupError> {
            setup.env("LIMIT", 4)?;
            setup.describe("SHOP_SNAPSHOT_EVERY", "10");
            Ok(Module::new("reader"))
        };
        let other = |setup: &Setup| setup.env("LIMIT", 4).map(|_| Module::new("other"));
        let builder = Cqrsx::from_lookup("SHOP", |name| (name == "SHOP_LIMIT").then(|| "5".to_owned()))
            .event_store(InMemory)
            .projections(InMemory);
        let cqrsx = ready(builder.module(reader).module(other).build()).unwrap();
        let described = cqrsx.description();
        assert_eq!(
            (described.get("SHOP_LIMIT"), described.get("SHOP_SNAPSHOT_EVERY")),
            (Some(&"5".to_owned()), Some(&"10".to_owned())),
            "two modules sharing a variable, a module repeating the framework's value"
        );
    }

    #[test]
    fn a_module_whose_setup_fails_fails_the_build() {
        let limit = |setup: &Setup| setup.env::<u32>("LIMIT", 1).map(|_| Module::new("limited"));
        let builder = Cqrsx::from_lookup("APP", |name| (name == "APP_LIMIT").then(|| "x".to_owned()));
        let refused = refusal(builder.module(limit));
        assert_eq!(
            refused.to_string(),
            r#"APP_LIMIT: cannot parse "x": invalid digit found in string"#
        );
        assert!(matches!(refused, BuildError::Setup(SetupError::Variable { .. })));
    }

    #[test]
    fn one_observer_of_each_kind_per_framework() {
        let commands = || module(|module| module.observe_commands(Arc::new(Log::default())));
        let refused = refusal(memory_builder().module(commands()).module(commands()));
        assert!(matches!(refused, BuildError::ObserverTwice("test")), "{refused:?}");
        let projections = module(|module| {
            let observer = |_: ObservedProcessor<'_>| -> Arc<dyn ProjectionObserver> { Arc::new(Silent) };
            module.observe_projections(observer).observe_projections(observer)
        });
        assert_eq!(
            refusal(memory_builder().module(projections)).to_string(),
            "the module `test` registers a second observer of the commands or of the processors"
        );
    }

    #[tokio::test]
    async fn the_last_provide_wins_so_a_test_replaces_a_modules_dependency() {
        let (cqrsx, mailbox) = framework().await;
        assert!(Arc::ptr_eq(&cqrsx.dependency::<Mailbox>().unwrap(), &mailbox));
        assert_eq!(
            cqrsx.dependency::<String>().unwrap_err().to_string(),
            "the dependency `alloc::string::String` is not provided"
        );
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        cqrsx.run_tasks().await.unwrap();
        assert_eq!(mailbox.sent(), ["fox:A1"], "the letter went to the mailbox of the test");
    }

    #[test]
    fn a_builder_a_setup_and_a_module_print_what_they_name_but_never_a_url() {
        let secret = |_: &str| Some("postgres://shop:s3cret@db/shop".to_owned());
        let builder = Cqrsx::from_lookup("SHOP", secret)
            .event_store(InMemory)
            .projections(InMemory)
            .module(shows)
            .module(wallets);
        assert_eq!(
            format!("{builder:?}"),
            format!(
                "Builder {{ prefix: \"SHOP\", defaults: {:?}, projections: Some(Memory), modules: 2, dependencies: Dependencies {{ count: 0 }}, .. }}",
                ApplicationDefaults::LIBRARY
            )
        );
        let setup = Setup::new("SHOP", secret, Settings::default());
        setup.describe("shop.url", "postgres://shop:s3cret@db/shop");
        assert_eq!(format!("{setup:?}"), r#"Setup { prefix: "SHOP", .. }"#);
        assert_eq!(
            format!("{:?}", wallets(&setup).unwrap()),
            r#"Module { name: "wallets", aggregates: ["wallet"], views: ["tickets"], tasks: 2, dependencies: Dependencies { count: 1 }, endpoints: 0, .. }"#
        );
        let entry = Module::new("mail").task(SendMail, TaskPolicy::default());
        assert_eq!(
            format!("{entry:?}"),
            r#"Module { name: "mail", aggregates: [], views: [], tasks: 1, dependencies: Dependencies { count: 0 }, endpoints: 0, .. }"#
        );
    }

    #[tokio::test]
    async fn the_endpoints_of_the_modules_come_out_by_their_type_in_the_order_of_registration() {
        #[derive(Debug, PartialEq)]
        struct Routes(&'static str);
        #[derive(Debug, PartialEq)]
        struct Topics(&'static str);
        let cqrsx = memory_event_store()
            .module(module(|module| module.endpoints(Routes("a")).endpoints(Topics("x"))))
            .module(module(|module| module.endpoints(Routes("b"))))
            .module(module(|module| module.endpoints(Topics("y")).endpoints(Routes("c"))))
            .build()
            .await
            .unwrap();
        assert_eq!(
            cqrsx.endpoints::<Routes>().collect::<Vec<_>>(),
            [&Routes("a"), &Routes("b"), &Routes("c")]
        );
        assert_eq!(cqrsx.endpoints::<Topics>().collect::<Vec<_>>(), [&Topics("x"), &Topics("y")]);
        assert_eq!(cqrsx.endpoints::<String>().count(), 0, "nobody registered a String");
        assert_eq!(
            format!("{:?}", Module::new("m").endpoints(Routes("a"))),
            r#"Module { name: "m", aggregates: [], views: [], tasks: 0, dependencies: Dependencies { count: 0 }, endpoints: 1, .. }"#
        );
    }

    /// A builder with the journal in memory and nothing else chosen.
    fn memory_event_store() -> Builder {
        Cqrsx::with_settings(Settings::default()).event_store(InMemory)
    }

    #[test]
    fn a_framework_has_no_default_journal() {
        let none = refusal(Cqrsx::with_settings(Settings::default()).module(shows));
        assert!(matches!(none, BuildError::NoJournal), "{none:?}");
        assert_eq!(
            none.to_string(),
            "the framework has no journal: give the builder `event_store(..)`"
        );
        // Views in memory are no journal, and a framework without modules still needs one.
        let views_only = refusal(Cqrsx::with_settings(Settings::default()).projections(InMemory).module(shows));
        assert!(matches!(views_only, BuildError::NoJournal), "{views_only:?}");
        let empty = refusal(Cqrsx::with_settings(Settings::default()));
        assert!(matches!(empty, BuildError::NoJournal), "{empty:?}");
        // Its own refusals come first: the modules are checked before the stores.
        let twice = refusal(Cqrsx::with_settings(Settings::default()).module(shows).module(shows));
        assert!(matches!(twice, BuildError::AggregateTwice("show")), "{twice:?}");
    }

    #[test]
    fn views_have_no_default_store() {
        let none = refusal(memory_event_store().module(shows));
        assert!(matches!(none, BuildError::ViewsWithoutStore), "{none:?}");
        assert_eq!(
            none.to_string(),
            "the views have no store: give the builder `projections(..)`"
        );
        let chosen = ready(memory_event_store().projections(InMemory).module(shows).build());
        assert!(chosen.is_ok());
        // A framework without views needs no store for them.
        let commands_only = |_: &Setup| Ok(Module::new("commands").aggregate::<Show>(()));
        let built = ready(memory_event_store().module(commands_only).build());
        assert!(built.is_ok(), "{:?}", built.err());
    }

    #[test]
    fn views_outside_memory_need_the_journal_in_postgres() {
        #[cfg(feature = "projections-postgres")]
        assert_eq!(
            refusal(memory_event_store().projections(crate::postgres::Postgres).module(shows)).to_string(),
            "the views in PostgreSQL need the journal in PostgreSQL"
        );
        #[cfg(feature = "projections-mongodb")]
        assert!(matches!(
            refusal(memory_event_store().projections(crate::mongodb::MongoDb).module(shows)),
            BuildError::ViewsWithoutJournal("MongoDB")
        ));
        let settings = refusal(Cqrsx::from_lookup("APP", |name| {
            (name == "APP_SNAPSHOT_EVERY").then(|| "x".to_owned())
        }));
        assert!(matches!(settings, BuildError::Settings(_)), "{settings:?}");
    }
}
