//! The settings of a framework: what it builds its components with. The library's defaults are the `DEFAULT_*` constants
//! (and the defaults of the components' own settings); [`Settings::from_lookup`] reads every setting from a variable
//! under the application's prefix (`TICKETING_SNAPSHOT_EVERY` for the prefix `TICKETING`), the task runtime's from its own
//! `OUTBOX_*` variables, and takes the [`ApplicationDefaults`] where a variable is absent.
#[cfg(feature = "projections-mongodb")]
use crate::mongodb::MongoDbSettings;
#[cfg(feature = "event-store-postgres")]
use crate::postgres::PostgresSettings;
use crate::stores::StoreSettings;
use cqrsx_core::{
    command::{locks::LockLimits, retry::AggregateConflictRetryPolicy},
    projection::processor::config::ProcessorConfig,
    worker::{
        queue::storage_config::TaskStorageConfig,
        runtime::config::{TaskRuntimeConfig, TaskRuntimeConfigError},
    },
};
use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    num::{NonZeroU64, NonZeroUsize},
    time::Duration,
};
use thiserror::Error;

mod read;
pub(crate) mod variables;

use read::{below_handler_timeout, command_lock_limits, failed_task_window, lag_cap, projection_config};
pub use variables::duration_text;
use variables::{VariableReader, variable};

/// `url` with the password of its user info replaced by `***`, for a log line or a description: the one way the
/// framework prints a connection URL. The authority is what follows `://` up to the first `/`, `?` or `#`; its last `@`
/// ends the user info, whose first `:` starts the password. A string without a scheme, a user info or a password is
/// returned unchanged: an unparsable string is not this function's failure.
pub fn redacted(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let Some((user_info, host)) = authority.rsplit_once('@') else {
        return url.to_owned();
    };
    let Some((user, _password)) = user_info.split_once(':') else {
        return url.to_owned();
    };
    format!("{scheme}://{user}:***@{host}{tail}")
}

/// A snapshot of an aggregate every ten events.
pub const DEFAULT_SNAPSHOT_EVERY: NonZeroUsize = NonZeroUsize::new(10).unwrap();
/// Events counted at most for how far a view is behind its journal: the cap of `count_after` on PostgreSQL.
pub const DEFAULT_PROJECTION_LAG_CAP: NonZeroU64 = NonZeroU64::new(100_000).unwrap();
/// How long a failed task counts as one that may still run, when the build asks the queue for the formats it holds:
/// three days. A task its handler refused (`handler_failure`) never counts.
pub const DEFAULT_FAILED_TASK_WINDOW: Duration = Duration::from_secs(3 * 24 * 60 * 60);
/// The longest window of the failed tasks a variable may set: ten years.
pub const MAX_FAILED_TASK_WINDOW: Duration = Duration::from_secs(3650 * 24 * 60 * 60);
/// The name the framework gives its connections (PostgreSQL's `application_name`, MongoDB's `appName`) and its log lines.
pub const DEFAULT_APPLICATION_NAME: &str = "cqrsx";
/// Where [`Builder::serve`](crate::build::Builder::serve) listens.
pub const DEFAULT_HTTP_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080));

const SNAPSHOT_EVERY: &str = "SNAPSHOT_EVERY";
const COMMAND_LOCK_MAX_WAIT_MS: &str = "COMMAND_LOCK_MAX_WAIT_MS";
const COMMAND_LOCK_MAX_WAITERS: &str = "COMMAND_LOCK_MAX_WAITERS";
const PROJECTION_POLL_MS: &str = "PROJECTION_POLL_MS";
const PROJECTION_PAGE: &str = "PROJECTION_PAGE";
const PROJECTION_LEASE_MS: &str = "PROJECTION_LEASE_MS";
const PROJECTION_RETRY_BASE_MS: &str = "PROJECTION_RETRY_BASE_MS";
const PROJECTION_RETRY_MAX_MS: &str = "PROJECTION_RETRY_MAX_MS";
const PROJECTION_WRITE_CONCURRENCY: &str = "PROJECTION_WRITE_CONCURRENCY";
const PROJECTION_KEY_BUFFER: &str = "PROJECTION_KEY_BUFFER";
const PROJECTION_MAX_BATCH: &str = "PROJECTION_MAX_BATCH";
const PROJECTION_REBUILD_KEYS: &str = "PROJECTION_REBUILD_KEYS";
const PROJECTION_WAKE_DELAY_MS: &str = "PROJECTION_WAKE_DELAY_MS";
const PROJECTION_LAG_CAP: &str = "PROJECTION_LAG_CAP";
const FAILED_TASK_WINDOW_MS: &str = "FAILED_TASK_WINDOW_MS";
const NODE_NAME: &str = "NODE_NAME";
const HTTP_ADDR: &str = "HTTP_ADDR";
/// The task runtime's own variables, read without the prefix and untrimmed (`TaskRuntimeConfig::from_lookup`).
pub(crate) const OUTBOX: [&str; 9] = [
    "OUTBOX_WORKER_CONCURRENCY",
    "OUTBOX_BUFFER_CAPACITY",
    "OUTBOX_BUFFER_REFILL_PERCENT",
    "OUTBOX_POLL_MS",
    "OUTBOX_HANDLER_TIMEOUT_MS",
    "OUTBOX_LEASE_MS",
    "OUTBOX_STORAGE_TIMEOUT_MS",
    "OUTBOX_WORKER_RESTART_LIMIT",
    "OUTBOX_WORKER_RESTART_WINDOW_MS",
];

/// The variables the framework reads, by their names after the prefix (`OUTBOX_*` as they are): those of the components
/// this build of the library has.
pub(crate) fn variables() -> Vec<&'static str> {
    let mut names = vec![
        SNAPSHOT_EVERY,
        COMMAND_LOCK_MAX_WAIT_MS,
        COMMAND_LOCK_MAX_WAITERS,
        PROJECTION_POLL_MS,
        PROJECTION_PAGE,
        PROJECTION_LEASE_MS,
        PROJECTION_RETRY_BASE_MS,
        PROJECTION_RETRY_MAX_MS,
        PROJECTION_WRITE_CONCURRENCY,
        PROJECTION_KEY_BUFFER,
        PROJECTION_MAX_BATCH,
        PROJECTION_REBUILD_KEYS,
        PROJECTION_WAKE_DELAY_MS,
        PROJECTION_LAG_CAP,
        FAILED_TASK_WINDOW_MS,
        NODE_NAME,
    ];
    names.extend(StoreSettings::variables());
    names.push(HTTP_ADDR);
    names.extend(OUTBOX);
    names
}

/// The application's values of the framework's settings, used only where a variable is absent, and the application's
/// name, which no variable sets. A value is written as in its variable (`("PROJECTION_WAKE_DELAY_MS", "10")`,
/// `("OUTBOX_LEASE_MS", "30000")`), under the variable's name after the prefix (`OUTBOX_*` as they are), and read like
/// it; a name the framework reads no variable of is refused when the settings are read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ApplicationDefaults {
    application_name: &'static str,
    variables: &'static [(&'static str, &'static str)],
}

impl ApplicationDefaults {
    /// The library's own: no value of the application, the name `cqrsx`.
    pub const LIBRARY: ApplicationDefaults = ApplicationDefaults::new(DEFAULT_APPLICATION_NAME, &[]);

    pub const fn new(application_name: &'static str, variables: &'static [(&'static str, &'static str)]) -> Self {
        Self {
            application_name,
            variables,
        }
    }

    pub fn application_name(&self) -> &'static str {
        self.application_name
    }

    /// The application's value of the variable `name` (after the prefix).
    fn get(&self, name: &str) -> Option<&'static str> {
        self.variables
            .iter()
            .find(|(known, _)| *known == name)
            .map(|(_, value)| *value)
    }
}

impl Default for ApplicationDefaults {
    fn default() -> Self {
        Self::LIBRARY
    }
}

/// A setting that cannot be read or is out of its bounds: the variable it was read from (under the prefix) and why,
/// or a task runtime the library refuses.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum SettingsError {
    #[error("{name}: {message}")]
    Variable { name: String, message: String },
    #[error("task runtime configuration: {0}")]
    TaskRuntime(#[from] TaskRuntimeConfigError),
}

/// What a framework builds its components with; [`Default`] is the library's. A module reads them
/// (`Setup::framework`), e.g. the handler's timeout for a request of its own.
///
/// - Every executor: a snapshot every [`snapshot_every`](Self::snapshot_every) events, the conflict retry, the lock
///   limits.
/// - Every projection processor: the [`processor`](Self::processor) configuration, this node as the owner of its
///   checkpoint; the operations over the views count a lag up to [`lag_cap`](Self::lag_cap).
/// - The task runtime: [`task_runtime`](Self::task_runtime).
/// - The stores: `postgres` (pools), `mongodb` (the client and the database of the views); the process: `http_addr`
///   (`postgres` and `mongodb` exist with the feature that enables them: `event-store-postgres`, `projections-mongodb`);
///   the name of the connections.
#[derive(Clone, Debug)]
#[must_use]
pub struct Settings {
    prefix: String,
    application_name: String,
    snapshot_every: NonZeroUsize,
    conflict_retry: AggregateConflictRetryPolicy,
    lock_limits: LockLimits,
    processor: ProcessorConfig,
    node_name: Option<String>,
    lag_cap: NonZeroU64,
    failed_task_window: Duration,
    task_runtime: TaskRuntimeConfig,
    stores: StoreSettings,
    http_addr: SocketAddr,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            prefix: String::new(),
            application_name: DEFAULT_APPLICATION_NAME.to_owned(),
            snapshot_every: DEFAULT_SNAPSHOT_EVERY,
            conflict_retry: AggregateConflictRetryPolicy::default(),
            lock_limits: LockLimits::default(),
            processor: ProcessorConfig::default(),
            node_name: None,
            lag_cap: DEFAULT_PROJECTION_LAG_CAP,
            failed_task_window: DEFAULT_FAILED_TASK_WINDOW,
            task_runtime: TaskRuntimeConfig::default(),
            stores: StoreSettings::default(),
            http_addr: DEFAULT_HTTP_ADDR,
        }
    }
}

impl Settings {
    /// The library's settings with these: a snapshot every `snapshot_every` events, the lock limits of
    /// every executor, the configuration of every processor and the task runtime. A command waits for its lock less
    /// than a handler may run, since a chain step waits for it inside its handler.
    pub fn try_new(
        snapshot_every: NonZeroUsize,
        lock_limits: LockLimits,
        processor: ProcessorConfig,
        task_runtime: TaskRuntimeConfig,
    ) -> Result<Self, SettingsError> {
        below_handler_timeout(
            &VariableReader::without_variables(),
            lock_limits,
            task_runtime.worker_pool().handler_timeout(),
        )?;
        Ok(Self {
            snapshot_every,
            lock_limits,
            processor,
            task_runtime,
            ..Self::default()
        })
    }

    /// Every setting from `lookup` under `prefix` (`{prefix}_{name}`, the name alone without a prefix), with the
    /// `defaults` of the application where a variable is absent and the library's where neither is. A variable of the
    /// prefix is trimmed and counts as absent when blank; the task runtime's `OUTBOX_*` go to the library as they are.
    /// A value that does not parse or is out of its bounds names its variable.
    pub fn from_lookup(
        prefix: &str,
        lookup: impl Fn(&str) -> Option<String>,
        defaults: &ApplicationDefaults,
    ) -> Result<Self, SettingsError> {
        let read = VariableReader::over(prefix, &lookup, defaults);
        let known = variables();
        if let Some((name, _)) = defaults.variables.iter().find(|(name, _)| !known.contains(name)) {
            return Err(read.invalid_named("defaults", &format!("{name} is no variable of the framework")));
        }
        let task_runtime = TaskRuntimeConfig::from_lookup(|name| lookup(name).or_else(|| defaults.get(name).map(str::to_owned)))?;
        let snapshot_every: usize = read.value(SNAPSHOT_EVERY, DEFAULT_SNAPSHOT_EVERY.get())?;
        let snapshot_every = NonZeroUsize::new(snapshot_every).ok_or_else(|| read.invalid(SNAPSHOT_EVERY, "must be positive"))?;
        let lock_limits = command_lock_limits(&read, task_runtime.worker_pool().handler_timeout())?;
        let processor = projection_config(&read)?;
        let lag_cap = lag_cap(&read)?;
        let failed_task_window = failed_task_window(&read)?;
        let stores = StoreSettings::read(&read)?;
        Ok(Self {
            prefix: prefix.to_owned(),
            application_name: defaults.application_name().to_owned(),
            snapshot_every,
            conflict_retry: AggregateConflictRetryPolicy::default(),
            lock_limits,
            processor,
            node_name: read.text(NODE_NAME),
            lag_cap,
            failed_task_window,
            task_runtime,
            stores,
            http_addr: read.value(HTTP_ADDR, DEFAULT_HTTP_ADDR)?,
        })
    }

    /// The same settings, every conflict retried by `policy`.
    pub fn with_conflict_retry(mut self, policy: AggregateConflictRetryPolicy) -> Self {
        self.conflict_retry = policy;
        self
    }

    /// The same settings on the node `name`: the owner of the checkpoints of its processors.
    pub fn with_node_name(mut self, name: impl Into<String>) -> Self {
        self.node_name = Some(name.into());
        self
    }

    /// The same settings with the name `name` for the connections to the stores and the log lines.
    pub fn with_application_name(mut self, name: impl Into<String>) -> Self {
        self.application_name = name.into();
        self
    }

    /// The same settings with the operations over the views counting a lag up to `cap` events.
    pub fn with_lag_cap(mut self, cap: NonZeroU64) -> Self {
        self.lag_cap = cap;
        self
    }

    /// The same settings with `Builder::serve` listening on `addr`.
    pub fn with_http_addr(mut self, addr: SocketAddr) -> Self {
        self.http_addr = addr;
        self
    }

    /// The same settings with the pools of a framework over PostgreSQL as `postgres` plans them.
    #[cfg(feature = "event-store-postgres")]
    pub fn with_postgres(mut self, postgres: PostgresSettings) -> Self {
        self.stores.postgres = postgres;
        self
    }

    /// The same settings with the client of MongoDB and the database of the views as `mongodb` plans them.
    #[cfg(feature = "projections-mongodb")]
    pub fn with_mongodb(mut self, mongodb: MongoDbSettings) -> Self {
        self.stores.mongodb = mongodb;
        self
    }

    /// The prefix of the variables the settings were read from (empty for settings set by hand).
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn application_name(&self) -> &str {
        &self.application_name
    }

    /// Every executor: a snapshot of an aggregate every this many events.
    pub fn snapshot_every(&self) -> NonZeroUsize {
        self.snapshot_every
    }

    /// The build asks the queue for the formats of the tasks that may still run: the pending ones, those in work and the
    /// failed ones that failed within this long by a cause other than the handler's refusal.
    pub fn failed_task_window(&self) -> Duration {
        self.failed_task_window
    }

    pub fn conflict_retry(&self) -> AggregateConflictRetryPolicy {
        self.conflict_retry
    }

    pub fn lock_limits(&self) -> LockLimits {
        self.lock_limits
    }

    /// Every projection processor.
    pub fn processor(&self) -> ProcessorConfig {
        self.processor
    }

    /// The owner this node writes on the checkpoints of its processors; `None`: a fresh one per framework.
    pub fn node_name(&self) -> Option<&str> {
        self.node_name.as_deref()
    }

    /// Events counted at most for how far a view is behind its journal.
    pub fn lag_cap(&self) -> NonZeroU64 {
        self.lag_cap
    }

    /// The task runtime: its workers, its buffer, its poll, every attempt's handler timeout and lease, the storage
    /// budget.
    pub fn task_runtime(&self) -> &TaskRuntimeConfig {
        &self.task_runtime
    }

    /// How long a task's handler may run.
    pub fn handler_timeout(&self) -> Duration {
        self.task_runtime.worker_pool().handler_timeout()
    }

    /// The lease of a claimed task.
    pub fn task_lease(&self) -> Duration {
        self.task_runtime.worker_pool().lease()
    }

    pub fn task_storage(&self) -> &TaskStorageConfig {
        self.task_runtime.storage()
    }

    /// The pools of a framework over PostgreSQL.
    #[cfg(feature = "event-store-postgres")]
    pub fn postgres(&self) -> &PostgresSettings {
        &self.stores.postgres
    }

    /// The client of a framework with its views in MongoDB, and their database.
    #[cfg(feature = "projections-mongodb")]
    pub fn mongodb(&self) -> &MongoDbSettings {
        &self.stores.mongodb
    }

    /// Where `Builder::serve` listens.
    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    /// The name of the variable of a setting: `{prefix}_{name}`, or the name alone without a prefix.
    pub(crate) fn variable(&self, name: &str) -> String {
        variable(&self.prefix, name)
    }

    /// Every setting by key: a setting read from a variable under the variable's name with
    /// the value the framework uses, read back from the object built from it (`LockLimits`, `ProcessorConfig`,
    /// `TaskRuntimeConfig`); what has no variable of its own (derived values, the plan of the connections) under a
    /// dotted name in lower case. Durations as [`duration_text`] writes them.
    pub fn description(&self) -> BTreeMap<String, String> {
        self.entries().into_iter().collect()
    }

    /// What [`description`](Self::description) holds, in the order described: a key appears once, which the framework's build
    /// checks with what its modules describe.
    pub(crate) fn entries(&self) -> Vec<(String, String)> {
        let name = |name: &str| self.variable(name);
        let (locks, projection) = (&self.lock_limits, &self.processor);
        let delivery = projection.delivery_limits();
        let worker = self.task_runtime.worker_pool();
        // The runtime is checked at its construction, so its budget is always a duration.
        let lease_budget = worker
            .required_lease(self.task_runtime.storage().storage_timeout())
            .map_or_else(|error| error.to_string(), duration_text);
        // The stores' entries are appended only with their features.
        let mut entries = vec![
            (name(SNAPSHOT_EVERY), self.snapshot_every.to_string()),
            (name(COMMAND_LOCK_MAX_WAIT_MS), duration_text(locks.max_wait())),
            (name(COMMAND_LOCK_MAX_WAITERS), locks.max_waiters().to_string()),
            (name(PROJECTION_POLL_MS), duration_text(projection.poll_interval())),
            (name(PROJECTION_PAGE), projection.page_size().to_string()),
            (name(PROJECTION_LEASE_MS), duration_text(projection.lease())),
            (name(PROJECTION_RETRY_BASE_MS), duration_text(projection.retry_base())),
            (name(PROJECTION_RETRY_MAX_MS), duration_text(projection.retry_max())),
            (name(PROJECTION_WRITE_CONCURRENCY), projection.write_concurrency().to_string()),
            (name(PROJECTION_KEY_BUFFER), delivery.capacity().to_string()),
            (name(PROJECTION_MAX_BATCH), delivery.max_batch().to_string()),
            (name(PROJECTION_REBUILD_KEYS), projection.rebuild_keys().to_string()),
            (name(PROJECTION_WAKE_DELAY_MS), duration_text(projection.wake_delay())),
            (
                "projection.pages_in_flight".to_owned(),
                projection.pages_in_flight().to_string(),
            ),
            (name(PROJECTION_LAG_CAP), self.lag_cap.to_string()),
            (name(FAILED_TASK_WINDOW_MS), duration_text(self.failed_task_window)),
            (name(NODE_NAME), self.node_name.clone().unwrap_or_else(|| "none".to_owned())),
            ("OUTBOX_WORKER_CONCURRENCY".to_owned(), worker.concurrency().to_string()),
            ("OUTBOX_BUFFER_CAPACITY".to_owned(), worker.buffer_capacity().to_string()),
            (
                "OUTBOX_BUFFER_REFILL_PERCENT".to_owned(),
                format!("{} %", worker.buffer_refill_percent()),
            ),
            ("OUTBOX_POLL_MS".to_owned(), duration_text(worker.poll_interval())),
            (
                "OUTBOX_HANDLER_TIMEOUT_MS".to_owned(),
                duration_text(worker.handler_timeout()),
            ),
            ("OUTBOX_LEASE_MS".to_owned(), duration_text(worker.lease())),
            (
                "OUTBOX_STORAGE_TIMEOUT_MS".to_owned(),
                duration_text(self.task_runtime.storage().storage_timeout()),
            ),
            (
                "OUTBOX_WORKER_RESTART_LIMIT".to_owned(),
                worker.worker_restart_limit().to_string(),
            ),
            (
                "OUTBOX_WORKER_RESTART_WINDOW_MS".to_owned(),
                duration_text(worker.worker_restart_window()),
            ),
            ("outbox.lease_budget".to_owned(), lease_budget),
        ];
        entries.extend(self.stores.entries(&name, &self.application_name));
        entries.push((name(HTTP_ADDR), self.http_addr.to_string()));
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::command::locks::{DEFAULT_LOCK_MAX_WAIT, DEFAULT_LOCK_MAX_WAITERS};
    #[cfg(feature = "event-store-postgres")]
    use std::collections::HashMap;
    use std::collections::HashSet;

    #[test]
    fn a_password_in_a_url_is_replaced_and_nothing_else_is() {
        for (url, expected) in [
            (
                "postgresql://cqrsx:s3cret@localhost:5433/cqrsx",
                "postgresql://cqrsx:***@localhost:5433/cqrsx",
            ),
            ("postgresql://cqrsx@host/db", "postgresql://cqrsx@host/db"),
            ("mongodb://localhost:27017", "mongodb://localhost:27017"),
            ("postgresql://u:p@ss@host/db", "postgresql://u:***@host/db"),
            (
                "mongodb+srv://u:pw@cluster.example.net/?retryWrites=true",
                "mongodb+srv://u:***@cluster.example.net/?retryWrites=true",
            ),
            ("postgresql://host/db?user=a@b", "postgresql://host/db?user=a@b"),
            ("just text", "just text"),
        ] {
            assert_eq!(redacted(url), expected, "{url}");
        }
    }

    /// The defaults of an application that sets a small task runtime and a wake delay of its own where its variables
    /// are absent: what the tests of the settings are written with.
    pub(super) const DEMO: ApplicationDefaults = ApplicationDefaults::new(
        "ticketing-example",
        &[
            ("OUTBOX_WORKER_CONCURRENCY", "2"),
            ("OUTBOX_BUFFER_CAPACITY", "2"),
            ("OUTBOX_POLL_MS", "300"),
            ("OUTBOX_HANDLER_TIMEOUT_MS", "5000"),
            ("OUTBOX_LEASE_MS", "30000"),
            ("OUTBOX_STORAGE_TIMEOUT_MS", "3000"),
            ("PROJECTION_WAKE_DELAY_MS", "10"),
        ],
    );

    // The variables by their names under the application's prefix.
    #[cfg(feature = "event-store-postgres")]
    const STATEMENT_TIMEOUT: &str = "TICKETING_DATABASE_STATEMENT_TIMEOUT_MS";
    #[cfg(feature = "event-store-postgres")]
    const PROJECTION_WAKE_DELAY_MS: &str = "TICKETING_PROJECTION_WAKE_DELAY_MS";

    /// The settings of the variables `pairs` (full names) under the prefix `TICKETING`, the application's defaults elsewhere.
    #[cfg(feature = "event-store-postgres")]
    fn from_pairs(pairs: &[(&str, &str)]) -> Result<Settings, SettingsError> {
        let pairs: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Settings::from_lookup("TICKETING", |name| pairs.get(name).cloned(), &DEMO)
    }

    #[test]
    fn the_default_settings_are_the_library_constants() {
        let defaults = Settings::default();
        assert_eq!(
            (
                defaults.snapshot_every().get(),
                defaults.conflict_retry(),
                defaults.lock_limits()
            ),
            (
                10,
                AggregateConflictRetryPolicy::default(),
                LockLimits::try_new(DEFAULT_LOCK_MAX_WAIT, DEFAULT_LOCK_MAX_WAITERS.get()).unwrap()
            )
        );
        assert_eq!(
            (
                defaults.processor(),
                defaults.node_name(),
                defaults.handler_timeout(),
                defaults.task_lease()
            ),
            (
                ProcessorConfig::default(),
                None,
                Duration::from_secs(15),
                Duration::from_secs(60)
            )
        );
        assert_eq!(defaults.task_storage().storage_timeout(), Duration::from_secs(6));
    }

    #[test]
    fn the_task_defaults_are_the_task_runtimes() {
        let runtime = TaskRuntimeConfig::default();
        let defaults = Settings::default();
        assert_eq!(
            (
                defaults.handler_timeout(),
                defaults.task_lease(),
                defaults.task_storage().storage_timeout()
            ),
            (
                runtime.worker_pool().handler_timeout(),
                runtime.worker_pool().lease(),
                runtime.storage().storage_timeout()
            )
        );
    }

    #[cfg(feature = "event-store-postgres")]
    #[test]
    fn the_description_names_every_setting_once_in_its_unit() {
        let config = from_pairs(&[
            (STATEMENT_TIMEOUT, "0"),
            (PROJECTION_WAKE_DELAY_MS, "0"),
            ("OUTBOX_LEASE_MS", "45000"),
        ])
        .unwrap();
        let described = config.description();
        let value = |key: &str| described.get(key).map(String::as_str);
        assert_eq!(value(STATEMENT_TIMEOUT), Some("unlimited"));
        assert_eq!(value(PROJECTION_WAKE_DELAY_MS), Some("0 s"));
        assert_eq!(value("OUTBOX_LEASE_MS"), Some("45 s"));
        assert_eq!(value("OUTBOX_BUFFER_REFILL_PERCENT"), Some("25 %"));
        assert_eq!(value("projection.pages_in_flight"), Some("63"));
    }

    /// The window of the failed tasks: three days by default, a variable of the prefix, or the application's value where
    /// the variable is absent; the description names it.
    #[test]
    fn the_window_of_the_failed_tasks_is_three_days_unless_a_variable_or_the_application_sets_it() {
        const APPLICATION: ApplicationDefaults = ApplicationDefaults::new("shop", &[("FAILED_TASK_WINDOW_MS", "1000")]);
        let settings = |defaults: &ApplicationDefaults, pairs: &[(&str, &str)]| {
            let pairs: std::collections::HashMap<String, String> =
                pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            Settings::from_lookup("SHOP", |name| pairs.get(name).cloned(), defaults).unwrap()
        };
        assert_eq!(Settings::default().failed_task_window(), DEFAULT_FAILED_TASK_WINDOW);
        assert_eq!(DEFAULT_FAILED_TASK_WINDOW, Duration::from_secs(3 * 86_400));
        assert_eq!(MAX_FAILED_TASK_WINDOW, Duration::from_secs(3650 * 86_400));
        assert_eq!(
            settings(&ApplicationDefaults::LIBRARY, &[]).failed_task_window(),
            DEFAULT_FAILED_TASK_WINDOW
        );
        assert_eq!(
            settings(&APPLICATION, &[]).failed_task_window(),
            Duration::from_secs(1),
            "the application's value"
        );
        let own = settings(&APPLICATION, &[("SHOP_FAILED_TASK_WINDOW_MS", "60000")]);
        assert_eq!(own.failed_task_window(), Duration::from_secs(60), "the variable wins");
        let described = own.description();
        assert_eq!(
            described.get("SHOP_FAILED_TASK_WINDOW_MS").map(String::as_str),
            Some(duration_text(Duration::from_secs(60)).as_str())
        );
        let off = settings(&APPLICATION, &[("SHOP_FAILED_TASK_WINDOW_MS", "0")]);
        assert_eq!(
            off.failed_task_window(),
            Duration::ZERO,
            "no window: the failed tasks are not looked at"
        );
    }

    /// A key described twice would fail every build: the framework's settings describe each key once.
    #[test]
    fn the_framework_describes_every_key_once() {
        let entries = Settings::default().entries();
        let keys: HashSet<&str> = entries.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(keys.len(), entries.len(), "{entries:?}");
        assert_eq!(Settings::default().description().len(), entries.len());
    }

    #[test]
    fn a_checked_try_new_names_the_value_it_refuses() {
        let (limits, processor, runtime) = (
            LockLimits::default(),
            ProcessorConfig::default(),
            TaskRuntimeConfig::default(),
        );
        let long_wait = LockLimits::try_new(Duration::from_secs(15), 1).unwrap();
        assert_eq!(
            Settings::try_new(NonZeroUsize::new(10).unwrap(), long_wait, processor, runtime.clone())
                .unwrap_err()
                .to_string(),
            "COMMAND_LOCK_MAX_WAIT_MS: must be below OUTBOX_HANDLER_TIMEOUT_MS"
        );
        let settings = Settings::try_new(NonZeroUsize::new(3).unwrap(), limits, processor, runtime)
            .unwrap()
            .with_node_name("node-b");
        assert_eq!(
            (settings.snapshot_every().get(), settings.node_name(), settings.lag_cap()),
            (3, Some("node-b"), DEFAULT_PROJECTION_LAG_CAP)
        );
        #[cfg(feature = "event-store-postgres")]
        assert_eq!(settings.postgres(), &PostgresSettings::default());
        #[cfg(feature = "projections-mongodb")]
        assert_eq!(settings.mongodb(), &MongoDbSettings::default());
        assert_eq!(settings.http_addr(), DEFAULT_HTTP_ADDR);
    }

    #[test]
    fn the_setters_change_one_setting_each_and_the_description_shows_it() {
        let addr: SocketAddr = "0.0.0.0:9090".parse().unwrap();
        let settings = Settings::default()
            .with_http_addr(addr)
            .with_application_name("shop-by-hand")
            .with_lag_cap(NonZeroU64::new(7).unwrap());
        assert_eq!(
            (settings.http_addr(), settings.application_name(), settings.lag_cap().get()),
            (addr, "shop-by-hand", 7)
        );
        let described = settings.description();
        let value = |key: &str| described.get(key).map(String::as_str);
        assert_eq!(value("HTTP_ADDR"), Some("0.0.0.0:9090"));
        assert_eq!(value("PROJECTION_LAG_CAP"), Some("7"));
        assert_eq!(settings.snapshot_every(), DEFAULT_SNAPSHOT_EVERY, "the rest is the library's");
        #[cfg(feature = "event-store-postgres")]
        {
            let postgres = PostgresSettings::try_new(
                "postgresql://u:pw@db/shop",
                std::num::NonZeroU32::new(3).unwrap(),
                crate::postgres::pool::StatementTimeout::Unlimited,
                std::num::NonZeroU32::new(1).unwrap(),
                std::num::NonZeroU32::new(2).unwrap(),
            )
            .unwrap();
            let settings = settings.with_postgres(postgres.clone());
            assert_eq!(settings.postgres(), &postgres);
            assert_eq!(
                settings.description().get("DATABASE_URL").map(String::as_str),
                Some("postgresql://u:***@db/shop")
            );
        }
        #[cfg(feature = "projections-mongodb")]
        {
            let mongodb = MongoDbSettings::new("mongodb://host:1", std::num::NonZeroU32::new(4).unwrap(), "views");
            let settings = Settings::default().with_mongodb(mongodb.clone());
            assert_eq!(settings.mongodb(), &mongodb);
            assert_eq!(
                settings.description().get("MONGODB_DATABASE").map(String::as_str),
                Some("views")
            );
        }
    }
}
