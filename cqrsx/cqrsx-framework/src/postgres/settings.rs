//! The settings of the pools of a framework over PostgreSQL and the plan they make: the variables they are read from, their
//! bounds, and the pools as they are opened.

use super::{
    HISTORY_POOL, MAIN_POOL, PROJECTION_POOL,
    pool::{ConnectionPingPolicy, DEFAULT_IDLE_PING_AFTER, StatementTimeout, connect_pool_with},
};
use crate::settings::{SettingsError, duration_text, redacted, variables::VariableReader};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use std::{collections::BTreeMap, fmt, num::NonZeroU32, time::Duration};

/// The database the framework connects to.
pub const DEFAULT_DATABASE_URL: &str = "postgresql://cqrsx:cqrsx@localhost:5433/cqrsx";
/// Connections of the main pool and of a pool `connect_pool` opens: SQLx's own default.
pub const DEFAULT_DATABASE_MAIN_POOL_SIZE: NonZeroU32 = NonZeroU32::new(10).unwrap();
/// Connections of the history pool: whole-history reads are rare.
pub const DEFAULT_DATABASE_HISTORY_POOL_SIZE: NonZeroU32 = NonZeroU32::new(1).unwrap();
/// Connections of the projection pool: the processors' pages and rebuilds.
pub const DEFAULT_DATABASE_PROJECTION_POOL_SIZE: NonZeroU32 = NonZeroU32::new(4).unwrap();
/// How long the history pool keeps an idle connection: it keeps none at least, it is for rare reads.
pub const HISTORY_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) const DATABASE_URL: &str = "DATABASE_URL";
const DATABASE_MAIN_POOL_SIZE: &str = "DATABASE_MAIN_POOL_SIZE";
const DATABASE_STATEMENT_TIMEOUT_MS: &str = "DATABASE_STATEMENT_TIMEOUT_MS";
const DATABASE_HISTORY_POOL_SIZE: &str = "DATABASE_HISTORY_POOL_SIZE";
const DATABASE_PROJECTION_POOL_SIZE: &str = "DATABASE_PROJECTION_POOL_SIZE";

/// The variables of the pools, by their names after the prefix.
pub(crate) const VARIABLES: [&str; 5] = [
    DATABASE_URL,
    DATABASE_MAIN_POOL_SIZE,
    DATABASE_STATEMENT_TIMEOUT_MS,
    DATABASE_HISTORY_POOL_SIZE,
    DATABASE_PROJECTION_POOL_SIZE,
];

/// The pools of a framework over PostgreSQL, all over one database: the main pool (commands, the task queue, the
/// checkpoints and the views in PostgreSQL, the count of a lag) under a statement timeout; the projection pool (the
/// processors' reads of the journal) under the same timeout but apart from the commands' connections; the history pool
/// (verify, the size of the journal, the history of one aggregate: feature `operation-utils`) without one.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresSettings {
    url: String,
    main_pool_size: NonZeroU32,
    statement_timeout: StatementTimeout,
    history_pool_size: NonZeroU32,
    projection_pool_size: NonZeroU32,
}

// By hand: the URL holds a password, which a log line must not carry.
impl fmt::Debug for PostgresSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresSettings")
            .field("url", &redacted(&self.url))
            .field("main_pool_size", &self.main_pool_size)
            .field("statement_timeout", &self.statement_timeout)
            .field("history_pool_size", &self.history_pool_size)
            .field("projection_pool_size", &self.projection_pool_size)
            .finish()
    }
}

impl Default for PostgresSettings {
    fn default() -> Self {
        Self {
            url: DEFAULT_DATABASE_URL.to_owned(),
            main_pool_size: DEFAULT_DATABASE_MAIN_POOL_SIZE,
            statement_timeout: StatementTimeout::Default,
            history_pool_size: DEFAULT_DATABASE_HISTORY_POOL_SIZE,
            projection_pool_size: DEFAULT_DATABASE_PROJECTION_POOL_SIZE,
        }
    }
}

impl PostgresSettings {
    /// The pools of the database `url`; a custom statement timeout is 1 ms to `i32::MAX` ms.
    pub fn try_new(
        url: impl Into<String>,
        main_pool_size: NonZeroU32,
        statement_timeout: StatementTimeout,
        history_pool_size: NonZeroU32,
        projection_pool_size: NonZeroU32,
    ) -> Result<Self, SettingsError> {
        if let StatementTimeout::Custom(timeout) = statement_timeout
            && !(1..=i32::MAX as u128).contains(&timeout.as_millis())
        {
            return Err(VariableReader::without_variables().invalid(DATABASE_STATEMENT_TIMEOUT_MS, OUT_OF_RANGE));
        }
        Ok(Self {
            url: url.into(),
            main_pool_size,
            statement_timeout,
            history_pool_size,
            projection_pool_size,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// Connections of the main pool.
    pub fn main_pool_size(&self) -> NonZeroU32 {
        self.main_pool_size
    }

    /// The cap of every statement of the main and the projection pool.
    pub fn statement_timeout(&self) -> StatementTimeout {
        self.statement_timeout
    }

    pub fn history_pool_size(&self) -> NonZeroU32 {
        self.history_pool_size
    }

    pub fn projection_pool_size(&self) -> NonZeroU32 {
        self.projection_pool_size
    }

    /// The pools as they are opened, under the connections' name `application_name`: the sizes and the timeout of
    /// these settings, a ping only after 100 ms idle, and a history pool without a cap that keeps no idle connection
    /// longer than 30 s.
    pub fn pool_plan(&self, application_name: &str) -> PoolPlan {
        let ping = ConnectionPingPolicy::Idle(DEFAULT_IDLE_PING_AFTER);
        let capped = |max_connections| PoolSpec {
            max_connections,
            min_connections: None,
            idle_timeout: None,
            ping,
            statement_timeout: self.statement_timeout,
        };
        PoolPlan {
            application_name: application_name.to_owned(),
            main: capped(self.main_pool_size),
            projection: capped(self.projection_pool_size),
            history: PoolSpec {
                max_connections: self.history_pool_size,
                min_connections: Some(0),
                idle_timeout: Some(HISTORY_IDLE_TIMEOUT),
                ping,
                statement_timeout: StatementTimeout::Unlimited,
            },
        }
    }

    pub(crate) fn read(read: &VariableReader) -> Result<Self, SettingsError> {
        let main_pool_size = read.value(DATABASE_MAIN_POOL_SIZE, DEFAULT_DATABASE_MAIN_POOL_SIZE)?;
        let history_pool_size = read.value(DATABASE_HISTORY_POOL_SIZE, DEFAULT_DATABASE_HISTORY_POOL_SIZE)?;
        let projection_pool_size = read.value(DATABASE_PROJECTION_POOL_SIZE, DEFAULT_DATABASE_PROJECTION_POOL_SIZE)?;
        let statement_timeout = checked_timeout(read, read.text(DATABASE_STATEMENT_TIMEOUT_MS))?;
        Ok(Self {
            url: read.text(DATABASE_URL).unwrap_or_else(|| DEFAULT_DATABASE_URL.to_owned()),
            main_pool_size,
            statement_timeout,
            history_pool_size,
            projection_pool_size,
        })
    }

    /// The variables of these settings and the plan of the pools, in the order described.
    pub(crate) fn entries(&self, name: &dyn Fn(&str) -> String, application_name: &str) -> Vec<(String, String)> {
        let mut entries = vec![
            (name(DATABASE_URL), redacted(&self.url)),
            (name(DATABASE_MAIN_POOL_SIZE), self.main_pool_size.to_string()),
            (name(DATABASE_STATEMENT_TIMEOUT_MS), self.statement_timeout.to_string()),
            (name(DATABASE_HISTORY_POOL_SIZE), self.history_pool_size.to_string()),
            (name(DATABASE_PROJECTION_POOL_SIZE), self.projection_pool_size.to_string()),
        ];
        entries.extend(self.pool_plan(application_name).entries());
        entries
    }
}

const OUT_OF_RANGE: &str = "must be 0 (no cap) or 1..=2147483647 milliseconds";

/// Unset = `StatementTimeout::Default`, `0` = `Unlimited`, any other number of milliseconds = `Custom`.
fn checked_timeout(read: &VariableReader, value: Option<String>) -> Result<StatementTimeout, SettingsError> {
    match value.map(|value| value.parse::<u32>()) {
        None => Ok(StatementTimeout::Default),
        Some(Ok(0)) => Ok(StatementTimeout::Unlimited),
        Some(Ok(millis)) if millis <= i32::MAX as u32 => Ok(StatementTimeout::Custom(Duration::from_millis(millis.into()))),
        Some(_) => Err(read.invalid(DATABASE_STATEMENT_TIMEOUT_MS, OUT_OF_RANGE)),
    }
}

/// How the framework connects one PostgreSQL pool: what it sets; everything else is SQLx's default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolSpec {
    pub max_connections: NonZeroU32,
    /// `None` keeps SQLx's minimum (none).
    pub min_connections: Option<u32>,
    /// `None` keeps SQLx's idle timeout (10 minutes).
    pub idle_timeout: Option<Duration>,
    pub ping: ConnectionPingPolicy,
    pub statement_timeout: StatementTimeout,
}

impl PoolSpec {
    /// SQLx's pool options with what this plan sets on top of its defaults.
    pub fn options(&self) -> PgPoolOptions {
        let mut options = PgPoolOptions::new().max_connections(self.max_connections.get());
        if let Some(min_connections) = self.min_connections {
            options = options.min_connections(min_connections);
        }
        if let Some(idle_timeout) = self.idle_timeout {
            options = options.idle_timeout(idle_timeout);
        }
        options
    }

    /// Opens the pool: one connection at once, so an unreachable database fails here.
    pub(crate) async fn connect(&self, connection: PgConnectOptions) -> Result<PgPool, sqlx::Error> {
        connect_pool_with(connection, self.options(), self.ping, self.statement_timeout).await
    }

    /// The pool as it is opened: SQLx's options read back, the ping policy and the statement timeout.
    fn entries(&self, name: &str) -> Vec<(String, String)> {
        let options = self.options();
        let optional = |duration: Option<Duration>| duration.map_or_else(|| "none".to_owned(), duration_text);
        let ping = match self.ping {
            ConnectionPingPolicy::Default => "always".to_owned(),
            ConnectionPingPolicy::Idle(after) => format!("idle {}", duration_text(after)),
        };
        [
            ("acquire_timeout", duration_text(options.get_acquire_timeout())),
            ("idle_timeout", optional(options.get_idle_timeout())),
            ("max_connections", options.get_max_connections().to_string()),
            ("max_lifetime", optional(options.get_max_lifetime())),
            ("min_connections", options.get_min_connections().to_string()),
            ("ping", ping),
            ("statement_timeout", self.statement_timeout.to_string()),
        ]
        .into_iter()
        .map(|(field, value)| (format!("postgres.{name}.{field}"), value))
        .collect()
    }
}

/// The three pools of a framework over PostgreSQL, over the same address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolPlan {
    /// PostgreSQL's `application_name` of every connection.
    pub application_name: String,
    /// Commands, the task queue, the checkpoints: short static statements, each under the statement timeout.
    pub main: PoolSpec,
    /// The projection processors' reads of the journal, under the main pool's statement timeout but apart from the
    /// commands' connections.
    pub projection: PoolSpec,
    /// Whole-history reads: no statement timeout, and no connection kept while none of them runs.
    pub history: PoolSpec,
}

impl PoolPlan {
    /// Every pool as `postgres.<pool>.<field>` and the application name, by key.
    pub fn description(&self) -> BTreeMap<String, String> {
        self.entries().into_iter().collect()
    }

    /// What [`description`](Self::description) holds, in the order described.
    pub(crate) fn entries(&self) -> Vec<(String, String)> {
        let mut entries = vec![("postgres.application_name".to_owned(), self.application_name.clone())];
        entries.extend(self.main.entries(MAIN_POOL));
        entries.extend(self.projection.entries(PROJECTION_POOL));
        entries.extend(self.history.entries(HISTORY_POOL));
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::{ApplicationDefaults, Settings};
    use std::collections::HashMap;

    #[test]
    fn the_settings_print_and_describe_their_url_without_the_password() {
        let settings = PostgresSettings::try_new(
            "postgresql://cqrsx:s3cret@localhost:5433/cqrsx",
            DEFAULT_DATABASE_MAIN_POOL_SIZE,
            StatementTimeout::Default,
            DEFAULT_DATABASE_HISTORY_POOL_SIZE,
            DEFAULT_DATABASE_PROJECTION_POOL_SIZE,
        )
        .unwrap();
        let printed = format!("{settings:?}");
        assert!(
            !printed.contains("s3cret") && printed.contains("cqrsx:***@localhost"),
            "{printed}"
        );
        let entries = settings.entries(&|name| name.to_owned(), "cqrsx");
        assert_eq!(entries[0].1, "postgresql://cqrsx:***@localhost:5433/cqrsx");
        assert_eq!(settings.url(), "postgresql://cqrsx:s3cret@localhost:5433/cqrsx");
    }

    /// `value` as the variable of the statement timeout under the prefix `TICKETING` (`None`: absent; blank counts as a
    /// value here, as the configuration's parser saw it).
    fn statement_timeout(value: Option<String>) -> Result<StatementTimeout, SettingsError> {
        let lookup = |_: &str| None;
        checked_timeout(
            &VariableReader::over("TICKETING", &lookup, &ApplicationDefaults::LIBRARY),
            value,
        )
    }

    fn settings(pairs: &[(&str, &str)]) -> Result<Settings, SettingsError> {
        let pairs: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Settings::from_lookup("TICKETING", |name| pairs.get(name).cloned(), &ApplicationDefaults::LIBRARY)
    }

    #[test]
    fn statement_timeout_reads_unset_as_default_zero_as_unlimited_and_milliseconds_as_custom() {
        assert_eq!(statement_timeout(None).unwrap(), StatementTimeout::Default);
        assert_eq!(statement_timeout(Some("0".into())).unwrap(), StatementTimeout::Unlimited);
        assert_eq!(
            statement_timeout(Some("2500".into())).unwrap(),
            StatementTimeout::Custom(Duration::from_millis(2500))
        );
        for invalid in ["-1", "x", "2147483648", ""] {
            let error = statement_timeout(Some(invalid.into())).unwrap_err();
            assert!(
                error.to_string().contains("TICKETING_DATABASE_STATEMENT_TIMEOUT_MS"),
                "{invalid}"
            );
        }
    }

    #[test]
    fn the_pool_size_defaults_to_ten_and_rejects_zero() {
        assert_eq!(settings(&[]).unwrap().postgres().main_pool_size().get(), 10);
        let error = settings(&[("TICKETING_DATABASE_MAIN_POOL_SIZE", "0")]).unwrap_err();
        assert!(error.to_string().contains("TICKETING_DATABASE_MAIN_POOL_SIZE"), "{error}");
    }

    #[test]
    fn the_pool_plan_takes_the_sizes_and_the_timeout_of_the_configuration() {
        let config = PostgresSettings::try_new(
            "postgresql://localhost/test",
            NonZeroU32::new(7).unwrap(),
            StatementTimeout::Custom(Duration::from_millis(2500)),
            NonZeroU32::new(2).unwrap(),
            NonZeroU32::new(3).unwrap(),
        )
        .unwrap();
        let plan = config.pool_plan("ticketing-example");
        let ping = ConnectionPingPolicy::Idle(Duration::from_millis(100));
        let capped = |size| PoolSpec {
            max_connections: NonZeroU32::new(size).unwrap(),
            min_connections: None,
            idle_timeout: None,
            ping,
            statement_timeout: StatementTimeout::Custom(Duration::from_millis(2500)),
        };
        assert_eq!((plan.main, plan.projection), (capped(7), capped(3)));
        assert_eq!(
            plan.history,
            PoolSpec {
                max_connections: NonZeroU32::new(2).unwrap(),
                min_connections: Some(0),
                idle_timeout: Some(Duration::from_secs(30)),
                ping,
                statement_timeout: StatementTimeout::Unlimited,
            }
        );
        assert_eq!(plan.application_name, "ticketing-example");
        let (main, history) = (plan.main.options(), plan.history.options());
        assert_eq!(
            (
                main.get_max_connections(),
                main.get_min_connections(),
                main.get_idle_timeout()
            ),
            (7, 0, Some(Duration::from_secs(600))),
            "SQLx's minimum and idle timeout where the plan sets none"
        );
        assert_eq!(
            (
                history.get_max_connections(),
                history.get_min_connections(),
                history.get_idle_timeout()
            ),
            (2, 0, Some(Duration::from_secs(30)))
        );
        let described = plan.description();
        for (key, value) in [
            ("postgres.main.statement_timeout", "2500 ms"),
            ("postgres.history.statement_timeout", "unlimited"),
            ("postgres.projection.ping", "idle 100 ms"),
        ] {
            assert_eq!(described.get(key).map(String::as_str), Some(value), "{key} in {described:?}");
        }
        let always = PoolSpec {
            ping: ConnectionPingPolicy::Default,
            ..plan.main
        };
        let ping = always
            .entries("main")
            .into_iter()
            .find(|(key, _)| key == "postgres.main.ping");
        assert_eq!(ping.map(|(_, value)| value).as_deref(), Some("always"));
    }

    #[test]
    fn checked_postgres_settings_refuse_a_timeout_postgresql_cannot_hold() {
        let one = NonZeroU32::new(1).unwrap();
        let refused = PostgresSettings::try_new("u", one, StatementTimeout::Custom(Duration::ZERO), one, one).unwrap_err();
        assert_eq!(
            refused.to_string(),
            "DATABASE_STATEMENT_TIMEOUT_MS: must be 0 (no cap) or 1..=2147483647 milliseconds"
        );
        let unlimited = PostgresSettings::try_new("u", one, StatementTimeout::Unlimited, one, one).unwrap();
        assert_eq!(
            (unlimited.url(), unlimited.statement_timeout(), unlimited.history_pool_size()),
            ("u", StatementTimeout::Unlimited, one)
        );
        assert_eq!(
            PostgresSettings::default().projection_pool_size(),
            DEFAULT_DATABASE_PROJECTION_POOL_SIZE
        );
    }
}
