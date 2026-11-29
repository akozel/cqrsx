//! The process's logger: the level of `RUST_LOG`, the subscriber and the bridge of the `log` crate, the hook that logs
//! panics. Nothing is installed until [`LoggingConfig::try_init`]; a second installation is an error.

use super::FailureCause;
use std::fmt;
use thiserror::Error;
use tracing::level_filters::{LevelFilter, ParseLevelFilterError};
use tracing_subscriber::util::{SubscriberInitExt, TryInitError};

/// Process log level. Defaults and explicit construction do not read the environment.
#[derive(Clone, Debug)]
pub struct LoggingConfig {
    level_filter: LevelFilter,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self::new(LevelFilter::INFO)
    }
}

impl LoggingConfig {
    pub fn new(level_filter: LevelFilter) -> Self {
        Self { level_filter }
    }

    /// `RUST_LOG` as `LevelFilter` parses it (case, numeric aliases), trimmed; blank counts as absent, as every other
    /// variable of the framework does: `info`.
    pub fn from_lookup(mut lookup: impl FnMut(&str) -> Option<String>) -> Result<Self, LoggingError> {
        let given = lookup("RUST_LOG");
        let level = given
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("info");
        Ok(Self::new(level.parse().map_err(LoggingError::Level)?))
    }

    pub fn from_env() -> Result<Self, LoggingError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    #[cfg(test)]
    pub fn level_filter(&self) -> LevelFilter {
        self.level_filter
    }

    /// Explicitly install the fmt subscriber and existing log compatibility bridge, then [log the panics](log_panics)
    /// through it. Returns an error when a global subscriber or log logger is already installed.
    pub fn try_init(&self) -> Result<(), LoggingError> {
        tracing_subscriber::fmt()
            .with_target(false)
            .with_thread_names(true)
            .with_max_level(self.level_filter)
            .finish()
            .try_init()
            .map_err(LoggingError::Installed)?;
        log_panics();
        Ok(())
    }
}

/// A panic anywhere in the process (a handler of the server's connection, a task of the application) is an `error` of
/// the process's log with its place and thread, then goes to the hook before (the standard one prints it to stderr).
/// The payload stays out of the log: it may hold the data the code handled (no error texts in the log, G-31).
fn log_panics() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let thread = std::thread::current();
        match info.location() {
            Some(location) => tracing::error!(location = %location, thread = thread.name().unwrap_or("unnamed"), "panicked"),
            None => tracing::error!(thread = thread.name().unwrap_or("unnamed"), "panicked"),
        }
        previous(info);
    }));
}

/// Why the process logger was not installed: `RUST_LOG` does not name a level, or a logger is installed already (the
/// application installs one of its own, or starts a second process in one).
#[derive(Error)]
pub enum LoggingError {
    #[error("RUST_LOG: {0}")]
    Level(#[source] ParseLevelFilterError),
    #[error("unable to initialize process logger")]
    Installed(#[source] TryInitError),
}

// By hand: the text, without the sources formatted implicitly.
impl fmt::Debug for LoggingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl LoggingError {
    /// A level that does not parse is the configuration; a second logger is the application's code.
    pub fn cause(&self) -> FailureCause {
        match self {
            Self::Level(_) => FailureCause::Configuration,
            Self::Installed(_) => FailureCause::Defect,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing_preserves_defaults_levels_aliases_and_rejects_directives() {
        assert_eq!(LoggingConfig::default().level_filter(), LevelFilter::INFO);
        assert_eq!(
            LoggingConfig::from_lookup(|_| None).unwrap().level_filter(),
            LevelFilter::INFO
        );
        for (name, alias, expected) in [
            ("off", "0", LevelFilter::OFF),
            ("error", "1", LevelFilter::ERROR),
            ("warn", "2", LevelFilter::WARN),
            ("info", "3", LevelFilter::INFO),
            ("debug", "4", LevelFilter::DEBUG),
            ("trace", "5", LevelFilter::TRACE),
        ] {
            for value in [name.to_owned(), name.to_uppercase(), alias.to_owned()] {
                assert_eq!(
                    LoggingConfig::from_lookup(|key| {
                        assert_eq!(key, "RUST_LOG");
                        Some(value.clone())
                    })
                    .unwrap()
                    .level_filter(),
                    expected
                );
            }
        }
        for blank_or_padded in ["", "  ", " info "] {
            assert_eq!(
                LoggingConfig::from_lookup(|_| Some(blank_or_padded.into()))
                    .unwrap()
                    .level_filter(),
                LevelFilter::INFO,
                "{blank_or_padded:?}: blank counts as absent, a value is trimmed"
            );
        }
        for value in ["invalid", "6", "-1", "cqrsx=debug", "info,sqlx=warn"] {
            let error = LoggingConfig::from_lookup(|_| Some(value.into())).unwrap_err();
            assert!(error.to_string().starts_with("RUST_LOG: "), "{error}");
            assert_eq!(error.cause(), FailureCause::Configuration);
        }
    }

    // The panic hook is the process's: this test runs alone in a process of its own.
    #[test]
    fn a_panic_is_logged_with_its_place_and_without_its_text() {
        use crate::test_support;

        if test_support::scenario().is_some() {
            log_panics();
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let (caught, log) = runtime.block_on(test_support::capture(async {
                std::panic::catch_unwind(|| panic!("private_panic_payload"))
            }));
            assert!(caught.is_err());
            assert!(log.contains("panicked") && log.contains("logging.rs:"), "{log}");
            assert!(!log.contains("private_panic_payload"), "{log}");
            return;
        }
        test_support::isolated(
            concat!(module_path!(), "::a_panic_is_logged_with_its_place_and_without_its_text"),
            "panic",
            |_| {},
        );
    }

    // The process logger can be installed once and never removed: this test runs alone in a process of its own.
    #[test]
    fn logger_installation_is_explicit_and_duplicate_installation_is_fallible() {
        use crate::test_support;
        use std::error::Error;

        if test_support::scenario().is_some() {
            assert!(!tracing::dispatcher::has_been_set());
            let expected = std::env::var("RUST_LOG")
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| "info".into())
                .parse::<tracing::level_filters::LevelFilter>();
            match (LoggingConfig::from_env(), expected) {
                (Ok(actual), Ok(expected)) => assert_eq!(actual.level_filter(), expected),
                (Err(_), Err(_)) => {}
                _ => panic!("from_env must retain level parsing"),
            }
            let config = LoggingConfig::from_lookup(|_| None).unwrap();
            assert!(!tracing::dispatcher::has_been_set());
            config.try_init().unwrap();
            assert!(tracing::dispatcher::has_been_set());
            let error = config.try_init().unwrap_err();
            assert!(error.source().is_some());
            assert_eq!(error.to_string(), "unable to initialize process logger");
            assert_eq!(format!("{error:?}"), error.to_string());
            assert_eq!(error.cause(), FailureCause::Defect);
            return;
        }
        test_support::isolated(
            concat!(
                module_path!(),
                "::logger_installation_is_explicit_and_duplicate_installation_is_fallible"
            ),
            "logger",
            |_| {},
        );
    }
}
