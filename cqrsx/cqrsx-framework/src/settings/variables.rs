//! The reading of the variables of the settings: the name of a variable under the prefix, the reader that parses a value
//! and names the variable it refuses, and the text of a duration in a description.
use super::{ApplicationDefaults, SettingsError};
use std::{fmt::Display, str::FromStr, time::Duration};

/// `{prefix}_{name}`, or the name alone without a prefix.
pub(crate) fn variable(prefix: &str, name: &str) -> String {
    match prefix {
        "" => name.to_owned(),
        prefix => format!("{prefix}_{name}"),
    }
}

/// A duration as a description of the settings writes it: whole seconds as `N s` (zero too), otherwise whole
/// milliseconds as `N ms`, otherwise `N ns`.
pub fn duration_text(duration: Duration) -> String {
    if duration.subsec_nanos() == 0 {
        format!("{} s", duration.as_secs())
    } else if duration.subsec_nanos().is_multiple_of(1_000_000) {
        format!("{} ms", duration.as_millis())
    } else {
        format!("{} ns", duration.as_nanos())
    }
}

/// The variables of the settings: by their names after the prefix, the application's defaults where they are absent.
pub(crate) struct VariableReader<'a> {
    prefix: &'a str,
    lookup: &'a dyn Fn(&str) -> Option<String>,
    defaults: &'a ApplicationDefaults,
}

impl<'a> VariableReader<'a> {
    pub(crate) fn over(prefix: &'a str, lookup: &'a dyn Fn(&str) -> Option<String>, defaults: &'a ApplicationDefaults) -> Self {
        Self {
            prefix,
            lookup,
            defaults,
        }
    }

    /// The names of settings set by hand: no prefix, no variable.
    pub(crate) fn without_variables() -> VariableReader<'static> {
        VariableReader {
            prefix: "",
            lookup: &|_| None,
            defaults: &ApplicationDefaults::LIBRARY,
        }
    }

    pub(crate) fn variable(&self, name: &str) -> String {
        variable(self.prefix, name)
    }

    /// The variable `name` trimmed, absent when blank; else the application's default.
    pub(crate) fn text(&self, name: &str) -> Option<String> {
        (self.lookup)(&self.variable(name))
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .or_else(|| self.defaults.get(name).map(str::to_owned))
    }

    /// The variable `name` parsed, `default` when it is absent; a value that does not parse names the variable.
    pub(crate) fn value<T: FromStr>(&self, name: &str, default: T) -> Result<T, SettingsError>
    where
        T::Err: Display,
    {
        match self.text(name) {
            Some(raw) => raw
                .parse()
                .map_err(|error: T::Err| self.invalid(name, &format!("cannot parse {raw:?}: {error}"))),
            None => Ok(default),
        }
    }

    /// The variable `name` in milliseconds.
    pub(crate) fn millis(&self, name: &str, default: Duration) -> Result<Duration, SettingsError> {
        match self.text(name) {
            Some(_) => Ok(Duration::from_millis(self.value(name, 0)?)),
            None => Ok(default),
        }
    }

    pub(crate) fn invalid(&self, name: &str, message: &str) -> SettingsError {
        self.invalid_named(&self.variable(name), message)
    }

    pub(super) fn invalid_named(&self, variable: &str, message: &str) -> SettingsError {
        SettingsError::Variable {
            name: variable.to_owned(),
            message: message.to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::{Settings, variables};

    #[test]
    fn durations_are_whole_seconds_or_milliseconds() {
        assert_eq!(duration_text(Duration::ZERO), "0 s");
        assert_eq!(duration_text(Duration::from_secs(30)), "30 s");
        assert_eq!(duration_text(Duration::from_millis(10_000)), "10 s");
        assert_eq!(duration_text(Duration::from_millis(250)), "250 ms");
        assert_eq!(duration_text(Duration::from_millis(1500)), "1500 ms");
        assert_eq!(duration_text(Duration::from_micros(1500)), "1500000 ns");
    }

    #[test]
    fn defaults_apply_only_where_a_variable_is_absent_and_name_variables_of_the_framework() {
        const NODE: ApplicationDefaults = ApplicationDefaults::new(
            "shop",
            &[
                ("NODE_NAME", "node-a"),
                ("SNAPSHOT_EVERY", "25"),
                ("OUTBOX_LEASE_MS", "90000"),
            ],
        );
        let lookup = |name: &str| match name {
            "SHOP_SNAPSHOT_EVERY" => Some(" 5 ".to_owned()),
            "SHOP_NODE_NAME" => Some("  ".to_owned()),
            _ => None,
        };
        let settings = Settings::from_lookup("SHOP", lookup, &NODE).unwrap();
        assert_eq!(
            (
                settings.snapshot_every().get(),
                settings.node_name(),
                settings.task_lease(),
                settings.application_name(),
                settings.prefix()
            ),
            (5, Some("node-a"), Duration::from_secs(90), "shop", "SHOP"),
            "a variable wins, a blank one is absent, the default fills in"
        );
        const UNKNOWN: ApplicationDefaults = ApplicationDefaults::new("shop", &[("TICKET_LIMIT", "4")]);
        assert_eq!(
            Settings::from_lookup("SHOP", |_| None, &UNKNOWN).unwrap_err().to_string(),
            "defaults: TICKET_LIMIT is no variable of the framework"
        );
        const BROKEN: ApplicationDefaults = ApplicationDefaults::new("shop", &[("SNAPSHOT_EVERY", "0")]);
        assert_eq!(
            Settings::from_lookup("SHOP", |_| None, &BROKEN).unwrap_err().to_string(),
            "SHOP_SNAPSHOT_EVERY: must be positive"
        );
        assert_eq!(ApplicationDefaults::default(), ApplicationDefaults::LIBRARY);
        assert_eq!(
            ApplicationDefaults::new("cqrsx", &[]),
            ApplicationDefaults::LIBRARY,
            "built at run time as in a constant"
        );
        assert_eq!(
            Settings::from_lookup("", |_| None, &ApplicationDefaults::LIBRARY)
                .unwrap()
                .application_name(),
            "cqrsx"
        );
        let outbox = Settings::from_lookup("SHOP", |name| (name == "OUTBOX_LEASE_MS").then(|| "1000".to_owned()), &NODE);
        assert!(matches!(outbox, Err(SettingsError::TaskRuntime(_))), "{outbox:?}");
        assert!(outbox.unwrap_err().to_string().starts_with("task runtime configuration: "));
    }

    #[test]
    fn every_variable_of_the_framework_is_read_once_under_its_prefix() {
        let read = std::sync::Mutex::new(Vec::new());
        let settings = Settings::from_lookup(
            "SHOP",
            |name| {
                read.lock().unwrap().push(name.to_owned());
                None
            },
            &ApplicationDefaults::LIBRARY,
        )
        .unwrap();
        assert_eq!(settings.prefix(), "SHOP");
        let mut read = read.into_inner().unwrap();
        read.sort();
        let mut expected: Vec<String> = variables()
            .into_iter()
            .map(|name| {
                if name.starts_with("OUTBOX_") {
                    name.to_owned()
                } else {
                    format!("SHOP_{name}")
                }
            })
            .collect();
        expected.sort();
        assert_eq!(read, expected);
        let described: Vec<String> = Settings::default()
            .description()
            .into_keys()
            .filter(|key| key.starts_with(|c: char| c.is_ascii_uppercase()))
            .collect();
        let mut names: Vec<&str> = variables();
        names.sort();
        assert_eq!(described, names, "every variable is described under its name");
        let counted = 15 + 10 + 1;
        #[cfg(feature = "event-store-postgres")]
        let counted = counted + 5;
        #[cfg(feature = "projections-mongodb")]
        let counted = counted + 3;
        assert_eq!(names.len(), counted);
    }
}
