//! The framework's own log lines, fixed in their fields so that no id, payload or error text reaches them.
use crate::build::task_formats_text;
use cqrsx_core::{
    diagnostics::safe_type, journal::check::FormatCheck, task::format::TaskFormat, worker::queue::check::TaskFormatCheck,
};

/// A command for an aggregate type the framework does not know: a wiring fault, logged without the id.
pub(crate) fn log_unregistered_aggregate(aggregate_type: &str) {
    tracing::error!(
        component = "framework",
        operation = "execute",
        aggregate_type = safe_type(aggregate_type),
        "no module registers the aggregate type of the command"
    );
}

/// An aggregate type whose stored formats the build compared, or not (its events list none). The names of the event
/// types in the journal stay out of the line: only their number.
pub(crate) fn log_stored_formats(check: &FormatCheck) {
    if check.listed {
        tracing::info!(
            component = "framework",
            operation = "check_formats",
            aggregate_type = safe_type(check.aggregate_type),
            stored_formats = check.stored.len(),
            "the build reads every stored format of the journal"
        );
    } else {
        tracing::info!(
            component = "framework",
            operation = "check_formats",
            aggregate_type = safe_type(check.aggregate_type),
            stored_formats = check.stored.len(),
            "the events of the aggregate type list no formats: the stored formats of its journal are not checked"
        );
    }
}

/// The formats of the tasks that may still run, compared with the handlers of the build: one `info` line with the number
/// of formats (a format in two states is one), and a `warn` line with the formats of the task types the build has no
/// handler for at all, which another process runs. The names from the queue reach the line through `safe_type`.
pub(crate) fn log_stored_task_formats(check: &TaskFormatCheck) {
    // The answer of the queue is in the order of the formats, so the states of one format are neighbours.
    let mut formats: Vec<&TaskFormat> = check.stored.iter().map(|stored| &stored.format).collect();
    formats.dedup();
    tracing::info!(
        component = "framework",
        operation = "check_task_formats",
        stored_formats = formats.len(),
        "the build has a handler for every stored version of its task types"
    );
    if !check.other_types.is_empty() {
        tracing::warn!(
            component = "framework",
            operation = "check_task_formats",
            formats = task_formats_text(&check.other_types),
            "the queue holds tasks of types this build has no handler for"
        );
    }
}

/// The longest `last_error` a checkpoint or a settled task keeps, in characters.
#[cfg(feature = "event-store-postgres")]
pub(crate) const LAST_ERROR_CHARS: usize = 2048;

/// The text a store keeps as the last error: the first [`LAST_ERROR_CHARS`] characters of `text`. An error that carries a
/// response body would otherwise make every status read as large as the body.
#[cfg(feature = "event-store-postgres")]
pub(crate) fn last_error(text: &str) -> String {
    text.chars().take(LAST_ERROR_CHARS).collect()
}

#[cfg(all(test, feature = "event-store-postgres"))]
mod tests {
    use super::*;

    #[test]
    fn a_last_error_is_cut_to_its_characters_not_its_bytes() {
        assert_eq!(last_error(&"x".repeat(10_000)).chars().count(), LAST_ERROR_CHARS);
        assert_eq!(last_error("short"), "short");
        let multibyte = last_error(&"é".repeat(10_000));
        assert_eq!(multibyte.chars().count(), LAST_ERROR_CHARS);
        assert_eq!(multibyte.len(), 2 * LAST_ERROR_CHARS);
    }
}
