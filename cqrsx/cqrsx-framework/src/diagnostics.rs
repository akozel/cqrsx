//! The framework's own log lines, fixed in their fields so that no id, payload or error text reaches them.
use cqrsx_core::diagnostics::safe_type;

/// A command for an aggregate type the framework does not know: a wiring fault, logged without the id.
pub(crate) fn log_unregistered_aggregate(aggregate_type: &str) {
    tracing::error!(
        component = "framework",
        operation = "execute",
        aggregate_type = safe_type(aggregate_type),
        "no module registers the aggregate type of the command"
    );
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
