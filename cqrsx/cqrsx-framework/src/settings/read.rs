//! The settings read from their variables: the lock limits, the projection processors and the operations over the views,
//! each with the bounds that name the variable they refuse.
use super::{
    COMMAND_LOCK_MAX_WAIT_MS, COMMAND_LOCK_MAX_WAITERS, DEFAULT_FAILED_TASK_WINDOW, DEFAULT_PROJECTION_LAG_CAP,
    FAILED_TASK_WINDOW_MS, MAX_FAILED_TASK_WINDOW, PROJECTION_KEY_BUFFER, PROJECTION_LAG_CAP, PROJECTION_LEASE_MS,
    PROJECTION_MAX_BATCH, PROJECTION_PAGE, PROJECTION_POLL_MS, PROJECTION_REBUILD_KEYS, PROJECTION_RETRY_BASE_MS,
    PROJECTION_RETRY_MAX_MS, PROJECTION_WAKE_DELAY_MS, PROJECTION_WRITE_CONCURRENCY, SettingsError, VariableReader,
};
use cqrsx_core::{
    command::locks::{DEFAULT_LOCK_MAX_WAIT, DEFAULT_LOCK_MAX_WAITERS, LockLimits, LockLimitsError},
    projection::processor::config::{
        DEFAULT_DELIVERY_CAPACITY, DEFAULT_DELIVERY_MAX_BATCH, DEFAULT_PROCESSOR_LEASE, DEFAULT_PROCESSOR_PAGE_SIZE,
        DEFAULT_PROCESSOR_POLL_INTERVAL, DEFAULT_PROCESSOR_REBUILD_KEYS, DEFAULT_PROCESSOR_RETRY_BASE,
        DEFAULT_PROCESSOR_RETRY_MAX, DEFAULT_PROCESSOR_WAKE_DELAY, DEFAULT_PROCESSOR_WRITE_CONCURRENCY, DeliveryLimits,
        DeliveryLimitsError, ProcessorConfig, ProcessorConfigError,
    },
};
use std::{num::NonZeroU64, time::Duration};

/// A chain task waits for the lock inside its handler, so the wait must end before the handler times out.
pub(super) fn below_handler_timeout(
    read: &VariableReader,
    limits: LockLimits,
    handler_timeout: Duration,
) -> Result<(), SettingsError> {
    if limits.max_wait() >= handler_timeout {
        return Err(read.invalid(COMMAND_LOCK_MAX_WAIT_MS, "must be below OUTBOX_HANDLER_TIMEOUT_MS"));
    }
    Ok(())
}

/// Commands to one aggregate run one at a time under its lock, in arrival order; these bound the wait for the lock
/// and default to the library's.
pub(super) fn command_lock_limits(read: &VariableReader, handler_timeout: Duration) -> Result<LockLimits, SettingsError> {
    let max_wait = read.millis(COMMAND_LOCK_MAX_WAIT_MS, DEFAULT_LOCK_MAX_WAIT)?;
    let max_waiters = read.value(COMMAND_LOCK_MAX_WAITERS, DEFAULT_LOCK_MAX_WAITERS.get())?;
    let limits = LockLimits::try_new(max_wait, max_waiters).map_err(|error| match error {
        LockLimitsError::ZeroMaxWait => read.invalid(COMMAND_LOCK_MAX_WAIT_MS, "must be positive"),
        LockLimitsError::ZeroMaxWaiters => read.invalid(COMMAND_LOCK_MAX_WAITERS, "must be positive"),
    })?;
    below_handler_timeout(read, limits, handler_timeout)?;
    Ok(limits)
}

/// The projection processors: every bound defaults to the library's (the wake delay to the application's, if it has one);
/// the key buffer is the depth of the window of pages plus one, and holds two at least.
pub(super) fn projection_config(read: &VariableReader) -> Result<ProcessorConfig, SettingsError> {
    let poll = read.millis(PROJECTION_POLL_MS, DEFAULT_PROCESSOR_POLL_INTERVAL)?;
    let page = read.value(PROJECTION_PAGE, DEFAULT_PROCESSOR_PAGE_SIZE)?;
    let lease = read.millis(PROJECTION_LEASE_MS, DEFAULT_PROCESSOR_LEASE)?;
    let retry_base = read.millis(PROJECTION_RETRY_BASE_MS, DEFAULT_PROCESSOR_RETRY_BASE)?;
    let retry_max = read.millis(PROJECTION_RETRY_MAX_MS, DEFAULT_PROCESSOR_RETRY_MAX)?;
    let concurrency = read.value(PROJECTION_WRITE_CONCURRENCY, DEFAULT_PROCESSOR_WRITE_CONCURRENCY)?;
    let rebuild_keys = read.value(PROJECTION_REBUILD_KEYS, DEFAULT_PROCESSOR_REBUILD_KEYS)?;
    let wake_delay = read.millis(PROJECTION_WAKE_DELAY_MS, DEFAULT_PROCESSOR_WAKE_DELAY)?;
    let capacity = read.value(PROJECTION_KEY_BUFFER, DEFAULT_DELIVERY_CAPACITY)?;
    let max_batch = read.value(PROJECTION_MAX_BATCH, DEFAULT_DELIVERY_MAX_BATCH)?;
    let delivery_limits = DeliveryLimits::try_new(capacity, max_batch).map_err(|error| match error {
        DeliveryLimitsError::CapacityTooSmall { min } => read.invalid(PROJECTION_KEY_BUFFER, &format!("must be at least {min}")),
        DeliveryLimitsError::ZeroMaxBatch => read.invalid(PROJECTION_MAX_BATCH, "must be positive"),
    })?;
    let named = |error: ProcessorConfigError| match error {
        ProcessorConfigError::ZeroPollInterval => read.invalid(PROJECTION_POLL_MS, "must be positive"),
        ProcessorConfigError::ZeroPageSize => read.invalid(PROJECTION_PAGE, "must be positive"),
        ProcessorConfigError::ZeroRebuildKeys => read.invalid(PROJECTION_REBUILD_KEYS, "must be positive"),
        ProcessorConfigError::LeaseTooShort { min } => {
            read.invalid(PROJECTION_LEASE_MS, &format!("must be at least {} ms", min.as_millis()))
        }
        ProcessorConfigError::ZeroRetryBase => read.invalid(PROJECTION_RETRY_BASE_MS, "must be positive"),
        ProcessorConfigError::RetryBaseTooLong { .. } => read.invalid(
            PROJECTION_RETRY_BASE_MS,
            &format!("must not exceed {}", read.variable(PROJECTION_RETRY_MAX_MS)),
        ),
        ProcessorConfigError::ZeroWriteConcurrency => read.invalid(PROJECTION_WRITE_CONCURRENCY, "must be positive"),
        ProcessorConfigError::WakeDelayTooLong { .. } => read.invalid(
            PROJECTION_WAKE_DELAY_MS,
            &format!("must not exceed {}", read.variable(PROJECTION_POLL_MS)),
        ),
    };
    ProcessorConfig::builder()
        .poll_interval(poll)
        .page_size(page)
        .lease(lease)
        .delivery_limits(delivery_limits)
        .retry(retry_base, retry_max)
        .rebuild_keys(rebuild_keys)
        .write_concurrency(concurrency)
        .wake_delay(wake_delay)
        .build()
        .map_err(named)
}

/// The operations over the views: a lag is counted up to a cap.
pub(super) fn lag_cap(read: &VariableReader) -> Result<NonZeroU64, SettingsError> {
    let cap = read.value(PROJECTION_LAG_CAP, DEFAULT_PROJECTION_LAG_CAP.get())?;
    NonZeroU64::new(cap).ok_or_else(|| read.invalid(PROJECTION_LAG_CAP, "must be positive"))
}

/// How long a failed task counts as one that may still run (a task its handler refused never does): from no time at all
/// (the failed tasks are not looked at) to [`MAX_FAILED_TASK_WINDOW`].
pub(super) fn failed_task_window(read: &VariableReader) -> Result<Duration, SettingsError> {
    let window = read.millis(FAILED_TASK_WINDOW_MS, DEFAULT_FAILED_TASK_WINDOW)?;
    if window > MAX_FAILED_TASK_WINDOW {
        return Err(read.invalid(
            FAILED_TASK_WINDOW_MS,
            &format!("must not exceed {}", MAX_FAILED_TASK_WINDOW.as_millis()),
        ));
    }
    Ok(window)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::tests::DEMO;
    use std::collections::HashMap;

    // The variables by their names under the application's prefix.
    const LOCK_MAX_WAIT: &str = "TICKETING_COMMAND_LOCK_MAX_WAIT_MS";
    const LOCK_MAX_WAITERS: &str = "TICKETING_COMMAND_LOCK_MAX_WAITERS";
    const PROJECTION_POLL: &str = "TICKETING_PROJECTION_POLL_MS";
    const PROJECTION_PAGE: &str = "TICKETING_PROJECTION_PAGE";
    const PROJECTION_LEASE: &str = "TICKETING_PROJECTION_LEASE_MS";
    const PROJECTION_RETRY_BASE: &str = "TICKETING_PROJECTION_RETRY_BASE_MS";
    const PROJECTION_RETRY_MAX: &str = "TICKETING_PROJECTION_RETRY_MAX_MS";
    const PROJECTION_WRITE_CONCURRENCY: &str = "TICKETING_PROJECTION_WRITE_CONCURRENCY";
    const PROJECTION_KEY_BUFFER: &str = "TICKETING_PROJECTION_KEY_BUFFER";
    const PROJECTION_MAX_BATCH: &str = "TICKETING_PROJECTION_MAX_BATCH";
    const PROJECTION_REBUILD_KEYS: &str = "TICKETING_PROJECTION_REBUILD_KEYS";
    const PROJECTION_WAKE_DELAY_MS: &str = "TICKETING_PROJECTION_WAKE_DELAY_MS";
    const LAG_CAP: &str = "TICKETING_PROJECTION_LAG_CAP";

    /// `lookup` read as the settings of the prefix `TICKETING` read it, the application's defaults elsewhere.
    fn reading<T>(pairs: &[(&'static str, &str)], read: impl FnOnce(&VariableReader) -> T) -> T {
        let pairs: HashMap<&str, String> = pairs.iter().map(|(k, v)| (*k, v.to_string())).collect();
        let lookup = |name: &str| pairs.get(name).cloned();
        read(&VariableReader::over("TICKETING", &lookup, &DEMO))
    }

    fn lock_limits(pairs: &[(&'static str, &str)], handler_timeout_secs: u64) -> Result<LockLimits, SettingsError> {
        reading(pairs, |read| {
            command_lock_limits(read, Duration::from_secs(handler_timeout_secs))
        })
    }

    #[test]
    fn command_lock_limits_default_to_the_library_limits() {
        assert_eq!(lock_limits(&[], 5).unwrap(), LockLimits::default());
        assert_eq!(
            lock_limits(&[(LOCK_MAX_WAIT, "250"), (LOCK_MAX_WAITERS, "16")], 5).unwrap(),
            LockLimits::try_new(Duration::from_millis(250), 16).unwrap()
        );
    }

    #[test]
    fn command_lock_limits_name_the_variable_they_reject() {
        for (pairs, name, timeout) in [
            (vec![(LOCK_MAX_WAIT, "x")], LOCK_MAX_WAIT, 5),
            (vec![(LOCK_MAX_WAIT, "0")], LOCK_MAX_WAIT, 5),
            (vec![(LOCK_MAX_WAITERS, "-1")], LOCK_MAX_WAITERS, 5),
            (vec![(LOCK_MAX_WAITERS, "0")], LOCK_MAX_WAITERS, 5),
            // A chain task's handler would time out before its command is refused.
            (vec![], LOCK_MAX_WAIT, 1),
            (vec![(LOCK_MAX_WAIT, "5000")], LOCK_MAX_WAIT, 5),
        ] {
            let error = lock_limits(&pairs, timeout).unwrap_err().to_string();
            assert!(error.starts_with(&format!("{name}: ")), "{error}");
        }
        assert_eq!(
            lock_limits(&[(LOCK_MAX_WAIT, "5000")], 5).unwrap_err().to_string(),
            "TICKETING_COMMAND_LOCK_MAX_WAIT_MS: must be below OUTBOX_HANDLER_TIMEOUT_MS"
        );
    }

    fn projection(pairs: &[(&'static str, &str)]) -> Result<ProcessorConfig, SettingsError> {
        reading(pairs, projection_config)
    }

    /// The application's pause between a commit's wake-up and the processor's read.
    const DEFAULT_PROJECTION_WAKE_DELAY: Duration = Duration::from_millis(10);

    #[test]
    fn the_projection_processors_default_to_the_library_and_read_every_variable() {
        assert_eq!(
            projection(&[]).unwrap(),
            ProcessorConfig::builder()
                .wake_delay(DEFAULT_PROJECTION_WAKE_DELAY)
                .build()
                .unwrap(),
            "the library's defaults, but a wake delay of the application's own"
        );
        assert_eq!(
            projection(&[(PROJECTION_WAKE_DELAY_MS, "0")]).unwrap(),
            ProcessorConfig::default()
        );
        let config = projection(&[
            (PROJECTION_POLL, "100"),
            (PROJECTION_PAGE, "50"),
            (PROJECTION_LEASE, "2000"),
            (PROJECTION_RETRY_BASE, "100"),
            (PROJECTION_RETRY_MAX, "400"),
            (PROJECTION_WRITE_CONCURRENCY, "4"),
            (PROJECTION_KEY_BUFFER, "8"),
            (PROJECTION_MAX_BATCH, "2"),
            (PROJECTION_REBUILD_KEYS, "10"),
            (PROJECTION_WAKE_DELAY_MS, "30"),
        ])
        .unwrap();
        assert_eq!(
            (config.poll_interval(), config.page_size(), config.lease()),
            (Duration::from_millis(100), 50, Duration::from_secs(2))
        );
        assert_eq!(
            (
                config.retry_base(),
                config.retry_max(),
                config.write_concurrency(),
                config.rebuild_keys(),
                config.wake_delay()
            ),
            (
                Duration::from_millis(100),
                Duration::from_millis(400),
                4,
                10,
                Duration::from_millis(30)
            )
        );
        assert_eq!(config.delivery_limits(), DeliveryLimits::try_new(8, 2).unwrap());
    }

    #[test]
    fn the_projection_processors_name_the_variable_they_reject() {
        for (pairs, name) in [
            (vec![(PROJECTION_POLL, "x")], PROJECTION_POLL),
            (vec![(PROJECTION_POLL, "0")], PROJECTION_POLL),
            (vec![(PROJECTION_PAGE, "0")], PROJECTION_PAGE),
            (vec![(PROJECTION_LEASE, "999")], PROJECTION_LEASE),
            (vec![(PROJECTION_RETRY_BASE, "0")], PROJECTION_RETRY_BASE),
            (vec![(PROJECTION_RETRY_BASE, "20000")], PROJECTION_RETRY_BASE),
            (vec![(PROJECTION_WRITE_CONCURRENCY, "0")], PROJECTION_WRITE_CONCURRENCY),
            (vec![(PROJECTION_KEY_BUFFER, "0")], PROJECTION_KEY_BUFFER),
            (vec![(PROJECTION_KEY_BUFFER, "1")], PROJECTION_KEY_BUFFER),
            (vec![(PROJECTION_MAX_BATCH, "0")], PROJECTION_MAX_BATCH),
            (vec![(PROJECTION_REBUILD_KEYS, "0")], PROJECTION_REBUILD_KEYS),
            (vec![(PROJECTION_WAKE_DELAY_MS, "x")], PROJECTION_WAKE_DELAY_MS),
            (vec![(PROJECTION_WAKE_DELAY_MS, "251")], PROJECTION_WAKE_DELAY_MS),
        ] {
            let error = projection(&pairs).unwrap_err().to_string();
            assert!(error.starts_with(&format!("{name}: ")), "{pairs:?}: {error}");
        }
        assert_eq!(
            projection(&[(PROJECTION_RETRY_BASE, "0")]).unwrap_err().to_string(),
            "TICKETING_PROJECTION_RETRY_BASE_MS: must be positive"
        );
        assert_eq!(
            projection(&[(PROJECTION_KEY_BUFFER, "1")]).unwrap_err().to_string(),
            "TICKETING_PROJECTION_KEY_BUFFER: must be at least 2"
        );
        assert_eq!(
            projection(&[(PROJECTION_LEASE, "999")]).unwrap_err().to_string(),
            "TICKETING_PROJECTION_LEASE_MS: must be at least 1000 ms"
        );
    }

    fn settings(pairs: &[(&'static str, &str)]) -> Result<NonZeroU64, SettingsError> {
        reading(pairs, lag_cap)
    }

    #[test]
    fn the_read_side_defaults_to_the_library_cap_and_names_the_variable_it_rejects() {
        assert_eq!(settings(&[]).unwrap(), DEFAULT_PROJECTION_LAG_CAP);
        for (pairs, name) in [(vec![(LAG_CAP, "0")], LAG_CAP), (vec![(LAG_CAP, "-1")], LAG_CAP)] {
            let error = settings(&pairs).unwrap_err().to_string();
            assert!(error.starts_with(&format!("{name}: ")), "{pairs:?}: {error}");
        }
    }

    const FAILED_WINDOW: &str = "TICKETING_FAILED_TASK_WINDOW_MS";

    fn window(pairs: &[(&'static str, &str)]) -> Result<Duration, SettingsError> {
        reading(pairs, failed_task_window)
    }

    #[test]
    fn the_failed_task_window_defaults_to_three_days_and_holds_nothing_and_ten_years() {
        assert_eq!(window(&[]).unwrap(), DEFAULT_FAILED_TASK_WINDOW);
        assert_eq!(window(&[(FAILED_WINDOW, "0")]).unwrap(), Duration::ZERO);
        let longest = MAX_FAILED_TASK_WINDOW.as_millis().to_string();
        assert_eq!(window(&[(FAILED_WINDOW, longest.as_str())]).unwrap(), MAX_FAILED_TASK_WINDOW);
    }

    #[test]
    fn the_failed_task_window_names_the_variable_it_rejects() {
        let too_long = (MAX_FAILED_TASK_WINDOW.as_millis() + 1).to_string();
        for value in [too_long.as_str(), "-1", "three days", "1.5"] {
            let error = window(&[(FAILED_WINDOW, value)]).unwrap_err().to_string();
            assert!(error.starts_with(&format!("{FAILED_WINDOW}: ")), "{value}: {error}");
        }
        let error = window(&[(FAILED_WINDOW, too_long.as_str())]).unwrap_err().to_string();
        assert!(error.ends_with("must not exceed 315360000000"), "{error}");
    }
}
