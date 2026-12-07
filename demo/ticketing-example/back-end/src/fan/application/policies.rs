//! The policies of the ledger's task types: what a task waits before its next attempt and how many
//! attempts it gets. Neither a reaction nor a handler names a policy: the module root gives each
//! task type its policy ([`fan::module`](crate::fan::module)) and the task runtime pauses a retry
//! by it.
use cqrsx_core::task::policy::{RetryPause, TaskPolicy};
use cqrsx_framework::setup::{Setup, SetupError};
use std::{num::NonZeroU16, time::Duration};

/// The attempts of both policies without `TICKETING_TASK_MAX_ATTEMPTS`.
const DEFAULT_TASK_MAX_ATTEMPTS: NonZeroU16 = NonZeroU16::new(6).unwrap();

/// What a step of the chain waits before every next attempt.
pub const STEP_RETRY_AFTER: Duration = Duration::from_secs(1);

/// What an e-mail waits after its first refused attempt; the pause doubles up to
/// [`MAIL_RETRY_MAX`].
pub const MAIL_RETRY_BASE: Duration = Duration::from_secs(1);

/// The longest pause of an e-mail.
pub const MAIL_RETRY_MAX: Duration = Duration::from_secs(8);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policies {
    /// A step between the aggregates (`record_ticket`, `record_cancellation`): the same short pause
    /// every time.
    pub step: TaskPolicy,
    /// An e-mail (`send_e_ticket`, `issue_refund`): 1, 2, 4, 8, 8… seconds, so a mail service in
    /// trouble is left alone.
    pub mail: TaskPolicy,
}

impl Policies {
    /// Both policies with the attempts of `TICKETING_TASK_MAX_ATTEMPTS` (positive, 6 unless set).
    pub fn from_setup(setup: &Setup) -> Result<Self, SetupError> {
        let attempts: NonZeroU16 = setup.env("TASK_MAX_ATTEMPTS", DEFAULT_TASK_MAX_ATTEMPTS)?;
        Ok(Self {
            step: TaskPolicy::new(RetryPause::fixed(STEP_RETRY_AFTER), attempts),
            mail: TaskPolicy::new(
                RetryPause::backoff(MAIL_RETRY_BASE, MAIL_RETRY_MAX),
                attempts,
            ),
        })
    }
}
