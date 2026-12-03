//! The policy of the box office's task type: what a task waits before its next attempt and how many
//! attempts it gets. Neither a reaction nor a handler names a policy: the module root gives the
//! task its policy and the task runtime pauses a retry by it.
use cqrsx_core::task::policy::{RetryPause, TaskPolicy};
use std::{num::NonZeroU16, time::Duration};

/// The attempts of the receipt task.
const RECEIPT_MAX_ATTEMPTS: NonZeroU16 = NonZeroU16::new(5).unwrap();

/// What the receipt task waits before every next attempt.
pub const RECEIPT_RETRY_AFTER: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policies {
    /// The receipt (`send_receipt`): the same short pause every time.
    pub receipt: TaskPolicy,
}

impl Default for Policies {
    fn default() -> Self {
        Self {
            receipt: TaskPolicy::new(RetryPause::fixed(RECEIPT_RETRY_AFTER), RECEIPT_MAX_ATTEMPTS),
        }
    }
}
