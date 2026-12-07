//! The port to the mail service. A stand-in that logs lies in `shared::infrastructure`; the tests
//! use doubles of their own.
use crate::shared::domain::FanId;
use async_trait::async_trait;

/// An e-mail for the mail service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mail {
    /// The business key and the idempotency key: `e_ticket:<booking_id>` or
    /// `refund:<cancellation_id>`.
    pub id: String,
    pub to: FanId,
    pub subject: String,
}

/// The mail service did not take the e-mail; another attempt may help.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the mail service refused the e-mail: {0}")]
pub struct MailRefused(pub String);

/// The mail service, called from a task handler. A task is delivered at least once (a process can
/// stop after the effect and before the task is acknowledged), so a repeated `send` of the same
/// [`Mail::id`] must not create a second e-mail.
#[async_trait]
pub trait MailService: Send + Sync {
    async fn send(&self, mail: Mail) -> Result<(), MailRefused>;
}

/// The task handlers' dependency: the mail service, by this type (a module provides an
/// `Arc<Mailer>`).
pub type Mailer = dyn MailService;
