use cqrsx_core::domain::rejection::Rejection;
use thiserror::Error;
use uuid::Uuid;

/// Why the ledger refused a command. `UnknownTicket` means "too early": the cancellation of a
/// ticket reached the ledger before the ticket did, so the task that brought it tries again later
/// ([`record_cancellation`](crate::fan::application::record_cancellation)).
#[derive(Debug, Clone, PartialEq, Eq, Error, Rejection)]
pub enum FanError {
    #[error("ticket {booking_id} is not in the ledger yet")]
    UnknownTicket { booking_id: Uuid },
}
