//! The commands of the `Fan` aggregate, one module per command.
pub mod record_cancellation;
pub mod record_ticket;

pub use record_cancellation::RecordCancellation;
pub use record_ticket::RecordTicket;

use cqrsx_core::domain::command::{Command, Decide};

#[derive(Debug, Clone, PartialEq, Eq, Command, Decide)]
pub enum FanCommand {
    RecordTicket(RecordTicket),
    RecordCancellation(RecordCancellation),
}
