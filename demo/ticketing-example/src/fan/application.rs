//! What the fan's ledger does: the tasks it runs, each with its contract and its handler in one
//! file (the ledger's steps [`record_ticket`] and [`record_cancellation`], the e-mails
//! [`send_e_ticket`] and [`issue_refund`]), their [`policies`], what follows each fact of the
//! ledger ([`reactions`]) and the fan wallets ([`views`]).
pub mod issue_refund;
pub mod policies;
pub mod reactions;
pub mod record_cancellation;
pub mod record_ticket;
pub mod send_e_ticket;
pub mod views;
