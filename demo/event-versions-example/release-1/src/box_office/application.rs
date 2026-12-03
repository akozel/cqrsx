//! What the box office does besides deciding: the receipts it sends ([`receipts`] the port,
//! [`send_receipt`] the task), their [`policies`], what follows each fact ([`reactions`]) and the
//! concert halls ([`views`]).
pub mod policies;
pub mod reactions;
pub mod receipts;
pub mod send_receipt;
pub mod views;
