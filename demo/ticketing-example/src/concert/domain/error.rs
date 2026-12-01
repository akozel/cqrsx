use crate::shared::domain::venue::SeatId;
use cqrsx_core::domain::rejection::Rejection;
use thiserror::Error;

/// Why a rule of the box office refused a command. The API answers the code
/// (`#[derive(Rejection)]`: the variant in snake case, `seat_taken`) and the fields as its
/// parameters; a rejected command writes nothing.
#[derive(Debug, Clone, PartialEq, Eq, Error, Rejection)]
pub enum ConcertError {
    #[error("this concert has not been announced")]
    ConcertNotFound,
    #[error("this concert has already been announced")]
    AlreadyAnnounced,
    #[error("seat {seat} does not exist: rows A–E, seats 1–8")]
    UnknownSeat { seat: String },
    #[error("sold out: no tickets left")]
    SoldOut,
    #[error("seat {seat} is already taken")]
    SeatTaken { seat: SeatId },
    #[error("at most {limit} tickets per fan")]
    TicketLimit { limit: usize },
    #[error("nobody has booked seat {seat}")]
    SeatNotBooked { seat: SeatId },
    #[error("only the owner of a ticket can cancel it")]
    NotYourTicket,
}
