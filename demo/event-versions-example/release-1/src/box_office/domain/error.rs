use cqrsx_core::domain::rejection::Rejection;
use thiserror::Error;

/// Why a rule of the box office refused a command: a rejected command writes nothing.
#[derive(Debug, Clone, PartialEq, Eq, Error, Rejection)]
pub enum ConcertError {
    #[error("this concert has already been announced")]
    AlreadyAnnounced,
    #[error("this concert has not been announced")]
    NotAnnounced,
    #[error("seat {seat} does not exist")]
    UnknownSeat { seat: String },
    #[error("seat {seat} is already taken")]
    SeatTaken { seat: String },
    #[error("nobody has booked seat {seat}")]
    NotBooked { seat: String },
}
