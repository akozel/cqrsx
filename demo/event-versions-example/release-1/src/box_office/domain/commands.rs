//! The commands of the `Concert` aggregate, one module per command: the intent and the rules that
//! decide it (`impl Decide<Concert>`). The enum is what the aggregate accepts; the derive routes
//! every variant to the decision of its command.
pub mod announce_concert;
pub mod book_seat;
pub mod cancel_booking;

pub use announce_concert::AnnounceConcert;
pub use book_seat::BookSeat;
pub use cancel_booking::CancelBooking;

use cqrsx_core::domain::command::{Command, Decide};

#[derive(Debug, Clone, PartialEq, Eq, Command, Decide)]
pub enum ConcertCommand {
    AnnounceConcert(AnnounceConcert),
    BookSeat(BookSeat),
    CancelBooking(CancelBooking),
}
