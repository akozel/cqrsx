//! `BookSeat`: a fan takes a free seat at the price of its row. The accepted fact is [`SeatBooked`].
use crate::box_office::domain::{
    Concert, ConcertError, ConcertEvent, events::SeatBooked, price_list::price_of,
};
use cqrsx_core::domain::command::{Command, Decide};

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct BookSeat {
    /// The seat as the caller wrote it; the decision checks that the hall has its row.
    pub seat: String,
    pub fan: String,
}

impl Decide<Concert> for BookSeat {
    /// The rules, from the most fundamental to the most specific: the first one broken is the
    /// answer.
    fn decide(self, concert: &Concert, _: &()) -> Result<ConcertEvent, ConcertError> {
        let BookSeat { seat, fan } = self;
        if !concert.is_announced() {
            return Err(ConcertError::NotAnnounced);
        }
        let Some(price_cents) = price_of(&seat) else {
            return Err(ConcertError::UnknownSeat { seat });
        };
        if concert.bookings().contains_key(&seat) {
            return Err(ConcertError::SeatTaken { seat });
        }
        Ok(ConcertEvent::SeatBooked(SeatBooked {
            seat,
            fan,
            price_cents,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::box_office::domain::ConcertCommand;
    use crate::box_office::domain::events::ConcertAnnounced;
    use cqrsx_core::testing::framework::TestFramework;

    fn announced() -> ConcertEvent {
        ConcertEvent::ConcertAnnounced(ConcertAnnounced {
            title: "Radiohead".into(),
        })
    }

    fn book(seat: &str, fan: &str) -> ConcertCommand {
        ConcertCommand::BookSeat(BookSeat {
            seat: seat.into(),
            fan: fan.into(),
        })
    }

    fn booked(seat: &str, fan: &str, price_cents: u64) -> ConcertEvent {
        ConcertEvent::SeatBooked(SeatBooked {
            seat: seat.into(),
            fan: fan.into(),
            price_cents,
        })
    }

    #[test]
    fn a_free_seat_is_booked_at_the_price_of_its_row() {
        TestFramework::<Concert>::new(())
            .given(vec![announced()])
            .when(book("B4", "fox"))
            .then_expect_event(&booked("B4", "fox", 8_000));
    }

    #[test]
    fn a_seat_of_the_cheapest_row_costs_twelve_euros_fifty() {
        TestFramework::<Concert>::new(())
            .given(vec![announced()])
            .when(book("C3", "panda"))
            .then_expect_event(&booked("C3", "panda", 1_250));
    }

    #[test]
    fn a_concert_that_was_not_announced_sells_nothing() {
        TestFramework::<Concert>::new(())
            .given_no_previous_events()
            .when(book("B4", "fox"))
            .then_expect_error(&ConcertError::NotAnnounced);
    }

    #[test]
    fn a_seat_of_a_row_the_hall_does_not_have_is_refused() {
        TestFramework::<Concert>::new(())
            .given(vec![announced()])
            .when(book("Z9", "fox"))
            .then_expect_error(&ConcertError::UnknownSeat { seat: "Z9".into() });
    }

    #[test]
    fn a_taken_seat_is_refused() {
        TestFramework::<Concert>::new(())
            .given(vec![announced(), booked("B4", "fox", 8_000)])
            .when(book("B4", "panda"))
            .then_expect_error(&ConcertError::SeatTaken { seat: "B4".into() });
    }
}
