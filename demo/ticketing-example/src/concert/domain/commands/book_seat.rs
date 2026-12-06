//! `BookSeat`: a fan takes a free seat. The accepted fact is [`SeatBooked`].
use crate::{
    concert::domain::{Concert, ConcertError, ConcertEvent, ConcertRules, events::SeatBooked},
    shared::domain::{FanId, venue::VENUE},
};
use cqrsx_core::domain::command::{Command, Decide};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct BookSeat {
    /// The seat as the caller wrote it; the decision checks that the hall has it.
    pub seat: String,
    pub fan_id: FanId,
    /// The name the fan books under, as the ticket shows it.
    pub fan_name: String,
    /// The id of the booking: data of the command, made by the entry point, not the id of the
    /// command.
    pub booking_id: Uuid,
}

impl Decide<Concert> for BookSeat {
    /// The rules, from the most fundamental to the most specific: the first one broken is the
    /// answer.
    fn decide(self, concert: &Concert, rules: &ConcertRules) -> Result<ConcertEvent, ConcertError> {
        let BookSeat {
            seat,
            fan_id,
            fan_name,
            booking_id,
        } = self;
        if !concert.is_announced() {
            return Err(ConcertError::ConcertNotFound);
        }
        let seat = VENUE
            .seat(&seat)
            .ok_or(ConcertError::UnknownSeat { seat })?;
        if concert.is_sold_out() {
            return Err(ConcertError::SoldOut);
        }
        if concert.bookings().contains_key(&seat.id) {
            return Err(ConcertError::SeatTaken { seat: seat.id });
        }
        if concert.tickets_of(&fan_id) >= rules.ticket_limit {
            return Err(ConcertError::TicketLimit {
                limit: rules.ticket_limit,
            });
        }
        Ok(ConcertEvent::SeatBooked(SeatBooked {
            seat: seat.id,
            fan_id,
            fan_name,
            booking_id,
            price_cents: seat.price_cents,
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::concert::domain::{
        Concert, ConcertError, ConcertRules,
        test_support::{announced, book, booked, cancelled, full_house, rules, seat},
    };
    use cqrsx_core::testing::framework::TestFramework;
    use uuid::Uuid;

    #[test]
    fn a_free_seat_is_booked_at_the_price_of_its_row() {
        let booking_id = Uuid::now_v7();
        TestFramework::<Concert>::new(rules())
            .given(vec![announced()])
            .when(book("b4", "fox", booking_id))
            .then_expect_event(&booked("B4", "fox", booking_id));
    }

    #[test]
    fn a_concert_that_was_not_announced_sells_nothing() {
        TestFramework::<Concert>::new(rules())
            .given_no_previous_events()
            .when(book("B4", "fox", Uuid::now_v7()))
            .then_expect_error(&ConcertError::ConcertNotFound);
    }

    #[test]
    fn a_seat_the_hall_does_not_have_is_refused() {
        TestFramework::<Concert>::new(rules())
            .given(vec![announced()])
            .when(book("Z9", "fox", Uuid::now_v7()))
            .then_expect_error(&ConcertError::UnknownSeat { seat: "Z9".into() });
    }

    /// Sold out wins over "seat taken": in a full hall even a taken seat is answered as sold out.
    #[test]
    fn a_full_hall_is_sold_out() {
        TestFramework::<Concert>::new(rules())
            .given(full_house())
            .when(book("B4", "fox", Uuid::now_v7()))
            .then_expect_error(&ConcertError::SoldOut);
    }

    #[test]
    fn a_taken_seat_is_refused() {
        TestFramework::<Concert>::new(rules())
            .given(vec![announced(), booked("B4", "fox", Uuid::now_v7())])
            .when(book("B4", "panda", Uuid::now_v7()))
            .then_expect_error(&ConcertError::SeatTaken { seat: seat("B4") });
    }

    #[test]
    fn a_fan_gets_as_many_tickets_as_the_rules_allow() {
        let mut history = vec![announced()];
        for held in ["A1", "A2", "A3", "A4"] {
            history.push(booked(held, "bot", Uuid::now_v7()));
        }
        TestFramework::<Concert>::new(rules())
            .given(history.clone())
            .when(book("A5", "bot", Uuid::now_v7()))
            .then_expect_error(&ConcertError::TicketLimit { limit: 4 });
        // Another fan is not affected, and a looser limit accepts the fifth ticket: it comes from
        // the rules.
        let another_fan = TestFramework::<Concert>::new(rules())
            .given(history.clone())
            .when(book("A5", "fox", Uuid::now_v7()));
        assert!(another_fan.into_result().is_ok());
        let looser = TestFramework::<Concert>::new(ConcertRules { ticket_limit: 5 })
            .given(history)
            .when(book("A5", "bot", Uuid::now_v7()));
        assert!(looser.into_result().is_ok());
    }

    #[test]
    fn a_cancelled_seat_can_be_booked_again() {
        let booking_id = Uuid::now_v7();
        let history = vec![
            announced(),
            booked("B4", "fox", booking_id),
            cancelled("B4", "fox", booking_id, Uuid::now_v7()),
        ];
        let again = TestFramework::<Concert>::new(rules())
            .given(history)
            .when(book("B4", "panda", Uuid::now_v7()));
        assert!(again.into_result().is_ok());
    }
}
