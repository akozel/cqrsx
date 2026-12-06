//! `CancelBooking`: the owner gives a ticket back. The accepted fact is [`BookingCancelled`].
use crate::{
    concert::domain::{
        Concert, ConcertError, ConcertEvent, ConcertRules, events::BookingCancelled,
    },
    shared::domain::{FanId, venue::VENUE},
};
use cqrsx_core::domain::command::{Command, Decide};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct CancelBooking {
    /// The seat as the caller wrote it; the decision checks that the hall has it.
    pub seat: String,
    pub fan_id: FanId,
    /// The id of the cancellation: data of the command, made by the entry point, not the id of the
    /// command.
    pub cancellation_id: Uuid,
}

impl Decide<Concert> for CancelBooking {
    fn decide(self, concert: &Concert, _: &ConcertRules) -> Result<ConcertEvent, ConcertError> {
        let CancelBooking {
            seat,
            fan_id,
            cancellation_id,
        } = self;
        if !concert.is_announced() {
            return Err(ConcertError::ConcertNotFound);
        }
        let seat = VENUE
            .seat(&seat)
            .ok_or(ConcertError::UnknownSeat { seat })?;
        let Some(booking) = concert.bookings().get(&seat.id) else {
            return Err(ConcertError::SeatNotBooked { seat: seat.id });
        };
        if booking.fan_id != fan_id {
            return Err(ConcertError::NotYourTicket);
        }
        // The refund is the price that was paid, a fact of the history, not today's price of the
        // seat.
        Ok(ConcertEvent::BookingCancelled(BookingCancelled {
            seat: seat.id,
            fan_id,
            booking_id: booking.booking_id,
            cancellation_id,
            refund_cents: booking.price_cents,
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::concert::domain::{
        Concert, ConcertError, ConcertEvent,
        events::BookingCancelled,
        test_support::{announced, booked, cancel, cancelled, rules, seat},
    };
    use cqrsx_core::testing::{framework::TestFramework, stored::stored_event};
    use uuid::Uuid;

    #[test]
    fn the_owner_gets_back_the_price_that_was_paid() {
        let (booking_id, cancellation_id) = (Uuid::now_v7(), Uuid::now_v7());
        TestFramework::<Concert>::new(rules())
            .given(vec![announced(), booked("B4", "fox", booking_id)])
            .when(cancel("b4", "fox", cancellation_id))
            .then_expect_event(&cancelled("B4", "fox", booking_id, cancellation_id));
    }

    #[test]
    fn a_concert_that_was_not_announced_has_nothing_to_cancel() {
        TestFramework::<Concert>::new(rules())
            .given_no_previous_events()
            .when(cancel("B4", "fox", Uuid::now_v7()))
            .then_expect_error(&ConcertError::ConcertNotFound);
    }

    #[test]
    fn a_seat_the_hall_does_not_have_is_refused() {
        TestFramework::<Concert>::new(rules())
            .given(vec![announced()])
            .when(cancel("Z9", "fox", Uuid::now_v7()))
            .then_expect_error(&ConcertError::UnknownSeat { seat: "Z9".into() });
    }

    #[test]
    fn a_free_seat_has_no_booking_to_cancel() {
        TestFramework::<Concert>::new(rules())
            .given(vec![announced()])
            .when(cancel("B4", "fox", Uuid::now_v7()))
            .then_expect_error(&ConcertError::SeatNotBooked { seat: seat("B4") });
    }

    #[test]
    fn only_the_owner_cancels_a_ticket() {
        TestFramework::<Concert>::new(rules())
            .given(vec![announced(), booked("B4", "fox", Uuid::now_v7())])
            .when(cancel("B4", "panda", Uuid::now_v7()))
            .then_expect_error(&ConcertError::NotYourTicket);
    }

    /// A booking that release 1 stored is refunded in cents: the step of the event runs first.
    #[test]
    fn a_booking_of_version_1_is_refunded_in_cents() {
        let (booking_id, cancellation_id) = (Uuid::now_v7(), Uuid::now_v7());
        let history = vec![
            stored_event::<ConcertEvent>(
                "ConcertAnnounced",
                1,
                r#"{"artist":"Radiohead","city":"Tbilisi","date":"2026-11-21","capacity":40}"#,
            )
            .unwrap(),
            stored_event::<ConcertEvent>(
                "SeatBooked",
                1,
                &format!(
                    r#"{{"seat":"B4","fan_id":"fox","fan_name":"Fox","booking_id":"{booking_id}","price":80}}"#
                ),
            )
            .unwrap(),
        ];
        TestFramework::<Concert>::new(rules())
            .given(history)
            .when(cancel("B4", "fox", cancellation_id))
            .then_expect_event(&ConcertEvent::BookingCancelled(BookingCancelled {
                seat: seat("B4"),
                fan_id: "fox".parse().unwrap(),
                booking_id,
                cancellation_id,
                refund_cents: 8_000,
            }));
    }
}
