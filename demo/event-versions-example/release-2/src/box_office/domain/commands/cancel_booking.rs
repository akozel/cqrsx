//! `CancelBooking`: a fan gives a booked seat back. The accepted fact is [`BookingCancelled`].
use crate::box_office::domain::{Concert, ConcertError, ConcertEvent, events::BookingCancelled};
use cqrsx_core::domain::command::{Command, Decide};

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct CancelBooking {
    pub seat: String,
}

impl Decide<Concert> for CancelBooking {
    fn decide(self, concert: &Concert, _: &()) -> Result<ConcertEvent, ConcertError> {
        let CancelBooking { seat } = self;
        let Some(booking) = concert.bookings().get(&seat) else {
            return Err(ConcertError::NotBooked { seat });
        };
        // The refund is the price that was paid, a fact of the history, not today's price of the
        // seat.
        Ok(ConcertEvent::BookingCancelled(BookingCancelled {
            seat,
            fan: booking.fan.clone(),
            refund_cents: booking.price_cents,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::box_office::domain::ConcertCommand;
    use crate::box_office::domain::events::{ConcertAnnounced, SeatBooked};
    use cqrsx_core::testing::framework::TestFramework;

    fn announced() -> ConcertEvent {
        ConcertEvent::ConcertAnnounced(ConcertAnnounced {
            title: "Radiohead".into(),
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
    fn the_refund_is_the_price_that_was_paid() {
        TestFramework::<Concert>::new(())
            .given(vec![announced(), booked("B4", "fox", 8_000)])
            .when(ConcertCommand::CancelBooking(CancelBooking {
                seat: "B4".into(),
            }))
            .then_expect_event(&ConcertEvent::BookingCancelled(BookingCancelled {
                seat: "B4".into(),
                fan: "fox".into(),
                refund_cents: 8_000,
            }));
    }

    #[test]
    fn a_seat_without_a_booking_has_nothing_to_cancel() {
        TestFramework::<Concert>::new(())
            .given(vec![announced()])
            .when(ConcertCommand::CancelBooking(CancelBooking {
                seat: "B4".into(),
            }))
            .then_expect_error(&ConcertError::NotBooked { seat: "B4".into() });
    }
}
