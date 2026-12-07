//! `RecordCancellation`: a cancelled booking is marked in the fan's ledger. The accepted fact is
//! [`TicketCancelled`].
use crate::fan::domain::{Fan, FanError, FanEvent, events::TicketCancelled};
use cqrsx_core::domain::command::{Command, Decide};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct RecordCancellation {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub refund_cents: u64,
}

impl Decide<Fan> for RecordCancellation {
    fn decide(self, fan: &Fan, _: &()) -> Result<FanEvent, FanError> {
        let RecordCancellation {
            booking_id,
            cancellation_id,
            refund_cents,
        } = self;
        // Two tasks travel on their own: the cancellation may arrive before its ticket.
        let Some(ticket) = fan.tickets().get(&booking_id) else {
            return Err(FanError::UnknownTicket { booking_id });
        };
        Ok(FanEvent::TicketCancelled(TicketCancelled {
            booking_id,
            cancellation_id,
            concert_id: ticket.concert_id.clone(),
            seat: ticket.seat.clone(),
            refund_cents,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fan::domain::{FanCommand, events::TicketRecorded},
        shared::domain::{ConcertId, venue::VENUE},
    };
    use cqrsx_core::testing::framework::TestFramework;

    fn cancel(booking_id: Uuid, cancellation_id: Uuid) -> FanCommand {
        FanCommand::RecordCancellation(RecordCancellation {
            booking_id,
            cancellation_id,
            refund_cents: 8_000,
        })
    }

    #[test]
    fn a_cancellation_marks_its_ticket() {
        let (booking_id, cancellation_id) = (Uuid::now_v7(), Uuid::now_v7());
        let seat = VENUE.seat("B4").unwrap().id;
        let concert_id: ConcertId = "radiohead".parse().unwrap();
        let recorded = FanEvent::TicketRecorded(TicketRecorded {
            booking_id,
            concert_id: concert_id.clone(),
            seat: seat.clone(),
            price_cents: 8_000,
        });
        TestFramework::<Fan>::new(())
            .given(vec![recorded])
            .when(cancel(booking_id, cancellation_id))
            .then_expect_event(&FanEvent::TicketCancelled(TicketCancelled {
                booking_id,
                cancellation_id,
                concert_id,
                seat,
                refund_cents: 8_000,
            }));
    }

    #[test]
    fn a_cancellation_that_overtook_its_ticket_is_refused() {
        let booking_id = Uuid::now_v7();
        TestFramework::<Fan>::new(())
            .given_no_previous_events()
            .when(cancel(booking_id, Uuid::now_v7()))
            .then_expect_error(&FanError::UnknownTicket { booking_id });
    }
}
