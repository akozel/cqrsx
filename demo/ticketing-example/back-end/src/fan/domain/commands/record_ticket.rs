//! `RecordTicket`: a sold seat enters the fan's ledger. The accepted fact is [`TicketRecorded`].
use crate::{
    fan::domain::{Fan, FanError, FanEvent, events::TicketRecorded},
    shared::domain::{ConcertId, venue::SeatId},
};
use cqrsx_core::domain::command::{Command, Decide};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct RecordTicket {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub price_cents: u64,
}

impl Decide<Fan> for RecordTicket {
    /// The ledger always records: the box office has decided the sale. A task delivered twice needs
    /// no rule here: its command has the id of the task, and the framework answers the second one
    /// as a duplicate.
    fn decide(self, _: &Fan, _: &()) -> Result<FanEvent, FanError> {
        Ok(FanEvent::TicketRecorded(TicketRecorded {
            booking_id: self.booking_id,
            concert_id: self.concert_id,
            seat: self.seat,
            price_cents: self.price_cents,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{fan::domain::FanCommand, shared::domain::venue::VENUE};
    use cqrsx_core::testing::framework::TestFramework;

    #[test]
    fn a_sold_seat_enters_the_ledger() {
        let booking_id = Uuid::now_v7();
        let seat = VENUE.seat("B4").unwrap();
        let concert_id: ConcertId = "radiohead".parse().unwrap();
        TestFramework::<Fan>::new(())
            .given_no_previous_events()
            .when(FanCommand::RecordTicket(RecordTicket {
                booking_id,
                concert_id: concert_id.clone(),
                seat: seat.id.clone(),
                price_cents: seat.price_cents,
            }))
            .then_expect_event(&FanEvent::TicketRecorded(TicketRecorded {
                booking_id,
                concert_id,
                seat: seat.id,
                price_cents: 8_000,
            }));
    }
}
