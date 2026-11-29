//! `RecordTicket`: a booked seat enters the fan's ledger. The command always records; the
//! accepted fact is [`TicketRecorded`].
use crate::{
    fan::domain::{Fan, FanError, FanEvent, events::TicketRecorded},
    shared::domain::{
        ConcertId,
        venue::{SeatId, Zone},
    },
};
use cqrsx_core::domain::command::{Command, Decide};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct RecordTicket {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub zone: Zone,
    pub price: u32,
    pub fan_name: String,
}

impl Decide<Fan> for RecordTicket {
    fn decide(self, _fan: &Fan, _rules: &()) -> Result<FanEvent, FanError> {
        let RecordTicket {
            booking_id,
            concert_id,
            seat,
            zone,
            price,
            fan_name,
        } = self;
        Ok(FanEvent::TicketRecorded(TicketRecorded {
            booking_id,
            concert_id,
            seat,
            zone,
            price,
            fan_name,
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::fan::domain::{
        Fan,
        test_support::{record, recorded},
    };
    use cqrsx_core::testing::framework::TestFramework;
    use uuid::Uuid;

    #[test]
    fn record_ticket_happy_path() {
        let id = Uuid::new_v4();
        TestFramework::<Fan>::new(())
            .given_no_previous_events()
            .when(record(id))
            .then_expect_event(&recorded(id));
    }
}
