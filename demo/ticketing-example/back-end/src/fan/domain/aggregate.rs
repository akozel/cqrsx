//! The `Fan` state (the ticket ledger) and its `impl Aggregate`.
use crate::{
    fan::domain::{
        FanCommand, FanError, FanEvent,
        events::{TicketCancelled, TicketRecorded},
    },
    shared::domain::{ConcertId, FanId, venue::SeatId},
};
use cqrsx_core::domain::aggregate::{Aggregate, aggregate};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TicketState {
    Active,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ticket {
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub price_cents: u64,
    pub state: TicketState,
}

/// A fan's ledger as its events left it.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fan {
    /// The tickets by their booking. A cancelled ticket stays: it is history.
    tickets: BTreeMap<Uuid, Ticket>,
}

impl Fan {
    pub fn tickets(&self) -> &BTreeMap<Uuid, Ticket> {
        &self.tickets
    }
}

#[aggregate(name = "Fan", version = 2)]
impl Aggregate for Fan {
    type Id = FanId;
    type Command = FanCommand;
    type Event = FanEvent;
    type Rejection = FanError;
    type Rules = ();

    fn apply(&mut self, event: FanEvent) {
        match event {
            FanEvent::TicketRecorded(TicketRecorded {
                booking_id,
                concert_id,
                seat,
                price_cents,
            }) => {
                let ticket = Ticket {
                    concert_id,
                    seat,
                    price_cents,
                    state: TicketState::Active,
                };
                self.tickets.insert(booking_id, ticket);
            }
            FanEvent::TicketCancelled(TicketCancelled { booking_id, .. }) => {
                if let Some(ticket) = self.tickets.get_mut(&booking_id) {
                    ticket.state = TicketState::Cancelled;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Fan;
    use cqrsx_core::testing::stored::assert_snapshot_sample;

    const TICKET_RECORDED_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","price":80}"#;
    const TICKET_CANCELLED_V2: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","refund_cents":8000}"#;

    #[test]
    pub(super) fn snapshot_sample() {
        assert_snapshot_sample::<Fan>(
            2,
            &[
                ("TicketRecorded", 1, TICKET_RECORDED_V1),
                ("TicketCancelled", 2, TICKET_CANCELLED_V2),
            ],
            r#"{"tickets":{"00000000-0000-0000-0000-000000000001":{"concert_id":"radiohead-2026-11-21","seat":"B4","price_cents":8000,"state":"cancelled"}}}"#,
        );
    }
}
