//! The `Fan` state (the ticket ledger) and its `impl Aggregate`.
use crate::{
    fan::domain::{
        FanCommand, FanError, FanEvent,
        events::{TicketCancelled, TicketRecorded},
    },
    shared::domain::{ConcertId, FanId, venue::SeatId},
};
use cqrsx_core::domain::aggregate::Aggregate;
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

impl Aggregate for Fan {
    const TYPE: &'static str = "Fan";
    type Id = FanId;
    type Command = FanCommand;
    type Event = FanEvent;
    type Rejection = FanError;
    type Rules = ();

    /// 2: the price of a ticket is kept in cents.
    const STATE_VERSION: i32 = 2;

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
