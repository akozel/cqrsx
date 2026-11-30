//! `fan_wallets`: one document per fan, built only from the events of that fan's ledger. The
//! framework applies the events of a ledger to its document in order and only once, so the fold
//! needs no check of its own.
use crate::{
    fan::domain::{Fan, FanEvent, TicketState},
    shared::domain::{ConcertId, venue::SeatId},
};
use cqrsx_core::{domain::event::EventEnvelope, view::View};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TicketEntry {
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub price: u32,
    pub state: TicketState,
}

/// What a fan sees: the tickets by their booking, and the totals of the active ones.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FanWalletView {
    pub tickets: BTreeMap<String, TicketEntry>,
    pub active: u32,
    pub spent: u32,
}

impl View<Fan> for FanWalletView {
    /// The collection of this view, and the name of its projection.
    const NAME: &'static str = "fan_wallets";

    fn apply(&mut self, envelope: &EventEnvelope<Fan>) {
        match &envelope.payload {
            FanEvent::TicketRecorded(recorded) => {
                let ticket = TicketEntry {
                    concert_id: recorded.concert_id.clone(),
                    seat: recorded.seat.clone(),
                    price: recorded.price,
                    state: TicketState::Active,
                };
                self.tickets.insert(recorded.booking_id.to_string(), ticket);
            }
            FanEvent::TicketCancelled(cancelled) => {
                if let Some(ticket) = self.tickets.get_mut(&cancelled.booking_id.to_string()) {
                    ticket.state = TicketState::Cancelled;
                }
            }
        }
        // Derived values are recomputed from the tickets, never incremented.
        let active = self
            .tickets
            .values()
            .filter(|ticket| ticket.state == TicketState::Active);
        self.active = active.clone().count() as u32;
        self.spent = active.map(|ticket| ticket.price).sum();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fan::domain::events::{TicketCancelled, TicketRecorded},
        shared::domain::venue::VENUE,
    };
    use chrono::Utc;
    use cqrsx_core::domain::command::CommandId;
    use std::collections::HashMap;
    use uuid::Uuid;

    fn recorded(seat: &str, booking_id: Uuid) -> FanEvent {
        let seat = VENUE.seat(seat).unwrap();
        FanEvent::TicketRecorded(TicketRecorded {
            booking_id,
            concert_id: "radiohead".parse().unwrap(),
            seat: seat.id,
            price: seat.price,
        })
    }

    /// `events` as the processor hands them over: numbered from 1 in the stream of one ledger.
    fn wallet(events: Vec<FanEvent>) -> FanWalletView {
        let mut view = FanWalletView::default();
        for (index, payload) in events.into_iter().enumerate() {
            let command_id = CommandId::generate();
            view.apply(&EventEnvelope {
                aggregate_id: "fox".into(),
                sequence: index + 1,
                command_id,
                correlation_id: command_id,
                recorded_at: Utc::now(),
                payload,
                metadata: HashMap::new(),
            });
        }
        view
    }

    #[test]
    fn the_wallet_counts_the_active_tickets() {
        let view = wallet(vec![
            recorded("A1", Uuid::now_v7()),
            recorded("B4", Uuid::now_v7()),
        ]);
        assert_eq!((view.tickets.len(), view.active, view.spent), (2, 2, 200));
    }

    #[test]
    fn a_cancelled_ticket_stays_in_the_wallet_and_leaves_the_totals() {
        let booking_id = Uuid::now_v7();
        let cancelled = FanEvent::TicketCancelled(TicketCancelled {
            booking_id,
            cancellation_id: Uuid::now_v7(),
            concert_id: "radiohead".parse().unwrap(),
            seat: VENUE.seat("B4").unwrap().id,
            refund: 80,
        });
        let view = wallet(vec![
            recorded("A1", Uuid::now_v7()),
            recorded("B4", booking_id),
            cancelled,
        ]);
        assert_eq!(
            view.tickets[&booking_id.to_string()].state,
            TicketState::Cancelled
        );
        assert_eq!((view.tickets.len(), view.active, view.spent), (2, 1, 120));
    }
}
