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
    /// The price paid, in whole euros: the field of release 1, in a document no event has touched
    /// since. A reader takes `price_cents` where it is set and this field otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<u32>,
    /// The price paid, in cents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_cents: Option<u64>,
    pub state: TicketState,
}

/// What a fan sees: the tickets by their booking, and the totals of the active ones.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FanWalletView {
    pub tickets: BTreeMap<String, TicketEntry>,
    pub active: u32,
    /// The sum spent on the active tickets, in whole euros: the field of release 1, in a document
    /// no event has touched since. A reader takes `spent_cents` where it is set and this field
    /// otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spent: Option<u32>,
    /// The sum spent on the active tickets, in cents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spent_cents: Option<u64>,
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
                    price: None,
                    price_cents: Some(recorded.price_cents),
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
        // A document of release 1 moves to cents when an event touches it; a rebuild moves the rest.
        for ticket in self.tickets.values_mut() {
            if let Some(price) = ticket.price.take() {
                ticket.price_cents.get_or_insert(u64::from(price) * 100);
            }
        }
        // Derived values are recomputed from the tickets, never incremented.
        let active = self
            .tickets
            .values()
            .filter(|ticket| ticket.state == TicketState::Active);
        self.active = active.clone().count() as u32;
        self.spent = None;
        self.spent_cents = Some(active.filter_map(|ticket| ticket.price_cents).sum());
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
            price_cents: seat.price_cents,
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
        assert_eq!(
            (view.tickets.len(), view.active, view.spent_cents),
            (2, 2, Some(20_000))
        );
    }

    #[test]
    fn a_cancelled_ticket_stays_in_the_wallet_and_leaves_the_totals() {
        let booking_id = Uuid::now_v7();
        let cancelled = FanEvent::TicketCancelled(TicketCancelled {
            booking_id,
            cancellation_id: Uuid::now_v7(),
            concert_id: "radiohead".parse().unwrap(),
            seat: VENUE.seat("B4").unwrap().id,
            refund_cents: 8_000,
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
        assert_eq!(
            (view.tickets.len(), view.active, view.spent_cents),
            (2, 1, Some(12_000))
        );
    }

    /// The wallet release 1 left for `dino`: the ticket of E1 is active, the tickets of E5 and E6 are
    /// cancelled, all three for 50 euros.
    const WALLET_OF_RELEASE_1: &str = r#"{"tickets":{"01a2491d-19e2-751d-93d7-bcea9913edf2":{"concert_id":"metallica","seat":"E5","price":50,"state":"cancelled"},"01a2491d-19e2-751d-93d7-bcebca934666":{"concert_id":"metallica","seat":"E6","price":50,"state":"cancelled"},"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5":{"concert_id":"metallica","seat":"E1","price":50,"state":"active"}},"active":1,"spent":50}"#;

    #[test]
    fn a_document_of_release_1_still_reads() {
        let view: FanWalletView = serde_json::from_str(WALLET_OF_RELEASE_1).unwrap();
        assert_eq!((view.spent, view.spent_cents), (Some(50), None));
        assert!(
            view.tickets
                .values()
                .all(|ticket| ticket.price_cents.is_none())
        );
        assert!(view.tickets.values().all(|ticket| ticket.price.is_some()));
    }

    /// The ticket of E2, sold by release 1 at 50 euros and recorded by release 2, moves the document to
    /// cents: every ticket keeps the 5000 cents it was sold at, though row E costs 5090 today.
    #[test]
    fn an_event_moves_a_document_of_release_1_to_cents() {
        let mut view: FanWalletView = serde_json::from_str(WALLET_OF_RELEASE_1).unwrap();
        let command_id = CommandId::generate();
        view.apply(&EventEnvelope {
            aggregate_id: "dino".into(),
            sequence: 4,
            command_id,
            correlation_id: command_id,
            recorded_at: Utc::now(),
            payload: FanEvent::TicketRecorded(TicketRecorded {
                booking_id: Uuid::now_v7(),
                concert_id: "metallica".parse().unwrap(),
                seat: VENUE.seat("E2").unwrap().id,
                price_cents: 5_000,
            }),
            metadata: HashMap::new(),
        });
        assert_eq!((view.spent, view.spent_cents), (None, Some(10_000)));
        assert_eq!((view.tickets.len(), view.active), (4, 2));
        let cents: Vec<_> = view
            .tickets
            .values()
            .map(|ticket| (ticket.price, ticket.price_cents))
            .collect();
        assert!(cents.iter().all(|(price, _)| price.is_none()));
        assert!(cents.iter().all(|(_, cents)| *cents == Some(5_000)));
        let document = serde_json::to_value(&view).unwrap();
        assert!(document.get("spent").is_none());
        assert!(
            document["tickets"]
                .as_object()
                .unwrap()
                .values()
                .all(|ticket| ticket.get("price").is_none())
        );
    }

    #[test]
    fn a_document_made_by_release_2_holds_no_field_of_release_1() {
        let view = wallet(vec![recorded("A1", Uuid::now_v7())]);
        let document = serde_json::to_string(&view).unwrap();
        assert!(!document.contains("\"price\"") && !document.contains("\"spent\""));
    }
}
