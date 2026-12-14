//! `concert_halls`: one document per concert, built only from the events of `Concert`. The
//! framework applies the events of a concert to its document in order and only once, so the fold
//! needs no check of its own.
use crate::{
    concert::domain::{Concert, ConcertEvent},
    shared::domain::{FanId, venue::SeatId},
};
use chrono::NaiveDate;
use cqrsx_core::{domain::event::EventEnvelope, view::View};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeatEntry {
    pub fan_id: FanId,
    /// The price paid, in whole euros: the field of release 1, in a document no event has touched
    /// since. A reader takes `price_cents` where it is set and this field otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<u32>,
    /// The price paid, in cents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_cents: Option<u64>,
}

/// What a screen of the box office asks for in one read: the concert, its taken seats and the
/// totals.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConcertHallView {
    pub artist: String,
    pub date: Option<NaiveDate>,
    pub capacity: u32,
    /// Only the seats somebody holds: a cancelled booking is removed.
    pub seats: BTreeMap<SeatId, SeatEntry>,
    pub sold: u32,
    /// The takings, in whole euros: the field of release 1, in a document no event has touched
    /// since. A reader takes `revenue_cents` where it is set and this field otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revenue: Option<u32>,
    /// The takings, in cents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revenue_cents: Option<u64>,
}

impl View<Concert> for ConcertHallView {
    /// The collection of this view, and the name of its projection.
    const NAME: &'static str = "concert_halls";

    fn apply(&mut self, envelope: &EventEnvelope<Concert>) {
        match &envelope.payload {
            ConcertEvent::ConcertAnnounced(announced) => {
                self.artist = announced.artist.clone();
                self.date = Some(announced.date);
                self.capacity = announced.capacity;
            }
            ConcertEvent::SeatBooked(booked) => {
                let entry = SeatEntry {
                    fan_id: booked.fan_id.clone(),
                    price: None,
                    price_cents: Some(booked.price_cents),
                };
                self.seats.insert(booked.seat.clone(), entry);
            }
            ConcertEvent::BookingCancelled(cancelled) => {
                self.seats.remove(&cancelled.seat);
            }
        }
        // A document of release 1 moves to cents when an event touches it; a rebuild moves the rest.
        for seat in self.seats.values_mut() {
            if let Some(price) = seat.price.take() {
                seat.price_cents.get_or_insert(u64::from(price) * 100);
            }
        }
        // Derived values are recomputed from the seats, never incremented.
        self.sold = self.seats.len() as u32;
        self.revenue = None;
        self.revenue_cents = Some(
            self.seats
                .values()
                .filter_map(|seat| seat.price_cents)
                .sum(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::concert::domain::test_support::{announced, booked, cancelled};
    use chrono::Utc;
    use cqrsx_core::domain::command::CommandId;
    use std::collections::HashMap;
    use uuid::Uuid;

    /// `events` as the processor hands them over: numbered from 1 in the stream of one concert.
    fn hall(events: Vec<ConcertEvent>) -> ConcertHallView {
        let mut view = ConcertHallView::default();
        for (index, payload) in events.into_iter().enumerate() {
            let command_id = CommandId::generate();
            view.apply(&EventEnvelope {
                aggregate_id: "radiohead".into(),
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
    fn the_hall_holds_the_taken_seats_and_their_totals() {
        let view = hall(vec![
            announced(),
            booked("A1", "fox", Uuid::now_v7()),
            booked("B4", "panda", Uuid::now_v7()),
        ]);
        assert_eq!((view.artist.as_str(), view.capacity), ("Radiohead", 40));
        assert_eq!((view.sold, view.revenue_cents), (2, Some(20_000)));
        assert_eq!(
            view.seats
                .keys()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["A1", "B4"]
        );
    }

    #[test]
    fn a_cancelled_booking_frees_its_seat() {
        let booking_id = Uuid::now_v7();
        let view = hall(vec![
            announced(),
            booked("B4", "panda", booking_id),
            cancelled("B4", "panda", booking_id, Uuid::now_v7()),
        ]);
        assert!(view.seats.is_empty());
        assert_eq!((view.sold, view.revenue_cents), (0, Some(0)));
    }

    /// The document release 1 left for `metallica`: two seats of row E at 50 euros, in whole euros.
    const HALL_OF_RELEASE_1: &str = r#"{"artist":"Metallica","date":"2027-06-12","capacity":40,"seats":{"E1":{"fan_id":"dino","price":50},"E2":{"fan_id":"dino","price":50}},"sold":2,"revenue":100}"#;

    #[test]
    fn a_document_of_release_1_still_reads() {
        let view: ConcertHallView = serde_json::from_str(HALL_OF_RELEASE_1).unwrap();
        assert_eq!((view.revenue, view.revenue_cents), (Some(100), None));
        assert!(view.seats.values().all(|seat| seat.price_cents.is_none()));
        assert!(view.seats.values().all(|seat| seat.price == Some(50)));
    }

    /// A booking of release 2, at 50.90, moves the document to cents. The seats release 1 sold at 50 euros
    /// stay at 5000 cents, though their row costs 5090 today.
    #[test]
    fn an_event_moves_a_document_of_release_1_to_cents() {
        let mut view: ConcertHallView = serde_json::from_str(HALL_OF_RELEASE_1).unwrap();
        let command_id = CommandId::generate();
        view.apply(&EventEnvelope {
            aggregate_id: "metallica".into(),
            sequence: 12,
            command_id,
            correlation_id: command_id,
            recorded_at: Utc::now(),
            payload: booked("D1", "fox", Uuid::now_v7()),
            metadata: HashMap::new(),
        });
        assert_eq!((view.revenue, view.revenue_cents), (None, Some(15_090)));
        assert_eq!(view.sold, 3);
        for held in ["E1", "E2"] {
            let seat = &view.seats[&crate::concert::domain::test_support::seat(held)];
            assert_eq!((seat.price, seat.price_cents), (None, Some(5_000)));
        }
        let document = serde_json::to_value(&view).unwrap();
        assert!(document.get("revenue").is_none());
        assert!(
            document["seats"]
                .as_object()
                .unwrap()
                .values()
                .all(|seat| seat.get("price").is_none())
        );
    }

    #[test]
    fn a_document_made_by_release_2_holds_no_field_of_release_1() {
        let view = hall(vec![announced(), booked("A1", "fox", Uuid::now_v7())]);
        let document = serde_json::to_string(&view).unwrap();
        assert!(!document.contains("\"price\"") && !document.contains("\"revenue\""));
    }
}
