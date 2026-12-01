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
    pub price: u32,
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
    pub revenue: u32,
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
                    price: booked.price,
                };
                self.seats.insert(booked.seat.clone(), entry);
            }
            ConcertEvent::BookingCancelled(cancelled) => {
                self.seats.remove(&cancelled.seat);
            }
        }
        // Derived values are recomputed from the seats, never incremented.
        self.sold = self.seats.len() as u32;
        self.revenue = self.seats.values().map(|seat| seat.price).sum();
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
        assert_eq!((view.sold, view.revenue), (2, 200));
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
        assert_eq!((view.sold, view.revenue), (0, 0));
    }
}
