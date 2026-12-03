//! `concert_halls`: one document per concert, built only from the events of `Concert`. The
//! framework applies the events of a concert to its document in order and only once, so the fold
//! needs no check of its own.
use crate::box_office::domain::{Concert, ConcertEvent};
use cqrsx_core::{domain::event::EventEnvelope, view::View};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A seat somebody holds: the fan and the price paid, in cents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatEntry {
    pub fan: String,
    pub price_cents: u64,
}

/// What a screen of the box office asks for in one read: the concert, its taken seats and the
/// revenue.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcertHallView {
    pub title: String,
    /// Only the seats somebody holds: a cancelled booking is removed.
    pub seats: BTreeMap<String, SeatEntry>,
    pub revenue_cents: u64,
}

impl View<Concert> for ConcertHallView {
    /// The collection of this view, and the name of its projection.
    const NAME: &'static str = "concert_halls";

    fn apply(&mut self, envelope: &EventEnvelope<Concert>) {
        match &envelope.payload {
            ConcertEvent::ConcertAnnounced(announced) => {
                self.title = announced.title.clone();
            }
            ConcertEvent::SeatBooked(booked) => {
                let entry = SeatEntry {
                    fan: booked.fan.clone(),
                    price_cents: booked.price_cents,
                };
                self.seats.insert(booked.seat.clone(), entry);
            }
            ConcertEvent::BookingCancelled(cancelled) => {
                self.seats.remove(&cancelled.seat);
            }
        }
        // Derived values are recomputed from the seats, never incremented.
        self.revenue_cents = self.seats.values().map(|seat| seat.price_cents).sum();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::box_office::domain::events::{BookingCancelled, ConcertAnnounced, SeatBooked};
    use cqrsx_core::domain::command::CommandId;
    use std::collections::HashMap;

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
                recorded_at: Default::default(),
                payload,
                metadata: HashMap::new(),
            });
        }
        view
    }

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

    fn cancelled(seat: &str, fan: &str, refund_cents: u64) -> ConcertEvent {
        ConcertEvent::BookingCancelled(BookingCancelled {
            seat: seat.into(),
            fan: fan.into(),
            refund_cents,
        })
    }

    #[test]
    fn the_hall_holds_the_taken_seats_and_the_revenue() {
        let view = hall(vec![
            announced(),
            booked("A1", "owl", 12_000),
            booked("B4", "fox", 8_000),
            booked("B5", "panda", 8_000),
            cancelled("B5", "panda", 8_000),
        ]);
        assert_eq!(view.title, "Radiohead");
        assert_eq!(view.revenue_cents, 20_000);
        assert_eq!(
            view.seats,
            BTreeMap::from([
                (
                    "A1".to_owned(),
                    SeatEntry {
                        fan: "owl".into(),
                        price_cents: 12_000
                    }
                ),
                (
                    "B4".to_owned(),
                    SeatEntry {
                        fan: "fox".into(),
                        price_cents: 8_000
                    }
                ),
            ])
        );
    }
}
