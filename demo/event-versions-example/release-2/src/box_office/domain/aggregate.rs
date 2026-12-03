//! The `Concert` state and its `impl Aggregate`: `apply` is the state machine, and every command
//! decides itself (`commands/`).
use super::{
    ConcertCommand, ConcertError, ConcertEvent,
    events::{BookingCancelled, ConcertAnnounced, SeatBooked},
};
use cqrsx_core::domain::aggregate::Aggregate;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A seat somebody holds: who, and the price that was paid, in cents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Booking {
    pub fan: String,
    pub price_cents: u64,
}

/// A concert as its events left it: the root of its bookings.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Concert {
    /// `None` until the concert is announced.
    title: Option<String>,
    /// Only the seats somebody holds: a cancelled booking is removed.
    bookings: BTreeMap<String, Booking>,
}

impl Concert {
    pub fn is_announced(&self) -> bool {
        self.title.is_some()
    }

    pub fn bookings(&self) -> &BTreeMap<String, Booking> {
        &self.bookings
    }
}

impl Aggregate for Concert {
    const TYPE: &'static str = "Concert";
    /// 2: the price of a booking is kept in cents.
    const STATE_VERSION: i32 = 2;
    type Id = String;
    type Command = ConcertCommand;
    type Event = ConcertEvent;
    type Rejection = ConcertError;
    type Rules = ();

    /// The state machine: how every fact changes the concert. Loading a concert from the journal
    /// calls only this.
    fn apply(&mut self, event: ConcertEvent) {
        match event {
            ConcertEvent::ConcertAnnounced(ConcertAnnounced { title }) => self.title = Some(title),
            ConcertEvent::SeatBooked(SeatBooked {
                seat,
                fan,
                price_cents,
            }) => {
                self.bookings.insert(seat, Booking { fan, price_cents });
            }
            ConcertEvent::BookingCancelled(BookingCancelled { seat, .. }) => {
                self.bookings.remove(&seat);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::testing::stored::assert_state_sample;

    #[test]
    fn the_state_of_a_concert_has_a_sample() {
        let history = [
            ("ConcertAnnounced", 1, r#"{"title":"Radiohead"}"#),
            ("SeatBooked", 1, r#"{"seat":"B4","fan":"fox","price":80}"#),
            (
                "SeatBooked",
                2,
                r#"{"seat":"A1","fan":"owl","price_cents":12000}"#,
            ),
            (
                "BookingCancelled",
                2,
                r#"{"seat":"A1","fan":"owl","refund_cents":12000}"#,
            ),
        ];
        let sample = r#"{"title":"Radiohead","bookings":{"B4":{"fan":"fox","price_cents":8000}}}"#;
        assert_state_sample::<Concert>(2, &history, sample);
    }
}
