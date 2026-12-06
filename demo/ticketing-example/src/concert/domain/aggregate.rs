//! The `Concert` state and its `impl Aggregate`: `apply` is the state machine, and every command
//! decides itself (`commands/`).
use crate::{
    concert::domain::{
        ConcertCommand, ConcertError, ConcertEvent,
        events::{BookingCancelled, ConcertAnnounced, SeatBooked},
    },
    shared::domain::{
        ConcertId, FanId,
        venue::{SeatId, VENUE},
    },
};
use chrono::NaiveDate;
use cqrsx_core::domain::aggregate::Aggregate;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

/// What the concert is: who plays, where and when. A value of the concert, without an id of its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcertInfo {
    pub artist: String,
    pub city: String,
    pub date: NaiveDate,
}

/// A seat somebody holds: who, under which booking, and the price that was paid, in cents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Booking {
    pub fan_id: FanId,
    pub fan_name: String,
    pub booking_id: Uuid,
    pub price_cents: u64,
}

/// What the rules depend on besides the state. The history does not depend on it: loading a concert
/// calls `apply`, never `decide`.
#[derive(Debug, Clone)]
pub struct ConcertRules {
    pub ticket_limit: usize,
}

/// A concert as its events left it: the root of its bookings.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Concert {
    /// `None` until the concert is announced.
    info: Option<ConcertInfo>,
    /// Only the seats somebody holds: a cancelled booking is removed.
    bookings: BTreeMap<SeatId, Booking>,
}

impl Concert {
    pub fn is_announced(&self) -> bool {
        self.info.is_some()
    }

    pub fn bookings(&self) -> &BTreeMap<SeatId, Booking> {
        &self.bookings
    }

    /// Derived from the bookings, not a fact of its own.
    pub fn is_sold_out(&self) -> bool {
        self.bookings.len() as u32 >= VENUE.capacity()
    }

    pub fn tickets_of(&self, fan_id: &FanId) -> usize {
        self.bookings
            .values()
            .filter(|booking| &booking.fan_id == fan_id)
            .count()
    }
}

impl Aggregate for Concert {
    const TYPE: &'static str = "Concert";
    type Id = ConcertId;
    type Command = ConcertCommand;
    type Event = ConcertEvent;
    type Rejection = ConcertError;
    type Rules = ConcertRules;

    /// 2: the price of a booking is kept in cents.
    const STATE_VERSION: i32 = 2;

    /// The state machine: how every fact changes the concert. Loading a concert from the journal
    /// calls only this.
    fn apply(&mut self, event: ConcertEvent) {
        match event {
            ConcertEvent::ConcertAnnounced(ConcertAnnounced {
                artist, city, date, ..
            }) => self.info = Some(ConcertInfo { artist, city, date }),
            ConcertEvent::SeatBooked(SeatBooked {
                seat,
                fan_id,
                fan_name,
                booking_id,
                price_cents,
            }) => {
                let booking = Booking {
                    fan_id,
                    fan_name,
                    booking_id,
                    price_cents,
                };
                self.bookings.insert(seat, booking);
            }
            ConcertEvent::BookingCancelled(BookingCancelled { seat, .. }) => {
                self.bookings.remove(&seat);
            }
        }
    }
}
