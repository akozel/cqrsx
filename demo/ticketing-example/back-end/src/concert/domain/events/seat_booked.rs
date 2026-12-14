//! Fact: a seat has been sold. The [reactions](crate::concert::application::reactions) of the
//! concert plan the task that records the ticket in the fan's ledger, and the task commits with
//! this event.
pub mod v1;

use self::v1::SeatBookedV1;
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
pub struct SeatBooked {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub fan_name: String,
    pub booking_id: Uuid,
    /// The price paid, in cents: a fact, so a later change of the price list never rewrites
    /// history.
    pub price_cents: u64,
}

/// The step from version 1: whole euros become cents.
impl From<SeatBookedV1> for SeatBooked {
    fn from(v1: SeatBookedV1) -> Self {
        Self {
            seat: v1.seat,
            fan_id: v1.fan_id,
            fan_name: v1.fan_name,
            booking_id: v1.booking_id,
            price_cents: u64::from(v1.price) * 100,
        }
    }
}

#[cfg(test)]
mod release_1 {
    //! The event as release 1 declared it, before the prices moved to cents: version 1, the price in whole euros. It
    //! is the writer of the events that `v1::SeatBookedV1` reads; the test checks that what release 1 wrote, the
    //! current code reads, in cents.
    use crate::shared::domain::{
        FanId,
        venue::{SeatId, VENUE},
    };
    use cqrsx_core::domain::{
        command::CommandId,
        event::{Event, EventFormat, Stored, event},
    };
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;
    use uuid::Uuid;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[event(name = "SeatBooked", version = 1)]
    pub struct SeatBooked {
        pub seat: SeatId,
        pub fan_id: FanId,
        pub fan_name: String,
        pub booking_id: Uuid,
        pub price: u32,
    }

    /// The step reads the price the event holds, 50 euros, and never the price list: row E costs 50.90
    /// today.
    #[test]
    fn a_booking_release_1_wrote_reads_in_cents() {
        let seat = VENUE.seat("E1").unwrap();
        assert_eq!(seat.price_cents, 5_090, "the price of the seat today");
        let written = SeatBooked {
            seat: seat.id,
            fan_id: "dino".parse().unwrap(),
            fan_name: "Dino".into(),
            booking_id: Uuid::nil(),
            price: 50,
        };
        let payload = serde_json::to_string(&written).unwrap();
        let metadata = HashMap::new();
        let command_id = CommandId::generate();
        let stored = Stored {
            aggregate_id: "metallica",
            sequence: 10,
            command_id,
            correlation_id: command_id,
            recorded_at: chrono::Utc::now(),
            metadata: &metadata,
        };
        let format = EventFormat {
            event_type: SeatBooked::TYPE,
            event_version: SeatBooked::VERSION,
        };

        let read = super::SeatBooked::decode(format, &payload, &stored).unwrap();

        assert_eq!((read.seat, read.price_cents), (written.seat, 5_000));
    }
}

#[cfg(test)]
mod release_3 {
    //! An upcast in its full form, `Step`. Suppose that one more release makes a booking keep its instant: `SeatBooked`
    //! becomes version 3, and version 2 would move to `v2.rs` as `SeatBookedV2`. An event of version 2 has no instant,
    //! and the envelope of its row does: the upcast from version 2 reads the envelope, so it is written as `Step`.
    use super::SeatBooked as SeatBookedV2;
    use crate::shared::domain::{FanId, venue::SeatId};
    use chrono::{DateTime, Utc};
    use cqrsx_core::domain::{
        command::CommandId,
        event::{Event, EventFormat, Step, Stored, event},
    };
    use serde::{Deserialize, Serialize};
    use std::collections::HashMap;
    use uuid::Uuid;

    /// Version 3 of `SeatBooked`: the booking also keeps its instant.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[event(name = "SeatBooked", version = 3, previous = SeatBookedV2)]
    struct SeatBooked {
        seat: SeatId,
        fan_id: FanId,
        fan_name: String,
        booking_id: Uuid,
        price_cents: u64,
        booked_at: DateTime<Utc>,
    }

    impl Step<SeatBookedV2> for SeatBooked {
        fn step(v2: SeatBookedV2, stored: &Stored<'_>) -> Self {
            Self {
                seat: v2.seat,
                fan_id: v2.fan_id,
                fan_name: v2.fan_name,
                booking_id: v2.booking_id,
                price_cents: v2.price_cents,
                booked_at: stored.recorded_at,
            }
        }
    }

    const SEAT_BOOKED_V1: &str = r#"{"seat":"E1","fan_id":"dino","fan_name":"Dino","booking_id":"00000000-0000-0000-0000-000000000001","price":50}"#;
    const SEAT_BOOKED_V2: &str = r#"{"seat":"D1","fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000002","price_cents":5090}"#;

    fn decode(event_version: i32, payload: &str, recorded_at: DateTime<Utc>) -> SeatBooked {
        let metadata = HashMap::new();
        let command_id = CommandId::generate();
        let stored = Stored {
            aggregate_id: "metallica",
            sequence: 1,
            command_id,
            correlation_id: command_id,
            recorded_at,
            metadata: &metadata,
        };
        let format = EventFormat {
            event_type: "SeatBooked",
            event_version,
        };
        SeatBooked::decode(format, payload, &stored).unwrap()
    }

    #[test]
    fn a_full_upcast_takes_the_instant_of_the_booking_from_its_row() {
        let recorded_at = Utc::now();
        let booked = decode(2, SEAT_BOOKED_V2, recorded_at);
        assert_eq!((booked.price_cents, booked.booked_at), (5_090, recorded_at));
    }

    #[test]
    fn an_event_of_version_1_goes_through_both_upcasts() {
        let recorded_at = Utc::now();
        let booked = decode(1, SEAT_BOOKED_V1, recorded_at);
        assert_eq!((booked.price_cents, booked.booked_at), (5_000, recorded_at));
    }
}
