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
mod tests {
    use super::{SeatBooked, v1::tests::SAMPLE_V1};
    use cqrsx_core::testing::stored::{assert_event_roundtrip, assert_event_upcast};

    const SAMPLE_V2: &str = r#"{"seat":"B4","fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price_cents":8000}"#;

    #[test]
    pub(super) fn event_sample() {
        assert_event_roundtrip::<SeatBooked>(SAMPLE_V2);
    }

    #[test]
    pub(super) fn event_upcast() {
        // 80 euros are 8000 cents.
        assert_event_upcast::<SeatBooked>(SAMPLE_V1, SAMPLE_V2);
    }
}

/// An example: the event and its test as they would look in the application before `SeatBooked` version 2, when the
/// price was in whole euros. The documentation shows it; the application does not use it.
#[cfg(test)]
mod release_1 {
    use crate::shared::domain::{FanId, venue::SeatId};
    use cqrsx_core::domain::event::event;
    use serde::{Deserialize, Serialize};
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

    mod tests {
        use super::SeatBooked;
        use cqrsx_core::testing::stored::assert_event_roundtrip;

        const SAMPLE_V1: &str = r#"{"seat":"B4","fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price":80}"#;

        /// Release 1 writes the sample of version 1: the sample is the format of the events it stored.
        #[test]
        pub(super) fn event_sample() {
            assert_event_roundtrip::<SeatBooked>(SAMPLE_V1);
        }
    }
}
