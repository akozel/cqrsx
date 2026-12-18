//! Fact: a concert is open for booking.
use chrono::NaiveDate;
use cqrsx_core::domain::event::event;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[event(name = "ConcertAnnounced", version = 1)]
pub struct ConcertAnnounced {
    pub artist: String,
    pub city: String,
    pub date: NaiveDate,
    pub capacity: u32,
}

#[cfg(test)]
mod tests {
    use super::ConcertAnnounced;
    use cqrsx_core::testing::stored::assert_event_roundtrip;

    const SAMPLE_V1: &str =
        r#"{"artist":"Radiohead","city":"Tbilisi","date":"2026-11-21","capacity":40}"#;

    #[test]
    pub(super) fn event_sample() {
        assert_event_roundtrip::<ConcertAnnounced>(SAMPLE_V1);
    }
}
