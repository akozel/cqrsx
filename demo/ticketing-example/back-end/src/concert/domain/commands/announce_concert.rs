//! `AnnounceConcert`: the organiser opens a concert for booking. The accepted fact is
//! [`ConcertAnnounced`].
use crate::{
    concert::domain::{
        Concert, ConcertError, ConcertEvent, ConcertRules, events::ConcertAnnounced,
    },
    shared::domain::venue::VENUE,
};
use chrono::NaiveDate;
use cqrsx_core::domain::command::{Command, Decide};

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct AnnounceConcert {
    pub artist: String,
    pub city: String,
    pub date: NaiveDate,
}

impl Decide<Concert> for AnnounceConcert {
    fn decide(self, concert: &Concert, _: &ConcertRules) -> Result<ConcertEvent, ConcertError> {
        if concert.is_announced() {
            return Err(ConcertError::AlreadyAnnounced);
        }
        Ok(ConcertEvent::ConcertAnnounced(ConcertAnnounced {
            artist: self.artist,
            city: self.city,
            date: self.date,
            capacity: VENUE.capacity(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::concert::domain::{
        Concert, ConcertError,
        test_support::{announce, announced, rules},
    };
    use cqrsx_core::testing::framework::TestFramework;

    #[test]
    fn a_new_concert_is_announced_with_the_capacity_of_the_hall() {
        TestFramework::<Concert>::new(rules())
            .given_no_previous_events()
            .when(announce())
            .then_expect_event(&announced());
    }

    #[test]
    fn a_concert_is_announced_once() {
        TestFramework::<Concert>::new(rules())
            .given(vec![announced()])
            .when(announce())
            .then_expect_error(&ConcertError::AlreadyAnnounced);
    }
}
