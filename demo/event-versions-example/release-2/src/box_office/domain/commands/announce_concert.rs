//! `AnnounceConcert`: the organiser opens a concert for booking. The accepted fact is
//! [`ConcertAnnounced`].
use crate::box_office::domain::{Concert, ConcertError, ConcertEvent, events::ConcertAnnounced};
use cqrsx_core::domain::command::{Command, Decide};

#[derive(Debug, Clone, PartialEq, Eq, Command)]
pub struct AnnounceConcert {
    pub title: String,
}

impl Decide<Concert> for AnnounceConcert {
    fn decide(self, concert: &Concert, _: &()) -> Result<ConcertEvent, ConcertError> {
        if concert.is_announced() {
            return Err(ConcertError::AlreadyAnnounced);
        }
        Ok(ConcertEvent::ConcertAnnounced(ConcertAnnounced {
            title: self.title,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::box_office::domain::ConcertCommand;
    use cqrsx_core::testing::framework::TestFramework;

    fn announce() -> ConcertCommand {
        ConcertCommand::AnnounceConcert(AnnounceConcert {
            title: "Radiohead".into(),
        })
    }

    fn announced() -> ConcertEvent {
        ConcertEvent::ConcertAnnounced(ConcertAnnounced {
            title: "Radiohead".into(),
        })
    }

    #[test]
    fn a_new_concert_is_announced() {
        TestFramework::<Concert>::new(())
            .given_no_previous_events()
            .when(announce())
            .then_expect_event(&announced());
    }

    #[test]
    fn a_concert_is_announced_once() {
        TestFramework::<Concert>::new(())
            .given(vec![announced()])
            .when(announce())
            .then_expect_error(&ConcertError::AlreadyAnnounced);
    }
}
