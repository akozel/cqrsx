//! ⏳ Time machine: the state of one concert after event `n`, computed from its events alone: the framework's history of
//! the concert reads no snapshot — the point is "this state is stored nowhere".
use crate::{
    concert::domain::{Concert, ConcertEvent},
    shared::{application::StorageError, domain::ConcertId},
};
use chrono::{DateTime, Utc};
use cqrsx_core::domain::{
    aggregate::Aggregate,
    command::CommandId,
    event::{EventEnvelope, Events},
};
use cqrsx_framework::Cqrsx;

/// One event of a concert's history: its place in it, what it was and when it was recorded.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedEvent {
    pub sequence: usize,
    /// The name of the event's kind, as the journal stores it.
    pub event_type: &'static str,
    pub payload: ConcertEvent,
    /// The command that committed the event.
    pub command_id: CommandId,
    /// The first command of the chain the command belongs to.
    pub correlation_id: CommandId,
    /// The instant the attempt that committed the event wrote it.
    pub recorded_at: DateTime<Utc>,
}

impl RecordedEvent {
    fn of(envelope: EventEnvelope<Concert>) -> Self {
        Self {
            sequence: envelope.sequence,
            event_type: envelope.payload.event_type(),
            payload: envelope.payload,
            command_id: envelope.command_id,
            correlation_id: envelope.correlation_id,
            recorded_at: envelope.recorded_at,
        }
    }
}

/// A concert as it was after one of its events.
#[derive(Debug, Clone, PartialEq)]
pub struct ConcertAt {
    pub concert_id: ConcertId,
    /// The state, folded from the events up to `event` alone.
    pub concert: Concert,
    /// The last event the state contains.
    pub event: RecordedEvent,
    /// The sequence of the concert's latest event.
    pub last_sequence: usize,
}

async fn events(cqrsx: &Cqrsx, concert_id: &ConcertId) -> Result<Vec<EventEnvelope<Concert>>, StorageError> {
    cqrsx.history::<Concert>(concert_id).await.map_err(StorageError::new)
}

/// Every event of the concert, in order.
pub async fn timeline(cqrsx: &Cqrsx, concert_id: &ConcertId) -> Result<Vec<RecordedEvent>, StorageError> {
    Ok(events(cqrsx, concert_id).await?.into_iter().map(RecordedEvent::of).collect())
}

/// `None` when the concert has fewer than `sequence` events (or none at all).
pub async fn state_at(cqrsx: &Cqrsx, concert_id: &ConcertId, sequence: usize) -> Result<Option<ConcertAt>, StorageError> {
    let events = events(cqrsx, concert_id).await?;
    let last_sequence = events.last().map(|e| e.sequence).unwrap_or(0);
    if sequence == 0 || sequence > last_sequence {
        return Ok(None);
    }
    let mut concert = Concert::default();
    let mut at = None;
    for event in events {
        if event.sequence > sequence {
            break;
        }
        concert.apply(event.payload.clone());
        at = Some(event);
    }
    Ok(at.map(|event| ConcertAt {
        concert_id: concert_id.clone(),
        concert,
        event: RecordedEvent::of(event),
        last_sequence,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        concert::domain::{
            ConcertCommand,
            commands::{AnnounceConcert, BookSeat},
        },
        shared::domain::FanId,
        testing::test_app,
    };
    use chrono::NaiveDate;
    use cqrsx_core::domain::command::CommandId;
    use uuid::Uuid;

    /// A concert with three events: the announcement and two bookings, with the ids of the commands that made them.
    async fn booked_concert() -> (Cqrsx, ConcertId, Vec<CommandId>) {
        let (cqrsx, _) = test_app().await;
        let concert_id = ConcertId::parse("c-1").unwrap();
        let mut command_ids = Vec::new();
        let announce = AnnounceConcert {
            artist: "A".into(),
            city: "C".into(),
            date: NaiveDate::from_ymd_opt(2026, 11, 21).unwrap(),
        };
        command_ids.push(CommandId::generate());
        cqrsx
            .execute::<Concert>(&concert_id, command_ids[0], ConcertCommand::AnnounceConcert(announce))
            .await
            .unwrap();
        for (seat, fan) in [("A1", "fox"), ("A2", "panda")] {
            let book = BookSeat {
                seat: seat.into(),
                fan_id: FanId::parse(fan).unwrap(),
                fan_name: fan.into(),
                booking_id: Uuid::now_v7(),
            };
            let command_id = CommandId::generate();
            command_ids.push(command_id);
            cqrsx
                .execute::<Concert>(&concert_id, command_id, ConcertCommand::BookSeat(book))
                .await
                .unwrap();
        }
        (cqrsx, concert_id, command_ids)
    }

    #[tokio::test]
    async fn the_timeline_lists_every_event_with_its_place_and_kind() {
        let (cqrsx, concert_id, command_ids) = booked_concert().await;
        let timeline = timeline(&cqrsx, &concert_id).await.unwrap();
        let rows: Vec<(usize, &str)> = timeline.iter().map(|event| (event.sequence, event.event_type)).collect();
        assert_eq!(rows, [(1, "ConcertAnnounced"), (2, "SeatBooked"), (3, "SeatBooked")]);
        assert!(matches!(timeline[0].payload, ConcertEvent::ConcertAnnounced(_)));
        let recorded: Vec<CommandId> = timeline.iter().map(|event| event.command_id).collect();
        assert_eq!(recorded, command_ids, "every event names the command that committed it");
        assert!(
            timeline.iter().all(|event| event.correlation_id == event.command_id),
            "a command of a user starts its chain"
        );
        assert!(timeline.windows(2).all(|pair| pair[0].recorded_at <= pair[1].recorded_at));
        let unknown = ConcertId::parse("c-9").unwrap();
        assert!(super::timeline(&cqrsx, &unknown).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_state_after_an_event_holds_the_events_up_to_it_and_no_more() {
        let (cqrsx, concert_id, _) = booked_concert().await;
        let at = state_at(&cqrsx, &concert_id, 2).await.unwrap().unwrap();
        assert_eq!((at.concert_id.as_str(), at.event.sequence, at.last_sequence), ("c-1", 2, 3));
        assert_eq!(at.concert.bookings().len(), 1);
        assert_eq!(at.event.event_type, "SeatBooked");
        let latest = state_at(&cqrsx, &concert_id, 3).await.unwrap().unwrap();
        assert_eq!(latest.concert.bookings().len(), 2);
        let announced = state_at(&cqrsx, &concert_id, 1).await.unwrap().unwrap();
        assert!(announced.concert.bookings().is_empty() && announced.concert.info().is_some());
    }

    #[tokio::test]
    async fn no_state_exists_before_the_first_event_after_the_last_or_for_an_unknown_concert() {
        let (cqrsx, concert_id, _) = booked_concert().await;
        for sequence in [0, 4] {
            assert_eq!(state_at(&cqrsx, &concert_id, sequence).await.unwrap(), None, "{sequence}");
        }
        let unknown = ConcertId::parse("c-9").unwrap();
        assert_eq!(state_at(&cqrsx, &unknown, 1).await.unwrap(), None);
    }
}
