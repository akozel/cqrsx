//! The check of a journal: whether this build reads the journal of an aggregate type. Two questions, two costs.
//!
//! [`check_formats`] compares the stored formats of the journal with the formats the events of the type list
//! (`Events::FORMATS`): one read of the stored formats, no event is read, whatever the size of the journal.
//!
//! [`check_journal`] is the deep question, answered by reading every event: the journal is read from its start to its
//! head, page by page of the feed, and every event is decoded by the same call as the events the readers of the
//! journal take. An event that does not decode is counted and the check goes on.
//!
//! Neither writes anything; a failed read of the journal is the error of the check.
use crate::{
    diagnostics,
    domain::{aggregate::Aggregate, event::Events},
    journal::{
        PersistenceError,
        feed::Position,
        repository::{EventRepository, StoredFormat},
    },
};
use std::collections::BTreeMap;

/// How many unreadable events a check shows; it counts all of them.
pub const UNREADABLE_SHOWN: usize = 20;

/// The events of a page of the feed.
const PAGE: usize = 1000;

/// What a build reads of the stored formats of the journal of one aggregate type, by the formats alone: no event is read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormatCheck {
    pub aggregate_type: &'static str,
    /// Whether the events of the type list their formats (`Events::FORMATS` is not empty). The formats of a type that
    /// lists none are not compared: what a `decode` written by hand reads, only a read of the events tells.
    pub listed: bool,
    /// The stored formats of the type, in the order of the event type by bytes and then the version.
    pub stored: Vec<StoredFormat>,
    /// The stored formats the build does not read: those outside `Events::FORMATS`, in the same order.
    pub unreadable: Vec<StoredFormat>,
}

impl FormatCheck {
    /// The formats `stored` in the journal of `A`, compared with `A::Event::FORMATS`: for a caller that has read them
    /// itself; [`check_formats`] reads them from a journal.
    pub fn of<A: Aggregate>(stored: Vec<StoredFormat>) -> Self {
        let read = <A::Event as Events>::FORMATS;
        let listed = !read.is_empty();
        let unreadable = if listed {
            stored
                .iter()
                .filter(|format| !read.contains(&format.format()))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        Self {
            aggregate_type: A::TYPE,
            listed,
            stored,
            unreadable,
        }
    }

    /// Whether the build reads every stored format it compared.
    pub fn is_readable(&self) -> bool {
        self.unreadable.is_empty()
    }
}

/// Whether this build reads the stored formats of the journal of `A`: each is compared with `A::Event::FORMATS`. One
/// read of the stored formats, no event is read, so the cost follows the number of formats and not of events. It sees
/// a version or an event type the code does not list; it does not see a payload that does not decode, a step that
/// fails or the longest history: [`check_journal`] reads those.
pub async fn check_formats<A: Aggregate>(journal: &impl EventRepository) -> Result<FormatCheck, PersistenceError> {
    journal.stored_formats::<A>().await.map(FormatCheck::of::<A>)
}

/// What a build finds when it reads the whole journal of one aggregate type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalCheck {
    /// The aggregate type whose journal was read.
    pub aggregate_type: &'static str,
    /// The events read.
    pub events: u64,
    /// The stored formats found, in the order of type and version, with the events of each.
    pub formats: Vec<FormatCount>,
    /// The events this build does not decode.
    pub unreadable: u64,
    /// The first of them, at most `UNREADABLE_SHOWN`.
    pub first_unreadable: Vec<UnreadableEvent>,
    /// The aggregate with the most events and how many it has; `None` for an empty journal. What a load reads
    /// when it does not use a snapshot.
    pub longest: Option<LongestHistory>,
}

/// The aggregate with the most events in a journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LongestHistory {
    pub aggregate_id: String,
    pub events: usize,
}

/// A stored format and how many events of the journal have it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormatCount {
    pub event_type: String,
    pub event_version: i32,
    pub events: u64,
}

/// An event this build does not decode, with the place it stands at and the word of the failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnreadableEvent {
    pub aggregate_id: String,
    pub sequence: usize,
    pub event_type: String,
    pub event_version: i32,
    /// The word of [`DecodeError::kind`](crate::domain::event::DecodeError::kind) (`unknown_format`, `payload`, `panic`,
    /// `unlisted_format`); `envelope` for metadata that do not decode.
    pub kind: &'static str,
}

impl JournalCheck {
    /// Whether the build decodes every event it read.
    pub fn is_readable(&self) -> bool {
        self.unreadable == 0
    }
}

/// Reads the journal of `A` from its start to its head, page by page, and decodes every event as every reader of
/// the journal does. It writes nothing. A failed read of the journal is the error; an event that does not decode
/// is counted.
pub async fn check_journal<A: Aggregate>(journal: &impl EventRepository) -> Result<JournalCheck, PersistenceError> {
    check_by_pages::<A>(journal, PAGE).await
}

/// [`check_journal`] with `page` events to a page of the feed.
async fn check_by_pages<A: Aggregate>(journal: &impl EventRepository, page: usize) -> Result<JournalCheck, PersistenceError> {
    // The head read once is the bound: what is committed after it is not part of this check.
    let head = journal.head::<A>().await?;
    let mut check = JournalCheck {
        aggregate_type: A::TYPE,
        events: 0,
        formats: Vec::new(),
        unreadable: 0,
        first_unreadable: Vec::new(),
        longest: None,
    };
    // Per type, per version: the events with that format.
    let mut formats: BTreeMap<String, BTreeMap<i32, u64>> = BTreeMap::new();
    let mut after = Position::START;
    while after < head {
        let entries = journal.feed_after::<A>(after, page).await?;
        let Some(last) = entries.last() else {
            break;
        };
        after = last.position;
        for entry in entries {
            if entry.position > head {
                break;
            }
            let event = entry.event;
            check.events += 1;
            count_format(&mut formats, &event.event_type, event.event_version);
            if check.longest.as_ref().is_none_or(|longest| event.sequence > longest.events) {
                check.longest = Some(LongestHistory {
                    aggregate_id: event.aggregate_id.clone(),
                    events: event.sequence,
                });
            }
            let (aggregate_id, sequence, event_type, event_version) = (
                event.aggregate_id.clone(),
                event.sequence,
                event.event_type.clone(),
                event.event_version,
            );
            let Err(error) = event.decode::<A>() else {
                continue;
            };
            check.unreadable += 1;
            if check.first_unreadable.len() < UNREADABLE_SHOWN {
                let kind = diagnostics::find_decode_error(&error).map_or("envelope", |error| error.kind());
                check.first_unreadable.push(UnreadableEvent {
                    aggregate_id,
                    sequence,
                    event_type,
                    event_version,
                    kind,
                });
            }
        }
    }
    check.formats = formats
        .into_iter()
        .flat_map(|(event_type, versions)| {
            versions.into_iter().map(move |(event_version, events)| FormatCount {
                event_type: event_type.clone(),
                event_version,
                events,
            })
        })
        .collect();
    Ok(check)
}

/// Adds one event of the format `event_type` `event_version`; the name is copied only the first time.
fn count_format(formats: &mut BTreeMap<String, BTreeMap<i32, u64>>, event_type: &str, event_version: i32) {
    if let Some(versions) = formats.get_mut(event_type) {
        *versions.entry(event_version).or_default() += 1;
    } else {
        formats.insert(event_type.to_owned(), BTreeMap::from([(event_version, 1)]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{
            aggregate::Aggregate,
            command::{CommandId, Decide},
            event::{DecodeError, EventFormat, Events, Step, Stored, event},
        },
        journal::{feed::FeedEntry, repository::StoredFormat, serialized_event::SerializedEvent, snapshot::SerializedSnapshot},
        memory::event_repository::MemoryEventRepository,
    };
    use chrono::Utc;
    use proptest::prelude::*;
    use std::{collections::BTreeSet, sync::Mutex};

    #[derive(Debug, Clone, PartialEq, serde::Deserialize)]
    #[event(name = "seat_booked", version = 1)]
    struct SeatBookedV1 {
        seat: String,
    }
    /// The second version of the booking: its step panics on the seat `??`.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[event(name = "seat_booked", version = 2, previous = SeatBookedV1)]
    struct SeatBooked {
        seat: String,
        row: u32,
    }
    impl Step<SeatBookedV1> for SeatBooked {
        fn step(v1: SeatBookedV1, _: &Stored<'_>) -> Self {
            assert!(v1.seat != "??", "a seat the step never saw");
            Self { seat: v1.seat, row: 1 }
        }
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[event(name = "show_opened", version = 1)]
    struct ShowOpened {
        title: String,
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, Events)]
    enum ShowEvent {
        SeatBooked(SeatBooked),
        ShowOpened(ShowOpened),
    }
    #[derive(Debug, thiserror::Error)]
    #[error("never rejected")]
    struct NeverRejected;
    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Show;
    impl Aggregate for Show {
        const TYPE: &'static str = "show";
        type Id = String;
        type Command = ();
        type Event = ShowEvent;
        type Rejection = NeverRejected;
        type Rules = ();
        fn apply(&mut self, _: ShowEvent) {}
    }
    impl Decide<Show> for () {
        fn decide(self, _: &Show, _: &()) -> Result<ShowEvent, NeverRejected> {
            Ok(ShowEvent::ShowOpened(ShowOpened { title: String::new() }))
        }
    }

    /// An `Events` written by hand: it reads `read` v1 and v2 by their stored formats.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Read {
        litres: u64,
    }
    impl Events for Read {
        const FORMATS: &'static [EventFormat<'static>] = &[
            EventFormat {
                event_type: "read",
                event_version: 1,
            },
            EventFormat {
                event_type: "read",
                event_version: 2,
            },
        ];
        fn event_type(&self) -> &'static str {
            "read"
        }
        fn event_version(&self) -> i32 {
            2
        }
        fn decode(format: EventFormat<'_>, payload: &str, _: &Stored<'_>) -> Result<Self, DecodeError> {
            match (format.event_type, format.event_version) {
                ("read", 1 | 2) => serde_json::from_str(payload).map_err(|source| DecodeError::Payload {
                    event_type: "read".into(),
                    event_version: format.event_version,
                    source,
                }),
                _ => Err(DecodeError::unknown(format)),
            }
        }
    }
    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Meter;
    impl Aggregate for Meter {
        const TYPE: &'static str = "meter";
        type Id = String;
        type Command = ();
        type Event = Read;
        type Rejection = NeverRejected;
        type Rules = ();
        fn apply(&mut self, _: Read) {}
    }
    impl Decide<Meter> for () {
        fn decide(self, _: &Meter, _: &()) -> Result<Read, NeverRejected> {
            Ok(Read { litres: 0 })
        }
    }

    fn row(
        aggregate_type: &str,
        id: &str,
        sequence: usize,
        event_type: &str,
        event_version: i32,
        payload: &str,
    ) -> SerializedEvent {
        SerializedEvent {
            aggregate_id: id.into(),
            sequence,
            aggregate_type: aggregate_type.into(),
            event_type: event_type.into(),
            event_version,
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now(),
            payload: payload.into(),
            metadata: "{}".into(),
        }
    }

    fn show_row(id: &str, sequence: usize, event_type: &str, event_version: i32, payload: &str) -> SerializedEvent {
        row("show", id, sequence, event_type, event_version, payload)
    }

    fn booked_v1(id: &str, sequence: usize) -> SerializedEvent {
        show_row(id, sequence, "seat_booked", 1, r#"{"seat":"A1"}"#)
    }

    fn booked_v2(id: &str, sequence: usize) -> SerializedEvent {
        show_row(id, sequence, "seat_booked", 2, r#"{"seat":"A1","row":3}"#)
    }

    fn opened(id: &str, sequence: usize) -> SerializedEvent {
        show_row(id, sequence, "show_opened", 1, r#"{"title":"Hamlet"}"#)
    }

    async fn commit<A: Aggregate>(journal: &MemoryEventRepository, events: &[SerializedEvent]) {
        journal.persist::<A>(events, None).await.unwrap();
    }

    fn format(event_type: &str, event_version: i32, events: u64) -> FormatCount {
        FormatCount {
            event_type: event_type.into(),
            event_version,
            events,
        }
    }

    #[tokio::test]
    async fn the_formats_of_a_journal_are_counted_in_the_order_of_type_and_version() {
        let journal = MemoryEventRepository::default();
        commit::<Show>(&journal, &[opened("hamlet", 1)]).await;
        commit::<Show>(&journal, &[booked_v2("hamlet", 2), booked_v1("lear", 1)]).await;
        commit::<Show>(&journal, &[booked_v1("lear", 2), booked_v1("lear", 3)]).await;
        let check = check_journal::<Show>(&journal).await.unwrap();
        assert_eq!(check.aggregate_type, "show");
        assert_eq!(check.events, 5);
        assert_eq!(
            check.formats,
            vec![
                format("seat_booked", 1, 3),
                format("seat_booked", 2, 1),
                format("show_opened", 1, 1)
            ]
        );
        assert_eq!((check.unreadable, check.first_unreadable.is_empty()), (0, true));
        assert!(check.is_readable());
    }

    #[tokio::test]
    async fn an_event_of_an_unknown_format_is_counted_and_shown_and_the_rest_are_read() {
        let journal = MemoryEventRepository::default();
        commit::<Show>(&journal, &[opened("hamlet", 1), booked_v1("hamlet", 2)]).await;
        commit::<Show>(&journal, &[show_row("hamlet", 3, "seat_booked", 3, "{}")]).await;
        commit::<Show>(&journal, &[booked_v2("hamlet", 4)]).await;
        let check = check_journal::<Show>(&journal).await.unwrap();
        assert_eq!((check.events, check.unreadable), (4, 1));
        assert!(!check.is_readable());
        assert_eq!(
            check.first_unreadable,
            vec![UnreadableEvent {
                aggregate_id: "hamlet".into(),
                sequence: 3,
                event_type: "seat_booked".into(),
                event_version: 3,
                kind: "unknown_format",
            }]
        );
        assert_eq!(
            check.formats,
            vec![
                format("seat_booked", 1, 1),
                format("seat_booked", 2, 1),
                format("seat_booked", 3, 1),
                format("show_opened", 1, 1)
            ]
        );
    }

    #[tokio::test]
    async fn a_payload_and_metadata_that_do_not_decode_are_told_apart() {
        let journal = MemoryEventRepository::default();
        let broken_metadata = SerializedEvent {
            metadata: "not json".into(),
            ..opened("lear", 1)
        };
        commit::<Show>(
            &journal,
            &[show_row("hamlet", 1, "seat_booked", 1, r#"{"price":5}"#), broken_metadata],
        )
        .await;
        let check = check_journal::<Show>(&journal).await.unwrap();
        let kinds: Vec<_> = check
            .first_unreadable
            .iter()
            .map(|event| (event.aggregate_id.as_str(), event.kind))
            .collect();
        assert_eq!(check.unreadable, 2);
        assert_eq!(kinds, vec![("hamlet", "payload"), ("lear", "envelope")]);
    }

    #[tokio::test]
    async fn a_panic_of_a_step_is_counted_and_the_check_goes_on() {
        let journal = MemoryEventRepository::default();
        commit::<Show>(&journal, &[show_row("hamlet", 1, "seat_booked", 1, r#"{"seat":"??"}"#)]).await;
        commit::<Show>(&journal, &[booked_v1("hamlet", 2), opened("lear", 1)]).await;
        let check = check_journal::<Show>(&journal).await.unwrap();
        assert_eq!((check.events, check.unreadable), (3, 1));
        assert_eq!(
            check.first_unreadable,
            vec![UnreadableEvent {
                aggregate_id: "hamlet".into(),
                sequence: 1,
                event_type: "seat_booked".into(),
                event_version: 1,
                kind: "panic",
            }]
        );
        assert_eq!(check.formats, vec![format("seat_booked", 1, 2), format("show_opened", 1, 1)]);
    }

    #[tokio::test]
    async fn every_unreadable_event_is_counted_and_only_the_first_are_shown() {
        let journal = MemoryEventRepository::default();
        let total = UNREADABLE_SHOWN + 5;
        for sequence in 1..=total {
            commit::<Show>(&journal, &[show_row("hamlet", sequence, "seat_booked", 9, "{}")]).await;
        }
        let check = check_journal::<Show>(&journal).await.unwrap();
        assert_eq!((check.events, check.unreadable), (total as u64, total as u64));
        assert_eq!(check.first_unreadable.len(), UNREADABLE_SHOWN);
        let sequences: Vec<usize> = check.first_unreadable.iter().map(|event| event.sequence).collect();
        assert_eq!(sequences, (1..=UNREADABLE_SHOWN).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn an_empty_journal_and_the_events_of_another_type_give_zeros() {
        let journal = MemoryEventRepository::default();
        let empty = check_journal::<Show>(&journal).await.unwrap();
        let zeros = JournalCheck {
            aggregate_type: "show",
            events: 0,
            formats: Vec::new(),
            unreadable: 0,
            first_unreadable: Vec::new(),
            longest: None,
        };
        assert_eq!(empty, zeros);
        commit::<Meter>(&journal, &[row("meter", "main", 1, "read", 2, r#"{"litres":4}"#)]).await;
        assert_eq!(check_journal::<Show>(&journal).await.unwrap(), zeros);
        assert_eq!(check_journal::<Meter>(&journal).await.unwrap().events, 1);
    }

    /// A journal in memory that fails the read of its head, of a page of its feed or of its stored formats, or commits an event just before
    /// the first page is read.
    #[derive(Default)]
    struct Hooked {
        inner: MemoryEventRepository,
        fail_head: bool,
        fail_feed: bool,
        fail_formats: bool,
        before_feed: Mutex<Option<SerializedEvent>>,
    }
    impl EventRepository for Hooked {
        async fn events<A: Aggregate>(&self, _: &str) -> Result<Vec<SerializedEvent>, PersistenceError> {
            panic!("the check of a journal reads only its head and its feed")
        }
        async fn events_after<A: Aggregate>(&self, _: &str, _: usize) -> Result<Vec<SerializedEvent>, PersistenceError> {
            panic!("the check of a journal reads only its head and its feed")
        }
        async fn snapshot<A: Aggregate>(&self, _: &str) -> Result<Option<SerializedSnapshot>, PersistenceError> {
            panic!("the check of a journal reads no snapshot")
        }
        async fn sequence_of_command<A: Aggregate>(&self, _: &str, _: CommandId) -> Result<Option<usize>, PersistenceError> {
            panic!("the check of a journal looks no command up")
        }
        async fn persist<A: Aggregate>(
            &self,
            _: &[SerializedEvent],
            _: Option<SerializedSnapshot>,
        ) -> Result<(), PersistenceError> {
            panic!("the check of a journal writes nothing")
        }
        async fn feed_after<A: Aggregate>(&self, after: Position, limit: usize) -> Result<Vec<FeedEntry>, PersistenceError> {
            if self.fail_feed {
                return Err(PersistenceError::Connection("the page cannot be read".into()));
            }
            let late = self.before_feed.lock().unwrap().take();
            if let Some(event) = late {
                self.inner.persist::<A>(&[event], None).await?;
            }
            self.inner.feed_after::<A>(after, limit).await
        }
        async fn head<A: Aggregate>(&self) -> Result<Position, PersistenceError> {
            if self.fail_head {
                return Err(PersistenceError::Connection("the head cannot be read".into()));
            }
            self.inner.head::<A>().await
        }
        async fn aggregate_ids_after<A: Aggregate>(&self, _: &str, _: usize) -> Result<Vec<String>, PersistenceError> {
            panic!("the check of a journal lists no aggregates")
        }
        async fn stored_formats<A: Aggregate>(&self) -> Result<Vec<StoredFormat>, PersistenceError> {
            if self.fail_formats {
                return Err(PersistenceError::Connection("the formats cannot be read".into()));
            }
            self.inner.stored_formats::<A>().await
        }
    }

    #[tokio::test]
    async fn a_failed_read_of_a_page_is_the_error_of_the_check() {
        let mut journal = Hooked::default();
        commit::<Show>(&journal.inner, &[opened("hamlet", 1)]).await;
        journal.fail_feed = true;
        let error = check_journal::<Show>(&journal).await.unwrap_err();
        assert!(matches!(error, PersistenceError::Connection(_)));
        assert_eq!(error.to_string(), "the page cannot be read");
        journal.fail_feed = false;
        journal.fail_head = true;
        let error = check_journal::<Show>(&journal).await.unwrap_err();
        assert_eq!(error.to_string(), "the head cannot be read");
    }

    #[tokio::test]
    async fn a_journal_longer_than_a_page_counts_every_event_once() {
        let journal = MemoryEventRepository::default();
        // Commits of one, three and two events; a page of two events ends inside the commit of three.
        commit::<Show>(&journal, &[opened("hamlet", 1)]).await;
        commit::<Show>(
            &journal,
            &[booked_v1("hamlet", 2), booked_v1("lear", 1), booked_v2("lear", 2)],
        )
        .await;
        commit::<Show>(&journal, &[booked_v2("hamlet", 3), opened("othello", 1)]).await;
        for page in 1..=7 {
            let check = check_by_pages::<Show>(&journal, page).await.unwrap();
            assert_eq!(check.events, 6, "page {page}");
            assert_eq!(
                check.formats,
                vec![
                    format("seat_booked", 1, 2),
                    format("seat_booked", 2, 2),
                    format("show_opened", 1, 2)
                ],
                "page {page}"
            );
            assert!(check.is_readable());
        }
    }

    #[tokio::test]
    async fn events_written_by_hand_are_counted_by_their_stored_columns() {
        let journal = MemoryEventRepository::default();
        let read = |sequence, version, payload| row("meter", "main", sequence, "read", version, payload);
        commit::<Meter>(
            &journal,
            &[
                read(1, 1, r#"{"litres":1}"#),
                read(2, 2, r#"{"litres":2}"#),
                read(3, 2, r#"{"litres":"many"}"#),
                read(4, 4, "{}"),
            ],
        )
        .await;
        let check = check_journal::<Meter>(&journal).await.unwrap();
        assert_eq!(
            check.formats,
            vec![format("read", 1, 1), format("read", 2, 2), format("read", 4, 1)]
        );
        let kinds: Vec<_> = check
            .first_unreadable
            .iter()
            .map(|event| (event.sequence, event.kind))
            .collect();
        assert_eq!(kinds, vec![(3, "payload"), (4, "unknown_format")]);
    }

    #[tokio::test]
    async fn the_longest_history_is_named_with_its_aggregate() {
        let journal = Hooked::default();
        commit::<Show>(&journal.inner, &[opened("hamlet", 1), opened("lear", 1)]).await;
        commit::<Show>(&journal.inner, &[booked_v2("lear", 2), booked_v2("hamlet", 2)]).await;
        commit::<Show>(&journal.inner, &[booked_v2("lear", 3), booked_v2("othello", 1)]).await;
        // Committed after the head was read: the check does not count it, and it would make `hamlet` the longest.
        *journal.before_feed.lock().unwrap() = Some(booked_v2("hamlet", 3));
        let check = check_journal::<Show>(&journal).await.unwrap();
        assert_eq!(check.events, 6);
        assert_eq!(
            check.longest,
            Some(LongestHistory {
                aggregate_id: "lear".into(),
                events: 3
            })
        );
        // Two histories as long: the first one met is named.
        let journal = MemoryEventRepository::default();
        commit::<Show>(&journal, &[opened("lear", 1), opened("hamlet", 1)]).await;
        let check = check_journal::<Show>(&journal).await.unwrap();
        assert_eq!(
            check.longest.map(|longest| (longest.aggregate_id, longest.events)),
            Some(("hamlet".into(), 1))
        );
    }

    /// The events of an aggregate type without variants: they list no format and decode nothing.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, Events)]
    enum Never {}
    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Void;
    impl Aggregate for Void {
        const TYPE: &'static str = "void";
        type Id = String;
        type Command = ();
        type Event = Never;
        type Rejection = NeverRejected;
        type Rules = ();
        fn apply(&mut self, event: Never) {
            match event {}
        }
    }
    impl Decide<Void> for () {
        fn decide(self, _: &Void, _: &()) -> Result<Never, NeverRejected> {
            Err(NeverRejected)
        }
    }

    /// An `Events` written by hand that lists no format: it reads whatever its `decode` accepts.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Loose {
        n: u8,
    }
    impl Events for Loose {
        fn event_type(&self) -> &'static str {
            "loose"
        }
        fn event_version(&self) -> i32 {
            1
        }
    }
    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Free;
    impl Aggregate for Free {
        const TYPE: &'static str = "free";
        type Id = String;
        type Command = ();
        type Event = Loose;
        type Rejection = NeverRejected;
        type Rules = ();
        fn apply(&mut self, _: Loose) {}
    }
    impl Decide<Free> for () {
        fn decide(self, _: &Free, _: &()) -> Result<Loose, NeverRejected> {
            Ok(Loose { n: 0 })
        }
    }

    /// An `Events` written by hand that lists `x` v1 and v3 and has no v2.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Gappy {
        n: u8,
    }
    impl Events for Gappy {
        const FORMATS: &'static [EventFormat<'static>] = &[
            EventFormat {
                event_type: "x",
                event_version: 1,
            },
            EventFormat {
                event_type: "x",
                event_version: 3,
            },
        ];
        fn event_type(&self) -> &'static str {
            "x"
        }
        fn event_version(&self) -> i32 {
            3
        }
    }
    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Gap;
    impl Aggregate for Gap {
        const TYPE: &'static str = "gap";
        type Id = String;
        type Command = ();
        type Event = Gappy;
        type Rejection = NeverRejected;
        type Rules = ();
        fn apply(&mut self, _: Gappy) {}
    }
    impl Decide<Gap> for () {
        fn decide(self, _: &Gap, _: &()) -> Result<Gappy, NeverRejected> {
            Ok(Gappy { n: 0 })
        }
    }

    fn stored(event_type: &str, event_version: i32) -> StoredFormat {
        StoredFormat {
            event_type: event_type.into(),
            event_version,
        }
    }

    #[tokio::test]
    async fn every_stored_format_the_events_list_is_readable() {
        let journal = MemoryEventRepository::default();
        let empty = check_formats::<Show>(&journal).await.unwrap();
        assert_eq!(
            empty,
            FormatCheck {
                aggregate_type: "show",
                listed: true,
                stored: Vec::new(),
                unreadable: Vec::new()
            }
        );
        assert!(empty.is_readable());
        // Part of the list is stored: the formats the journal lacks (`show_opened`, `seat_booked` v2) change nothing.
        commit::<Show>(&journal, &[booked_v1("hamlet", 1), booked_v1("lear", 1)]).await;
        commit::<Show>(&journal, &[booked_v1("hamlet", 2)]).await;
        let check = check_formats::<Show>(&journal).await.unwrap();
        assert_eq!(check.aggregate_type, "show");
        assert!(check.listed && check.is_readable());
        assert_eq!(check.stored, vec![stored("seat_booked", 1)]);
        assert!(check.unreadable.is_empty());
        commit::<Show>(&journal, &[booked_v2("lear", 2), opened("othello", 1)]).await;
        let check = check_formats::<Show>(&journal).await.unwrap();
        assert_eq!(
            check.stored,
            vec![stored("seat_booked", 1), stored("seat_booked", 2), stored("show_opened", 1)]
        );
        assert!(check.is_readable());
        // The events of another aggregate type are not this type's formats.
        commit::<Meter>(&journal, &[row("meter", "main", 1, "read", 9, "{}")]).await;
        assert_eq!(check_formats::<Show>(&journal).await.unwrap().stored.len(), 3);
        assert_eq!(
            check_formats::<Meter>(&journal).await.unwrap().stored,
            vec![stored("read", 9)]
        );
    }

    #[tokio::test]
    async fn a_version_above_the_code_and_an_unknown_type_are_named_in_the_order_of_type_and_version() {
        let journal = MemoryEventRepository::default();
        commit::<Show>(&journal, &[booked_v1("hamlet", 1), opened("hamlet", 2)]).await;
        commit::<Show>(
            &journal,
            &[
                show_row("hamlet", 3, "show_opened", 2, "{}"),
                show_row("hamlet", 4, "seat_booked", 4, "{}"),
                show_row("hamlet", 5, "seat_booked", 3, "{}"),
                show_row("hamlet", 6, "ghost", 1, "{}"),
            ],
        )
        .await;
        let check = check_formats::<Show>(&journal).await.unwrap();
        assert!(!check.is_readable());
        assert_eq!(
            check.unreadable,
            vec![
                stored("ghost", 1),
                stored("seat_booked", 3),
                stored("seat_booked", 4),
                stored("show_opened", 2)
            ]
        );
        assert_eq!(check.stored.len(), 6, "the readable formats stay in `stored`");
        assert!(!check.unreadable.contains(&stored("seat_booked", 1)));
        // One unreadable format alone, a version below the list.
        let journal = MemoryEventRepository::default();
        commit::<Show>(&journal, &[show_row("hamlet", 1, "seat_booked", 0, "{}")]).await;
        assert_eq!(
            check_formats::<Show>(&journal).await.unwrap().unreadable,
            vec![stored("seat_booked", 0)]
        );
    }

    #[tokio::test]
    async fn events_that_list_no_formats_are_not_compared() {
        // An `Events` written by hand without `FORMATS` and a derived enum without variants: both list nothing.
        assert!(Loose::FORMATS.is_empty() && Never::FORMATS.is_empty());
        let journal = MemoryEventRepository::default();
        commit::<Free>(
            &journal,
            &[
                row("free", "a", 1, "anything", 1, r#"{"n":1}"#),
                row("free", "a", 2, "other", 7, "{}"),
            ],
        )
        .await;
        commit::<Void>(
            &journal,
            &[
                row("void", "a", 1, "anything", 1, "{}"),
                row("void", "a", 2, "other", 7, "{}"),
            ],
        )
        .await;
        for check in [
            check_formats::<Free>(&journal).await.unwrap(),
            check_formats::<Void>(&journal).await.unwrap(),
        ] {
            assert!(!check.listed);
            assert!(check.is_readable());
            assert_eq!(check.stored, vec![stored("anything", 1), stored("other", 7)]);
        }
        // The known edge of the check: for a derived enum without variants the full read names every event.
        let full = check_journal::<Void>(&journal).await.unwrap();
        assert_eq!(full.unreadable, 2);
        assert!(full.first_unreadable.iter().all(|event| event.kind == "unknown_format"));
    }

    /// The derive refuses a chain with a gap (the previous version of an event is exactly one less), so only an
    /// `Events` written by hand can list `x` v1 and v3 without v2.
    #[tokio::test]
    async fn a_list_written_by_hand_without_a_lower_version_names_it() {
        let journal = MemoryEventRepository::default();
        let write = |sequence, version| row("gap", "g", sequence, "x", version, r#"{"n":1}"#);
        commit::<Gap>(&journal, &[write(1, 1), write(2, 2), write(3, 3)]).await;
        let check = check_formats::<Gap>(&journal).await.unwrap();
        assert!(check.listed);
        assert_eq!(check.unreadable, vec![stored("x", 2)]);
        assert_eq!(check.stored, vec![stored("x", 1), stored("x", 2), stored("x", 3)]);
    }

    #[tokio::test]
    async fn a_failed_read_of_the_stored_formats_is_the_error_of_the_check() {
        let journal = Hooked {
            fail_formats: true,
            ..Hooked::default()
        };
        let error = check_formats::<Show>(&journal).await.unwrap_err();
        assert!(matches!(error, PersistenceError::Connection(_)));
        assert_eq!(error.to_string(), "the formats cannot be read");
    }

    #[test]
    fn a_stored_format_is_the_format_of_the_code() {
        assert_eq!(
            stored("seat_booked", 2).format(),
            EventFormat {
                event_type: "seat_booked",
                event_version: 2
            }
        );
    }

    /// Every format a case of the proof below may store: the list of `Show`, versions above it, an event type the code
    /// does not know. The payload is the one a listed format decodes.
    const UNIVERSE: &[(&str, i32, &str)] = &[
        ("seat_booked", 1, r#"{"seat":"A1"}"#),
        ("seat_booked", 2, r#"{"seat":"A1","row":3}"#),
        ("show_opened", 1, r#"{"title":"Hamlet"}"#),
        ("seat_booked", 3, "{}"),
        ("seat_booked", 4, "{}"),
        ("show_opened", 2, "{}"),
        ("ghost", 1, "{}"),
        ("ghost", 2, "{}"),
        ("phantom", 1, "{}"),
        ("phantom", 2, "{}"),
    ];

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// The formats the check by formats names are exactly the formats the full read cannot decode, and the full
        /// read finds nothing else wrong in a journal whose listed formats carry good payloads.
        #[test]
        fn the_format_check_names_exactly_what_the_full_read_does_not_read(
            picked in proptest::collection::btree_set(0..UNIVERSE.len(), 0..=UNIVERSE.len())
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let (by_formats, by_events) = runtime.block_on(async {
                let journal = MemoryEventRepository::default();
                for (n, index) in picked.iter().enumerate() {
                    let (event_type, event_version, payload) = UNIVERSE[*index];
                    commit::<Show>(&journal, &[show_row(&format!("s-{n}"), 1, event_type, event_version, payload)]).await;
                }
                (
                    check_formats::<Show>(&journal).await.unwrap(),
                    check_journal::<Show>(&journal).await.unwrap(),
                )
            });
            let named: BTreeSet<(String, i32)> = by_formats
                .unreadable
                .iter()
                .map(|format| (format.event_type.clone(), format.event_version))
                .collect();
            let unread: BTreeSet<(String, i32)> = by_events
                .first_unreadable
                .iter()
                .inspect(|event| assert!(["unknown_format", "unlisted_format"].contains(&event.kind), "{event:?}"))
                .map(|event| (event.event_type.clone(), event.event_version))
                .collect();
            prop_assert_eq!(&named, &unread);
            prop_assert_eq!(by_events.unreadable, by_formats.unreadable.len() as u64);
            prop_assert_eq!(by_formats.stored.len(), picked.len());
        }
    }
}
