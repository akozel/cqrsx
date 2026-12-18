//! The check of the stored formats of a journal: whether this build reads the formats the journal of an aggregate type
//! holds. [`check_formats`] compares them with the formats the events of the type list (`Events::FORMATS`): one read of
//! the stored formats, no event is read, whatever the size of the journal. It writes nothing; a failed read of the
//! journal is the error of the check.
use crate::{
    domain::{aggregate::Aggregate, event::Events},
    journal::{
        PersistenceError,
        repository::{EventRepository, StoredFormat},
    },
};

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
/// a version or an event type the code does not list; it does not see a payload that does not decode or a step that
/// fails: a reader meets those when it reads the event.
pub async fn check_formats<A: Aggregate>(journal: &impl EventRepository) -> Result<FormatCheck, PersistenceError> {
    journal.stored_formats::<A>().await.map(FormatCheck::of::<A>)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{
            aggregate::Aggregate,
            command::{CommandId, Decide},
            event::{EventFormat, Events, Step, Stored, event},
        },
        journal::{
            feed::{FeedEntry, Position},
            serialized_event::{SerializedEvent, decode_event},
            snapshot::SerializedSnapshot,
        },
        memory::event_repository::MemoryEventRepository,
    };
    use chrono::Utc;
    use proptest::prelude::*;
    use std::collections::{BTreeSet, HashMap};

    #[derive(Debug, Clone, PartialEq, serde::Deserialize)]
    #[event(name = "seat_booked", version = 1, test = false)]
    struct SeatBookedV1 {
        seat: String,
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[event(name = "seat_booked", version = 2, previous = SeatBookedV1, test = false)]
    struct SeatBooked {
        seat: String,
        row: u32,
    }
    impl Step<SeatBookedV1> for SeatBooked {
        fn step(v1: SeatBookedV1, _: &Stored<'_>) -> Self {
            Self { seat: v1.seat, row: 1 }
        }
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[event(name = "show_opened", version = 1, test = false)]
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

    /// An `Events` written by hand: it lists `read` v1 and v2.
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

    /// A journal whose read of the stored formats fails; no other call is made.
    struct FormatsFail;
    impl EventRepository for FormatsFail {
        async fn events<A: Aggregate>(&self, _: &str) -> Result<Vec<SerializedEvent>, PersistenceError> {
            panic!("the check reads only the stored formats")
        }
        async fn events_after<A: Aggregate>(&self, _: &str, _: usize) -> Result<Vec<SerializedEvent>, PersistenceError> {
            panic!("the check reads only the stored formats")
        }
        async fn snapshot<A: Aggregate>(&self, _: &str) -> Result<Option<SerializedSnapshot>, PersistenceError> {
            panic!("the check reads only the stored formats")
        }
        async fn sequence_of_command<A: Aggregate>(&self, _: &str, _: CommandId) -> Result<Option<usize>, PersistenceError> {
            panic!("the check reads only the stored formats")
        }
        async fn persist<A: Aggregate>(
            &self,
            _: &[SerializedEvent],
            _: Option<SerializedSnapshot>,
        ) -> Result<(), PersistenceError> {
            panic!("the check writes nothing")
        }
        async fn feed_after<A: Aggregate>(&self, _: Position, _: usize) -> Result<Vec<FeedEntry>, PersistenceError> {
            panic!("the check reads only the stored formats")
        }
        async fn head<A: Aggregate>(&self) -> Result<Position, PersistenceError> {
            panic!("the check reads only the stored formats")
        }
        async fn aggregate_ids_after<A: Aggregate>(&self, _: &str, _: usize) -> Result<Vec<String>, PersistenceError> {
            panic!("the check reads only the stored formats")
        }
        async fn stored_formats<A: Aggregate>(&self) -> Result<Vec<StoredFormat>, PersistenceError> {
            Err(PersistenceError::Connection("the formats cannot be read".into()))
        }
    }

    #[tokio::test]
    async fn a_failed_read_of_the_stored_formats_is_the_error_of_the_check() {
        let error = check_formats::<Show>(&FormatsFail).await.unwrap_err();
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

        /// The formats the check by formats names are exactly the stored formats the decoder of the journal refuses
        /// (`unknown_format` or `unlisted_format`), and it refuses nothing else in a journal whose listed formats
        /// carry good payloads.
        #[test]
        fn the_format_check_names_exactly_the_formats_the_decoder_refuses(
            picked in proptest::collection::btree_set(0..UNIVERSE.len(), 0..=UNIVERSE.len())
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let by_formats = runtime.block_on(async {
                let journal = MemoryEventRepository::default();
                for (n, index) in picked.iter().enumerate() {
                    let (event_type, event_version, payload) = UNIVERSE[*index];
                    commit::<Show>(&journal, &[show_row(&format!("s-{n}"), 1, event_type, event_version, payload)]).await;
                }
                check_formats::<Show>(&journal).await.unwrap()
            });
            let named: BTreeSet<(String, i32)> = by_formats
                .unreadable
                .iter()
                .map(|format| (format.event_type.clone(), format.event_version))
                .collect();
            let metadata = HashMap::new();
            let stored = Stored {
                aggregate_id: "s",
                sequence: 1,
                command_id: CommandId::generate(),
                correlation_id: CommandId::generate(),
                recorded_at: Utc::now(),
                metadata: &metadata,
            };
            let mut refused: BTreeSet<(String, i32)> = BTreeSet::new();
            for index in &picked {
                let (event_type, event_version, payload) = UNIVERSE[*index];
                let format = EventFormat { event_type, event_version };
                if let Err(error) = decode_event::<ShowEvent>(format, payload, &stored) {
                    prop_assert!(["unknown_format", "unlisted_format"].contains(&error.kind()), "{error:?}");
                    refused.insert((event_type.to_owned(), event_version));
                }
            }
            prop_assert_eq!(&named, &refused);
            prop_assert_eq!(by_formats.stored.len(), picked.len());
        }
    }
}
