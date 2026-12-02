//! Samples of what the journal stores: the events of every format the code reads and the state a snapshot holds. A
//! sample is a type, a version and a payload, as a row of the journal keeps them; a failed check is a panic (`# Panics`
//! of each function).
#![allow(
    clippy::panic,
    reason = "a test tool: a panic is the failed check (rule 8 of .claude/rules/rust-style.md)"
)]
use crate::{
    domain::{
        aggregate::Aggregate,
        command::CommandId,
        event::{DecodeError, EventFormat, Events, Stored},
    },
    journal::serialized_event::{SerializedEvent, decode_event},
};
use chrono::{SubsecRound, Utc};
use serde_json::Value;
use std::collections::HashMap;
use uuid::Uuid;

/// The event the journal reads from a row stored as `event_type` v`event_version` with `payload`: through the
/// chain of versions, as every reader of the journal gets it.
pub fn stored_event<E: Events>(event_type: &str, event_version: i32, payload: &str) -> Result<E, DecodeError> {
    let metadata = HashMap::new();
    let command_id = CommandId::from(Uuid::nil());
    let stored = Stored {
        aggregate_id: "",
        sequence: 1,
        command_id,
        correlation_id: command_id,
        recorded_at: chrono::DateTime::UNIX_EPOCH,
        metadata: &metadata,
    };
    let format = EventFormat {
        event_type,
        event_version,
    };
    decode_event(format, payload, &stored)
}

/// Checks the samples of stored events of `E`, each a type, a version and a payload: every format `E` lists has a
/// sample, every sample is of a format `E` reads, and every sample decodes.
///
/// # Panics
/// Naming the formats without a sample, the samples of unknown formats and the samples that do not decode.
pub fn assert_every_format_has_a_sample<E: Events>(samples: &[(&str, i32, &str)]) {
    let mut violations: Vec<String> = Vec::new();
    for format in E::FORMATS {
        let has_sample = samples
            .iter()
            .any(|(event_type, event_version, _)| *event_type == format.event_type && *event_version == format.event_version);
        if !has_sample {
            violations.push(format!(
                "no sample of the format {} v{}",
                format.event_type, format.event_version
            ));
        }
    }
    for (event_type, event_version, payload) in samples {
        let format = EventFormat {
            event_type,
            event_version: *event_version,
        };
        if !E::FORMATS.is_empty() && !E::FORMATS.contains(&format) {
            violations.push(format!(
                "the sample {event_type} v{event_version} is of a format the events do not read"
            ));
        } else if let Err(error) = stored_event::<E>(event_type, *event_version, payload) {
            violations.push(format!("the sample {event_type} v{event_version} does not decode: {error}"));
        }
    }
    if !violations.is_empty() {
        panic!(
            "the samples of the stored events do not fit the events:\n{}",
            violations.join("\n")
        );
    }
}

/// The samples as the rows of the journal of the aggregate `aggregate_id` of type `A`, numbered from 1, each under a
/// command id of its own: what `MemoryEventRepository::persist` takes.
pub fn stored_history<A: Aggregate>(aggregate_id: &str, samples: &[(&str, i32, &str)]) -> Vec<SerializedEvent> {
    let mut rows: Vec<SerializedEvent> = Vec::with_capacity(samples.len());
    for (event_type, event_version, payload) in samples {
        let command_id = CommandId::generate();
        rows.push(SerializedEvent {
            aggregate_id: aggregate_id.to_owned(),
            sequence: rows.len() + 1,
            aggregate_type: A::TYPE.to_owned(),
            event_type: (*event_type).to_owned(),
            event_version: *event_version,
            command_id,
            correlation_id: command_id,
            recorded_at: Utc::now().trunc_subsecs(6),
            payload: (*payload).to_owned(),
            metadata: "{}".to_owned(),
        });
    }
    rows
}

/// Checks the sample of a snapshot of `A`: the state that the stored events `history` fold into, each read as
/// every reader of the journal gets it, encodes to the JSON `sample`; the JSON decodes back into that state; and
/// `state_version` is the aggregate's.
///
/// # Panics
/// When the version is not `A::STATE_VERSION`, when an event of the history or the sample does not decode, or when
/// the state is another JSON: the type of the state, `apply` or a step of a chain changed, and the version of the
/// state did not.
pub fn assert_state_sample<A: Aggregate>(state_version: i32, history: &[(&str, i32, &str)], sample: &str) {
    assert!(
        state_version == A::STATE_VERSION,
        "the sample is of the state version {state_version}, the aggregate {} is at {}: update the sample with the version",
        A::TYPE,
        A::STATE_VERSION,
    );
    let mut folded = A::default();
    for row in stored_history::<A>("sample", history) {
        let (event_type, event_version) = (row.event_type.clone(), row.event_version);
        match row.decode::<A>() {
            Ok(envelope) => folded.apply(envelope.payload),
            Err(error) => panic!("the event {event_type} v{event_version} of the history does not decode: {error}"),
        }
    }
    let folded = state_json(&folded);
    let expected: Value = serde_json::from_str(sample).unwrap_or_else(|error| panic!("the sample is not JSON: {error}"));
    let decoded: A = serde_json::from_value(expected.clone())
        .unwrap_or_else(|error| panic!("the sample does not decode into the state of {}: {error}", A::TYPE));
    assert!(
        folded == expected,
        "the events of the history fold into another state than the sample.\nfolded:  {folded}\nsample:  {expected}\n\
         the type of the state, `apply` or a step of a chain changed and the version of the state did not: raise \
         `STATE_VERSION` of {} and update the sample",
        A::TYPE,
    );
    let reencoded = state_json(&decoded);
    assert!(
        reencoded == expected,
        "the sample read back and written again is another JSON.\nsample:   {expected}\nread back: {reencoded}\n\
         the state does not read what it writes: a field is skipped or lacks its value in the sample",
    );
}

/// The state as a JSON value: values compare, whatever the order of the keys of a map.
fn state_json<A: Aggregate>(state: &A) -> Value {
    serde_json::to_value(state).unwrap_or_else(|error| panic!("the state of {} does not encode to JSON: {error}", A::TYPE))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        command::Decide,
        event::{Event, Events},
    };
    use serde::{Deserialize, Serialize};
    use std::{
        collections::BTreeMap,
        convert::Infallible,
        panic::{self, UnwindSafe},
    };

    /// The command of an aggregate that decides nothing: there is none to give.
    pub enum Never {}

    /// A release of the application: `Paid` v1 counts `amount`, v2 counts `cents`, and its step multiplies by `$factor`;
    /// `$drops` says whether a refund to zero removes the till from the state.
    macro_rules! release {
        ($release:ident, $factor:expr, $drops:expr) => {
            mod $release {
                use super::*;

                #[derive(Debug, Clone, PartialEq, Deserialize, Event)]
                #[event(name = "Paid", version = 1)]
                pub struct PaidV1 {
                    pub till: String,
                    pub amount: i64,
                }

                #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
                #[event(name = "Paid", version = 2, previous = PaidV1)]
                pub struct Paid {
                    pub till: String,
                    pub cents: i64,
                }

                impl From<PaidV1> for Paid {
                    fn from(v1: PaidV1) -> Self {
                        Self {
                            till: v1.till,
                            cents: v1.amount * $factor,
                        }
                    }
                }

                #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Event)]
                #[event(name = "Refunded", version = 1)]
                pub struct Refunded {
                    pub till: String,
                    pub cents: i64,
                }

                #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
                pub enum TillEvent {
                    Paid(Paid),
                    Refunded(Refunded),
                }

                #[derive(Debug, Default, Serialize, Deserialize)]
                pub struct Till {
                    pub totals: BTreeMap<String, i64>,
                    #[serde(default)]
                    pub closed: bool,
                }

                impl Aggregate for Till {
                    const TYPE: &'static str = "till";
                    type Id = String;
                    type Command = Never;
                    type Event = TillEvent;
                    type Rejection = Infallible;
                    type Rules = ();
                    fn apply(&mut self, event: TillEvent) {
                        match event {
                            TillEvent::Paid(Paid { till, cents }) => *self.totals.entry(till).or_insert(0) += cents,
                            TillEvent::Refunded(Refunded { till, cents }) => {
                                let total = self.totals.entry(till.clone()).or_insert(0);
                                *total -= cents;
                                if $drops && *total == 0 {
                                    self.totals.remove(&till);
                                }
                            }
                        }
                    }
                }

                impl Decide<Till> for Never {
                    fn decide(self, _: &Till, _: &()) -> Result<TillEvent, Infallible> {
                        match self {}
                    }
                }
            }
        };
    }

    release!(current, 100, false);
    release!(other_step, 10, false);
    release!(other_apply, 100, true);

    use current::{Paid, Till, TillEvent};

    const PAID_V1: &str = r#"{"till":"a","amount":1}"#;
    const PAID_V2: &str = r#"{"till":"a","cents":100}"#;
    const REFUNDED_V1: &str = r#"{"till":"a","cents":100}"#;
    const SAMPLES: [(&str, i32, &str); 3] = [("Paid", 1, PAID_V1), ("Paid", 2, PAID_V2), ("Refunded", 1, REFUNDED_V1)];

    /// Events written by hand: no list of formats.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum Note {
        Noted { text: String },
    }

    impl Events for Note {
        fn event_type(&self) -> &'static str {
            "Noted"
        }
        fn event_version(&self) -> i32 {
            1
        }
    }

    const NOTED: &str = r#"{"Noted":{"text":"hello"}}"#;

    /// A state that does not read what it writes: a field is skipped on reading.
    #[derive(Debug, Default, Serialize, Deserialize)]
    struct Skewed {
        #[serde(skip_deserializing)]
        seen: u32,
    }

    impl Aggregate for Skewed {
        const TYPE: &'static str = "skewed";
        type Id = String;
        type Command = Never;
        type Event = Note;
        type Rejection = Infallible;
        type Rules = ();
        fn apply(&mut self, _: Note) {
            self.seen += 1;
        }
    }

    impl Decide<Skewed> for Never {
        fn decide(self, _: &Skewed, _: &()) -> Result<Note, Infallible> {
            match self {}
        }
    }

    /// A state whose map JSON cannot key.
    #[derive(Debug, Default, Serialize, Deserialize)]
    struct Unencodable {
        keyed: BTreeMap<(i32, i32), i32>,
    }

    impl Aggregate for Unencodable {
        const TYPE: &'static str = "unencodable";
        type Id = String;
        type Command = Never;
        type Event = Note;
        type Rejection = Infallible;
        type Rules = ();
        fn apply(&mut self, _: Note) {
            self.keyed.insert((1, 1), 1);
        }
    }

    impl Decide<Unencodable> for Never {
        fn decide(self, _: &Unencodable, _: &()) -> Result<Note, Infallible> {
            match self {}
        }
    }

    /// The message of the panic of `check`.
    fn panic_message(check: impl FnOnce() + UnwindSafe) -> String {
        let payload = panic::catch_unwind(check).unwrap_err();
        *payload.downcast::<String>().unwrap()
    }

    #[test]
    fn a_stored_event_reads_through_the_chain_and_an_unknown_format_is_refused() {
        let paid = stored_event::<TillEvent>("Paid", 1, PAID_V1).unwrap();
        assert_eq!(
            paid,
            TillEvent::Paid(Paid {
                till: "a".into(),
                cents: 100
            })
        );
        assert_eq!(paid, stored_event::<TillEvent>("Paid", 2, PAID_V2).unwrap());
        let unknown = stored_event::<TillEvent>("Paid", 3, PAID_V2).unwrap_err();
        assert!(
            matches!(unknown, DecodeError::UnknownFormat { event_version: 3, .. }),
            "{unknown:?}"
        );
    }

    #[test]
    fn every_listed_format_with_a_sample_passes() {
        assert_every_format_has_a_sample::<TillEvent>(&SAMPLES);
    }

    #[test]
    #[should_panic(expected = "no sample of the format Paid v2")]
    fn a_format_without_a_sample_is_named() {
        assert_every_format_has_a_sample::<TillEvent>(&[("Paid", 1, PAID_V1), ("Refunded", 1, REFUNDED_V1)]);
    }

    #[test]
    #[should_panic(expected = "the sample Paid v3 is of a format the events do not read")]
    fn a_sample_of_a_format_the_events_do_not_read_is_named() {
        assert_every_format_has_a_sample::<TillEvent>(&[
            ("Paid", 1, PAID_V1),
            ("Paid", 2, PAID_V2),
            ("Paid", 3, PAID_V2),
            ("Refunded", 1, REFUNDED_V1),
        ]);
    }

    #[test]
    #[should_panic(expected = "the sample Paid v1 does not decode: the payload of Paid v1 does not decode")]
    fn a_sample_that_does_not_decode_is_named_with_its_format() {
        assert_every_format_has_a_sample::<TillEvent>(&[
            ("Paid", 1, r#"{"till":"a"}"#),
            ("Paid", 2, PAID_V2),
            ("Refunded", 1, REFUNDED_V1),
        ]);
    }

    #[test]
    fn every_failed_sample_is_named_in_one_run() {
        let message = panic_message(|| {
            assert_every_format_has_a_sample::<TillEvent>(&[
                ("Paid", 1, r#"{"till":"a"}"#),
                ("Paid", 3, PAID_V2),
                ("Refunded", 1, REFUNDED_V1),
            ]);
        });
        for line in [
            "no sample of the format Paid v2",
            "the sample Paid v3 is of a format the events do not read",
            "the sample Paid v1 does not decode: ",
        ] {
            assert!(message.contains(line), "`{line}` is not in:\n{message}");
        }
    }

    #[test]
    fn events_written_by_hand_need_no_sample_per_format_and_their_samples_decode() {
        assert_every_format_has_a_sample::<Note>(&[]);
        assert_every_format_has_a_sample::<Note>(&[("Noted", 1, NOTED)]);
        let message = panic_message(|| assert_every_format_has_a_sample::<Note>(&[("Noted", 2, NOTED)]));
        assert!(message.contains("the sample Noted v2 does not decode: "), "{message}");
        assert!(
            !message.contains("do not read") && !message.contains("no sample"),
            "{message}"
        );
    }

    #[test]
    fn a_stored_history_numbers_its_rows_from_one_under_commands_of_their_own() {
        let rows = stored_history::<Till>("till-1", &SAMPLES);
        assert_eq!(rows.iter().map(|row| row.sequence).collect::<Vec<usize>>(), [1, 2, 3]);
        assert!(
            rows.iter()
                .all(|row| row.aggregate_id == "till-1" && row.aggregate_type == "till" && row.metadata == "{}")
        );
        assert_eq!(
            rows.iter()
                .map(|row| (row.event_type.as_str(), row.event_version, row.payload.as_str()))
                .collect::<Vec<_>>(),
            SAMPLES
        );
        assert!(rows.iter().all(|row| row.command_id == row.correlation_id));
        assert_ne!(rows[0].command_id, rows[1].command_id);
        assert_ne!(rows[1].command_id, rows[2].command_id);
        assert!(stored_history::<Till>("till-1", &[]).is_empty());
    }

    const TOTALS: &str = r#"{"totals":{"a":0},"closed":false}"#;

    #[test]
    fn the_state_the_samples_fold_into_is_its_sample() {
        assert_state_sample::<Till>(1, &SAMPLES, r#"{"totals":{"a":100},"closed":false}"#);
        // The order of the keys of a map is not a difference.
        let two = [("Paid", 2, PAID_V2), ("Paid", 2, r#"{"till":"b","cents":5}"#)];
        assert_state_sample::<Till>(1, &two, r#"{"closed":false,"totals":{"b":5,"a":100}}"#);
        assert_state_sample::<Till>(1, &[], r#"{"totals":{},"closed":false}"#);
        assert_state_sample::<other_apply::Till>(1, &SAMPLES[1..], r#"{"totals":{},"closed":false}"#);
        assert_state_sample::<Till>(1, &SAMPLES[1..], TOTALS);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_state_sample_fails_on_a_field_the_state_does_not_have() {
        assert_state_sample::<Till>(1, &SAMPLES[..2], r#"{"totals":{"a":100},"closed":false,"extra":1}"#);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_state_sample_fails_on_a_default_field_the_sample_lacks() {
        assert_state_sample::<Till>(1, &SAMPLES[..2], r#"{"totals":{"a":100}}"#);
    }

    #[test]
    #[should_panic(expected = "the sample does not decode into the state of till")]
    fn the_state_sample_fails_on_a_sample_that_does_not_decode() {
        assert_state_sample::<Till>(1, &SAMPLES, r#"{"totals":"none"}"#);
    }

    #[test]
    #[should_panic(expected = "the sample is not JSON")]
    fn the_state_sample_fails_on_a_sample_that_is_not_json() {
        assert_state_sample::<Till>(1, &[], "totals");
    }

    #[test]
    #[should_panic(expected = "the event Paid v1 of the history does not decode")]
    fn the_state_sample_fails_on_an_event_of_the_history_that_does_not_decode() {
        assert_state_sample::<Till>(1, &[("Paid", 1, r#"{"till":"a"}"#)], TOTALS);
    }

    #[test]
    #[should_panic(expected = "the sample is of the state version 2, the aggregate till is at 1")]
    fn the_state_sample_fails_on_another_version_of_the_state() {
        assert_state_sample::<Till>(2, &[], r#"{"totals":{},"closed":false}"#);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_state_sample_fails_on_another_apply() {
        assert_state_sample::<other_apply::Till>(1, &SAMPLES[1..], TOTALS);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_state_sample_fails_on_another_step() {
        assert_state_sample::<other_step::Till>(1, &SAMPLES[..1], r#"{"totals":{"a":100},"closed":false}"#);
    }

    #[test]
    fn the_state_sample_of_another_step_matches_its_own_factor() {
        assert_state_sample::<other_step::Till>(1, &SAMPLES[..1], r#"{"totals":{"a":10},"closed":false}"#);
    }

    #[test]
    #[should_panic(expected = "read back and written again is another JSON")]
    fn the_state_sample_fails_on_a_state_that_does_not_read_what_it_writes() {
        assert_state_sample::<Skewed>(1, &[("Noted", 1, NOTED)], r#"{"seen":1}"#);
    }

    #[test]
    #[should_panic(expected = "the state of unencodable does not encode to JSON")]
    fn the_state_sample_fails_on_a_state_that_does_not_encode() {
        assert_state_sample::<Unencodable>(1, &[("Noted", 1, NOTED)], r#"{"keyed":{}}"#);
    }
}
