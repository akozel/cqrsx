//! Samples of what the journal and the queue store: the events of every version, the state a snapshot holds and the
//! tasks of every format a handler is registered for. A sample is a type, a version and a payload, as a
//! row of the journal or of the queue keeps them; a failed check is a panic (`# Panics` of each function).
#![allow(
    clippy::panic,
    reason = "a test tool: a panic is the failed check (rule 8 of .claude/rules/rust-style.md)"
)]
use crate::{
    domain::{
        aggregate::Aggregate,
        command::CommandId,
        event::{DecodeError, Event, EventFormat, Events, Stored},
    },
    journal::serialized_event::{SerializedEvent, decode_event},
    task::{
        Task, TaskValidationError,
        attempt::{TaskAttempt, TaskDecodeError},
        format::{TaskFormat, TaskFormatError},
    },
};
use chrono::{SubsecRound, Utc};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::HashMap, fmt};
use thiserror::Error;
use uuid::Uuid;

/// The event the journal reads from a row stored as `event_type` v`event_version` with `payload`: through the
/// chain of versions, as every reader of the journal gets it.
pub fn stored_event<E: Events>(event_type: &str, event_version: i32, payload: &str) -> Result<E, DecodeError> {
    let format = EventFormat {
        event_type,
        event_version,
    };
    under_the_envelope_of_a_sample(|stored| decode_event(format, payload, stored))
}

/// Runs `read` with the envelope of a sample: an empty aggregate id, the first sequence, nil command ids, recorded at
/// the Unix epoch, no metadata.
fn under_the_envelope_of_a_sample<T>(read: impl FnOnce(&Stored<'_>) -> T) -> T {
    let metadata = HashMap::new();
    let command_id = CommandId::from(Uuid::nil());
    read(&Stored {
        aggregate_id: "",
        sequence: 1,
        command_id,
        correlation_id: command_id,
        recorded_at: chrono::DateTime::UNIX_EPOCH,
        metadata: &metadata,
    })
}

/// The format `E` writes: its name and its version.
fn own_format<E: Event>() -> EventFormat<'static> {
    EventFormat {
        event_type: E::TYPE,
        event_version: E::VERSION,
    }
}

/// `payload` read as `E` from the stored `format`, through the chain of `E` and under the envelope of a sample.
fn read_event_sample<E: Event>(format: EventFormat<'_>, payload: &str) -> E {
    under_the_envelope_of_a_sample(|stored| E::decode(format, payload, stored)).unwrap_or_else(|error| {
        panic!(
            "the sample of {} v{} does not decode as {}: {error}\nstored events never change: \
             restore the struct of this version and write the change as a new version",
            format.event_type,
            format.event_version,
            std::any::type_name::<E>(),
        )
    })
}

/// Checks the sample of a version of an event: the JSON `sample`, stored under the name and the version of `E`,
/// decodes as `E`. The test of a version the code only reads (a `previous` of another version) calls it.
///
/// A type under `#[event(name = "…", version = N)]` requires the test of its sample: the function `event_sample` of the
/// `mod tests` of its module, `pub(super)` so that the module sees it (or the function its `test = path` names). The
/// sample is written with the version and never changes after it, as the stored events of that version never do.
///
/// # Panics
/// When the sample does not decode: the struct of a version changed after events of it were stored.
///
/// # Examples
/// ```
/// use cqrsx_core::domain::event::event;
/// use serde::Deserialize;
///
/// #[derive(Debug, PartialEq, Deserialize)]
/// #[event(name = "SeatBooked", version = 1)]
/// pub struct SeatBookedV1 {
///     seat: String,
///     price: u32,
/// }
///
/// #[cfg(test)]
/// pub(crate) mod tests {
///     use super::SeatBookedV1;
///     use cqrsx_core::testing::stored::assert_event_sample;
///
///     pub(crate) const SAMPLE_V1: &str = r#"{"seat":"B4","price":80}"#;
///
///     #[test]
///     pub(super) fn event_sample() {
///         assert_event_sample::<SeatBookedV1>(SAMPLE_V1);
///     }
/// }
/// # cqrsx_core::testing::stored::assert_event_sample::<SeatBookedV1>(r#"{"seat":"B4","price":80}"#);
/// ```
#[allow(
    clippy::test_attr_in_doctest,
    reason = "the example is the test module an application writes next to its event"
)]
pub fn assert_event_sample<E: Event>(sample: &str) {
    read_event_sample::<E>(own_format::<E>(), sample);
}

/// Checks the round trip of the sample of the version of an event the code writes: the JSON `sample` decodes as `E`
/// ([`assert_event_sample`]), and the event read from it is written again as the same JSON, whatever the order of
/// its keys. The test `event_sample` of the current version of an event calls it.
///
/// # Panics
/// When the sample does not decode, or when the event is written as another JSON: the struct changed (a field added
/// with a default, renamed, skipped) and the version did not.
///
/// # Examples
/// ```
/// use cqrsx_core::domain::event::event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "ConcertAnnounced", version = 1)]
/// pub struct ConcertAnnounced {
///     artist: String,
/// }
///
/// #[cfg(test)]
/// mod tests {
///     use super::ConcertAnnounced;
///     use cqrsx_core::testing::stored::assert_event_roundtrip;
///
///     #[test]
///     pub(super) fn event_sample() {
///         assert_event_roundtrip::<ConcertAnnounced>(r#"{"artist":"Radiohead"}"#);
///     }
/// }
/// # cqrsx_core::testing::stored::assert_event_roundtrip::<ConcertAnnounced>(r#"{"artist":"Radiohead"}"#);
/// ```
#[allow(
    clippy::test_attr_in_doctest,
    reason = "the example is the test module an application writes next to its event"
)]
pub fn assert_event_roundtrip<E: Event + Serialize>(sample: &str) {
    let expected: Value = serde_json::from_str(sample).unwrap_or_else(|error| panic!("the sample is not JSON: {error}"));
    let event = read_event_sample::<E>(own_format::<E>(), sample);
    let written = serde_json::to_value(&event)
        .unwrap_or_else(|error| panic!("the event {} v{} does not encode to JSON: {error}", E::TYPE, E::VERSION));
    assert!(
        written == expected,
        "the event {} v{} read from its sample is written as another JSON.\nsample:  {expected}\nwritten: {written}\n\
         the struct of the event changed and its version did not: write the change as a new version",
        E::TYPE,
        E::VERSION,
    );
}

/// Checks the upcast from the previous version of an event: the sample `previous`, stored under the previous format of
/// the chain of `E`, reads through the step as the same event as the sample `sample` of `E`. Both are read under the
/// envelope of a sample (recorded at the Unix epoch, no metadata): a step that reads the envelope gets that.
///
/// A type under `#[event(…, previous = Type)]` requires the test of its upcast that calls it: the function
/// `event_upcast` of the `mod tests` of its module, `pub(super)`. The sample of the previous version is the one its own
/// test `event_sample` checks. Each step of a chain is checked once, in the module of the version it leads to.
///
/// # Panics
/// When `E` has no previous version, when a sample does not decode, or when the two events differ: the step does not
/// bring the previous version to the meaning of the current one, or the samples are not of one fact.
///
/// # Examples
/// ```
/// use cqrsx_core::domain::event::event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, PartialEq, Deserialize)]
/// #[event(name = "SeatBooked", version = 1)]
/// pub struct SeatBookedV1 {
///     seat: String,
///     price: u32,
/// }
///
/// #[derive(Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
/// pub struct SeatBooked {
///     seat: String,
///     price_cents: u64,
/// }
///
/// impl From<SeatBookedV1> for SeatBooked {
///     fn from(v1: SeatBookedV1) -> Self {
///         Self { seat: v1.seat, price_cents: u64::from(v1.price) * 100 }
///     }
/// }
///
/// #[cfg(test)]
/// mod tests {
///     use super::SeatBooked;
///     use cqrsx_core::testing::stored::{assert_event_roundtrip, assert_event_upcast};
///
///     const SAMPLE_V1: &str = r#"{"seat":"B4","price":80}"#; // the sample of the test of version 1
///     const SAMPLE_V2: &str = r#"{"seat":"B4","price_cents":8000}"#;
///
///     #[test]
///     pub(super) fn event_sample() {
///         assert_event_roundtrip::<SeatBooked>(SAMPLE_V2);
///     }
///
///     #[test]
///     pub(super) fn event_upcast() {
///         // 80 euros are 8000 cents.
///         assert_event_upcast::<SeatBooked>(SAMPLE_V1, SAMPLE_V2);
///     }
/// }
/// # cqrsx_core::testing::stored::assert_event_upcast::<SeatBooked>(
/// #     r#"{"seat":"B4","price":80}"#,
/// #     r#"{"seat":"B4","price_cents":8000}"#,
/// # );
/// ```
#[allow(
    clippy::test_attr_in_doctest,
    reason = "the example is the test module an application writes next to its event"
)]
pub fn assert_event_upcast<E: Event + PartialEq + fmt::Debug>(previous: &str, sample: &str) {
    let [.., before, _] = E::FORMATS else {
        panic!(
            "{} v{} has no previous version: an upcast is checked on a version that names its `previous`",
            E::TYPE,
            E::VERSION
        )
    };
    let stepped = read_event_sample::<E>(*before, previous);
    let current = read_event_sample::<E>(own_format::<E>(), sample);
    assert!(
        stepped == current,
        "the sample of {} v{} reads through the step as another event than the sample of {} v{}.\nstepped: \
         {stepped:?}\nsample:  {current:?}\nthe step does not keep the meaning of the previous version, or the two \
         samples are not of one fact",
        before.event_type,
        before.event_version,
        E::TYPE,
        E::VERSION,
    );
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
/// An aggregate under `#[aggregate(name = "…", version = N)]` requires the test that calls it: the function `snapshot_sample` of
/// the `mod tests` of its module, `pub(super)` so that the module sees it (or the function its `test = path` names).
/// The sample is written with the first version of the state; the test then tells when the state changes and the
/// version did not.
///
/// # Panics
/// When the version is not `A::STATE_VERSION`, when an event of the history or the sample does not decode, or when
/// the state is another JSON: the type of the state, `apply` or a step of a chain changed, and the version of the
/// state did not.
///
/// # Examples
/// ```
/// use cqrsx_core::domain::{
///     aggregate::{Aggregate, aggregate},
///     command::Decide,
///     event::{Events, event},
/// };
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked", version = 1)]
/// struct SeatBooked {
///     seat: String,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
/// enum ConcertEvent {
///     SeatBooked(SeatBooked),
/// }
///
/// #[derive(Default, Serialize, Deserialize)]
/// struct Concert {
///     booked: Vec<String>,
/// }
///
/// #[aggregate(name = "Concert", version = 1)]
/// impl Aggregate for Concert {
///     type Id = String;
///     type Command = ();
///     type Event = ConcertEvent;
///     type Rejection = std::fmt::Error;
///     type Rules = ();
///
///     fn apply(&mut self, event: ConcertEvent) {
///         match event {
///             ConcertEvent::SeatBooked(booked) => self.booked.push(booked.seat),
///         }
///     }
/// }
/// # impl Decide<Concert> for () {
/// #     fn decide(self, _: &Concert, _: &()) -> Result<ConcertEvent, std::fmt::Error> {
/// #         Err(std::fmt::Error)
/// #     }
/// # }
///
/// #[cfg(test)]
/// mod tests {
///     use super::Concert;
///     use cqrsx_core::testing::stored::assert_snapshot_sample;
///
///     #[test]
///     pub(super) fn snapshot_sample() {
///         assert_snapshot_sample::<Concert>(1, &[("SeatBooked", 1, r#"{"seat":"B4"}"#)], r#"{"booked":["B4"]}"#);
///     }
/// }
/// # use cqrsx_core::testing::stored::assert_snapshot_sample;
/// # assert_eq!((Concert::TYPE, Concert::STATE_VERSION), ("Concert", 1));
/// # assert_snapshot_sample::<Concert>(1, &[("SeatBooked", 1, r#"{"seat":"B4"}"#)], r#"{"booked":["B4"]}"#);
/// ```
#[allow(
    clippy::test_attr_in_doctest,
    reason = "the example shows the test the attribute requires; the doctest calls the check itself"
)]
pub fn assert_snapshot_sample<A: Aggregate>(state_version: i32, history: &[(&str, i32, &str)], sample: &str) {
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
    let decoded: A = serde_json::from_value(expected.clone()).unwrap_or_else(|error| {
        panic!(
            "the sample does not decode into the state of {}: {error}\nthe type of the state changed and the version \
                 of the state did not: raise `STATE_VERSION` of {} and update the sample",
            A::TYPE,
            A::TYPE,
        )
    });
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

/// Why a sample of a stored task does not read as its type ([`stored_task`]).
#[derive(Debug, Error)]
pub enum TaskSampleError {
    /// No task is stored under such a type and version: the type is empty or the version is not positive.
    #[error(transparent)]
    Format(#[from] TaskFormatError),
    /// The payload is not JSON.
    #[error("the payload is not JSON: {0}")]
    NotJson(#[source] serde_json::Error),
    /// The payload is JSON the queue holds for no task: not an object.
    #[error(transparent)]
    Invalid(#[from] TaskValidationError),
    /// The sample is of another format than the type's, or its payload does not decode as the type.
    #[error(transparent)]
    Decode(#[from] TaskDecodeError),
}

/// The task a handler gets from a row of the queue stored as `task_type` v`task_version` with `payload`: read as `T`
/// by the decoder every handler's adapter uses.
pub fn stored_task<T: Task + DeserializeOwned>(task_type: &str, task_version: i32, payload: &str) -> Result<T, TaskSampleError> {
    read_sample::<T>(task_type, task_version, payload).map(|(task, _)| task)
}

/// The task of a sample and the attempt it was read from, built as the queue builds it.
fn read_sample<T: Task + DeserializeOwned>(
    task_type: &str,
    task_version: i32,
    payload: &str,
) -> Result<(T, TaskAttempt), TaskSampleError> {
    let format = TaskFormat::try_new(task_type, task_version)?;
    let payload: Value = serde_json::from_str(payload).map_err(TaskSampleError::NotJson)?;
    let attempt = TaskAttempt::try_new(Uuid::nil(), format, payload, json!({}), 1)?;
    let task = attempt.decode::<T>()?;
    Ok((task, attempt))
}

/// A sample of a stored task: a type, a version and a payload, as a row of the queue keeps them, with the task type
/// that reads it. A task has no chain of versions: every format is read by a type of its own.
#[derive(Clone, Copy)]
pub struct TaskSample<'a> {
    task_type: &'a str,
    task_version: i32,
    payload: &'a str,
    /// The violation of reading, if any, of the sample (type, version, payload) by the type of the sample.
    check: fn(&str, i32, &str) -> Option<String>,
}

// By hand: the check is a function of the type of the sample, which a log line does not need.
impl fmt::Debug for TaskSample<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskSample")
            .field("task_type", &self.task_type)
            .field("task_version", &self.task_version)
            .field("payload", &self.payload)
            .finish_non_exhaustive()
    }
}

impl<'a> TaskSample<'a> {
    /// The sample of a task stored as `task_type` v`task_version` with `payload`, which `T` reads.
    #[must_use]
    pub fn of<T: Task + DeserializeOwned>(task_type: &'a str, task_version: i32, payload: &'a str) -> Self {
        Self {
            task_type,
            task_version,
            payload,
            check: reading_violation::<T>,
        }
    }
}

/// What is wrong with the reading of a sample of a valid format by `T`: the first violation, or none.
fn reading_violation<T: Task + DeserializeOwned>(task_type: &str, task_version: i32, payload: &str) -> Option<String> {
    let sample = format!("the sample {task_type} v{task_version}");
    if task_type != T::TYPE || task_version != T::VERSION {
        return Some(format!(
            "{sample} is read as {} v{}, a type of another format",
            T::TYPE,
            T::VERSION
        ));
    }
    let (task, attempt) = match read_sample::<T>(task_type, task_version, payload) {
        Ok(read) => read,
        Err(error) => return Some(format!("{sample} {}", failure_of_reading(&error))),
    };
    let read_back = match serde_json::to_value(&task) {
        Ok(read_back) => read_back,
        Err(error) => return Some(format!("{sample} does not encode back to JSON: {error}")),
    };
    if &read_back != attempt.payload() {
        return Some(format!(
            "{sample} read back and written again is another JSON.\nsample:    {}\nread back: {read_back}\n\
             the type lost a value of the sample or writes it in another form: a renamed or removed field hidden by a \
             default, or a sample that is not written as the code writes it",
            attempt.payload(),
        ));
    }
    None
}

/// The end of the line of a violation: what is wrong with a sample that does not read.
fn failure_of_reading(error: &TaskSampleError) -> String {
    match error {
        TaskSampleError::Format(error) => format!("is of no task format: {error}"),
        TaskSampleError::NotJson(error) => format!("is not JSON: {error}"),
        TaskSampleError::Invalid(_) => "is not a JSON object: the queue holds no such task".to_owned(),
        TaskSampleError::Decode(error) => format!("does not decode: {error}"),
    }
}

/// Checks the samples of stored tasks against `formats`, the formats the task handlers are registered for
/// (`TaskDispatcher::formats`): every format has a sample, every sample is of a format with a handler, is stored
/// under the format of its type, decodes as the type, and reads back as it was written.
///
/// # Panics
/// Once, naming every violation: first the formats without a sample, then the samples in their order.
pub fn assert_every_task_format_has_a_sample(formats: &[TaskFormat], samples: &[TaskSample<'_>]) {
    let mut violations: Vec<String> = Vec::new();
    for format in formats {
        let has_sample = samples
            .iter()
            .any(|sample| sample.task_type == format.task_type() && sample.task_version == format.task_version());
        if !has_sample {
            violations.push(format!("no sample of the task format {format}"));
        }
    }
    for sample in samples {
        let (task_type, task_version) = (sample.task_type, sample.task_version);
        let format = match TaskFormat::try_new(task_type, task_version) {
            Ok(format) => format,
            Err(error) => {
                violations.push(format!(
                    "the sample {task_type:?} v{task_version} {}",
                    failure_of_reading(&TaskSampleError::from(error))
                ));
                continue;
            }
        };
        if !formats.contains(&format) {
            violations.push(format!("the sample {format} is of a format no handler is registered for"));
        }
        if let Some(violation) = (sample.check)(task_type, task_version, sample.payload) {
            violations.push(violation);
        }
    }
    if !violations.is_empty() {
        panic!(
            "the samples of the stored tasks do not fit the task handlers:\n{}",
            violations.join("\n")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        command::Decide,
        event::{Events, event},
    };
    use crate::worker::{
        TaskHandler, TaskResult,
        adapter::{TaskAdapter, UnreadableTask, json::JsonTaskAdapter},
        context::{Executors, TaskCommand, TaskContext},
    };
    use serde::{Deserialize, Serialize};
    use std::{
        collections::BTreeMap,
        convert::Infallible,
        panic::{self, UnwindSafe},
        sync::{Arc, Mutex},
        time::Duration,
    };

    /// The command of an aggregate that decides nothing: there is none to give.
    pub enum Never {}

    /// A release of the application: `Paid` v1 counts `amount`, v2 counts `cents`, and its step multiplies by `$factor`;
    /// `$drops` says whether a refund to zero removes the till from the state.
    macro_rules! release {
        ($release:ident, $factor:expr, $drops:expr) => {
            mod $release {
                use super::*;

                #[derive(Debug, Clone, PartialEq, Deserialize)]
                #[event(name = "Paid", version = 1, test = false)]
                pub struct PaidV1 {
                    pub till: String,
                    pub amount: i64,
                }

                #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
                #[event(name = "Paid", version = 2, previous = PaidV1, test = false)]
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

                #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
                #[event(name = "Refunded", version = 1, test = false)]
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

    const NOTED: &str = r#"{"Noted":{"text":"hello"}}"#;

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
    fn the_sample_of_a_version_reads_as_its_struct() {
        assert_event_sample::<current::PaidV1>(PAID_V1);
        assert_event_sample::<Paid>(PAID_V2);
        assert_event_sample::<current::Refunded>(REFUNDED_V1);
    }

    #[test]
    fn a_sample_is_read_as_the_version_of_its_struct_only() {
        let message = panic_message(|| assert_event_sample::<Paid>(PAID_V1));
        assert!(message.starts_with("the sample of Paid v2 does not decode as "), "{message}");
    }

    #[test]
    #[should_panic(
        expected = "PaidV1: the payload of Paid v1 does not decode: missing field `amount` at line 1 column 12\n\
                    stored events never change: restore the struct of this version and write the change as a new version"
    )]
    fn a_sample_that_does_not_decode_says_that_stored_events_never_change() {
        assert_event_sample::<current::PaidV1>(r#"{"till":"a"}"#);
    }

    /// A payment with a field added later, with a default: the old sample reads, and the event writes another JSON.
    #[derive(Debug, Serialize, Deserialize)]
    #[event(name = "Tipped", version = 1, test = false)]
    struct Tipped {
        till: String,
        cents: i64,
        #[serde(default)]
        note: String,
    }

    /// An event that does not encode.
    #[derive(Debug, Deserialize)]
    #[event(name = "Unencodable", version = 1, test = false)]
    struct UnencodableEvent {}

    impl Serialize for UnencodableEvent {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("never written"))
        }
    }

    #[test]
    fn the_sample_makes_a_round_trip_whatever_the_order_of_its_keys() {
        assert_event_roundtrip::<Paid>(PAID_V2);
        assert_event_roundtrip::<Paid>(r#"{ "cents": 100, "till": "a" }"#);
    }

    #[test]
    fn a_field_added_with_a_default_is_another_json_written() {
        assert_event_sample::<Tipped>(PAID_V2);
        let message = panic_message(|| assert_event_roundtrip::<Tipped>(PAID_V2));
        assert_eq!(
            message,
            "the event Tipped v1 read from its sample is written as another JSON.\n\
             sample:  {\"till\":\"a\",\"cents\":100}\nwritten: {\"till\":\"a\",\"cents\":100,\"note\":\"\"}\n\
             the struct of the event changed and its version did not: write the change as a new version"
        );
    }

    #[test]
    fn a_round_trip_of_a_sample_that_is_not_json_or_does_not_decode_or_encode_is_named() {
        let message = panic_message(|| assert_event_roundtrip::<Paid>("{"));
        assert!(message.starts_with("the sample is not JSON: "), "{message}");
        let message = panic_message(|| assert_event_roundtrip::<Paid>(PAID_V1));
        assert!(message.starts_with("the sample of Paid v2 does not decode as "), "{message}");
        let message = panic_message(|| assert_event_roundtrip::<UnencodableEvent>("{}"));
        assert_eq!(message, "the event Unencodable v1 does not encode to JSON: never written");
    }

    #[test]
    fn the_upcast_reads_the_sample_of_the_previous_version_as_the_sample_of_the_current_one() {
        assert_event_upcast::<Paid>(PAID_V1, PAID_V2);
    }

    #[test]
    fn another_step_is_another_event_and_both_are_shown() {
        let message = panic_message(|| assert_event_upcast::<other_step::Paid>(PAID_V1, PAID_V2));
        assert_eq!(
            message,
            "the sample of Paid v1 reads through the step as another event than the sample of Paid v2.\n\
             stepped: Paid { till: \"a\", cents: 10 }\nsample:  Paid { till: \"a\", cents: 100 }\n\
             the step does not keep the meaning of the previous version, or the two samples are not of one fact"
        );
    }

    #[test]
    fn an_upcast_is_checked_on_a_version_with_a_previous_one_and_samples_that_decode() {
        let message = panic_message(|| assert_event_upcast::<current::Refunded>(REFUNDED_V1, REFUNDED_V1));
        assert_eq!(
            message,
            "Refunded v1 has no previous version: an upcast is checked on a version that names its `previous`"
        );
        let message = panic_message(|| assert_event_upcast::<Paid>(PAID_V2, PAID_V2));
        assert!(message.starts_with("the sample of Paid v1 does not decode as "), "{message}");
        let message = panic_message(|| assert_event_upcast::<Paid>(PAID_V1, PAID_V1));
        assert!(message.starts_with("the sample of Paid v2 does not decode as "), "{message}");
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
        assert_snapshot_sample::<Till>(1, &SAMPLES, r#"{"totals":{"a":100},"closed":false}"#);
        // The order of the keys of a map is not a difference.
        let two = [("Paid", 2, PAID_V2), ("Paid", 2, r#"{"till":"b","cents":5}"#)];
        assert_snapshot_sample::<Till>(1, &two, r#"{"closed":false,"totals":{"b":5,"a":100}}"#);
        assert_snapshot_sample::<Till>(1, &[], r#"{"totals":{},"closed":false}"#);
        assert_snapshot_sample::<other_apply::Till>(1, &SAMPLES[1..], r#"{"totals":{},"closed":false}"#);
        assert_snapshot_sample::<Till>(1, &SAMPLES[1..], TOTALS);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_snapshot_sample_fails_on_a_field_the_state_does_not_have() {
        assert_snapshot_sample::<Till>(1, &SAMPLES[..2], r#"{"totals":{"a":100},"closed":false,"extra":1}"#);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_snapshot_sample_fails_on_a_default_field_the_sample_lacks() {
        assert_snapshot_sample::<Till>(1, &SAMPLES[..2], r#"{"totals":{"a":100}}"#);
    }

    #[test]
    fn the_snapshot_sample_fails_on_a_sample_that_does_not_decode_and_says_to_raise_the_version() {
        let message = panic_message(|| assert_snapshot_sample::<Till>(1, &SAMPLES, r#"{"totals":"none"}"#));
        assert!(
            message.starts_with("the sample does not decode into the state of till: "),
            "{message}"
        );
        assert!(
            message.ends_with("raise `STATE_VERSION` of till and update the sample"),
            "{message}"
        );
    }

    #[test]
    #[should_panic(expected = "the sample is not JSON")]
    fn the_snapshot_sample_fails_on_a_sample_that_is_not_json() {
        assert_snapshot_sample::<Till>(1, &[], "totals");
    }

    #[test]
    #[should_panic(expected = "the event Paid v1 of the history does not decode")]
    fn the_snapshot_sample_fails_on_an_event_of_the_history_that_does_not_decode() {
        assert_snapshot_sample::<Till>(1, &[("Paid", 1, r#"{"till":"a"}"#)], TOTALS);
    }

    #[test]
    #[should_panic(expected = "the sample is of the state version 2, the aggregate till is at 1")]
    fn the_snapshot_sample_fails_on_another_version_of_the_state() {
        assert_snapshot_sample::<Till>(2, &[], r#"{"totals":{},"closed":false}"#);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_snapshot_sample_fails_on_another_apply() {
        assert_snapshot_sample::<other_apply::Till>(1, &SAMPLES[1..], TOTALS);
    }

    #[test]
    #[should_panic(expected = "fold into another state than the sample")]
    fn the_snapshot_sample_fails_on_another_step() {
        assert_snapshot_sample::<other_step::Till>(1, &SAMPLES[..1], r#"{"totals":{"a":100},"closed":false}"#);
    }

    #[test]
    fn the_snapshot_sample_of_another_step_matches_its_own_factor() {
        assert_snapshot_sample::<other_step::Till>(1, &SAMPLES[..1], r#"{"totals":{"a":10},"closed":false}"#);
    }

    #[test]
    #[should_panic(expected = "read back and written again is another JSON")]
    fn the_snapshot_sample_fails_on_a_state_that_does_not_read_what_it_writes() {
        assert_snapshot_sample::<Skewed>(1, &[("Noted", 1, NOTED)], r#"{"seen":1}"#);
    }

    #[test]
    #[should_panic(expected = "the state of unencodable does not encode to JSON")]
    fn the_snapshot_sample_fails_on_a_state_that_does_not_encode() {
        assert_snapshot_sample::<Unencodable>(1, &[("Noted", 1, NOTED)], r#"{"keyed":{}}"#);
    }

    /// The tasks of the samples below: each type is stored under a format of its own, and the types that share a
    /// format stand for the same task type before and after an edit of its structure.
    macro_rules! task_format {
        ($task:ty, $name:literal, $version:literal) => {
            impl Task for $task {
                const TYPE: &'static str = $name;
                const VERSION: i32 = $version;
            }
        };
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Mail {
        to: String,
        copies: u32,
    }
    task_format!(Mail, "mail", 1);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct MailV2 {
        to: String,
        copies: u32,
    }
    task_format!(MailV2, "mail", 2);

    #[derive(Debug, Serialize, Deserialize)]
    struct Receipt {
        seat: String,
    }
    task_format!(Receipt, "receipt", 1);

    /// `Mail` after an edit of the structure in place: the required field `to` is renamed.
    #[derive(Debug, Serialize, Deserialize)]
    struct MailRenamed {
        recipient: String,
        copies: u32,
    }
    task_format!(MailRenamed, "mail", 1);

    /// `Mail` with `copies` of another type.
    #[derive(Debug, Serialize, Deserialize)]
    struct MailText {
        to: String,
        copies: String,
    }
    task_format!(MailText, "mail", 1);

    /// `to` renamed, and the new field has a default: the old value is lost silently.
    #[derive(Debug, Serialize, Deserialize)]
    struct MailDefaulted {
        #[serde(default)]
        recipient: String,
        copies: u32,
    }
    task_format!(MailDefaulted, "mail", 1);

    /// `to` renamed, and the new field is optional.
    #[derive(Debug, Serialize, Deserialize)]
    struct MailOptional {
        recipient: Option<String>,
        copies: u32,
    }
    task_format!(MailOptional, "mail", 1);

    /// `to` removed, unknown fields ignored.
    #[derive(Debug, Serialize, Deserialize)]
    struct MailDropped {
        copies: u32,
    }
    task_format!(MailDropped, "mail", 1);

    /// `to` removed, unknown fields refused.
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct MailStrict {
        copies: u32,
    }
    task_format!(MailStrict, "mail", 1);

    #[derive(Debug, Serialize, Deserialize)]
    enum Kind {
        Letter,
        Box,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Parcel {
        kind: Kind,
    }
    task_format!(Parcel, "parcel", 1);

    /// `Parcel` whose variant `Letter` is renamed.
    #[derive(Debug, Serialize, Deserialize)]
    enum KindRenamed {
        Envelope,
        Box,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct ParcelRenamed {
        kind: KindRenamed,
    }
    task_format!(ParcelRenamed, "parcel", 1);

    /// `Parcel` whose variants are written in lowercase.
    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum KindLowercase {
        Letter,
        Box,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct ParcelLowercase {
        kind: KindLowercase,
    }
    task_format!(ParcelLowercase, "parcel", 1);

    /// A seat that checks itself on reading: the strict one wants a capital letter.
    #[derive(Debug, Serialize)]
    struct Seat<const STRICT: bool>(String);

    impl<'de, const STRICT: bool> Deserialize<'de> for Seat<STRICT> {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let seat = String::deserialize(deserializer)?;
            if STRICT && !seat.starts_with(|first: char| first.is_ascii_uppercase()) {
                return Err(serde::de::Error::custom("a seat starts with a capital letter"));
            }
            Ok(Self(seat))
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Ticket<const STRICT: bool> {
        seat: Seat<STRICT>,
    }

    impl<const STRICT: bool> Task for Ticket<STRICT> {
        const TYPE: &'static str = "ticket";
        const VERSION: i32 = 1;
    }

    /// A task with an optional field that is not written when empty.
    #[derive(Debug, Serialize, Deserialize)]
    struct Memo {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tag: Option<String>,
    }
    task_format!(Memo, "memo", 1);

    #[derive(Debug, Serialize, Deserialize)]
    struct Count {
        n: u32,
    }
    task_format!(Count, "count", 1);

    #[derive(Debug, Serialize, Deserialize)]
    struct Measure {
        n: f64,
    }
    task_format!(Measure, "measure", 1);

    #[derive(Debug, Serialize, Deserialize)]
    struct Ping {}
    task_format!(Ping, "ping", 1);

    /// A task that reads and cannot be written.
    #[derive(Debug)]
    struct Unwritable;
    task_format!(Unwritable, "unwritable", 1);

    impl Serialize for Unwritable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("refused"))
        }
    }

    impl<'de> Deserialize<'de> for Unwritable {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            serde::de::IgnoredAny::deserialize(deserializer)?;
            Ok(Self)
        }
    }

    const MAIL: &str = r#"{"to":"fox","copies":2}"#;
    const RECEIPT: &str = r#"{"seat":"B4"}"#;

    fn formats<const N: usize>(formats: [TaskFormat; N]) -> Vec<TaskFormat> {
        Vec::from(formats)
    }

    fn mail_formats() -> Vec<TaskFormat> {
        formats([TaskFormat::of::<Mail>(), TaskFormat::of::<Receipt>()])
    }

    fn mail_samples() -> [TaskSample<'static>; 2] {
        [
            TaskSample::of::<Mail>("mail", 1, MAIL),
            TaskSample::of::<Receipt>("receipt", 1, RECEIPT),
        ]
    }

    /// The message of the panic of the check of `samples` against `formats`.
    fn violations(formats: &[TaskFormat], samples: &[TaskSample<'_>]) -> String {
        panic_message(|| assert_every_task_format_has_a_sample(formats, samples))
    }

    /// The lines of the message of a panic after its first line.
    fn lines(message: &str) -> Vec<&str> {
        message.lines().skip(1).collect()
    }

    #[test]
    fn every_format_with_a_sample_that_reads_passes() {
        assert_every_task_format_has_a_sample(&mail_formats(), &mail_samples());
    }

    #[test]
    fn a_task_format_without_a_sample_is_named() {
        let message = violations(&mail_formats(), &mail_samples()[..1]);
        assert_eq!(
            message,
            "the samples of the stored tasks do not fit the task handlers:\nno sample of the task format receipt v1"
        );
        // A sample of another version is no sample of the format.
        let message = violations(
            &formats([TaskFormat::of::<MailV2>()]),
            &[TaskSample::of::<Mail>("mail", 1, MAIL)],
        );
        assert!(message.contains("no sample of the task format mail v2"), "{message}");
    }

    #[test]
    fn a_sample_of_a_format_without_a_handler_is_named() {
        let message = violations(&formats([TaskFormat::of::<Mail>()]), &mail_samples());
        assert_eq!(
            lines(&message),
            ["the sample receipt v1 is of a format no handler is registered for"]
        );
    }

    #[test]
    fn a_sample_stored_under_another_format_than_its_type_names_both() {
        let samples = [
            TaskSample::of::<Mail>("post", 1, MAIL),
            TaskSample::of::<Mail>("mail", 3, MAIL),
        ];
        let message = violations(&formats([TaskFormat::of::<Mail>()]), &samples);
        for line in [
            "no sample of the task format mail v1",
            "the sample post v1 is of a format no handler is registered for",
            "the sample post v1 is read as mail v1, a type of another format",
            "the sample mail v3 is of a format no handler is registered for",
            "the sample mail v3 is read as mail v1, a type of another format",
        ] {
            assert!(message.lines().any(|actual| actual == line), "`{line}` is not in:\n{message}");
        }
    }

    #[test]
    fn a_renamed_required_field_does_not_decode_and_the_message_names_the_format_and_the_field() {
        let message = violations(
            &formats([TaskFormat::of::<MailRenamed>()]),
            &[TaskSample::of::<MailRenamed>("mail", 1, MAIL)],
        );
        assert!(
            message.contains(
                "the sample mail v1 does not decode: the payload of mail v1 does not decode: missing field `recipient`"
            ),
            "{message}"
        );
    }

    #[test]
    fn a_changed_type_of_a_field_does_not_decode() {
        let message = violations(
            &formats([TaskFormat::of::<MailText>()]),
            &[TaskSample::of::<MailText>("mail", 1, MAIL)],
        );
        assert!(message.contains("the sample mail v1 does not decode: "), "{message}");
        assert!(message.contains("invalid type: integer `2`"), "{message}");
    }

    #[test]
    fn a_renamed_field_hidden_by_a_default_or_an_option_reads_but_loses_its_value() {
        let defaulted = violations(
            &formats([TaskFormat::of::<MailDefaulted>()]),
            &[TaskSample::of::<MailDefaulted>("mail", 1, MAIL)],
        );
        let optional = violations(
            &formats([TaskFormat::of::<MailOptional>()]),
            &[TaskSample::of::<MailOptional>("mail", 1, MAIL)],
        );
        for message in [defaulted, optional] {
            assert!(
                message.contains("the sample mail v1 read back and written again is another JSON.\nsample:    {"),
                "{message}"
            );
            assert!(message.contains("\nread back: {"), "{message}");
            assert!(
                message.contains(r#""to":"fox""#) && message.contains(r#""recipient""#),
                "{message}"
            );
            assert!(message.contains("the type lost a value of the sample"), "{message}");
        }
    }

    #[test]
    fn a_removed_field_is_a_lost_value_or_a_refused_one() {
        let ignored = violations(
            &formats([TaskFormat::of::<MailDropped>()]),
            &[TaskSample::of::<MailDropped>("mail", 1, MAIL)],
        );
        assert!(ignored.contains("read back and written again is another JSON"), "{ignored}");
        let refused = violations(
            &formats([TaskFormat::of::<MailStrict>()]),
            &[TaskSample::of::<MailStrict>("mail", 1, MAIL)],
        );
        assert!(refused.contains("the sample mail v1 does not decode: "), "{refused}");
        assert!(refused.contains("unknown field `to`"), "{refused}");
    }

    #[test]
    fn a_renamed_variant_or_another_spelling_of_the_variants_does_not_decode() {
        const PARCEL: &str = r#"{"kind":"Letter"}"#;
        assert_every_task_format_has_a_sample(
            &formats([TaskFormat::of::<Parcel>()]),
            &[TaskSample::of::<Parcel>("parcel", 1, PARCEL)],
        );
        let renamed = violations(
            &formats([TaskFormat::of::<ParcelRenamed>()]),
            &[TaskSample::of::<ParcelRenamed>("parcel", 1, PARCEL)],
        );
        let lowercase = violations(
            &formats([TaskFormat::of::<ParcelLowercase>()]),
            &[TaskSample::of::<ParcelLowercase>("parcel", 1, PARCEL)],
        );
        for message in [renamed, lowercase] {
            assert!(message.contains("the sample parcel v1 does not decode: "), "{message}");
            assert!(message.contains("unknown variant `Letter`"), "{message}");
        }
    }

    #[test]
    fn a_value_that_checks_itself_on_reading_and_became_stricter_does_not_decode() {
        const TICKET: &str = r#"{"seat":"b4"}"#;
        assert_every_task_format_has_a_sample(
            &formats([TaskFormat::of::<Ticket<false>>()]),
            &[TaskSample::of::<Ticket<false>>("ticket", 1, TICKET)],
        );
        let message = violations(
            &formats([TaskFormat::of::<Ticket<true>>()]),
            &[TaskSample::of::<Ticket<true>>("ticket", 1, TICKET)],
        );
        assert!(message.contains("the sample ticket v1 does not decode: "), "{message}");
        assert!(message.contains("a seat starts with a capital letter"), "{message}");
    }

    #[test]
    fn a_sample_that_is_not_json_or_not_an_object_is_named() {
        let samples = [
            TaskSample::of::<Mail>("mail", 1, "to: fox"),
            TaskSample::of::<Mail>("mail", 1, "[]"),
            TaskSample::of::<Mail>("mail", 1, r#""fox""#),
            TaskSample::of::<Mail>("mail", 1, "null"),
        ];
        let message = violations(&formats([TaskFormat::of::<Mail>()]), &samples);
        let lines = lines(&message);
        assert_eq!(lines.len(), 4, "{message}");
        assert!(lines[0].starts_with("the sample mail v1 is not JSON: "), "{message}");
        for line in &lines[1..] {
            assert_eq!(*line, "the sample mail v1 is not a JSON object: the queue holds no such task");
        }
    }

    #[test]
    fn a_sample_of_no_format_is_a_violation_of_the_list_and_not_a_panic_of_its_own() {
        let samples = [
            TaskSample::of::<Mail>("mail", 0, MAIL),
            TaskSample::of::<Mail>("mail", -1, MAIL),
            TaskSample::of::<Mail>("", 1, MAIL),
            TaskSample::of::<Receipt>("receipt", 1, r#"{"seat":5}"#),
        ];
        let message = violations(&mail_formats(), &samples);
        for line in [
            "no sample of the task format mail v1",
            "the sample \"mail\" v0 is of no task format: task version must be positive",
            "the sample \"mail\" v-1 is of no task format: task version must be positive",
            "the sample \"\" v1 is of no task format: task type must not be empty",
        ] {
            assert!(message.lines().any(|actual| actual == line), "`{line}` is not in:\n{message}");
        }
        assert!(message.contains("the sample receipt v1 does not decode: "), "{message}");
    }

    #[test]
    fn two_samples_of_a_format_are_both_checked() {
        const MEMO: &str = r#"{"text":"a"}"#;
        const TAGGED: &str = r#"{"text":"a","tag":"x"}"#;
        let formats = formats([TaskFormat::of::<Memo>()]);
        assert_every_task_format_has_a_sample(
            &formats,
            &[
                TaskSample::of::<Memo>("memo", 1, MEMO),
                TaskSample::of::<Memo>("memo", 1, TAGGED),
            ],
        );
        let message = violations(
            &formats,
            &[
                TaskSample::of::<Memo>("memo", 1, MEMO),
                TaskSample::of::<Memo>("memo", 1, r#"{"text":"a","tag":5}"#),
            ],
        );
        assert_eq!(lines(&message).len(), 1, "{message}");
        assert!(message.contains("the sample memo v1 does not decode: "), "{message}");
        // An empty field that the code writes is a sample of its own that does not read back.
        let message = violations(&formats, &[TaskSample::of::<Memo>("memo", 1, r#"{"text":"a","tag":null}"#)]);
        assert!(message.contains("read back and written again is another JSON"), "{message}");
    }

    #[test]
    fn every_violation_is_named_in_one_panic_formats_first_then_the_samples_in_their_order() {
        let samples = [
            TaskSample::of::<Receipt>("receipt", 1, r#"{"seat":5}"#),
            TaskSample::of::<MailV2>("mail", 2, r#"{"to":"fox","copies":2}"#),
            TaskSample::of::<Mail>("mail", 1, "not json"),
        ];
        let message = violations(&formats([TaskFormat::of::<Mail>(), TaskFormat::of::<Count>()]), &samples);
        let at = |needle: &str| {
            message
                .find(needle)
                .unwrap_or_else(|| panic!("`{needle}` is not in:\n{message}"))
        };
        let positions = [
            at("no sample of the task format count v1"),
            at("the sample receipt v1 is of a format no handler is registered for"),
            at("the sample receipt v1 does not decode: "),
            at("the sample mail v2 is of a format no handler is registered for"),
            at("the sample mail v1 is not JSON: "),
        ];
        assert!(positions.is_sorted(), "{positions:?} in:\n{message}");
        assert!(message.starts_with("the samples of the stored tasks do not fit the task handlers:\n"));
    }

    #[test]
    fn no_formats_and_no_samples_pass_and_samples_without_formats_have_no_handler() {
        assert_every_task_format_has_a_sample(&[], &[]);
        let message = violations(&[], &mail_samples());
        assert_eq!(
            lines(&message),
            [
                "the sample mail v1 is of a format no handler is registered for",
                "the sample receipt v1 is of a format no handler is registered for",
            ]
        );
    }

    #[test]
    fn the_order_of_the_keys_and_the_spaces_of_a_sample_are_not_a_difference() {
        assert_every_task_format_has_a_sample(
            &formats([TaskFormat::of::<Mail>()]),
            &[TaskSample::of::<Mail>("mail", 1, "{ \"copies\": 2,\n  \"to\": \"fox\" }")],
        );
    }

    #[test]
    fn a_number_is_written_as_the_code_writes_it() {
        let count = violations(
            &formats([TaskFormat::of::<Count>()]),
            &[TaskSample::of::<Count>("count", 1, r#"{"n":80.0}"#)],
        );
        assert!(count.contains("the sample count v1 does not decode: "), "{count}");
        let measure = violations(
            &formats([TaskFormat::of::<Measure>()]),
            &[TaskSample::of::<Measure>("measure", 1, r#"{"n":80}"#)],
        );
        assert!(
            measure.contains("the sample measure v1 read back and written again is another JSON"),
            "{measure}"
        );
        assert_every_task_format_has_a_sample(
            &formats([TaskFormat::of::<Measure>()]),
            &[TaskSample::of::<Measure>("measure", 1, r#"{"n":80.0}"#)],
        );
    }

    #[test]
    fn a_task_without_fields_has_the_sample_of_an_empty_object() {
        assert_every_task_format_has_a_sample(
            &formats([TaskFormat::of::<Ping>()]),
            &[TaskSample::of::<Ping>("ping", 1, "{}")],
        );
    }

    #[test]
    fn a_stored_task_reads_through_the_decoder_and_names_why_it_does_not() {
        assert_eq!(
            stored_task::<Mail>("mail", 1, MAIL).unwrap(),
            Mail {
                to: "fox".into(),
                copies: 2
            }
        );
        assert!(matches!(
            stored_task::<Mail>("mail", 2, MAIL),
            Err(TaskSampleError::Decode(TaskDecodeError::OtherFormat { .. }))
        ));
        assert!(matches!(
            stored_task::<Mail>("post", 1, MAIL),
            Err(TaskSampleError::Decode(TaskDecodeError::OtherFormat { .. }))
        ));
        assert!(matches!(
            stored_task::<Mail>("mail", 1, r#"{"to":"fox"}"#),
            Err(TaskSampleError::Decode(TaskDecodeError::Payload { .. }))
        ));
        assert!(matches!(
            stored_task::<Mail>("mail", 1, "to: fox"),
            Err(TaskSampleError::NotJson(_))
        ));
        assert!(matches!(
            stored_task::<Mail>("mail", 1, "[]"),
            Err(TaskSampleError::Invalid(TaskValidationError::PayloadNotObject))
        ));
        assert!(matches!(
            stored_task::<Mail>("", 1, MAIL),
            Err(TaskSampleError::Format(TaskFormatError::EmptyType))
        ));
        assert!(matches!(
            stored_task::<Mail>("mail", 0, MAIL),
            Err(TaskSampleError::Format(TaskFormatError::InvalidVersion))
        ));
    }

    /// A handler that keeps the tasks it gets.
    struct Collecting {
        got: Arc<Mutex<Vec<Mail>>>,
    }

    impl TaskHandler<Mail> for Collecting {
        async fn handle(&self, payload: Mail, _: &TaskContext, _: TaskCommand) -> TaskResult {
            self.got.lock().unwrap().push(payload);
            TaskResult::Done
        }
    }

    /// What the adapter of a handler does with a delivery of `payload` of the format of `Mail`.
    async fn deliver(adapter: &JsonTaskAdapter<Mail, Collecting>, payload: &str) -> Result<TaskResult, UnreadableTask> {
        let payload: Value = serde_json::from_str(payload).unwrap();
        let attempt = TaskAttempt::try_new(Uuid::new_v4(), TaskFormat::of::<Mail>(), payload, json!({}), 1).unwrap();
        let command = TaskCommand::new(&attempt, Executors::default());
        let ctx = TaskContext::new(attempt, Duration::from_secs(1));
        adapter.invoke(&ctx, command).await
    }

    #[tokio::test]
    async fn the_adapter_and_the_tool_read_a_sample_the_same_way() {
        let samples = [
            MAIL,
            r#"{"to":"fox","copies":2,"future":true}"#,
            r#"{"to":"fox"}"#,
            r#"{"to":"fox","copies":"two"}"#,
            r#"{"to":7,"copies":2}"#,
            "{}",
        ];
        let handled = Arc::new(Mutex::new(Vec::new()));
        let adapter = JsonTaskAdapter::<Mail, _>::new(Collecting { got: handled.clone() });
        for payload in samples {
            let before = handled.lock().unwrap().len();
            let result = deliver(&adapter, payload).await;
            let got = handled.lock().unwrap().clone();
            match stored_task::<Mail>("mail", 1, payload) {
                Ok(task) => {
                    assert_eq!(result, Ok(TaskResult::Done), "{payload}");
                    assert_eq!(got.len(), before + 1, "{payload}");
                    assert_eq!(got.last(), Some(&task), "{payload}");
                }
                Err(_) => {
                    assert_eq!(result, Err(UnreadableTask::Payload), "{payload}");
                    assert_eq!(got.len(), before, "{payload}");
                }
            }
        }
        assert_eq!(handled.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn the_tool_shows_the_error_of_serde_and_the_adapter_does_not() {
        let payload = r#"{"to":"fox","copies":"private_two"}"#;
        let message = violations(
            &formats([TaskFormat::of::<Mail>()]),
            &[TaskSample::of::<Mail>("mail", 1, payload)],
        );
        assert!(message.contains("invalid type: string \"private_two\""), "{message}");
        let adapter = JsonTaskAdapter::<Mail, _>::new(Collecting { got: Arc::default() });
        let result = deliver(&adapter, payload).await;
        assert!(!format!("{result:?}").contains("private_"), "{result:?}");
        assert_eq!(result, Err(UnreadableTask::Payload));
        assert_eq!(format!("{result:?}"), "Err(Payload)");
        assert_eq!(UnreadableTask::Payload.to_string(), "invalid task payload");
    }

    #[test]
    fn a_value_that_does_not_write_back_is_named() {
        let message = violations(
            &formats([TaskFormat::of::<Unwritable>()]),
            &[TaskSample::of::<Unwritable>("unwritable", 1, "{}")],
        );
        assert!(
            message.contains("the sample unwritable v1 does not encode back to JSON: refused"),
            "{message}"
        );
    }

    #[test]
    fn a_sample_and_its_errors_describe_themselves() {
        let sample = TaskSample::of::<Mail>("mail", 1, MAIL);
        let debug = format!("{sample:?}");
        assert!(
            debug.starts_with("TaskSample { task_type: \"mail\", task_version: 1, payload: "),
            "{debug}"
        );
        assert!(debug.ends_with(", .. }"), "{debug}");

        let texts = [
            (stored_task::<Mail>("", 1, MAIL), "task type must not be empty"),
            (stored_task::<Mail>("mail", 1, "to: fox"), "the payload is not JSON: "),
            (stored_task::<Mail>("mail", 1, "[]"), "task payload must be a JSON object"),
            (
                stored_task::<Mail>("mail", 2, MAIL),
                "the attempt is not of the format mail v1",
            ),
        ];
        for (result, text) in texts {
            let error = result.unwrap_err();
            assert!(error.to_string().starts_with(text), "{error}");
        }
    }
}
