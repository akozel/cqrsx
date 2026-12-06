//! A task as data: what a command publishes with its events and what a delivery attempt carries.
//!
//! Business sequencing belongs to aggregate transitions. A task represents one
//! repeat-safe operation; delivery may be concurrent, out of order and repeated. Running tasks is the work of the
//! `worker` module.
pub mod attempt;
pub mod format;
pub mod policy;

use crate::task::format::TaskFormat;
use chrono::{DateTime, Utc};
pub use cqrsx_macros::task;
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::{num::NonZeroU16, time::Duration};
use thiserror::Error;
use uuid::Uuid;

/// Versioned wire DTO. Retain supported versions while queued work exists.
///
/// The type and the version are stored with every queued task and route it to its handler, so they never
/// change for a payload's shape; `#[task(name = "…", version = N)]` writes them for its type.
///
/// ```
/// use cqrsx_core::task::{NewTask, Task, format::TaskFormat, task};
/// use serde::Serialize;
///
/// #[derive(Serialize)]
/// #[task(name = "send_e_ticket", version = 2)]
/// struct SendETicket {
///     seat: String,
/// }
///
/// assert_eq!((SendETicket::TYPE, SendETicket::VERSION), ("send_e_ticket", 2));
/// assert_eq!(TaskFormat::of::<SendETicket>().to_string(), "send_e_ticket v2");
/// let task = NewTask::try_new(SendETicket { seat: "B4".into() }).unwrap();
/// assert_eq!(task.payload()["seat"], "B4");
/// ```
///
/// The type is the body of the task and nothing else. What an application says of a task besides its body (a tenant,
/// a trace id) is the task's metadata, given where the task is planned
/// ([`Then::with_metadata`](crate::reactions::Then::with_metadata), [`NewTask::with_metadata`]) and read by the handler
/// from the metadata of its attempt.
///
/// A version is positive, as [`TaskFormat::try_new`] requires; the attribute refuses another at compile time:
///
/// ```compile_fail
/// # use cqrsx_core::task::task;
/// # use serde::Serialize;
/// #[derive(Serialize)]
/// #[task(name = "send_e_ticket", version = 0)]
/// struct SendETicket {
///     seat: String,
/// }
/// ```
///
/// A `Task` written by hand is checked when its format is taken ([`TaskFormat::of`]), so `cargo build` refuses
/// a version below 1 there:
///
/// ```compile_fail,E0080
/// use cqrsx_core::task::{Task, format::TaskFormat};
/// use serde::Serialize;
///
/// #[derive(Serialize)]
/// struct SendETicket {}
///
/// impl Task for SendETicket {
///     const TYPE: &'static str = "send_e_ticket";
///     const VERSION: i32 = 0;
/// }
///
/// fn main() {
///     println!("{}", TaskFormat::of::<SendETicket>());
/// }
/// ```
pub trait Task: Serialize {
    const TYPE: &'static str;
    const VERSION: i32;
}

/// The attempt budget of a task that sets none of its own: no [`with_max_attempts`](NewTask::with_max_attempts) and
/// a policy of its type that sets none (`TaskPolicy::default()` holds this value).
pub const DEFAULT_MAX_ATTEMPTS: NonZeroU16 = NonZeroU16::new(10).unwrap();

/// When a task becomes eligible: at once, after a delay from the commit or at a time. Built by [`now`](Self::now),
/// [`after`](Self::after) (the one that can refuse) or [`at`](Self::at).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskSchedule {
    kind: ScheduleKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScheduleKind {
    Now,
    After(Duration),
    At(DateTime<Utc>),
}

impl Default for TaskSchedule {
    fn default() -> Self {
        Self::now()
    }
}

impl TaskSchedule {
    /// Eligible at once.
    pub fn now() -> Self {
        Self { kind: ScheduleKind::Now }
    }

    /// Eligible `delay` after the commit. Refused when the delay in milliseconds does not fit a 64-bit integer.
    pub fn after(delay: Duration) -> Result<Self, TaskValidationError> {
        if delay.as_millis() > i64::MAX as u128 {
            return Err(TaskValidationError::DelayTooLong);
        }
        Ok(Self {
            kind: ScheduleKind::After(delay),
        })
    }

    /// Eligible at the time `at`.
    pub fn at(at: DateTime<Utc>) -> Self {
        Self {
            kind: ScheduleKind::At(at),
        }
    }

    /// The delay after the commit, for a schedule built by [`after`](Self::after).
    pub fn delay(&self) -> Option<Duration> {
        match self.kind {
            ScheduleKind::After(delay) => Some(delay),
            ScheduleKind::Now | ScheduleKind::At(_) => None,
        }
    }

    /// The time, for a schedule built by [`at`](Self::at).
    pub fn time(&self) -> Option<DateTime<Utc>> {
        match self.kind {
            ScheduleKind::At(at) => Some(at),
            ScheduleKind::Now | ScheduleKind::After(_) => None,
        }
    }
}

/// A durable follow-up a command publishes with its events: a versioned payload, metadata, an initial
/// schedule and a claim limit. Its id is random (v4); the core replaces it with an id derived from the
/// command's causation when it plans the task (`Causation::task_id`).
#[derive(Clone, Debug, PartialEq)]
pub struct NewTask {
    id: Uuid,
    format: TaskFormat,
    payload: Value,
    metadata: Value,
    schedule: TaskSchedule,
    max_attempts: NonZeroU16,
}
impl NewTask {
    /// A task of `payload`, its body. Refused when the payload does not serialize to a JSON object.
    pub fn try_new<T: Task>(payload: T) -> Result<Self, TaskValidationError> {
        Self::from_payload(
            TaskFormat::of::<T>(),
            serde_json::to_value(payload).map_err(|_| TaskValidationError::Serialization)?,
        )
    }
    /// Dynamic producers must still supply an object and a validated format.
    pub fn from_payload(format: TaskFormat, payload: Value) -> Result<Self, TaskValidationError> {
        validate_payload(&payload)?;
        Ok(Self {
            id: Uuid::new_v4(),
            format,
            payload,
            metadata: json!({}),
            schedule: TaskSchedule::now(),
            max_attempts: DEFAULT_MAX_ATTEMPTS,
        })
    }
    #[must_use]
    pub fn with_schedule(mut self, schedule: TaskSchedule) -> Self {
        self.schedule = schedule;
        self
    }
    /// The same task with the application's `entries` added to its metadata: what is said of the task besides its
    /// body (a tenant, a trace id), kept next to the body and not in it. A key given again replaces the earlier
    /// value. The core adds the causation of the command that plans the task (`command_id`, `correlation_id`), over
    /// an entry of the same key.
    ///
    /// ```
    /// use cqrsx_core::task::{NewTask, format::TaskFormat};
    /// use serde_json::json;
    ///
    /// let format = TaskFormat::try_new("mail_ticket", 1).unwrap();
    /// let task = NewTask::from_payload(format, json!({ "seat": "B4" }))
    ///     .unwrap()
    ///     .with_metadata([("tenant", "acme"), ("trace_id", "t-1")])
    ///     .with_metadata([("trace_id", "t-2")]);
    /// assert_eq!(task.payload(), &json!({ "seat": "B4" }));
    /// assert_eq!(task.metadata(), &json!({ "tenant": "acme", "trace_id": "t-2" }));
    /// ```
    #[must_use]
    pub fn with_metadata<K: Into<String>, V: Into<String>>(mut self, entries: impl IntoIterator<Item = (K, V)>) -> Self {
        let entries = entries.into_iter();
        self.merge_metadata(
            entries
                .map(|(key, value)| (key.into(), Value::String(value.into())))
                .collect(),
        );
        self
    }
    /// Insert `entries` into the metadata object, replacing equal keys. Metadata is always an
    /// object, so nothing can fail.
    pub(crate) fn merge_metadata(&mut self, entries: Map<String, Value>) {
        if let Value::Object(metadata) = &mut self.metadata {
            metadata.extend(entries);
        }
    }

    /// The same task under `id`: the core gives every planned task the id derived from its command.
    pub(crate) fn with_id(mut self, id: Uuid) -> Self {
        self.id = id;
        self
    }

    /// Total claims, including the initial claim and skipped invocations.
    #[must_use]
    pub fn with_max_attempts(mut self, max_attempts: NonZeroU16) -> Self {
        self.max_attempts = max_attempts;
        self
    }
    pub fn id(&self) -> Uuid {
        self.id
    }
    pub fn format(&self) -> &TaskFormat {
        &self.format
    }
    pub fn payload(&self) -> &Value {
        &self.payload
    }
    pub fn metadata(&self) -> &Value {
        &self.metadata
    }
    pub fn schedule(&self) -> &TaskSchedule {
        &self.schedule
    }
    pub fn max_attempts(&self) -> NonZeroU16 {
        self.max_attempts
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum TaskValidationError {
    #[error("task payload serialization failed")]
    Serialization,
    #[error("task payload must be a JSON object")]
    PayloadNotObject,
    #[error("task metadata must be a JSON object")]
    MetadataNotObject,
    #[error("delivery attempt must be positive")]
    InvalidAttempt,
    #[error("task schedule delay is too long")]
    DelayTooLong,
}
fn validate_payload(payload: &Value) -> Result<(), TaskValidationError> {
    if payload.is_object() {
        Ok(())
    } else {
        Err(TaskValidationError::PayloadNotObject)
    }
}
fn validate_metadata(metadata: &Value) -> Result<(), TaskValidationError> {
    if metadata.is_object() {
        Ok(())
    } else {
        Err(TaskValidationError::MetadataNotObject)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::attempt::TaskAttempt;
    use crate::task::format::TaskFormatError;
    use crate::worker::test_support::DummyTask;
    use serde::{Serialize, Serializer};
    #[test]
    fn construction_validates_format_objects_attempts_and_schedule() {
        let task = NewTask::try_new(DummyTask { value: "runtime" }).unwrap();
        assert_eq!(task.payload(), &json!({"value": "runtime"}));
        assert_eq!(task.format().task_version(), 1);
        assert_eq!(task.format().to_string(), "dummy_task v1");
        assert_eq!(task.max_attempts().get(), 10);
        assert_eq!(task.metadata(), &json!({}));
        assert_eq!(task.schedule(), &TaskSchedule::now());
        let id = task.id();
        let task = task
            .with_metadata([("trace", "test")])
            .with_max_attempts(NonZeroU16::new(2).unwrap())
            .with_schedule(TaskSchedule::after(Duration::ZERO).unwrap());
        assert_eq!(task.id(), id);
        assert_eq!(task.max_attempts().get(), 2);
        assert_eq!(task.metadata(), &json!({"trace": "test"}));
        assert_eq!(task.schedule().delay(), Some(Duration::ZERO));
        assert_eq!(TaskSchedule::after(Duration::MAX), Err(TaskValidationError::DelayTooLong));
        assert_eq!(TaskSchedule::now().delay(), None);
        assert_eq!(TaskSchedule::now().time(), None);
        let moment = Utc::now();
        assert_eq!(
            (TaskSchedule::at(moment).time(), TaskSchedule::at(moment).delay()),
            (Some(moment), None)
        );
        assert_eq!(TaskSchedule::default(), TaskSchedule::now());
        assert_eq!(TaskFormat::try_new("", 1), Err(TaskFormatError::EmptyType));
        assert_eq!(TaskFormat::try_new("valid", 0), Err(TaskFormatError::InvalidVersion));
        assert!(NewTask::from_payload(TaskFormat::try_new("valid", 1).unwrap(), json!([])).is_err());
        struct Broken;
        impl Serialize for Broken {
            fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("broken"))
            }
        }
        impl Task for Broken {
            const TYPE: &'static str = "broken";
            const VERSION: i32 = 1;
        }
        assert_eq!(NewTask::try_new(Broken), Err(TaskValidationError::Serialization));
    }

    #[test]
    fn a_task_without_a_budget_of_its_own_gets_the_default_of_ten_attempts() {
        assert_eq!(DEFAULT_MAX_ATTEMPTS.get(), 10);
        assert_eq!(
            NewTask::try_new(DummyTask { value: "runtime" }).unwrap().max_attempts(),
            DEFAULT_MAX_ATTEMPTS
        );
        let format = TaskFormat::try_new("dummy_task", 1).unwrap();
        assert_eq!(
            NewTask::from_payload(format, json!({})).unwrap().max_attempts(),
            DEFAULT_MAX_ATTEMPTS
        );
    }

    #[test]
    fn metadata_of_the_caller_is_added_as_strings_next_to_the_body_and_a_key_given_again_replaces_its_value() {
        let task = NewTask::try_new(DummyTask { value: "runtime" }).unwrap();
        assert_eq!(task.metadata(), &json!({}));
        let task = task
            .with_metadata([("tenant", "acme"), ("trace", "t-1")])
            .with_metadata([("trace".to_owned(), "t-2".to_owned())]);
        assert_eq!(task.metadata(), &json!({ "tenant": "acme", "trace": "t-2" }));
        assert_eq!(
            task.payload(),
            &json!({ "value": "runtime" }),
            "the body is the payload alone"
        );
        let same = task.clone().with_metadata(None::<(&str, &str)>);
        assert_eq!(same, task, "no entry changes nothing");
        let first = TaskAttempt::try_first(&DummyTask { value: "runtime" }, json!({ "correlation_id": "c-1" })).unwrap();
        assert_eq!(
            (first.payload(), first.metadata()),
            (&json!({ "value": "runtime" }), &json!({ "correlation_id": "c-1" }))
        );
    }

    #[test]
    fn with_id_changes_only_the_id() {
        let task = NewTask::try_new(DummyTask { value: "runtime" })
            .unwrap()
            .with_metadata([("trace", "test")])
            .with_max_attempts(NonZeroU16::new(3).unwrap())
            .with_schedule(TaskSchedule::after(Duration::from_secs(2)).unwrap());
        let id = Uuid::now_v7();
        let renamed = task.clone().with_id(id);
        assert_eq!(renamed.id(), id);
        assert_eq!(
            (
                renamed.format(),
                renamed.payload(),
                renamed.metadata(),
                renamed.schedule(),
                renamed.max_attempts()
            ),
            (
                task.format(),
                task.payload(),
                task.metadata(),
                task.schedule(),
                task.max_attempts()
            )
        );
    }
}
