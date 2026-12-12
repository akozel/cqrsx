//! Immutable handler-visible input without queue ownership credentials.
use super::{validate_metadata, validate_payload};
use crate::task::{Task, TaskValidationError, format::TaskFormat};
use serde::de::DeserializeOwned;
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

/// Why an attempt does not read as a task type ([`TaskAttempt::decode`]).
#[derive(Debug, Error)]
pub enum TaskDecodeError {
    /// The attempt is of another format than the type's. A dispatcher routes by the format, so the handler of a type
    /// gets such an attempt only from a caller that built it by hand.
    #[error("the attempt is not of the format {task_type} v{task_version}")]
    OtherFormat { task_type: &'static str, task_version: i32 },
    /// The payload does not decode as the type: the type no longer reads what was stored under its format. The text
    /// of the cause may quote a value of the payload: an adapter keeps it out of the reason of a failed task and out of
    /// the log.
    #[error("the payload of {task_type} v{task_version} does not decode: {source}")]
    Payload {
        task_type: &'static str,
        task_version: i32,
        #[source]
        source: serde_json::Error,
    },
}

/// Immutable input for one claim, carrying the stable task ID and claim number.
/// Lease credentials remain platform-owned.
#[derive(Clone, Debug)]
pub struct TaskAttempt {
    task_id: Uuid,
    format: TaskFormat,
    payload: Value,
    metadata: Value,
    number: i32,
}
impl TaskAttempt {
    /// One claim of a stored task, as the queue leased it: the payload and the metadata are objects, the claim number is
    /// positive.
    pub fn try_new(
        task_id: Uuid,
        format: TaskFormat,
        payload: Value,
        metadata: Value,
        number: i32,
    ) -> Result<Self, TaskValidationError> {
        validate_payload(&payload)?;
        validate_metadata(&metadata)?;
        if number <= 0 {
            return Err(TaskValidationError::InvalidAttempt);
        }
        Ok(Self {
            task_id,
            format,
            payload,
            metadata,
            number,
        })
    }
    /// The first claim of a new task carrying `payload` and `metadata`, with a random task ID;
    /// for invoking task handlers outside the runtime, e.g. in their tests.
    pub fn try_first<P: Task>(payload: &P, metadata: Value) -> Result<Self, TaskValidationError> {
        let format = TaskFormat::of::<P>();
        let payload = serde_json::to_value(payload).map_err(|_| TaskValidationError::Serialization)?;
        Self::try_new(Uuid::new_v4(), format, payload, metadata, 1)
    }

    /// The task of this attempt as `T`: the attempt is of `T`'s format and its payload decodes as `T`, read in place,
    /// without a copy. Every reader of a stored task goes through here: the adapter of a handler
    /// ([`JsonTaskAdapter`](crate::worker::adapter::json::JsonTaskAdapter)) and the samples of the tests
    /// (`testing::stored`). Unknown fields follow `T`'s serde settings.
    pub fn decode<T: Task + DeserializeOwned>(&self) -> Result<T, TaskDecodeError> {
        if self.format.task_type() != T::TYPE || self.format.task_version() != T::VERSION {
            return Err(TaskDecodeError::OtherFormat {
                task_type: T::TYPE,
                task_version: T::VERSION,
            });
        }
        T::deserialize(&self.payload).map_err(|source| TaskDecodeError::Payload {
            task_type: T::TYPE,
            task_version: T::VERSION,
            source,
        })
    }

    /// Stable identity of the durable task across claims and redelivery.
    pub fn task_id(&self) -> Uuid {
        self.task_id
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
    /// Positive claim number, including claims whose handler was never invoked.
    pub fn number(&self) -> i32 {
        self.number
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::error::Error;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Greeting {
        name: String,
        times: u32,
    }

    impl Task for Greeting {
        const TYPE: &'static str = "greeting";
        const VERSION: i32 = 2;
    }

    fn attempt(task_type: &str, task_version: i32, payload: Value) -> TaskAttempt {
        let format = TaskFormat::try_new(task_type, task_version).unwrap();
        TaskAttempt::try_new(Uuid::new_v4(), format, payload, json!({}), 1).unwrap()
    }

    #[test]
    fn an_attempt_of_the_format_of_the_type_decodes_as_the_type() {
        let attempt = attempt("greeting", 2, json!({"name": "fox", "times": 3}));
        assert_eq!(
            attempt.decode::<Greeting>().unwrap(),
            Greeting {
                name: "fox".into(),
                times: 3
            }
        );
    }

    #[test]
    fn an_attempt_of_another_format_is_refused_without_its_name() {
        for (task_type, task_version) in [("secret@example.com", 2), ("greeting", 3)] {
            let attempt = attempt(task_type, task_version, json!({"name": "fox", "times": 3}));
            let error = attempt.decode::<Greeting>().unwrap_err();
            assert!(
                matches!(
                    error,
                    TaskDecodeError::OtherFormat {
                        task_type: "greeting",
                        task_version: 2
                    }
                ),
                "{error:?}"
            );
            assert_eq!(error.to_string(), "the attempt is not of the format greeting v2");
            assert!(error.source().is_none());
        }
    }

    #[test]
    fn the_format_is_checked_before_the_payload() {
        let error = attempt("greeting", 1, json!({})).decode::<Greeting>().unwrap_err();
        assert!(matches!(error, TaskDecodeError::OtherFormat { .. }), "{error:?}");
    }

    #[test]
    fn a_payload_the_type_does_not_read_is_refused_with_the_error_of_serde() {
        for (payload, serde_text) in [
            (json!({"name": "fox"}), "missing field `times`"),
            (json!({"name": "fox", "times": "three"}), "invalid type: string"),
        ] {
            let error = attempt("greeting", 2, payload).decode::<Greeting>().unwrap_err();
            assert!(matches!(error, TaskDecodeError::Payload { .. }), "{error:?}");
            let text = error.to_string();
            assert!(
                text.starts_with("the payload of greeting v2 does not decode: ") && text.contains(serde_text),
                "{text}"
            );
            assert!(error.source().is_some());
        }
    }

    #[test]
    fn invalid_attempt_data_is_rejected() {
        let format = TaskFormat::try_new("test", 1).unwrap();
        let build = |payload, metadata, attempt| TaskAttempt::try_new(Uuid::new_v4(), format.clone(), payload, metadata, attempt);
        assert!(build(json!([]), json!({}), 1).is_err());
        assert!(build(json!({}), json!([]), 1).is_err());
        assert!(build(json!({}), json!({}), 0).is_err());
    }

    #[test]
    fn a_first_attempt_carries_the_payload_format_and_metadata() {
        #[derive(serde::Serialize)]
        struct Greeting<'a> {
            name: &'a str,
        }
        impl Task for Greeting<'_> {
            const TYPE: &'static str = "greeting";
            const VERSION: i32 = 2;
        }
        let attempt = TaskAttempt::try_first(&Greeting { name: "fox" }, json!({ "correlation_id": "c-1" })).unwrap();
        assert_eq!(attempt.format(), &TaskFormat::try_new("greeting", 2).unwrap());
        assert_eq!(attempt.payload(), &json!({ "name": "fox" }));
        assert_eq!(attempt.metadata(), &json!({ "correlation_id": "c-1" }));
        assert_eq!(attempt.number(), 1);
        let other = TaskAttempt::try_first(&Greeting { name: "fox" }, json!({})).unwrap();
        assert_ne!(attempt.task_id(), other.task_id());
        assert_eq!(
            TaskAttempt::try_first(&Greeting { name: "fox" }, json!([])).unwrap_err(),
            TaskValidationError::MetadataNotObject
        );
    }

    #[test]
    fn a_first_attempt_rejects_what_no_task_could_carry() {
        #[derive(serde::Serialize)]
        struct Text(&'static str);
        impl Task for Text {
            const TYPE: &'static str = "text";
            const VERSION: i32 = 1;
        }
        struct Broken;
        impl serde::Serialize for Broken {
            fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("broken"))
            }
        }
        impl Task for Broken {
            const TYPE: &'static str = "broken";
            const VERSION: i32 = 1;
        }
        assert_eq!(
            TaskAttempt::try_first(&Text("a string, not an object"), json!({})).unwrap_err(),
            TaskValidationError::PayloadNotObject
        );
        assert_eq!(
            TaskAttempt::try_first(&Broken, json!({})).unwrap_err(),
            TaskValidationError::Serialization
        );
    }
}
