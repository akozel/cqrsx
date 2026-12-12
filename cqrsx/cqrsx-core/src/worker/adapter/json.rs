//! Checked format registration and decoding for one versioned task operation.

use crate::task::{Task, format::TaskFormat};
use crate::worker::{
    TaskHandler, TaskResult,
    adapter::{TaskAdapter, UnreadableTask},
    context::{TaskCommand, TaskContext},
    dependencies::DependencyId,
};
use serde::de::DeserializeOwned;
use std::{fmt, marker::PhantomData};

/// Adapt a typed operation to the dispatcher and executor interface.
///
/// Checks `T`'s format during construction. Each delivery must match that format
/// and deserialize successfully before the operation is called. Structural
/// failures fail the task, with sanitized expected type/version diagnostics;
/// payloads, metadata, actual arbitrary type names and serde errors are omitted.
/// The delivery is read by [`TaskAttempt::decode`](crate::task::attempt::TaskAttempt::decode), in place, without a
/// copy; unknown field handling follows `T`'s serde settings.
/// Business results pass unchanged.
///
/// One handler serves every delivery and every worker; its dependencies are the
/// handler's ([`TaskHandler::DEPENDENCIES`]). Register separate adapters for separate
/// DTO versions, or use [`TaskAdapter`] for a custom multi-version handler. This
/// adapter requires no optional runtime feature.
pub struct JsonTaskAdapter<T, H> {
    handler: H,
    format: TaskFormat,
    // `fn() -> T`: the adapter makes payloads, it holds none, so it is `Sync` whatever `T` is.
    payload: PhantomData<fn() -> T>,
}

// By hand: the handler need not be `Debug`.
impl<T, H> fmt::Debug for JsonTaskAdapter<T, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonTaskAdapter")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

impl<T, H> JsonTaskAdapter<T, H>
where
    T: Task + DeserializeOwned + Send + 'static,
    H: TaskHandler<T>,
{
    /// The adapter of `handler` for the payloads of `T`, without I/O, environment lookup or type erasure; `T`'s format
    /// is checked when this compiles ([`TaskFormat::of`]).
    pub fn new(handler: H) -> Self {
        Self {
            handler,
            format: TaskFormat::of::<T>(),
            payload: PhantomData,
        }
    }
}

impl<T, H> TaskAdapter for JsonTaskAdapter<T, H>
where
    T: Task + DeserializeOwned + Send + 'static,
    H: TaskHandler<T>,
{
    fn formats(&self) -> Vec<TaskFormat> {
        vec![self.format.clone()]
    }

    fn dependencies(&self) -> Vec<DependencyId> {
        H::DEPENDENCIES.to_vec()
    }

    async fn invoke(&self, ctx: &TaskContext, command: TaskCommand) -> Result<TaskResult, UnreadableTask> {
        let payload = ctx.attempt().decode::<T>()?;
        Ok(self.handler.handle(payload, ctx, command).await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::attempt::TaskAttempt;
    use crate::worker::{context::Executors, dependencies::Dependencies};
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::{
        cell::Cell,
        sync::{
            Arc, Mutex,
            atomic::{AtomicU32, Ordering},
        },
        time::Duration,
    };
    use uuid::Uuid;

    // This owned DTO is neither Clone nor Sync; the handler is shared.
    #[derive(Serialize, Deserialize)]
    struct Payload<const VERSION: i32> {
        value: String,
        #[serde(skip)]
        marker: Cell<u8>,
    }

    impl<const VERSION: i32> Task for Payload<VERSION> {
        const TYPE: &'static str = "test_operation";
        const VERSION: i32 = VERSION;
    }

    #[derive(Debug)]
    struct Call {
        value: String,
        count: u32,
        id: Uuid,
        attempt: i32,
        format: TaskFormat,
        payload: serde_json::Value,
        metadata: serde_json::Value,
        original_delivery: bool,
    }

    struct RecordingAdapter {
        calls: Arc<Mutex<Vec<Call>>>,
        count: AtomicU32,
        delivery_address: usize,
        result: TaskResult,
    }

    impl<const VERSION: i32> TaskHandler<Payload<VERSION>> for RecordingAdapter {
        async fn handle(&self, payload: Payload<VERSION>, ctx: &TaskContext, _: TaskCommand) -> TaskResult {
            // Keep both the owned non-Sync DTO and the borrowed context across await.
            tokio::task::yield_now().await;
            payload.marker.set(1);
            let count = self.count.fetch_add(1, Ordering::SeqCst) + 1;
            let delivery = ctx.attempt();
            self.calls.lock().unwrap().push(Call {
                value: payload.value,
                count,
                id: delivery.task_id(),
                attempt: delivery.number(),
                format: delivery.format().clone(),
                payload: delivery.payload().clone(),
                metadata: delivery.metadata().clone(),
                original_delivery: std::ptr::from_ref(delivery) as usize == self.delivery_address,
            });
            self.result.clone()
        }
    }

    fn adapter(calls: &Arc<Mutex<Vec<Call>>>, delivery: &TaskAttempt, result: TaskResult) -> RecordingAdapter {
        RecordingAdapter {
            calls: calls.clone(),
            count: AtomicU32::new(0),
            delivery_address: std::ptr::from_ref(delivery) as usize,
            result,
        }
    }

    fn delivery(format: TaskFormat, payload: serde_json::Value) -> Arc<TaskAttempt> {
        Arc::new(TaskAttempt::try_new(Uuid::new_v4(), format, payload, json!({"correlation_id":"original"}), 3).unwrap())
    }

    /// The context of `attempt`, as the dispatcher builds it.
    fn context(attempt: &Arc<TaskAttempt>) -> TaskContext {
        TaskContext::from_parts(attempt.clone(), Duration::from_secs(1), Dependencies::default())
    }

    /// The command of `attempt`, as the dispatcher builds it.
    fn command(attempt: &TaskAttempt) -> TaskCommand {
        TaskCommand::new(attempt, Executors::default())
    }

    #[tokio::test]
    async fn decodes_owned_dto_preserves_original_delivery_and_shared_handler_state() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let task = delivery(
            TaskFormat::of::<Payload<1>>(),
            json!({"value":"accepted", "future_field":{"locale":"en"}}),
        );
        let adapter = JsonTaskAdapter::<Payload<1>, _>::new(adapter(&calls, &task, TaskResult::Done));
        assert_eq!(adapter.formats(), vec![task.format().clone()]);
        assert_eq!(
            format!("{adapter:?}"),
            r#"JsonTaskAdapter { format: TaskFormat { task_type: "test_operation", task_version: 1 }, .. }"#
        );
        for _ in 0..2 {
            assert_eq!(adapter.invoke(&context(&task), command(&task)).await, Ok(TaskResult::Done));
        }
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for (index, call) in calls.iter().enumerate() {
            assert_eq!(call.value, "accepted");
            assert_eq!(call.count, index as u32 + 1);
            assert_eq!(call.id, task.task_id());
            assert_eq!(call.attempt, task.number());
            assert_eq!(&call.format, task.format());
            assert_eq!(&call.payload, task.payload());
            assert_eq!(&call.metadata, task.metadata());
            assert!(call.original_delivery);
        }
    }

    #[tokio::test]
    async fn format_and_decode_failures_are_unreadable_and_never_call_business_handler() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let base = delivery(TaskFormat::of::<Payload<1>>(), json!({"value":"valid"}));
        let adapter = JsonTaskAdapter::<Payload<1>, _>::new(adapter(&calls, &base, TaskResult::Done));
        for (format, payload, expected) in [
            (
                TaskFormat::try_new("private_actual_type\nsecret@example.com", 1).unwrap(),
                json!({"value":"private_payload"}),
                UnreadableTask::OtherFormat,
            ),
            (
                TaskFormat::of::<Payload<2>>(),
                json!({"value":"valid"}),
                UnreadableTask::OtherFormat,
            ),
            // Both wrong format and bad schema: format observation wins.
            (TaskFormat::of::<Payload<2>>(), json!({}), UnreadableTask::OtherFormat),
            (base.format().clone(), json!({}), UnreadableTask::Payload),
            (
                base.format().clone(),
                json!({"value":{"private_payload":"secret"}}),
                UnreadableTask::Payload,
            ),
        ] {
            let task = context(&delivery(format, payload));
            let answer = adapter.invoke(&task, command(task.attempt())).await;
            assert_eq!(answer, Err(expected));
            assert!(!format!("{answer:?}").contains("private_"));
            assert!(!expected.to_string().contains("private_"));
        }
        assert!(calls.lock().unwrap().is_empty());
    }

    #[test]
    fn a_decode_error_converts_to_its_unreadable_task_without_its_text() {
        let format = TaskFormat::of::<Payload<1>>();
        let attempt = delivery(format, json!({}));
        let payload = attempt.decode::<Payload<1>>().err().unwrap();
        assert!(
            payload.to_string().contains("missing field"),
            "the error holds the text: {payload}"
        );
        assert_eq!(UnreadableTask::from(payload), UnreadableTask::Payload);
        let other = attempt.decode::<Payload<2>>().err().unwrap();
        assert_eq!(UnreadableTask::from(other), UnreadableTask::OtherFormat);
        assert_eq!(UnreadableTask::OtherFormat.to_string(), "unsupported task format");
        assert_eq!(UnreadableTask::Payload.to_string(), "invalid task payload");
    }

    #[tokio::test]
    async fn business_results_pass_through_without_retry_or_reason_changes() {
        let task = delivery(TaskFormat::of::<Payload<1>>(), json!({"value":"valid"}));
        for result in [
            TaskResult::Done,
            TaskResult::retry("business retry"),
            TaskResult::fail("business rejection"),
        ] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let adapter = JsonTaskAdapter::<Payload<1>, _>::new(adapter(&calls, &task, result.clone()));
            assert_eq!(adapter.invoke(&context(&task), command(&task)).await, Ok(result));
            assert_eq!(calls.lock().unwrap().len(), 1);
        }
    }

    #[derive(Serialize)]
    struct PrivatePayload;

    impl<'de> Deserialize<'de> for PrivatePayload {
        fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            Err(serde::de::Error::custom("private_serde_error_sentinel"))
        }
    }
    impl Task for PrivatePayload {
        const TYPE: &'static str = "private_expected_type\nsecret@example.com";
        const VERSION: i32 = 4;
    }
    struct NeverCalled;
    impl TaskHandler<PrivatePayload> for NeverCalled {
        async fn handle(&self, _: PrivatePayload, _: &TaskContext, _: TaskCommand) -> TaskResult {
            panic!("invalid deliveries must not reach business code")
        }
    }

    #[tokio::test]
    async fn serde_errors_and_payload_values_are_not_exposed() {
        let adapter = JsonTaskAdapter::<PrivatePayload, _>::new(NeverCalled);
        assert_eq!(adapter.formats(), vec![TaskFormat::of::<PrivatePayload>()]);
        for (format, expected) in [
            (TaskFormat::of::<PrivatePayload>(), UnreadableTask::Payload),
            (TaskFormat::try_new("other", 4).unwrap(), UnreadableTask::OtherFormat),
        ] {
            let task = context(&delivery(format, json!({"private_payload_sentinel":"secret"})));
            let answer = adapter.invoke(&task, command(task.attempt())).await;
            assert_eq!(answer, Err(expected));
            assert!(!format!("{answer:?} {expected}").contains("private_"));
        }
    }
}
