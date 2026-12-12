//! Task adaptation before invoking a business handler.
pub mod boxed;
pub mod json;

use crate::task::{attempt::TaskDecodeError, format::TaskFormat};
use crate::worker::{
    TaskResult,
    context::{TaskCommand, TaskContext},
    dependencies::DependencyId,
};
use std::future::Future;
use thiserror::Error;

/// Why an adapter gave an attempt to no handler: the attempt does not read as a task of the adapter. It carries
/// neither the payload nor the text of a decoding error, which may quote a value of the payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum UnreadableTask {
    /// The attempt is of a format the adapter has no handler for.
    #[error("unsupported task format")]
    OtherFormat,
    /// The payload does not decode as the task type of the format.
    #[error("invalid task payload")]
    Payload,
}

impl From<TaskDecodeError> for UnreadableTask {
    fn from(error: TaskDecodeError) -> Self {
        match error {
            TaskDecodeError::OtherFormat { .. } => Self::OtherFormat,
            TaskDecodeError::Payload { .. } => Self::Payload,
        }
    }
}

/// An adapter advertises supported formats and invokes their business handler.
/// JSON adapters decode one DTO version; custom adapters can convert several
/// versions to the same business input. They pass the attempt's context and command on and
/// add no retry, settlement or workflow sequencing.
/// Implement with a native Send future. One adapter serves every worker, so it is `Send + Sync`;
/// it may borrow non-'static state and needs no `Clone`.
/// [`BoxedTaskAdapter`](boxed::BoxedTaskAdapter) erases the adapter type, so one dispatcher can
/// hold adapters of different types at the cost of one allocation per invocation.
/// Non-Send state across await is rejected independently of runtime spawning:
/// ```compile_fail
/// use cqrsx_core::task::format::TaskFormat;
/// use cqrsx_core::worker::{TaskResult, adapter::{TaskAdapter, UnreadableTask}, context::{TaskCommand, TaskContext}};
/// struct Adapter;
/// impl TaskAdapter for Adapter {
///     fn formats(&self) -> Vec<TaskFormat> { vec![] }
///     async fn invoke(&self, _: &TaskContext, _: TaskCommand) -> Result<TaskResult, UnreadableTask> {
///         let state = std::rc::Rc::new(());
///         std::future::pending::<()>().await;
///         drop(state);
///         Ok(TaskResult::done())
///     }
/// }
/// ```
pub trait TaskAdapter: Send + Sync {
    /// The formats this adapter handles; the dispatcher routes every attempt of these formats here. Called when the
    /// dispatcher is assembled, not per task: a format two adapters claim fails the assembly
    /// ([`DuplicateFormat`](crate::worker::dispatcher::TaskDispatcherError::DuplicateFormat)), and so does a dispatcher
    /// with no format at all (`Empty`). The workers claim the formats in this order.
    fn formats(&self) -> Vec<TaskFormat>;

    /// What the handlers behind this adapter need from the assembly; none by default.
    fn dependencies(&self) -> Vec<DependencyId> {
        Vec::new()
    }

    /// Handles one attempt of a task in one of [`formats`](Self::formats): `ctx` holds the attempt (payload, metadata,
    /// attempt number), the pause a retry would get and the dependencies; `command` is the one command the handler may
    /// run, passed on to it. `Ok` is the handler's answer: it settles the attempt. `Err` means the attempt did not
    /// reach a handler: the task fails on this attempt with the cause `unreadable_task`, whatever its budget. A panic
    /// of the future is caught by the worker and the attempt is retried.
    fn invoke(&self, ctx: &TaskContext, command: TaskCommand) -> impl Future<Output = Result<TaskResult, UnreadableTask>> + Send;
}
