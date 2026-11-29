//! The run of a process: the server and the task runtime under one token, the projection processors beside them; the
//! first to stop, or the signal, stops the rest in order, and the first failure is the answer.

use super::{ReadSideStopped, error::ProcessError};
#[cfg(test)]
use cqrsx_core::worker::runtime::worker_pool_config::TaskWorkerPoolConfigError;
use cqrsx_core::{projection::runtime::ProjectionRuntime, worker::runtime::TaskRuntimeError};
use std::{future::Future, io, panic::AssertUnwindSafe, task::Poll};
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;

type TaskRuntimeExit = Result<Result<(), TaskRuntimeError>, JoinError>;

/// What the server answered, a panic of any of its polls caught: the server is the application's code.
type ServerExit = Result<io::Result<()>, Panicked>;

/// The server panicked. The payload is dropped unread: it may hold the data the server handled.
struct Panicked;

/// Polls `future` and turns a panic in any poll into `Err(Panicked)`; a future that panicked is not polled again. The
/// boundary with the application's server (rule 11 of the style): its panic becomes a failure of the process, which
/// stops the rest in order, instead of unwinding through `run` past the drain.
async fn catch_unwind<F: Future>(future: F) -> Result<F::Output, Panicked> {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(
        move |cx| match std::panic::catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(_) => Poll::Ready(Err(Panicked)),
        },
    )
    .await
}

enum StopReason {
    Signal(io::Result<()>),
    Requested,
    Server(ServerExit),
    TaskRuntime(TaskRuntimeExit),
}

/// Runs the server and the task runtime until the signal, the cancellation of `shutdown` or the end of either, then
/// stops both and waits for them.
///
/// The future starts nothing until it is polled; its first poll spawns `task_runtime` on Tokio and cancels `shutdown`
/// when the future ends or is dropped. The server and the signal run inside the future, so they need neither `Send` nor
/// `'static`.
///
/// What is seen first, when several are ready at once: the signal, the cancellation, the server, the task runtime.
/// Whatever stopped first, the token is cancelled, so the server stops taking requests at once, and both components
/// finish before the answer. When a component ended on its own, the answer is its failure (its error, its panic, or its
/// end before the stop: `ServerStopped`, `TaskRuntimeStopped`); after the signal or the cancellation, the signal's
/// failure, else the task runtime's, else the server's. The failures after the first are logged. A panic of the server
/// is caught and is its failure. There is no deadline for the stop.
///
/// Dropping the future after its first poll cancels the token and leaves the task runtime to finish its stop on Tokio;
/// the server is dropped, and nothing waits for either.
pub async fn run<Server, RuntimeFuture, Signal>(
    server: Server,
    task_runtime: RuntimeFuture,
    shutdown: CancellationToken,
    signal: Signal,
) -> Result<(), ProcessError>
where
    Server: Future<Output = io::Result<()>>,
    RuntimeFuture: Future<Output = Result<(), TaskRuntimeError>> + Send + 'static,
    Signal: Future<Output = io::Result<()>>,
{
    let _cancel_on_exit = shutdown.clone().drop_guard();
    let runtime_task = tokio::spawn(task_runtime);
    let server = catch_unwind(server);
    tokio::pin!(server);
    tokio::pin!(signal);
    tokio::pin!(runtime_task);

    let reason = tokio::select! {
        biased;
        result = &mut signal => StopReason::Signal(result),
        _ = shutdown.cancelled() => StopReason::Requested,
        result = &mut server => StopReason::Server(result),
        result = &mut runtime_task => StopReason::TaskRuntime(result),
    };
    shutdown.cancel();

    match reason {
        StopReason::Signal(signal_result) => {
            let (server_result, runtime_result) = tokio::join!(&mut server, &mut runtime_task);
            preserve_primary_failure(
                signal_result.map_err(ProcessError::ShutdownSignal),
                preserve_primary_failure(expected_runtime_exit(runtime_result), expected_server_exit(server_result)),
            )
        }
        StopReason::Requested => {
            let (server_result, runtime_result) = tokio::join!(&mut server, &mut runtime_task);
            preserve_primary_failure(expected_runtime_exit(runtime_result), expected_server_exit(server_result))
        }
        StopReason::Server(server_result) => {
            let primary = match server_result {
                Ok(Ok(())) => ProcessError::ServerStopped,
                Ok(Err(error)) => ProcessError::Server(error),
                Err(Panicked) => ProcessError::ServerPanicked,
            };
            preserve_primary_failure(Err(primary), expected_runtime_exit((&mut runtime_task).await))
        }
        StopReason::TaskRuntime(runtime_result) => preserve_primary_failure(
            unexpected_runtime_exit(runtime_result),
            expected_server_exit((&mut server).await),
        ),
    }
}

/// Runs the server and the task runtime under [`run`], with the projection processors beside them on the same
/// token: the processors start only now, after everything that could fail at start has succeeded, so a failed start
/// never leaves a checkpoint held. Whatever stops first stops the rest (the projection runtime cancels the token when it
/// ends). The processors are awaited after the server and the task runtime: they finish what is in flight and give
/// their checkpoints back. The answer is the first failure: the process's as [`run`] reports it, else the read side's
/// (a panicking processor); a failure of the read side after the process's is logged.
pub async fn run_with_processors<I, T, S>(
    server: I,
    task_runtime: T,
    processors: ProjectionRuntime,
    shutdown: CancellationToken,
    signal: S,
) -> Result<(), ProcessError>
where
    I: Future<Output = io::Result<()>>,
    T: Future<Output = Result<(), TaskRuntimeError>> + Send + 'static,
    S: Future<Output = io::Result<()>>,
{
    let read_side = tokio::spawn(processors.run(shutdown.clone()));
    let process = run(server, task_runtime, shutdown, signal).await;
    let read_side = match read_side.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(ReadSideStopped(error.to_string())),
        // Never the JoinError's text: it carries the panic payload.
        Err(error) if error.is_panic() => Err(ReadSideStopped("the projection runtime panicked".to_owned())),
        Err(_) => Err(ReadSideStopped("the projection runtime was cancelled".to_owned())),
    };
    preserve_primary_failure(process, read_side.map_err(ProcessError::ReadSide))
}

fn preserve_primary_failure(primary: Result<(), ProcessError>, secondary: Result<(), ProcessError>) -> Result<(), ProcessError> {
    match primary {
        Ok(()) => secondary,
        Err(error) => {
            if let Err(secondary) = secondary {
                secondary.log("additional failure during process shutdown");
            }
            Err(error)
        }
    }
}

fn expected_server_exit(result: ServerExit) -> Result<(), ProcessError> {
    match result {
        Ok(answer) => answer.map_err(ProcessError::Server),
        Err(Panicked) => Err(ProcessError::ServerPanicked),
    }
}

fn expected_runtime_exit(result: TaskRuntimeExit) -> Result<(), ProcessError> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(ProcessError::TaskRuntime(error)),
        Err(error) => Err(ProcessError::TaskRuntimeJoin(error)),
    }
}

fn unexpected_runtime_exit(result: TaskRuntimeExit) -> Result<(), ProcessError> {
    match result {
        Ok(Ok(())) => Err(ProcessError::TaskRuntimeStopped),
        other => expected_runtime_exit(other),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    use super::*;
    use crate::test_support::RecordingWriter;

    async fn wait_for_shutdown(shutdown: CancellationToken, stopped: Arc<AtomicBool>) {
        shutdown.cancelled().await;
        stopped.store(true, Ordering::SeqCst);
    }

    #[tokio::test]
    async fn the_signal_stops_the_server_and_the_task_runtime_and_waits_for_both() {
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let runtime_shutdown = shutdown.clone();
        let server_stopped = Arc::new(AtomicBool::new(false));
        let runtime_stopped = Arc::new(AtomicBool::new(false));
        let server = {
            let stopped = server_stopped.clone();
            async move {
                wait_for_shutdown(server_shutdown, stopped).await;
                Ok(())
            }
        };
        let task_runtime = {
            let stopped = runtime_stopped.clone();
            async move {
                wait_for_shutdown(runtime_shutdown, stopped).await;
                Ok(())
            }
        };

        let result = run(server, task_runtime, shutdown, async { Ok(()) }).await;

        assert!(result.is_ok());
        assert!(server_stopped.load(Ordering::SeqCst));
        assert!(runtime_stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_failed_signal_still_stops_both_components_and_waits_for_them() {
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let runtime_shutdown = shutdown.clone();
        let server_stopped = Arc::new(AtomicBool::new(false));
        let runtime_stopped = Arc::new(AtomicBool::new(false));
        let server = {
            let stopped = server_stopped.clone();
            async move {
                wait_for_shutdown(server_shutdown, stopped).await;
                Ok(())
            }
        };
        let task_runtime = {
            let stopped = runtime_stopped.clone();
            async move {
                wait_for_shutdown(runtime_shutdown, stopped).await;
                Ok(())
            }
        };
        let signal = async { Err(io::Error::other("signal handler failed")) };

        let result = run(server, task_runtime, shutdown, signal).await;

        assert!(matches!(result, Err(ProcessError::ShutdownSignal(_))));
        assert!(server_stopped.load(Ordering::SeqCst));
        assert!(runtime_stopped.load(Ordering::SeqCst));
    }

    /// A server that panics, at once or while it drains after the signal, stops the task runtime in order and is the
    /// failure of the process; the panic's payload is not formatted.
    #[tokio::test]
    async fn a_panicking_server_stops_the_task_runtime_and_is_the_failure_of_the_process() {
        for after_the_signal in [false, true] {
            let shutdown = CancellationToken::new();
            let runtime_stopped = Arc::new(AtomicBool::new(false));
            let task_runtime = {
                let (shutdown, stopped) = (shutdown.clone(), runtime_stopped.clone());
                async move {
                    wait_for_shutdown(shutdown, stopped).await;
                    Ok(())
                }
            };
            let server = {
                let shutdown = shutdown.clone();
                async move {
                    if after_the_signal {
                        shutdown.cancelled().await;
                    }
                    panic!("private_server_payload");
                }
            };
            let signal = async move {
                if !after_the_signal {
                    std::future::pending::<()>().await;
                }
                Ok(())
            };
            let result = run(server, task_runtime, shutdown, signal).await;
            assert!(matches!(result, Err(ProcessError::ServerPanicked)), "{result:?}");
            assert!(!format!("{result:?}").contains("private_"));
            assert!(runtime_stopped.load(Ordering::SeqCst), "the task runtime drained");
        }
    }

    #[tokio::test]
    async fn a_failed_server_stops_the_task_runtime_before_the_answer() {
        let shutdown = CancellationToken::new();
        let runtime_shutdown = shutdown.clone();
        let runtime_stopped = Arc::new(AtomicBool::new(false));
        let task_runtime = {
            let stopped = runtime_stopped.clone();
            async move {
                wait_for_shutdown(runtime_shutdown, stopped).await;
                Ok(())
            }
        };
        let server = async { Err(io::Error::other("Server failed")) };
        let signal = std::future::pending();

        let result = run(server, task_runtime, shutdown, signal).await;

        assert!(matches!(result, Err(ProcessError::Server(_))));
        assert!(runtime_stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_task_runtime_that_ends_early_stops_the_server_before_the_answer() {
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let server_stopped = Arc::new(AtomicBool::new(false));
        let server = {
            let stopped = server_stopped.clone();
            async move {
                wait_for_shutdown(server_shutdown, stopped).await;
                Ok(())
            }
        };
        let task_runtime = async { Ok(()) };
        let signal = std::future::pending();

        let result = run(server, task_runtime, shutdown, signal).await;

        assert!(matches!(result, Err(ProcessError::TaskRuntimeStopped)));
        assert!(server_stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_panicking_task_runtime_stops_the_server_and_is_the_failure_of_the_process() {
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let server_stopped = Arc::new(AtomicBool::new(false));
        let server = {
            let stopped = server_stopped.clone();
            async move {
                wait_for_shutdown(server_shutdown, stopped).await;
                Ok(())
            }
        };
        let task_runtime = async {
            panic!("task_runtime panic");
            #[allow(unreachable_code)]
            Ok(())
        };
        let signal = std::future::pending();

        let result = run(server, task_runtime, shutdown, signal).await;

        assert!(matches!(result, Err(ProcessError::TaskRuntimeJoin(_))));
        assert!(server_stopped.load(Ordering::SeqCst));
    }
    fn task_runtime_error() -> TaskRuntimeError {
        TaskRuntimeError::Configuration(TaskWorkerPoolConfigError::LeaseTooShort)
    }

    #[tokio::test]
    async fn a_cancelled_token_stops_the_server_before_the_task_runtime_has_stopped() {
        let shutdown = CancellationToken::new();
        let (fail, failure) = tokio::sync::oneshot::channel::<()>();
        let (release, drain) = tokio::sync::oneshot::channel::<()>();
        let (server_started, server_shutdown_started) = tokio::sync::oneshot::channel();
        let runtime_shutdown = shutdown.clone();
        let task_runtime = async move {
            failure.await.unwrap();
            runtime_shutdown.cancel();
            drain.await.unwrap();
            Err(task_runtime_error())
        };
        let server_shutdown = shutdown.clone();
        let server = async move {
            server_shutdown.cancelled().await;
            server_started.send(()).unwrap();
            Ok(())
        };
        let runtime = tokio::spawn(run(server, task_runtime, shutdown, std::future::pending()));
        fail.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), server_shutdown_started)
            .await
            .unwrap()
            .unwrap();
        assert!(
            !runtime.is_finished(),
            "Server must observe cancellation while task_runtime still drains"
        );
        release.send(()).unwrap();
        assert!(matches!(
            runtime.await.unwrap(),
            Err(ProcessError::TaskRuntime(TaskRuntimeError::Configuration(
                TaskWorkerPoolConfigError::LeaseTooShort
            )))
        ));
    }

    #[tokio::test]
    async fn the_signal_and_the_cancellation_are_seen_before_components_ending_at_once() {
        for signal_ready in [false, true] {
            let shutdown = CancellationToken::new();
            if !signal_ready {
                shutdown.cancel();
            }
            let task_runtime = async { Ok(()) };
            let signal = async move { if signal_ready { Ok(()) } else { std::future::pending().await } };
            assert!(run(async { Ok(()) }, task_runtime, shutdown, signal).await.is_ok());
        }
    }

    #[tokio::test]
    async fn a_server_that_ends_before_the_stop_is_a_failure() {
        let shutdown = CancellationToken::new();
        let runtime_shutdown = shutdown.clone();
        let task_runtime = async move {
            runtime_shutdown.cancelled().await;
            Ok(())
        };
        assert!(matches!(
            run(async { Ok(()) }, task_runtime, shutdown, std::future::pending()).await,
            Err(ProcessError::ServerStopped)
        ));
    }

    #[tokio::test]
    async fn a_dropped_process_cancels_its_token_and_leaves_the_task_runtime_to_stop() {
        use std::{
            future::Future,
            task::{Context, Poll, Waker},
        };
        let shutdown = CancellationToken::new();
        let runtime_shutdown = shutdown.clone();
        let (stopped, runtime_stopped) = tokio::sync::oneshot::channel();
        let task_runtime = async move {
            runtime_shutdown.cancelled().await;
            stopped.send(()).unwrap();
            Ok(())
        };
        let mut runtime = Box::pin(run(
            std::future::pending(),
            task_runtime,
            shutdown.clone(),
            std::future::pending(),
        ));
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(runtime.as_mut().poll(&mut context), Poll::Pending));
        drop(runtime);
        assert!(shutdown.is_cancelled());
        tokio::time::timeout(std::time::Duration::from_secs(1), runtime_stopped)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn the_first_failure_is_the_answer_and_the_later_ones_are_logged() {
        use tracing::instrument::WithSubscriber;
        for initiator in ["signal_failure", "signal", "token", "server", "task_runtime"] {
            let writer = RecordingWriter::default();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(writer.clone())
                .with_ansi(false)
                .without_time()
                .finish();
            let dispatch = tracing::Dispatch::new(subscriber);
            // Another test can first register the shared log callsite without
            // a subscriber. Prime it and rebuild its interest under this capture
            // before exercising the error matrix concurrently with those tests.
            tracing::dispatcher::with_default(&dispatch, || {
                ProcessError::ServerStopped.log("initialize log capture");
                tracing::callsite::rebuild_interest_cache();
            });
            writer.0.lock().unwrap().clear();
            let shutdown = CancellationToken::new();
            if initiator == "token" {
                shutdown.cancel();
            }
            let server_shutdown = shutdown.clone();
            let server = async move {
                if initiator != "server" {
                    server_shutdown.cancelled().await;
                }
                Err(io::Error::other("private_server_source"))
            };
            let runtime_shutdown = shutdown.clone();
            let task_runtime = async move {
                if initiator == "server" {
                    runtime_shutdown.cancelled().await;
                }
                Err(task_runtime_error())
            };
            let signal = async move {
                match initiator {
                    "signal_failure" => Err(io::Error::other("private_signal_source")),
                    "signal" => Ok(()),
                    _ => std::future::pending().await,
                }
            };
            let result = run(server, task_runtime, shutdown, signal).with_subscriber(dispatch).await;
            match initiator {
                "signal_failure" => assert!(matches!(result, Err(ProcessError::ShutdownSignal(_)))),
                "server" => assert!(matches!(result, Err(ProcessError::Server(_)))),
                _ => assert!(matches!(result, Err(ProcessError::TaskRuntime(_)))),
            }
            let log = String::from_utf8(writer.0.lock().unwrap().clone()).unwrap();
            assert!(!log.contains("private_"));
            assert_eq!(
                log.matches("additional failure during process shutdown").count(),
                if initiator == "signal_failure" { 2 } else { 1 }
            );
            if initiator == "server" || initiator == "signal_failure" {
                assert!(log.contains("TaskRuntime"));
            }
            if initiator != "server" {
                assert!(log.contains("Server"));
            }
        }
    }

    #[tokio::test]
    async fn a_process_never_polled_starts_nothing() {
        let shutdown = CancellationToken::new();
        let started = Arc::new(AtomicBool::new(false));
        let runtime_started = started.clone();
        let server_started = started.clone();
        let signal_started = started.clone();
        let process = run(
            async move {
                server_started.store(true, Ordering::SeqCst);
                Ok(())
            },
            async move {
                runtime_started.store(true, Ordering::SeqCst);
                Ok(())
            },
            shutdown.clone(),
            async move {
                signal_started.store(true, Ordering::SeqCst);
                Ok(())
            },
        );
        tokio::task::yield_now().await;
        assert!(!started.load(Ordering::SeqCst));
        drop(process);
        tokio::task::yield_now().await;
        assert!(!started.load(Ordering::SeqCst));
        assert!(!shutdown.is_cancelled());
    }

    #[tokio::test]
    async fn a_dropped_or_aborted_process_lets_the_task_runtime_finish_its_stop() {
        use std::task::{Context, Poll, Waker};
        use std::time::Duration;
        use tokio::sync::oneshot;
        for abort in [false, true] {
            let shutdown = CancellationToken::new();
            let token = shutdown.clone();
            let (started, work_started) = oneshot::channel();
            let (cancelled, cancellation_observed) = oneshot::channel();
            let (release, drain) = oneshot::channel();
            let (finished, work_finished) = oneshot::channel();
            let task_runtime = async move {
                started.send(()).unwrap();
                token.cancelled().await;
                cancelled.send(()).unwrap();
                drain.await.unwrap();
                finished.send(()).unwrap();
                Ok(())
            };
            let mut process = Box::pin(run(
                std::future::pending(),
                task_runtime,
                shutdown.clone(),
                std::future::pending(),
            ));
            assert!(matches!(
                process.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Pending
            ));
            tokio::time::timeout(Duration::from_secs(1), work_started)
                .await
                .unwrap()
                .unwrap();
            if abort {
                let task = tokio::spawn(process);
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
            } else {
                drop(process);
            }
            assert!(shutdown.is_cancelled());
            tokio::time::timeout(Duration::from_secs(1), cancellation_observed)
                .await
                .unwrap()
                .unwrap();
            assert!(
                !release.is_closed(),
                "the process must leave task_runtime's active work alive"
            );
            release.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(1), work_finished)
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn the_answer_comes_after_both_components_have_stopped() {
        use std::time::Duration;
        use tokio::sync::oneshot;
        for server_first in [false, true] {
            let shutdown = CancellationToken::new();
            let token = shutdown.clone();
            let process_token = shutdown.clone();
            let (server_release, server_drain) = oneshot::channel();
            let (server_stopped, server_finished) = oneshot::channel();
            let (task_runtime_release, task_runtime_drain) = oneshot::channel();
            let (task_runtime_stopped, task_runtime_finished) = oneshot::channel();
            let cleanup = Arc::new(AtomicBool::new(false));
            let cleanup_started = cleanup.clone();
            let process = tokio::spawn(async move {
                let result = run(
                    async move {
                        shutdown.cancelled().await;
                        server_drain.await.unwrap();
                        server_stopped.send(()).unwrap();
                        Ok(())
                    },
                    async move {
                        token.cancelled().await;
                        task_runtime_drain.await.unwrap();
                        task_runtime_stopped.send(()).unwrap();
                        Ok(())
                    },
                    process_token,
                    async { Ok(()) },
                )
                .await;
                cleanup_started.store(true, Ordering::SeqCst);
                result
            });
            if server_first {
                server_release.send(()).unwrap();
                tokio::time::timeout(Duration::from_secs(1), server_finished)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(!process.is_finished());
                assert!(!cleanup.load(Ordering::SeqCst));
                task_runtime_release.send(()).unwrap();
                task_runtime_finished.await.unwrap();
            } else {
                task_runtime_release.send(()).unwrap();
                tokio::time::timeout(Duration::from_secs(1), task_runtime_finished)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(!process.is_finished());
                assert!(!cleanup.load(Ordering::SeqCst));
                server_release.send(()).unwrap();
                server_finished.await.unwrap();
            }
            assert!(
                tokio::time::timeout(Duration::from_secs(1), process)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_ok()
            );
            assert!(cleanup.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn the_server_and_the_signal_may_borrow_state_that_is_not_send() {
        use std::rc::Rc;
        let local = Rc::new(());
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let result = run(
            async {
                let _borrow = &local;
                Ok(())
            },
            async move {
                token.cancelled().await;
                Ok(())
            },
            shutdown,
            async {
                let _borrow = &local;
                Ok(())
            },
        )
        .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn a_failed_signal_is_seen_before_the_token_and_the_components() {
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let result = run(
            async { Err(io::Error::other("server failure")) },
            async { Err(task_runtime_error()) },
            shutdown,
            async { Err(io::Error::other("signal failure")) },
        )
        .await;
        assert!(matches!(result, Err(ProcessError::ShutdownSignal(_))));
    }

    #[tokio::test]
    async fn a_server_ending_is_seen_before_a_task_runtime_ending_at_once() {
        use std::task::{Context, Poll, Waker};
        let ready = Arc::new(AtomicBool::new(false));
        let runtime_ready = ready.clone();
        let server_ready = ready.clone();
        let server = std::future::poll_fn(move |_| {
            if server_ready.load(Ordering::SeqCst) {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        });
        let task_runtime = async move {
            runtime_ready.store(true, Ordering::SeqCst);
            Ok(())
        };
        let mut process = Box::pin(run(server, task_runtime, CancellationToken::new(), std::future::pending()));
        assert!(matches!(
            process.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Pending
        ));
        // The task_runtime task completes before the process gets its next poll.
        tokio::task::yield_now().await;
        assert!(ready.load(Ordering::SeqCst));
        assert!(matches!(process.await, Err(ProcessError::ServerStopped)));
    }

    mod processors {
        use super::*;
        use crate::process::FailureCause;
        use cqrsx_core::{
            domain::{
                aggregate::Aggregate,
                command::Decide,
                event::{EventEnvelope, Events},
            },
            memory::{
                checkpoint_store::MemoryCheckpointStore, event_repository::MemoryEventRepository,
                view_repository::MemoryViewRepository,
            },
            projection::processor::{
                ProjectionProcessor,
                config::ProcessorConfig,
                observer::{LeaseChange, ProjectionObserver},
            },
            view::{View, projection::ViewProjection},
        };
        use serde::{Deserialize, Serialize};
        use std::time::Duration;

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        struct Counted;

        impl Events for Counted {
            fn event_type(&self) -> &'static str {
                "counted"
            }
            fn event_version(&self) -> &'static str {
                "1"
            }
        }

        #[derive(Debug, thiserror::Error)]
        #[error("never")]
        struct Never;

        #[derive(Debug, Default, Clone, Serialize, Deserialize)]
        struct Counter;

        impl Aggregate for Counter {
            const TYPE: &'static str = "counter";
            type Id = String;
            type Command = ();
            type Event = Counted;
            type Rejection = Never;
            type Rules = ();
            fn apply(&mut self, _: Counted) {}
        }

        impl Decide<Counter> for () {
            fn decide(self, _: &Counter, _: &()) -> Result<Counted, Never> {
                Ok(Counted)
            }
        }

        #[derive(Debug, Default, Serialize, Deserialize)]
        struct Total;

        impl View<Counter> for Total {
            const NAME: &'static str = "totals";
            fn apply(&mut self, _: &EventEnvelope<Counter>) {}
        }

        /// An observer that panics as soon as its processor holds the checkpoint: a bug in the read side.
        struct Panicking;

        impl ProjectionObserver for Panicking {
            fn lease(&self, event: LeaseChange) {
                assert!(event != LeaseChange::Acquired, "a bug in an observer");
            }
        }

        fn runtime(observer: Option<Arc<dyn ProjectionObserver>>) -> ProjectionRuntime {
            let processor = ProjectionProcessor::new(
                "totals",
                Arc::new(MemoryEventRepository::default()),
                Arc::new(MemoryCheckpointStore::default()),
                Arc::new(ViewProjection::new(Arc::new(
                    MemoryViewRepository::<Total, Counter>::default(),
                ))),
                ProcessorConfig::default(),
            );
            let processor = match observer {
                Some(observer) => processor.with_observer(observer),
                None => processor,
            };
            ProjectionRuntime::new().with_processor(processor)
        }

        /// A server and a task runtime that run until the token is cancelled.
        fn components(
            shutdown: &CancellationToken,
        ) -> (
            impl Future<Output = io::Result<()>>,
            impl Future<Output = Result<(), TaskRuntimeError>> + Send + 'static,
        ) {
            let (server, runtime) = (shutdown.clone(), shutdown.clone());
            (
                async move {
                    server.cancelled().await;
                    Ok(())
                },
                async move {
                    runtime.cancelled().await;
                    Ok(())
                },
            )
        }

        #[tokio::test]
        async fn a_panicking_processor_stops_the_server_and_fails_the_process() {
            let shutdown = CancellationToken::new();
            let (server, task_runtime) = components(&shutdown);
            let result = run_with_processors(
                server,
                task_runtime,
                runtime(Some(Arc::new(Panicking))),
                shutdown.clone(),
                std::future::pending(),
            )
            .await;
            assert!(matches!(&result, Err(ProcessError::ReadSide(ReadSideStopped(message))) if message.contains("totals")));
            assert_eq!(result.unwrap_err().cause(), FailureCause::Runtime);
            assert!(shutdown.is_cancelled(), "the panic stopped everything else");
        }

        #[tokio::test]
        async fn a_requested_stop_ends_every_component_and_the_processors_last() {
            let shutdown = CancellationToken::new();
            let (server, task_runtime) = components(&shutdown);
            let stop = shutdown.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                stop.cancel();
            });
            let result = run_with_processors(server, task_runtime, runtime(None), shutdown.clone(), std::future::pending()).await;
            assert!(result.is_ok(), "{result:?}");
        }
    }
}
