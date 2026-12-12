//! The process of a framework: the task runtime and the projection processors side by side with the server of the
//! application until a signal, then stopped in order: the server, the task runtime, the processors (they finish what is
//! in flight and give their checkpoints back), the pools. The server is any future over the framework that ends when
//! [`Cqrsx::stopping`] is cancelled: `cqrsx_framework::axum::server` (feature `axum`), a server of another protocol the
//! application brings, or none.
//!
//! It runs on a Tokio runtime. The components share one cancellation token and the process waits for each to stop; the
//! task runtime keeps its own budget for the stop, the server and the closing of the pools have none. A process dropped
//! after it started cancels its token and leaves the task runtime to finish its stop on Tokio; nothing waits for the
//! server or closes the pools then. The parts are private: [`Builder::serve`] and [`Cqrsx::run`] are
//! the way in, [`ServeError`] and [`ProcessError`] are what comes out, each with its [`FailureCause`] and exit code,
//! [`shutdown_signal`] is the signal.
mod error;
mod lifecycle;
mod logging;

pub use error::ProcessError;
pub use logging::LoggingError;

use crate::{
    Cqrsx,
    build::{BuildError, Builder},
};
use cqrsx_core::{
    mutex::lock,
    worker::runtime::{TaskRuntimeError, handler_check::run_handler_check, prepare},
};
use lifecycle::run_with_processors;
use std::{fmt, future::Future, io, net::SocketAddr, pin::Pin, process::ExitCode, sync::Arc};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// What kind of failure stopped a process, and so whether starting it again can help: the supervisor (systemd,
/// Kubernetes) sees it as the exit code, the application's log as the cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureCause {
    /// A variable or the builder's choice of stores: the operator changes the environment; a new start repeats the
    /// failure.
    Configuration,
    /// The code of the application found at assembly (a type registered twice, a second logger): a new build is needed;
    /// a new start repeats the failure.
    Defect,
    /// A store, the address or a component of the running process: a new start may succeed.
    Runtime,
}

impl FailureCause {
    /// The exit code of `sysexits.h`: 78 (`EX_CONFIG`) for the configuration, 70 (`EX_SOFTWARE`) for a defect, 75
    /// (`EX_TEMPFAIL`, try again later) for a runtime failure. Under systemd, `Restart=on-failure` with
    /// `RestartPreventExitStatus=78 70 101` (101: a panic that reached `main`) restarts the process only after a
    /// runtime failure.
    pub fn exit_code(self) -> ExitCode {
        ExitCode::from(match self {
            Self::Configuration => 78,
            Self::Defect => 70,
            Self::Runtime => 75,
        })
    }
}

impl fmt::Display for FailureCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Configuration => "configuration",
            Self::Defect => "defect",
            Self::Runtime => "runtime",
        })
    }
}

/// Why a process did not start or stopped with a failure, as the process writes it: its logger, its settings or
/// modules (`invalid configuration: …` for a failure of the configuration), a store it could not open, its address, or
/// the running process.
#[derive(Debug, Error)]
pub enum ServeError {
    #[error("logging setup failed: {0}")]
    Logging(#[from] LoggingError),
    #[error("{}", build_error_text(.0))]
    Build(#[from] BuildError),
    #[error("cannot bind {addr}: {source}")]
    Bind { addr: SocketAddr, source: io::Error },
    #[error(transparent)]
    Process(#[from] ProcessError),
}

impl ServeError {
    /// What kind of failure it is. An address in use is a failure of the moment (the previous process has not let it go
    /// yet); an address of another host or a port the process may not take is the configuration.
    pub fn cause(&self) -> FailureCause {
        match self {
            Self::Logging(error) => error.cause(),
            Self::Build(error) => error.cause(),
            Self::Bind { source, .. } => match source.kind() {
                io::ErrorKind::AddrNotAvailable | io::ErrorKind::PermissionDenied => FailureCause::Configuration,
                _ => FailureCause::Runtime,
            },
            Self::Process(error) => error.cause(),
        }
    }

    /// The exit code of the process for its supervisor: the code of [`cause`](Self::cause).
    pub fn exit_code(&self) -> ExitCode {
        self.cause().exit_code()
    }
}

/// A failure of the configuration ([`BuildError::cause`]) reads `invalid configuration: …`; the rest as it is.
fn build_error_text(error: &BuildError) -> String {
    match error.cause() {
        FailureCause::Configuration => format!("invalid configuration: {error}"),
        FailureCause::Defect | FailureCause::Runtime => error.to_string(),
    }
}

/// The projection processors failed: one panicked (and stopped the others), or their runtime did.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("the read side stopped: {0}")]
pub struct ReadSideStopped(pub String);

type TaskRuntimeRun = Pin<Box<dyn Future<Output = Result<(), TaskRuntimeError>> + Send>>;

impl Builder {
    /// The process: installs the logger (`RUST_LOG`, one level, once per process), builds the framework, binds the
    /// address of its settings and [runs](Cqrsx::run) it until SIGINT or SIGTERM with `server`, which gets the listener and
    /// the framework and returns the future that serves it: `cqrsx_framework::axum::server` (feature `axum`), or the
    /// server of another protocol the application brings.
    pub async fn serve<S, F>(self, server: S) -> Result<(), ServeError>
    where
        S: FnOnce(TcpListener, Arc<Cqrsx>) -> F,
        F: Future<Output = io::Result<()>>,
    {
        logging::LoggingConfig::from_env()?.try_init()?;
        let cqrsx = Arc::new(self.build().await?);
        let addr = cqrsx.settings().http_addr();
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|source| ServeError::Bind { addr, source })?;
        tracing::info!("{} listening on {addr}", cqrsx.settings().application_name());
        Ok(cqrsx.run(server(listener, cqrsx.clone()), shutdown_signal()).await?)
    }
}

/// Observe SIGINT or SIGTERM on Unix, and Ctrl-C on other platforms.
///
/// Failure to install/observe a signal handler is returned to the process. A closed
/// Unix SIGTERM stream is an error rather than a successful stop request.
#[cfg(unix)]
pub async fn shutdown_signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    wait_for_signal(tokio::signal::ctrl_c(), terminate.recv()).await
}

/// Observe SIGINT or SIGTERM on Unix, and Ctrl-C on other platforms.
#[cfg(not(unix))]
pub async fn shutdown_signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(unix)]
async fn wait_for_signal(
    interrupt: impl Future<Output = io::Result<()>>,
    terminate: impl Future<Output = Option<()>>,
) -> io::Result<()> {
    tokio::select! {
        result = interrupt => result,
        signal = terminate => signal
            .ok_or_else(|| io::Error::other("SIGTERM signal stream closed")),
    }
}

impl Cqrsx {
    /// Runs the framework next to the task runtime (over the framework's queue, the policies of the task types) and the
    /// projection processors until `signal` or the framework is asked to stop. `server` is a server over the framework
    /// that ends when [`stopping`](Cqrsx::stopping) is cancelled (`cqrsx_framework::axum::server` with the feature `axum`,
    /// or a server the application brings), or [`no_server`](Cqrsx::no_server) for a process without one: a `server`
    /// that ends before the stop is a failure of the process, and the stop waits for it. `signal` ends the process
    /// ([`shutdown_signal`], or a test's future). Then the server stops taking requests, the task runtime drains, the
    /// processors finish what is in flight and give their checkpoints back, and the pools close. The answer is `Ok` for
    /// the stop by the signal or by the framework; a failure of the server (a panic of its future included), of the task
    /// runtime, of the signal or of the read side (a panicking processor) stops the rest the same way, is logged and is
    /// the answer. The processors run once, and a stopped framework does not start again: a later call ends at once.
    pub async fn run(
        &self,
        server: impl Future<Output = io::Result<()>>,
        signal: impl Future<Output = io::Result<()>>,
    ) -> Result<(), ProcessError> {
        let name = self.settings.application_name().to_owned();
        let shutdown = self.shutdown.clone();
        let processors = std::mem::take(&mut *lock(&self.processors, "framework processors"));
        let task_runtime = self.task_runtime(shutdown.clone());
        let stopped = run_with_processors(server, task_runtime, processors, shutdown, signal).await;
        if let Err(error) = &stopped {
            error.log(&format!("{name} stopped with an error"));
        }
        self.close().await;
        tracing::info!("{name} stopped");
        stopped
    }

    /// The `server` of [`run`](Cqrsx::run) for a process without a server: it waits for the framework to stop and answers
    /// `Ok`, so that the stop does not wait for a server that is not there.
    pub fn no_server(&self) -> impl Future<Output = io::Result<()>> + Send + 'static {
        let stopping = self.stopping();
        async move {
            stopping.cancelled().await;
            Ok(())
        }
    }

    /// The task runtime over the framework's queue, prepared now and started by its first poll. Without a task handler
    /// no worker runs and nothing is claimed: until the stop the process only checks the queue for the tasks that wait
    /// for a handler, as the runtime does for the formats it has none for.
    fn task_runtime(&self, shutdown: CancellationToken) -> TaskRuntimeRun {
        let Some(dispatcher) = self.dispatcher.clone() else {
            let (queue, config) = (self.stores.task_queue(), self.settings.task_runtime().clone());
            return Box::pin(async move {
                run_handler_check(queue, config, shutdown).await;
                Ok(())
            });
        };
        let (config, policies) = (self.settings.task_runtime().clone(), self.policies.clone());
        Box::pin(prepare(self.stores.task_queue(), dispatcher, config, policies).run(shutdown))
    }

    /// Closes the pools of a framework over PostgreSQL: the main pool, the projection pool, the history pool.
    async fn close(&self) {
        self.stores.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "projections-mongodb")]
    use crate::mongodb::MongoDbOpenError;
    #[cfg(feature = "event-store-postgres")]
    use crate::postgres::PostgresOpenError;
    use crate::{
        memory::InMemory,
        module::Module,
        settings::{ApplicationDefaults, Settings, SettingsError},
        setup::{Setup, SetupError},
        test_support::*,
    };
    use cqrsx_core::{
        memory::task_queue::{QueuedTask, TaskStatus},
        projection::checkpoint::CheckpointStore,
        task::policy::TaskPolicy,
    };
    use std::{
        future::{pending, ready},
        time::Duration,
    };

    #[test]
    fn startup_errors_read_as_the_process_wrote_them_with_their_causes() {
        use FailureCause::{Configuration, Defect, Runtime};
        let invalid = |variable: &str| SettingsError::Variable {
            name: variable.to_owned(),
            message: "must be positive".to_owned(),
        };
        let bind = |kind, text: &str| ServeError::Bind {
            addr: "127.0.0.1:8080".parse().unwrap(),
            source: io::Error::new(kind, text),
        };
        let errors = [
            ServeError::Build(BuildError::Settings(invalid("TICKETING_SNAPSHOT_EVERY"))),
            ServeError::Build(BuildError::Setup(SetupError::Variable {
                name: "TICKETING_TICKET_LIMIT".into(),
                message: "must be positive".into(),
            })),
            ServeError::Build(BuildError::Setup(SetupError::failed(io::Error::other("no client")))),
            ServeError::Build(BuildError::AggregateTwice("show")),
            ServeError::Build(BuildError::DescribedTwice {
                key: "TICKETING_TICKET_LIMIT".into(),
                first: "4".into(),
                second: "5".into(),
            }),
            ServeError::Build(BuildError::ViewsWithoutJournal("MongoDB")),
            ServeError::Build(BuildError::ViewTypeTwice("Hall")),
            ServeError::Build(BuildError::NoJournal),
            ServeError::Build(BuildError::ViewsWithoutStore),
            ServeError::Build(BuildError::UnreadableFormats {
                aggregate_type: "show",
                formats: vec![cqrsx_core::journal::repository::StoredFormat {
                    event_type: "seat_booked".into(),
                    event_version: 3,
                }],
            }),
            ServeError::Build(BuildError::StoredFormats {
                aggregate_type: "show",
                source: cqrsx_core::journal::PersistenceError::Connection("the pool timed out".into()),
            }),
            bind(io::ErrorKind::AddrInUse, "in use"),
            bind(io::ErrorKind::AddrNotAvailable, "not here"),
            bind(io::ErrorKind::PermissionDenied, "a privileged port"),
            ServeError::from(ProcessError::ReadSide(ReadSideStopped(
                "projection processor halls panicked".into(),
            ))),
            ServeError::from(ProcessError::Server(io::Error::other("accept"))),
            ServeError::from(ProcessError::ServerStopped),
            ServeError::from(ProcessError::ServerPanicked),
            ServeError::from(ProcessError::ShutdownSignal(io::Error::other("no handler"))),
            ServeError::from(ProcessError::TaskRuntimeStopped),
        ];
        let read: Vec<(String, FailureCause)> = errors.iter().map(|error| (error.to_string(), error.cause())).collect();
        let expected = [
            (
                "invalid configuration: TICKETING_SNAPSHOT_EVERY: must be positive",
                Configuration,
            ),
            (
                "invalid configuration: TICKETING_TICKET_LIMIT: must be positive",
                Configuration,
            ),
            ("no client", Runtime),
            (
                "the aggregate type `show` is registered twice: one executor per aggregate type",
                Defect,
            ),
            (
                "the key `TICKETING_TICKET_LIMIT` is described twice, as `4` and as `5`",
                Defect,
            ),
            (
                "invalid configuration: the views in MongoDB need the journal in PostgreSQL",
                Configuration,
            ),
            (
                "the view type `Hall` is registered twice: one view type, one aggregate type",
                Defect,
            ),
            (
                "invalid configuration: the framework has no journal: give the builder `event_store(..)`",
                Configuration,
            ),
            (
                "invalid configuration: the views have no store: give the builder `projections(..)`",
                Configuration,
            ),
            (
                "the journal of `show` holds formats this build does not read: seat_booked v3",
                Defect,
            ),
            (
                "the stored formats of the journal of `show` could not be read: the pool timed out",
                Runtime,
            ),
            ("cannot bind 127.0.0.1:8080: in use", Runtime),
            ("cannot bind 127.0.0.1:8080: not here", Configuration),
            ("cannot bind 127.0.0.1:8080: a privileged port", Configuration),
            ("the read side stopped: projection processor halls panicked", Runtime),
            ("server failed", Runtime),
            ("server terminated before shutdown", Runtime),
            ("server panicked", Runtime),
            ("failed to observe a shutdown signal", Runtime),
            ("task runtime terminated before shutdown", Runtime),
        ];
        let expected: Vec<(String, FailureCause)> = expected.iter().map(|(text, cause)| (text.to_string(), *cause)).collect();
        assert_eq!(read, expected);

        let level = ServeError::from(logging::LoggingConfig::from_lookup(|_| Some("loud".into())).unwrap_err());
        assert!(level.to_string().starts_with("logging setup failed: RUST_LOG: "), "{level}");
        assert_eq!(level.cause(), Configuration);
    }

    /// The exit code of each cause is that of `sysexits.h`; the cause reads as one word in a log.
    #[test]
    fn every_cause_has_its_exit_code_and_its_word() {
        use FailureCause::{Configuration, Defect, Runtime};
        assert_eq!(
            [Configuration, Defect, Runtime].map(|cause| (cause.exit_code(), cause.to_string())),
            [
                (ExitCode::from(78), "configuration".to_owned()),
                (ExitCode::from(70), "defect".to_owned()),
                (ExitCode::from(75), "runtime".to_owned()),
            ]
        );
        let error = ServeError::Build(BuildError::NoJournal);
        assert_eq!(error.exit_code(), Configuration.exit_code());
        assert_eq!(ProcessError::ServerStopped.exit_code(), Runtime.exit_code());
    }

    /// A framework in memory with both modules, run with the server `server` makes and with `signal`, until it stops by
    /// itself: its answer, after the processors gave their checkpoints back.
    async fn stopped_with<I, S>(server: impl FnOnce(CancellationToken) -> I, signal: S) -> Result<(), ProcessError>
    where
        I: Future<Output = io::Result<()>>,
        S: Future<Output = io::Result<()>>,
    {
        let (cqrsx, _) = framework().await;
        let checkpoints = cqrsx.checkpoints().unwrap().clone();
        let answer = tokio::time::timeout(Duration::from_secs(10), cqrsx.run(server(cqrsx.stopping()), signal))
            .await
            .expect("a failed component stops the process");
        let rows = checkpoints.status(None).await.unwrap();
        assert!(rows.iter().all(|row| row.owner.is_none()), "{rows:?}");
        answer
    }

    /// A failed server, a server that ended before the stop and a signal that cannot be observed stop the process, and
    /// the failure is the answer of `run`: a failure of the moment, which a new start may mend.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_component_stops_the_process_and_is_the_answer_of_run() {
        let failed = stopped_with(|_| ready(Err(io::Error::other("accept"))), pending()).await;
        assert!(matches!(failed, Err(ProcessError::Server(_))), "{failed:?}");
        let ended = stopped_with(|_| ready(Ok(())), pending()).await;
        assert!(matches!(ended, Err(ProcessError::ServerStopped)), "{ended:?}");
        let until_stopped = |stopping: CancellationToken| async move {
            stopping.cancelled().await;
            Ok(())
        };
        let unobserved = stopped_with(until_stopped, ready(Err(io::Error::other("no handler")))).await;
        assert!(matches!(unobserved, Err(ProcessError::ShutdownSignal(_))), "{unobserved:?}");
        for answer in [failed, ended, unobserved] {
            assert_eq!(answer.unwrap_err().cause(), FailureCause::Runtime);
        }
        let signalled = stopped_with(until_stopped, ready(Ok(()))).await;
        assert!(signalled.is_ok(), "the signal stops it with `Ok`: {signalled:?}");
    }

    /// A processor that panics (here, its observer) stops the server and the task runtime, and the read side's failure
    /// is the answer of `run`; the log names the process that stopped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_processor_is_the_answer_of_run() {
        struct Panicking;
        impl cqrsx_core::projection::processor::observer::ProjectionObserver for Panicking {
            fn lease(&self, _: cqrsx_core::projection::processor::observer::LeaseChange) {
                panic!("a bug in an observer");
            }
        }
        let cqrsx = memory_builder()
            .module(shows)
            .module(|_: &crate::setup::Setup| {
                Ok(crate::module::Module::new("observer").observe_projections(|_| Arc::new(Panicking)))
            })
            .build()
            .await
            .unwrap();
        let (answer, log) = capture(async {
            tokio::time::timeout(Duration::from_secs(10), cqrsx.run(cqrsx.no_server(), pending()))
                .await
                .expect("the panic stops the process")
        })
        .await;
        assert!(
            matches!(&answer, Err(ProcessError::ReadSide(ReadSideStopped(message))) if message.contains("halls")),
            "{answer:?}"
        );
        assert!(log.contains("stopped with an error"), "{log}");
    }

    /// The decoding of an event is code of the application: its panic on the live feed is the failure of the view, the
    /// processor goes on trying, and `run` ends only by the signal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panic_of_the_decoding_is_not_the_answer_of_run() {
        let cqrsx = Arc::new(memory_builder().module(shows).build().await.unwrap());
        cqrsx
            .execute::<Show>(&"s1".into(), CommandId::generate(), book("A1", UNDECODABLE))
            .await
            .unwrap();
        let checkpoints = cqrsx.checkpoints().unwrap().clone();
        let stop = CancellationToken::new();
        let signal = {
            let stop = stop.clone();
            async move {
                stop.cancelled().await;
                Ok(())
            }
        };
        let run = tokio::spawn({
            let cqrsx = cqrsx.clone();
            async move { cqrsx.run(cqrsx.no_server(), signal).await }
        });
        let failed = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let rows = checkpoints.status(None).await.unwrap();
                if rows.iter().any(|row| row.failures >= 2) {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the processor records the failure and tries again");
        assert!(
            failed.iter().any(|row| row
                .last_error
                .as_deref()
                .is_some_and(|error| error.ends_with("deserialization: booked v1 panic"))),
            "{failed:?}"
        );
        assert!(!run.is_finished(), "the panic of the decoding did not end the process");
        stop.cancel();
        let answer = tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .expect("the signal stops the process")
            .unwrap();
        assert!(answer.is_ok(), "{answer:?}");
    }

    /// A URL or URI of a store that does not parse is an invalid configuration too.
    #[test]
    fn an_unparsable_store_address_is_an_invalid_configuration() {
        #[cfg(feature = "event-store-postgres")]
        assert_eq!(
            ServeError::from(BuildError::from(PostgresOpenError::Url {
                variable: "SHOP_DATABASE_URL".into(),
                source: sqlx::Error::Configuration("invalid port number".into()),
            }))
            .to_string(),
            "invalid configuration: SHOP_DATABASE_URL: error with configuration: invalid port number"
        );
        #[cfg(feature = "projections-mongodb")]
        assert!(
            ServeError::from(BuildError::from(MongoDbOpenError::Uri {
                variable: "SHOP_MONGODB_URI".into(),
                source: ::mongodb::error::Error::custom("no scheme"),
            }))
            .to_string()
            .starts_with("invalid configuration: SHOP_MONGODB_URI: ")
        );
        #[cfg(feature = "event-store-postgres")]
        assert_eq!(
            ServeError::from(BuildError::from(PostgresOpenError::Pool {
                pool: "main",
                source: sqlx::Error::PoolTimedOut,
            }))
            .to_string(),
            "cannot connect to PostgreSQL: pool timed out while waiting for an open connection"
        );
    }

    /// The process: the logger once, the framework, its address. A taken address fails the start; the logger of a second
    /// start in one process fails it before anything else.
    #[test]
    fn a_taken_address_fails_the_start() {
        use crate::test_support;
        if test_support::scenario().is_some() {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = taken.local_addr().unwrap().to_string();
                let serve = || {
                    let addr = addr.clone();
                    Cqrsx::from_lookup("SHOP", move |name| (name == "SHOP_HTTP_ADDR").then(|| addr.clone()))
                        .event_store(InMemory)
                        .projections(InMemory)
                        .module(shows)
                        .serve(|_, _| ready(Ok(())))
                };
                let refused = serve().await.unwrap_err();
                assert!(matches!(refused, ServeError::Bind { .. }), "{refused:?}");
                assert!(refused.to_string().starts_with(&format!("cannot bind {addr}: ")), "{refused}");
                assert_eq!(
                    refused.cause(),
                    FailureCause::Runtime,
                    "the address may be free at the next start"
                );
                let second = serve().await.unwrap_err();
                assert!(matches!(second, ServeError::Logging(_)), "one logger per process: {second:?}");
                assert_eq!(second.cause(), FailureCause::Defect);
            });
            return;
        }
        test_support::isolated(concat!(module_path!(), "::a_taken_address_fails_the_start"), "taken", |_| {});
    }

    /// G-30 without a server (`no_server`): the task runtime runs the chain and the processor writes the hall until the
    /// signal; then the processors give their checkpoints back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_process_without_a_server_runs_the_tasks_and_the_processors_until_the_signal() {
        let mailbox = Arc::new(Mailbox::default());
        let cqrsx = Arc::new(
            memory_builder()
                .module(shows)
                .module(wallets)
                .provide(mailbox.clone())
                .build()
                .await
                .unwrap(),
        );
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        let checkpoints = cqrsx.checkpoints().unwrap().clone();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let mut running = tokio::spawn({
            let cqrsx = cqrsx.clone();
            async move {
                cqrsx
                    .run(cqrsx.no_server(), async move {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while mailbox.sent().is_empty() || cqrsx.view::<Hall>().get(&"s-1").await.unwrap().is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the task runtime ran the chain and the processor wrote the hall");
        assert!(
            tokio::time::timeout(Duration::from_millis(500), &mut running).await.is_err(),
            "a process with views must live until its signal"
        );
        assert!(!cqrsx.stopping().is_cancelled(), "nothing but the signal stops it");
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();
        let rows = checkpoints.status(None).await.unwrap();
        assert!(
            rows.iter().all(|row| row.owner.is_none()),
            "the processors gave their checkpoints back: {rows:?}"
        );
    }

    /// A process without views, the event store and the outbox alone, runs its tasks and lives until the signal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_process_without_views_runs_the_tasks_until_the_signal() {
        let mailbox = Arc::new(Mailbox::default());
        let cqrsx = Arc::new(
            Cqrsx::with_settings(Settings::default())
                .event_store(InMemory)
                .module(shows_and_wallets_without_views)
                .provide(mailbox.clone())
                .build()
                .await
                .unwrap(),
        );
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let mut running = tokio::spawn({
            let cqrsx = cqrsx.clone();
            async move {
                cqrsx
                    .run(cqrsx.no_server(), async move {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while mailbox.sent().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the task runtime ran the chain");
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut running).await.is_err(),
            "a process without views must live until its signal"
        );
        assert!(!cqrsx.stopping().is_cancelled(), "nothing but the signal stops it");
        stop.send(()).unwrap();
        running.await.unwrap().unwrap();
    }

    /// What the task runtime of a process over `module` logs at `warn` once a booking's task of the type `waiting` has
    /// waited for some checks, with a check every 20 ms. The runtime is polled here, not spawned as `run` spawns it, so
    /// that the capture sees its lines.
    async fn warned(module: fn(&Setup) -> Result<Module, SetupError>, waiting: &str) -> String {
        const DEFAULTS: ApplicationDefaults = ApplicationDefaults::new("test", &[("OUTBOX_HANDLER_CHECK_MS", "20")]);
        let settings = Settings::from_lookup("TEST", |_| None, &DEFAULTS).unwrap();
        let cqrsx = Cqrsx::with_settings(settings)
            .event_store(InMemory)
            .module(module)
            .build()
            .await
            .unwrap();
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        let stop = CancellationToken::new();
        let (_, log) = cqrsx_fixtures::logs::capture_at(tracing::Level::WARN, || {}, async {
            let stopping = async {
                let pending = || {
                    let tasks = cqrsx.outbox().unwrap().tasks();
                    let waits =
                        |task: &QueuedTask| task.status == TaskStatus::Pending && task.entry.task.format().task_type() == waiting;
                    tasks.iter().any(waits)
                };
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !pending() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the task waits in the outbox");
                tokio::time::sleep(Duration::from_millis(300)).await;
                stop.cancel();
            };
            let (answer, ()) = tokio::join!(cqrsx.task_runtime(stop.clone()), stopping);
            answer.unwrap();
        })
        .await;
        log
    }

    /// The shows alone: their reaction plans `record_ticket`, and the process has no task handler at all.
    fn shows_alone(_: &Setup) -> Result<Module, SetupError> {
        Ok(Module::new("shows").aggregate::<Show>(()))
    }

    /// The wallets record the ticket, and no handler sends its e-mail.
    fn wallets_without_mail(_: &Setup) -> Result<Module, SetupError> {
        Ok(Module::new("shows_and_wallets")
            .aggregate::<Show>(())
            .aggregate::<Wallet>(())
            .task(RecordInWallet, TaskPolicy::default()))
    }

    /// A process warns about the tasks its build cannot run: one without any task handler about every format that
    /// waits, one with handlers about the format it has none for, and not about the format it runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_process_reports_the_tasks_that_wait_for_a_handler_it_does_not_have() {
        let line = |task_type: &str| {
            format!(
                "tasks wait for a handler this process does not have component=\"task\" task_type={task_type} \
                 task_version=1 tasks=1"
            )
        };
        let log = warned(shows_alone, "record_ticket").await;
        assert!(log.contains(&line("record_ticket")), "{log}");
        let log = warned(wallets_without_mail, "mail_ticket").await;
        assert!(log.contains(&line("mail_ticket")), "{log}");
        assert!(!log.contains("task_type=record_ticket"), "the ticket was recorded: {log}");
    }

    /// `catch_up` took the processors: a `run` after it still runs the task runtime and lives until its signal, and the
    /// signal stops it with `Ok`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_run_after_catch_up_runs_until_the_signal() {
        let mailbox = Arc::new(Mailbox::default());
        let cqrsx = Arc::new(
            memory_builder()
                .module(shows)
                .module(wallets)
                .provide(mailbox.clone())
                .build()
                .await
                .unwrap(),
        );
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        cqrsx.catch_up().await.unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let mut running = tokio::spawn({
            let cqrsx = cqrsx.clone();
            async move {
                cqrsx
                    .run(cqrsx.no_server(), async move {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while mailbox.sent().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the task runtime ran the chain");
        assert!(
            tokio::time::timeout(Duration::from_millis(500), &mut running).await.is_err(),
            "a run after `catch_up` must live until its signal"
        );
        assert!(!cqrsx.stopping().is_cancelled(), "nothing but the signal stops it");
        stop.send(()).unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("the signal stops it")
            .unwrap();
        assert!(answer.is_ok(), "{answer:?}");
    }

    /// A framework that a `run` stopped does not start again: the stop cancelled the shared token, so a later `run`
    /// ends at once with `Ok`, even with a signal that never comes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stopped_framework_does_not_run_again() {
        let (cqrsx, _) = framework().await;
        let first = tokio::time::timeout(Duration::from_secs(10), cqrsx.run(cqrsx.no_server(), ready(Ok(()))))
            .await
            .expect("the signal stops the first run");
        assert!(first.is_ok(), "{first:?}");
        assert!(cqrsx.stopping().is_cancelled());
        let second = tokio::time::timeout(Duration::from_secs(2), cqrsx.run(cqrsx.no_server(), pending()))
            .await
            .expect("a stopped framework ends the second run at once");
        assert!(second.is_ok(), "{second:?}");
    }

    /// `Builder::serve` whole, in a process of its own: it binds the address of the settings, hands the listener to the
    /// server and lives until a real SIGTERM, which stops it with `Ok`. The signal is sent again every 200 ms, as one
    /// that comes before `shutdown_signal` has its handler is lost.
    #[cfg(unix)]
    #[test]
    fn serve_runs_until_sigterm_in_an_isolated_process() {
        use crate::test_support;
        use std::sync::atomic::{AtomicBool, Ordering};
        if test_support::scenario().is_some() {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                // The handler of the OS goes in before the first SIGTERM: an early one must not kill the process.
                let _kept = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
                let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = free.local_addr().unwrap();
                drop(free);
                let served = Arc::new(AtomicBool::new(false));
                let done = Arc::new(AtomicBool::new(false));
                let sender = std::thread::spawn({
                    let done = done.clone();
                    move || {
                        while !done.load(Ordering::SeqCst) {
                            let _ = std::process::Command::new("kill")
                                .args(["-TERM", &std::process::id().to_string()])
                                .status();
                            std::thread::sleep(Duration::from_millis(200));
                        }
                    }
                });
                let text = addr.to_string();
                let answer = tokio::time::timeout(
                    Duration::from_secs(10),
                    Cqrsx::from_lookup("SHOP", move |name| (name == "SHOP_HTTP_ADDR").then(|| text.clone()))
                        .event_store(InMemory)
                        .projections(InMemory)
                        .module(shows)
                        .serve({
                            let served = served.clone();
                            move |listener, cqrsx| {
                                assert_eq!(listener.local_addr().unwrap(), addr);
                                served.store(true, Ordering::SeqCst);
                                async move {
                                    cqrsx.stopping().cancelled().await;
                                    drop(listener);
                                    Ok(())
                                }
                            }
                        }),
                )
                .await;
                done.store(true, Ordering::SeqCst);
                sender.join().unwrap();
                let answer = answer.expect("SIGTERM stops the process");
                assert!(answer.is_ok(), "{answer:?}");
                assert!(served.load(Ordering::SeqCst), "the server got the listener");
            });
            return;
        }
        test_support::isolated(
            concat!(module_path!(), "::serve_runs_until_sigterm_in_an_isolated_process"),
            "serve_sigterm",
            |_| {},
        );
    }

    #[test]
    fn registering_signal_observation_waits_without_sending_os_signals() {
        use crate::test_support;
        if test_support::scenario().is_some() {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                assert!(
                    tokio::time::timeout(std::time::Duration::ZERO, shutdown_signal())
                        .await
                        .is_err()
                );
            });
            return;
        }
        test_support::isolated(
            concat!(
                module_path!(),
                "::registering_signal_observation_waits_without_sending_os_signals"
            ),
            "signal_registration",
            |_| {},
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn interrupt_success() {
        assert!(wait_for_signal(ready(Ok(())), pending()).await.is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn interrupt_error_preserves_source() {
        let result = wait_for_signal(
            ready(Err(io::Error::new(io::ErrorKind::PermissionDenied, "interrupt failed"))),
            pending(),
        )
        .await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn terminate_success() {
        assert!(wait_for_signal(pending(), ready(Some(()))).await.is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn terminate_closed_stream_is_error() {
        let error = wait_for_signal(pending(), ready(None)).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert_eq!(error.to_string(), "SIGTERM signal stream closed");
    }
}
