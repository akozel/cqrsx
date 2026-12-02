//! Fixtures of the framework's tests: a box office of shows and the fans' wallets as two modules, a step of a chain and an
//! e-mail between them, a view of each.
use crate::{
    Cqrsx,
    build::Builder,
    memory::InMemory,
    module::Module,
    settings::Settings,
    setup::{Setup, SetupError},
};
use cqrsx_core::{
    command::observer::{AnyCommandObserver, AnyCommandReport, AnyOutcome},
    domain::{
        aggregate::Aggregate,
        command::{Command, Decide, Label},
        event::{DecodeError, EventEnvelope, EventFormat, Events, Stored},
        rejection::Rejection,
    },
    projection::processor::observer::ProjectionObserver,
    reactions::{Decided, Reactions, Then},
    task::{
        Task,
        policy::{RetryPause, TaskPolicy},
    },
    view::View,
    worker::{
        TaskHandler, TaskResult,
        context::{TaskCommand, TaskContext},
        dependencies::DependencyId,
    },
};
// The id of a command is in every test's hands.
pub(crate) use cqrsx_core::domain::command::CommandId;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io,
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

/// The box office of a show: a seat goes to one fan.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Show {
    seats: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum ShowEvent {
    Booked { seat: String, fan: String },
}

impl Events for ShowEvent {
    fn event_type(&self) -> &'static str {
        "booked"
    }

    fn event_version(&self) -> i32 {
        1
    }

    /// As the default does, except that a payload with the fan [`UNDECODABLE`] panics: a defect of the application's
    /// decoding, for the tests that the framework survives one.
    fn decode(format: EventFormat<'_>, payload: &str, _: &Stored<'_>) -> Result<Self, DecodeError> {
        assert!(
            !payload.contains(UNDECODABLE),
            "a defect of the decoding: it panics on this payload"
        );
        serde_json::from_str(payload).map_err(|source| DecodeError::Payload {
            event_type: format.event_type.to_owned(),
            event_version: format.event_version,
            source,
        })
    }
}

/// The fan whose booking the decoding of [`ShowEvent`] panics on.
pub(crate) const UNDECODABLE: &str = "undecodable";

/// A booking of a seat by a fan.
#[derive(Clone, Debug)]
pub(crate) struct Book {
    pub(crate) seat: String,
    pub(crate) fan: String,
}

impl Command for Book {
    fn name(&self) -> &'static str {
        "Book"
    }

    fn labels(&self) -> Vec<Label> {
        vec![Label {
            name: "fan",
            value: self.fan.clone(),
        }]
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
#[error("seat taken")]
pub(crate) struct SeatTaken;

impl Rejection for SeatTaken {
    fn code(&self) -> &'static str {
        "seat_taken"
    }

    fn parameters(&self) -> Value {
        json!({})
    }
}

impl Aggregate for Show {
    const TYPE: &'static str = "show";
    type Id = String;
    type Command = Book;
    type Event = ShowEvent;
    type Rejection = SeatTaken;
    type Rules = ();

    fn apply(&mut self, ShowEvent::Booked { seat, fan }: ShowEvent) {
        self.seats.insert(seat, fan);
    }
}

impl Decide<Show> for Book {
    fn decide(self, show: &Show, _: &()) -> Result<ShowEvent, SeatTaken> {
        if show.seats.contains_key(&self.seat) {
            return Err(SeatTaken);
        }
        Ok(ShowEvent::Booked {
            seat: self.seat,
            fan: self.fan,
        })
    }
}

/// A booked seat goes into the fan's wallet.
impl Reactions for Show {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        let ShowEvent::Booked { seat, fan } = decided.event;
        then.task(RecordTicket {
            fan: fan.clone(),
            seat: seat.clone(),
        });
    }
}

/// A fan's wallet: every ticket once, so a redelivered step is refused.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Wallet {
    tickets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum WalletEvent {
    Recorded { seat: String },
}

impl Events for WalletEvent {
    fn event_type(&self) -> &'static str {
        "recorded"
    }

    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Record {
    pub(crate) seat: String,
}

impl Command for Record {
    fn name(&self) -> &'static str {
        "Record"
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
#[error("already recorded")]
pub(crate) struct AlreadyRecorded;

impl Rejection for AlreadyRecorded {
    fn code(&self) -> &'static str {
        "already_recorded"
    }

    fn parameters(&self) -> Value {
        json!({})
    }
}

impl Aggregate for Wallet {
    const TYPE: &'static str = "wallet";
    type Id = String;
    type Command = Record;
    type Event = WalletEvent;
    type Rejection = AlreadyRecorded;
    type Rules = ();

    fn apply(&mut self, WalletEvent::Recorded { seat }: WalletEvent) {
        self.tickets.push(seat);
    }
}

impl Decide<Wallet> for Record {
    fn decide(self, wallet: &Wallet, _: &()) -> Result<WalletEvent, AlreadyRecorded> {
        if wallet.tickets.contains(&self.seat) {
            return Err(AlreadyRecorded);
        }
        Ok(WalletEvent::Recorded { seat: self.seat })
    }
}

/// A recorded ticket is mailed to its fan.
impl Reactions for Wallet {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        let WalletEvent::Recorded { seat } = decided.event;
        then.task(MailTicket {
            to: decided.aggregate_id.clone(),
            seat: seat.clone(),
        });
    }
}

/// The step of the chain: the ticket goes into the fan's wallet.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct RecordTicket {
    pub(crate) fan: String,
    pub(crate) seat: String,
}

impl Task for RecordTicket {
    const TYPE: &'static str = "record_ticket";
    const VERSION: i32 = 1;
}

/// Records the ticket; the step delivered again is a duplicate, which is done.
pub(crate) struct RecordInWallet;

impl TaskHandler<RecordTicket> for RecordInWallet {
    async fn handle(&self, task: RecordTicket, _: &TaskContext, command: TaskCommand) -> TaskResult {
        command.execute::<Wallet>(&task.fan, Record { seat: task.seat }).await.into()
    }
}

/// The e-mail of a ticket.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct MailTicket {
    pub(crate) to: String,
    pub(crate) seat: String,
}

impl Task for MailTicket {
    const TYPE: &'static str = "mail_ticket";
    const VERSION: i32 = 1;
}

/// A mail service that records the letters, refuses the first `refusals` of them and crashes on the first `crashes`
/// (the handler panics).
#[derive(Default)]
pub(crate) struct Mailbox {
    pub(crate) sent: Mutex<Vec<String>>,
    pub(crate) refusals: AtomicUsize,
    pub(crate) crashes: AtomicUsize,
}

impl Mailbox {
    pub(crate) fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }
}

/// Mails the ticket.
pub(crate) struct SendMail;

impl TaskHandler<MailTicket> for SendMail {
    const DEPENDENCIES: &'static [DependencyId] = &[DependencyId::of::<Mailbox>()];

    async fn handle(&self, task: MailTicket, ctx: &TaskContext, _: TaskCommand) -> TaskResult {
        let mailbox = ctx.dependency::<Mailbox>().expect("the build checks the dependencies");
        let crash = mailbox
            .crashes
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        assert!(crash.is_err(), "injected crash of the mail service");
        if mailbox
            .refusals
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return TaskResult::retry("mailbox busy");
        }
        mailbox.sent.lock().unwrap().push(format!("{}:{}", task.to, task.seat));
        TaskResult::Done
    }
}

/// The seats of a show and their fans.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Hall {
    pub(crate) seats: BTreeMap<String, String>,
}

impl View<Show> for Hall {
    const NAME: &'static str = "halls";

    fn apply(&mut self, event: &EventEnvelope<Show>) {
        let ShowEvent::Booked { seat, fan } = &event.payload;
        self.seats.insert(seat.clone(), fan.clone());
    }
}

/// The tickets of a fan.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Tickets {
    pub(crate) seats: Vec<String>,
}

impl View<Wallet> for Tickets {
    const NAME: &'static str = "tickets";

    fn apply(&mut self, event: &EventEnvelope<Wallet>) {
        let WalletEvent::Recorded { seat } = &event.payload;
        self.seats.push(seat.clone());
    }
}

/// The box office: the shows and their halls.
pub(crate) fn shows(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("shows").aggregate::<Show>(()).view::<Hall, Show>())
}

/// The wallets: their tickets, the step that records one (a second between attempts, three attempts) and its e-mail
/// (backing off from a second to eight, six attempts), and a mailbox of their own.
pub(crate) fn wallets(_: &Setup) -> Result<Module, SetupError> {
    let step = TaskPolicy::new(RetryPause::fixed(Duration::from_secs(1)), NonZeroU16::new(3).unwrap());
    let mail = TaskPolicy::new(
        RetryPause::backoff(Duration::from_secs(1), Duration::from_secs(8)),
        NonZeroU16::new(6).unwrap(),
    );
    Ok(Module::new("wallets")
        .aggregate::<Wallet>(())
        .view::<Tickets, Wallet>()
        .provide(Arc::new(Mailbox::default()))
        .task(RecordInWallet, step)
        .task(SendMail, mail))
}

/// Both modules without their views: a node of the event store and the outbox alone.
pub(crate) fn shows_and_wallets_without_views(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("shows_and_wallets")
        .aggregate::<Show>(())
        .aggregate::<Wallet>(())
        .provide(Arc::new(Mailbox::default()))
        .task(RecordInWallet, TaskPolicy::default())
        .task(SendMail, TaskPolicy::default()))
}

/// A builder over the stores in memory, for the journal and the views: what a test adds its modules to.
pub(crate) fn memory_builder() -> Builder {
    Cqrsx::with_settings(Settings::default())
        .event_store(InMemory)
        .projections(InMemory)
}

/// Both modules in memory with a mailbox of the test instead of the wallets' own.
pub(crate) async fn framework() -> (Cqrsx, Arc<Mailbox>) {
    let mailbox = Arc::new(Mailbox::default());
    let cqrsx = memory_builder()
        .module(shows)
        .module(wallets)
        .provide(mailbox.clone())
        .build()
        .await
        .unwrap();
    (cqrsx, mailbox)
}

/// A booking of `seat` by `fan`.
pub(crate) fn book(seat: &str, fan: &str) -> Book {
    Book {
        seat: seat.into(),
        fan: fan.into(),
    }
}

/// Every booking `(show, seat, fan)` through the entry point.
pub(crate) async fn book_every(cqrsx: &Cqrsx, bookings: &[(&str, &str, &str)]) {
    for (show, seat, fan) in bookings {
        cqrsx
            .execute::<Show>(&(*show).into(), CommandId::generate(), book(seat, fan))
            .await
            .unwrap();
    }
}

/// The output of `future`, which must not wait: a framework in memory builds without one.
pub(crate) fn ready<F: std::future::Future>(future: F) -> F::Output {
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match std::pin::pin!(future).poll(&mut context) {
        std::task::Poll::Ready(output) => output,
        std::task::Poll::Pending => panic!("the future waits"),
    }
}

/// Captures the log lines of the framework's own diagnostics: `ERROR` and above of `work`. Both log lines of the
/// framework are written once under the capture first: a test that runs next to it without a subscriber could
/// otherwise be the first to register their callsites, and the capture would not see them.
pub(crate) async fn capture<T>(work: impl std::future::Future<Output = T>) -> (T, String) {
    let prime = || {
        crate::diagnostics::log_unregistered_aggregate("prime");
        crate::process::ProcessError::ServerStopped.log("prime");
    };
    cqrsx_fixtures::logs::capture(prime, work).await
}

/// The environment of a test that must run alone in a process of its own: the child process re-runs one test with the
/// scenario's name in the environment (see `cqrsx_fixtures::process`).
pub(crate) use cqrsx_fixtures::process::scenario;

/// Runs the unit test `test` (its `module_path!()` and name) again in a child process with the `scenario`, after
/// `configure` set its environment; the child must pass exactly that test.
pub(crate) fn isolated(test: &str, scenario: &str, configure: impl FnOnce(&mut std::process::Command)) {
    // The task runtime's own variables, read without a prefix: a child process starts without them.
    cqrsx_fixtures::process::isolated(&crate::settings::OUTBOX, test, scenario, configure);
}

/// Writes the aggregate type, the command and the outcome of every command.
#[derive(Default)]
pub(crate) struct Log(pub(crate) Mutex<Vec<String>>);

impl AnyCommandObserver for Log {
    fn observe(&self, report: &AnyCommandReport<'_>) {
        let outcome = match &report.outcome {
            AnyOutcome::Accepted { .. } => "accepted".to_owned(),
            AnyOutcome::Rejected(rejection) => format!("{} {}", rejection.code(), rejection.parameters()),
            AnyOutcome::Duplicate { sequence } => format!("duplicate {sequence}"),
            AnyOutcome::Conflict | AnyOutcome::Unavailable => "other".to_owned(),
        };
        let (name, labels) = (report.command.name(), report.command.labels());
        self.0
            .lock()
            .unwrap()
            .push(format!("{} {name} {labels:?} {outcome}", report.aggregate_type));
    }
}

/// An observer of a processor that hears nothing.
pub(crate) struct Silent;

impl ProjectionObserver for Silent {}

/// The bytes a `tracing` subscriber writes, kept for the test that reads them; clones share them.
#[derive(Clone, Default)]
pub(crate) struct RecordingWriter(pub(crate) Arc<Mutex<Vec<u8>>>);

impl io::Write for RecordingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for RecordingWriter {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// The lines a process writes through the `log` crate when no `tracing` subscriber is installed.
pub(crate) struct RecordingLogger(Mutex<Vec<String>>);

impl RecordingLogger {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    /// The lines written so far, one per line.
    pub(crate) fn lines(&self) -> String {
        self.0.lock().unwrap().join("\n")
    }
}

impl log::Log for RecordingLogger {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        self.0.lock().unwrap().push(record.args().to_string());
    }

    fn flush(&self) {}
}
