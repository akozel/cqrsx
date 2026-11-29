//! The derive macros as a downstream crate uses them: what their expansions do once compiled, on the edges the
//! examples leave out (generic types, raw field names, enums without variants, an overridden code).
// Test code: a panic is the failed check (rule 8 of .claude/rules/rust-style.md); clippy.toml allows it only inside
// `#[test]` functions, not in the helpers of this crate.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::indexing_slicing
)]
use cqrsx_core::{
    command::{CommandError, CommandExecutor, CommitReport, metadata::CommandMetadata},
    domain::{
        aggregate::Aggregate,
        command::{Command, CommandId, Decide, Label},
        event::{Event, Events},
        rejection::Rejection,
    },
    task::{NewTask, Task, attempt::TaskAttempt, format::TaskFormat},
    worker::{
        TaskHandler, TaskResult,
        adapter::{TaskAdapter, json::JsonTaskAdapter},
        context::{Executors, TaskCommand, TaskContext},
        dependencies::DependencyId,
        dispatcher::TaskDispatcherError,
        handlers::TaskHandlers,
        task_handler,
    },
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use std::{
    fmt::{Debug, Display},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Event)]
#[event(name = "SeatBooked", version = "1.0")]
struct SeatBooked {
    seat: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Event)]
#[event(name = "Noted", version = "3")]
struct Noted<T>
where
    T: Clone,
{
    note: T,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
#[serde(tag = "type", bound(deserialize = "T: DeserializeOwned"))]
enum ConcertEvent<T: Clone + Debug + PartialEq + Send + Sync + Serialize + DeserializeOwned> {
    SeatBooked(SeatBooked),
    Noted(Noted<T>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
enum NoEvent {}

#[test]
fn derived_events_store_the_name_and_the_version_of_each_payload() {
    assert_eq!((SeatBooked::TYPE, SeatBooked::VERSION), ("SeatBooked", "1.0"));
    assert_eq!((Noted::<u8>::TYPE, Noted::<u8>::VERSION), ("Noted", "3"));
    let booked = ConcertEvent::<String>::SeatBooked(SeatBooked { seat: "B4".into() });
    let noted = ConcertEvent::Noted(Noted { note: "late".to_owned() });
    assert_eq!((booked.event_type(), booked.event_version()), ("SeatBooked", "1.0"));
    assert_eq!((noted.event_type(), noted.event_version()), ("Noted", "3"));
    // The derive leaves serde's attributes alone: the stored payload is still tagged by the variant.
    assert_eq!(
        serde_json::to_value(&noted).unwrap(),
        serde_json::json!({ "type": "Noted", "note": "late" })
    );
    // An enum without events dispatches nothing; it only has to compile.
    let _: fn(&NoEvent) -> (&'static str, &'static str) = |never| (never.event_type(), never.event_version());
}

#[derive(Serialize, Task)]
#[task(name = "send_e_ticket", version = 2)]
struct SendETicket<'a> {
    seat: &'a str,
}

#[test]
fn a_derived_task_has_its_format_and_publishes() {
    assert_eq!((SendETicket::TYPE, SendETicket::VERSION), ("send_e_ticket", 2));
    assert_eq!(TaskFormat::of::<SendETicket>().to_string(), "send_e_ticket v2");
    let task = NewTask::try_new(SendETicket { seat: "B4" }).unwrap();
    assert_eq!(
        (task.format().to_string(), task.payload()),
        ("send_e_ticket v2".to_owned(), &json!({ "seat": "B4" }))
    );
}

/// A refund whose tenant and kind are said of the task, not part of its business data.
#[derive(Debug, PartialEq, Serialize, Deserialize, Task)]
#[serde(deny_unknown_fields)]
#[task(name = "issue_refund", version = 1)]
struct IssueRefund {
    #[label]
    tenant: String,
    amount: u32,
    #[label]
    r#type: u8,
}

/// Hands the decoded refund to the test.
struct Refunds(std::sync::Arc<std::sync::Mutex<Vec<IssueRefund>>>);

impl TaskHandler<IssueRefund> for Refunds {
    async fn handle(&self, refund: IssueRefund, _: &TaskContext, _: TaskCommand) -> TaskResult {
        self.0.lock().unwrap().push(refund);
        TaskResult::Done
    }
}

#[tokio::test]
async fn a_derived_task_keeps_its_labels_in_the_metadata() {
    assert_eq!(IssueRefund::LABELS, ["tenant", "type"]);
    let refund = || IssueRefund {
        tenant: "acme".into(),
        amount: 80,
        r#type: 2,
    };
    let task = NewTask::try_new(refund()).unwrap();
    assert_eq!(task.payload(), &json!({ "amount": 80 }));
    assert_eq!(task.metadata(), &json!({ "tenant": "acme", "type": 2 }));
    // The runtime claims the row as it was written; the adapter puts the labels back before it decodes.
    let claim = TaskAttempt::try_new(
        task.id(),
        task.format().clone(),
        task.payload().clone(),
        task.metadata().clone(),
        1,
    )
    .unwrap();
    let decoded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let adapter = JsonTaskAdapter::new(Refunds(decoded.clone()));
    let invoke = |attempt: TaskAttempt| {
        let command = TaskCommand::new(&attempt, Executors::default());
        let ctx = TaskContext::new(attempt, std::time::Duration::ZERO);
        let adapter = &adapter;
        async move { adapter.invoke(&ctx, command).await }
    };
    assert_eq!(invoke(claim).await, TaskResult::Done);
    assert_eq!(
        invoke(TaskAttempt::try_first(&refund(), json!({})).unwrap()).await,
        TaskResult::Done
    );
    assert_eq!(*decoded.lock().unwrap(), [refund(), refund()]);
}

#[derive(Debug, Serialize)]
struct Seat {
    row: char,
    number: u8,
}

#[derive(Debug, thiserror::Error, Rejection)]
enum BookingError<T: Serialize + Debug> {
    #[error("sold out")]
    SoldOut,
    #[error("seat taken")]
    SeatTaken { seat: Seat, by: String, booking_id: Uuid },
    #[error("wrong")]
    #[rejection(code = "r3_unknown")]
    Unknown { r#type: T },
    #[error("nothing")]
    Nothing {},
}

#[derive(Debug, Rejection)]
enum NoRejection {}

#[test]
fn derived_rejections_report_their_codes_and_fields() {
    let reported = [
        BookingError::SoldOut,
        BookingError::SeatTaken {
            seat: Seat { row: 'B', number: 4 },
            by: "Fox".into(),
            booking_id: Uuid::from_u128(1),
        },
        BookingError::Unknown { r#type: 9_u32 },
        BookingError::Nothing {},
    ]
    .iter()
    .map(|error| (error.code(), error.parameters()))
    .collect::<Vec<_>>();
    assert_eq!(
        reported,
        [
            ("sold_out", json!({})),
            (
                "seat_taken",
                json!({ "seat": { "row": "B", "number": 4 }, "by": "Fox", "booking_id": "00000000-0000-0000-0000-000000000001" })
            ),
            ("r3_unknown", json!({ "type": 9 })),
            ("nothing", json!({})),
        ]
    );
    // An enum without rejections reports nothing; it only has to compile.
    let _: fn(&NoRejection) -> (&'static str, serde_json::Value) = |never| (never.code(), never.parameters());
}

#[derive(Command)]
struct BookSeat {
    seat: String,
    #[label]
    fan_id: String,
    #[label]
    r#type: u8,
}

#[derive(Command)]
struct Ping;

#[derive(Command)]
struct Note<T: Display> {
    #[label]
    note: T,
}

#[test]
fn a_derived_command_reports_its_name_and_labels_in_field_order() {
    let book = BookSeat {
        seat: "B4".into(),
        fan_id: "fox".into(),
        r#type: 2,
    };
    assert_eq!(
        (book.name(), book.labels()),
        (
            "BookSeat",
            vec![
                Label {
                    name: "fan_id",
                    value: "fox".to_owned()
                },
                Label {
                    name: "type",
                    value: "2".to_owned()
                }
            ]
        )
    );
    assert_eq!(book.seat, "B4", "a field without an attribute is the command's only");
    assert_eq!((Ping.name(), Ping.labels()), ("Ping", vec![]));
    let note = Note { note: 'x' };
    assert_eq!(
        (note.name(), note.labels()),
        (
            "Note",
            vec![Label {
                name: "note",
                value: "x".to_owned()
            }]
        )
    );
}

/// A tally that adds and resets: two command types, each deciding in its own `impl`.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Tally(u32);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum Counted {
    Added(u32),
    Reset,
}

impl Events for Counted {
    fn event_type(&self) -> &'static str {
        "counted"
    }
    fn event_version(&self) -> &'static str {
        "1"
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
#[error("over the limit")]
struct OverTheLimit;

impl Aggregate for Tally {
    const TYPE: &'static str = "tally";
    type Id = String;
    type Command = TallyCommand;
    type Event = Counted;
    type Rejection = OverTheLimit;
    type Rules = u32;

    fn apply(&mut self, event: Counted) {
        match event {
            Counted::Added(value) => self.0 += value,
            Counted::Reset => self.0 = 0,
        }
    }
}

#[derive(Command)]
struct Add {
    value: u32,
}

impl Decide<Tally> for Add {
    fn decide(self, tally: &Tally, limit: &u32) -> Result<Counted, OverTheLimit> {
        if tally.0 + self.value > *limit {
            return Err(OverTheLimit);
        }
        Ok(Counted::Added(self.value))
    }
}

#[derive(Command)]
struct Reset {
    #[label]
    by: String,
}

impl Decide<Tally> for Reset {
    fn decide(self, _: &Tally, _: &u32) -> Result<Counted, OverTheLimit> {
        Ok(Counted::Reset)
    }
}

#[derive(Command, Decide)]
enum TallyCommand {
    Add(Add),
    Reset(Reset),
}

/// A generic enum of commands: one variant, its type a parameter.
#[derive(Command, Decide)]
enum Only<C> {
    One(C),
}

#[derive(Command, Decide)]
enum NoCommand {}

#[test]
fn derived_commands_route_every_variant_to_its_decision_and_report_it() {
    let add = |value| TallyCommand::Add(Add { value });
    let decide = |command: TallyCommand| {
        let mut tally = Tally::default();
        tally.apply(Counted::Added(3));
        command.decide(&tally, &5)
    };
    assert_eq!(decide(add(2)), Ok(Counted::Added(2)));
    assert_eq!(decide(add(3)), Err(OverTheLimit));
    assert_eq!(decide(TallyCommand::Reset(Reset { by: "ops".into() })), Ok(Counted::Reset));
    let reset = TallyCommand::Reset(Reset { by: "ops".into() });
    assert_eq!(
        [(add(1).name(), add(1).labels()), (reset.name(), reset.labels())],
        [
            ("Add", vec![]),
            (
                "Reset",
                vec![Label {
                    name: "by",
                    value: "ops".to_owned()
                }]
            )
        ]
    );
    let only = Only::One(Reset { by: "ops".into() });
    assert_eq!(
        (only.name(), only.labels()),
        (
            "Reset",
            vec![Label {
                name: "by",
                value: "ops".to_owned()
            }]
        )
    );
    assert_eq!(
        Decide::<Tally>::decide(only, &Tally(4), &5),
        Ok(Counted::Reset),
        "a generic enum decides through its variant's type"
    );
    // An enum without commands decides nothing; it only has to compile.
    let _: fn(NoCommand) -> Result<Counted, OverTheLimit> = |never| never.decide(&Tally(0), &0);
    let _: fn(&NoCommand) -> &'static str = |never| never.name();
}

/// An enum of commands that only reports itself: `Command` on an enum does not need `Decide`.
#[derive(Command)]
enum Reported {
    Reset(Reset),
}

#[test]
fn a_command_enum_without_decide_still_reports_its_command() {
    let reported = Reported::Reset(Reset { by: "ops".into() });
    assert_eq!(
        (reported.name(), reported.labels()),
        (
            "Reset",
            vec![Label {
                name: "by",
                value: "ops".to_owned()
            }]
        )
    );
}

/// An enum of commands that only decides: `Decide` on an enum does not need `Command` (its variants may lack it).
#[derive(Decide)]
enum Silent {
    Reset(Silenced),
}

struct Silenced;

impl Decide<Tally> for Silenced {
    fn decide(self, _: &Tally, _: &u32) -> Result<Counted, OverTheLimit> {
        Ok(Counted::Reset)
    }
}

#[test]
fn a_decide_enum_without_command_decides_through_its_variant() {
    assert_eq!(
        Silent::Reset(Silenced).decide(&Tally(4), &5),
        Ok(Counted::Reset),
        "the decision needs no information about the command"
    );
}

/// What a task handler may be given besides its task: a port, by a trait object.
trait Clock: Send + Sync {
    fn now(&self) -> u64;
}

/// The handlers' dependency, by this type.
type Time = dyn Clock;

struct Fixed(u64);

impl Clock for Fixed {
    fn now(&self) -> u64 {
        self.0
    }
}

/// Stamps a refund with the time and the attempt, and asks for a retry with them as the reason.
#[task_handler]
async fn stamp_refund(refund: IssueRefund, clock: &Time, ctx: &TaskContext, prefix: &String) -> TaskResult {
    TaskResult::retry(format!(
        "{prefix} {} at {} on attempt {}",
        refund.tenant,
        clock.now(),
        ctx.attempt().number()
    ))
}

#[tokio::test]
async fn a_task_handler_function_is_a_handler_with_its_context_and_its_dependencies() {
    assert_eq!(
        <stamp_refund as TaskHandler<IssueRefund>>::DEPENDENCIES,
        [DependencyId::of::<Time>(), DependencyId::of::<String>()]
    );
    let refund = || IssueRefund {
        tenant: "acme".into(),
        amount: 80,
        r#type: 2,
    };
    let ctx = TaskContext::new(
        TaskAttempt::try_first(&refund(), json!({})).unwrap(),
        std::time::Duration::ZERO,
    );
    // Called as a function, with its dependencies by hand.
    assert_eq!(
        stamp_refund.call(refund(), &Fixed(7), &ctx, &"refund".to_owned()).await,
        TaskResult::retry("refund acme at 7 on attempt 1")
    );
    // Registered as a handler, with its dependencies from the assembly.
    let clock: std::sync::Arc<Time> = std::sync::Arc::new(Fixed(9));
    let dispatcher = TaskHandlers::new()
        .handler(stamp_refund)
        .provide(clock)
        .provide(std::sync::Arc::new("stamped".to_owned()))
        .build()
        .unwrap();
    let claim = TaskAttempt::try_first(&refund(), json!({})).unwrap();
    assert_eq!(
        dispatcher.dispatch(Arc::new(claim), std::time::Duration::ZERO).await,
        TaskResult::retry("stamped acme at 9 on attempt 1")
    );
    // A context without the dependency: the handler fails the task and names it.
    let bare = TaskContext::new(
        TaskAttempt::try_first(&refund(), json!({})).unwrap(),
        std::time::Duration::ZERO,
    );
    assert_eq!(
        stamp_refund
            .handle(refund(), &bare, TaskCommand::new(bare.attempt(), Executors::default()))
            .await,
        TaskResult::fail(format!(
            "the dependency `{}` is not provided",
            DependencyId::of::<Time>().name()
        ))
    );
    assert_eq!(format!("{stamp_refund:?}"), "stamp_refund");
}

#[test]
fn assembly_refuses_a_task_handler_whose_dependency_nobody_provides() {
    let clock: std::sync::Arc<Time> = std::sync::Arc::new(Fixed(9));
    assert_eq!(
        TaskHandlers::new().handler(stamp_refund).provide(clock).build().err(),
        Some(TaskDispatcherError::MissingDependency {
            format: TaskFormat::of::<IssueRefund>(),
            dependency: DependencyId::of::<String>().name(),
        })
    );
}

/// Answers every command of a tally and records the aggregate and the command id it ran under.
#[derive(Default)]
struct RecordingTallies(Mutex<Vec<(String, CommandId)>>);

impl CommandExecutor<Tally> for RecordingTallies {
    async fn execute_with_metadata(
        &self,
        id: &String,
        command_id: CommandId,
        _: TallyCommand,
        _: CommandMetadata,
    ) -> Result<CommitReport<Tally>, CommandError<OverTheLimit>> {
        self.0.lock().unwrap().push((id.clone(), command_id));
        Ok(CommitReport::default())
    }
}

/// Resets the tally of the refund's tenant: the one command of the task.
#[task_handler]
async fn reset_tally(refund: IssueRefund, command: TaskCommand) -> TaskResult {
    let reset = TallyCommand::Reset(Reset { by: "refund".into() });
    match command.execute::<Tally>(&refund.tenant, reset).await {
        Ok(_) => TaskResult::done(),
        Err(_) => TaskResult::retry("tally"),
    }
}

#[tokio::test]
async fn a_task_handler_function_with_a_command_runs_it_under_the_id_of_the_task() {
    assert_eq!(<reset_tally as TaskHandler<IssueRefund>>::DEPENDENCIES, []);
    let refund = || IssueRefund {
        tenant: "acme".into(),
        amount: 80,
        r#type: 2,
    };
    let tallies = Arc::new(RecordingTallies::default());
    let dispatcher = TaskHandlers::new()
        .handler(reset_tally)
        .executor::<Tally, _>(tallies.clone())
        .build()
        .unwrap();
    let claim = TaskAttempt::try_first(&refund(), json!({})).unwrap();
    let task_id = claim.task_id();
    assert_eq!(
        dispatcher.dispatch(Arc::new(claim), std::time::Duration::ZERO).await,
        TaskResult::done()
    );
    assert_eq!(*tallies.0.lock().unwrap(), [("acme".to_owned(), CommandId::from(task_id))]);
    // Called as a function, with the command of a test: no executor of the tally, so the command is not run.
    let attempt = TaskAttempt::try_first(&refund(), json!({})).unwrap();
    let command = TaskCommand::new(&attempt, Executors::default());
    assert_eq!(reset_tally.call(refund(), command).await, TaskResult::retry("tally"));
}
