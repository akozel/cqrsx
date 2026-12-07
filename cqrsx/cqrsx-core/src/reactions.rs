//! Reactions: what follows each event of an aggregate.
//!
//! An aggregate's reactions are one `match` over its events: every branch says what follows its event, as tasks
//! ([`Then::task`], [`Then::task_after`]); a new event without a branch does not compile. A reaction is pure and
//! synchronous: it runs under the aggregate's lock on every attempt of a command, before the commit, so the same
//! decision always plans the same tasks; data from outside comes in the command. What it sees is [`Decided`]: the
//! aggregate's id, the state after the event, the command, the event and the command's metadata, read-only.
//!
//! The executor runs the reactions through [`ReactionsPlanner`], a [`TaskPlanner`]: the core stamps every task with
//! the command's causation and derives its id from the command, the task's format and its place among the tasks of
//! that format, in the order of the calls; the tasks commit with the event or not at all. A reaction never names a
//! policy: the attempt budget of a task comes from the policy of its type ([`Policies`]).
//!
//! ```
//! use cqrsx_core::{
//!     command::{CommandExecutor, executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy},
//!     domain::{aggregate::Aggregate, command::{CommandId, Decide}, event::Events},
//!     journal::store::EventSourcedStore,
//!     memory::event_repository::MemoryEventRepository,
//!     reactions::{Decided, Reactions, ReactionsPlanner, Then},
//!     task::{policy::Policies, task},
//! };
//! use serde::{Deserialize, Serialize};
//! use std::{collections::HashMap, time::Duration};
//!
//! #[derive(Clone, Debug, Default, Serialize, Deserialize)]
//! struct Order {
//!     reserved: bool,
//! }
//! #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
//! enum OrderEvent {
//!     Reserved,
//!     Paid { total: u32 },
//! }
//! impl Events for OrderEvent {
//!     fn event_type(&self) -> &'static str {
//!         match self {
//!             OrderEvent::Reserved => "reserved",
//!             OrderEvent::Paid { .. } => "paid",
//!         }
//!     }
//!     fn event_version(&self) -> i32 { 1 }
//! }
//! #[derive(Debug, thiserror::Error)]
//! #[error("not reserved")]
//! struct NotReserved;
//! impl Aggregate for Order {
//!     const TYPE: &'static str = "order";
//!     type Id = String;
//!     type Command = Option<u32>; // `None` reserves, `Some(total)` pays
//!     type Event = OrderEvent;
//!     type Rejection = NotReserved;
//!     type Rules = ();
//!     fn apply(&mut self, event: OrderEvent) { self.reserved = matches!(event, OrderEvent::Reserved); }
//! }
//! impl Decide<Order> for Option<u32> {
//!     fn decide(self, order: &Order, _: &()) -> Result<OrderEvent, NotReserved> {
//!         match self {
//!             None => Ok(OrderEvent::Reserved),
//!             Some(total) if order.reserved => Ok(OrderEvent::Paid { total }),
//!             Some(_) => Err(NotReserved),
//!         }
//!     }
//! }
//!
//! #[derive(Serialize)]
//! #[task(name = "release_unpaid", version = 1)]
//! struct ReleaseUnpaid { order_id: String }
//! #[derive(Serialize)]
//! #[task(name = "ship", version = 1)]
//! struct Ship { order_id: String, total: u32 }
//!
//! /// What follows each fact of an order.
//! impl Reactions for Order {
//!     fn react(decided: &Decided<'_, Self>, then: &mut Then) {
//!         match decided.event {
//!             OrderEvent::Reserved => {
//!                 then.task_after(Duration::from_secs(15 * 60), ReleaseUnpaid { order_id: decided.aggregate_id.clone() })
//!             }
//!             OrderEvent::Paid { total } => then.task(Ship { order_id: decided.aggregate_id.clone(), total: *total }),
//!         }
//!     }
//! }
//!
//! // A reaction is a function of what was decided: a test builds the decision by hand.
//! let (id, state, metadata) = ("o-1".to_owned(), Order::default(), HashMap::new());
//! let mut then = Then::default();
//! Order::react(&Decided::new(&id, &state, &Some(30), &OrderEvent::Paid { total: 30 }, &metadata), &mut then);
//! let tasks = then.into_tasks().unwrap();
//! assert_eq!((tasks[0].format().to_string(), &tasks[0].payload()["total"]), ("ship v1".to_owned(), &30.into()));
//!
//! // The executor runs them after every decision and commits the tasks with the event.
//! let store = EventSourcedStore::<_, Order>::new(MemoryEventRepository::default());
//! let orders = StoreCommandExecutor::new(store, (), AggregateConflictRetryPolicy::default(), LockLimits::default())
//!     .with_task_planner(ReactionsPlanner::<Order>::new(Policies::default()));
//! let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
//! let reserved = runtime.block_on(orders.execute(&id, CommandId::generate(), None)).unwrap();
//! assert_eq!(reserved.tasks[0].format().to_string(), "release_unpaid v1");
//! ```
//!
//! A new event without a branch does not compile:
//!
//! ```compile_fail
//! use cqrsx_core::{
//!     domain::{aggregate::Aggregate, command::Decide, event::Events},
//!     reactions::{Decided, Reactions, Then},
//! };
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Clone, Debug, Default, Serialize, Deserialize)]
//! struct Order;
//! #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
//! enum OrderEvent {
//!     Reserved,
//!     Paid,
//! }
//! impl Events for OrderEvent {
//!     fn event_type(&self) -> &'static str { "order" }
//!     fn event_version(&self) -> i32 { 1 }
//! }
//! impl Aggregate for Order {
//!     const TYPE: &'static str = "order";
//!     type Id = String;
//!     type Command = bool;
//!     type Event = OrderEvent;
//!     type Rejection = std::convert::Infallible;
//!     type Rules = ();
//!     fn apply(&mut self, _: OrderEvent) {}
//! }
//! impl Decide<Order> for bool {
//!     fn decide(self, _: &Order, _: &()) -> Result<OrderEvent, std::convert::Infallible> { Ok(OrderEvent::Paid) }
//! }
//!
//! impl Reactions for Order {
//!     fn react(decided: &Decided<'_, Self>, _: &mut Then) {
//!         match decided.event {
//!             OrderEvent::Reserved => {}
//!         }
//!     }
//! }
//! ```
use crate::{
    command::planner::{Decision, TaskPlanError, TaskPlanner},
    domain::aggregate::Aggregate,
    task::{NewTask, Task, TaskSchedule, TaskValidationError, policy::Policies},
};
use std::{collections::HashMap, fmt, marker::PhantomData, time::Duration};

/// What follows each event of the aggregate: the tasks of one decision, planned through `then` in order. A pure,
/// synchronous function of `decided` (see the [module](self)).
pub trait Reactions: Aggregate {
    fn react(decided: &Decided<'_, Self>, then: &mut Then);
}

/// What one attempt of a command decided, as its reactions see it.
pub struct Decided<'a, A: Aggregate> {
    /// The aggregate the command ran on.
    pub aggregate_id: &'a A::Id,
    /// The state after the event: the copy the executor holds under the aggregate's lock. What the event removed is
    /// in the event, not here.
    pub state: &'a A,
    /// The command that was decided.
    pub command: &'a A::Command,
    /// The one event the command decided.
    pub event: &'a A::Event,
    metadata: &'a HashMap<String, String>,
}

// By hand: the state and the command need not be `Debug`, and the metadata is the caller's data.
impl<A: Aggregate> fmt::Debug for Decided<'_, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Decided")
            .field("aggregate_type", &A::TYPE)
            .field("aggregate_id", &format_args!("{}", self.aggregate_id))
            .field("event", &self.event)
            .finish_non_exhaustive()
    }
}

impl<'a, A: Aggregate> Decided<'a, A> {
    /// A decision built by hand: the executor builds it from every attempt, a test of a reaction builds its own.
    pub fn new(
        aggregate_id: &'a A::Id,
        state: &'a A,
        command: &'a A::Command,
        event: &'a A::Event,
        metadata: &'a HashMap<String, String>,
    ) -> Self {
        Self {
            aggregate_id,
            state,
            command,
            event,
            metadata,
        }
    }

    /// The application's metadata of the command, stored with its event. The command's ids are not here: the framework
    /// carries them on to the tasks itself.
    pub fn metadata(&self) -> &'a HashMap<String, String> {
        self.metadata
    }
}

/// The tasks a reaction plans, in the order of the calls. The first task that cannot be built (its payload does not
/// serialize, its delay is not representable) refuses the whole plan, and nothing after it is built.
#[derive(Debug, Default)]
pub struct Then {
    tasks: Vec<NewTask>,
    refused: Option<TaskValidationError>,
}

impl Then {
    /// A task of `payload`, eligible at once.
    pub fn task(&mut self, payload: impl Task) {
        self.plan(payload, None, Vec::new());
    }

    /// A task of `payload`, eligible `delay` after the commit; the delay is relative, a reaction has no clock.
    pub fn task_after(&mut self, delay: Duration, payload: impl Task) {
        self.plan(payload, Some(delay), Vec::new());
    }

    /// The next task with the application's `entries` in its metadata: what is said of the task besides its body
    /// (a tenant, a trace id). The handler reads them from the metadata of its attempt, next to the causation the
    /// core adds.
    ///
    /// ```
    /// use cqrsx_core::{reactions::Then, task::task};
    /// use serde::Serialize;
    /// use serde_json::json;
    ///
    /// #[derive(Serialize)]
    /// #[task(name = "mail_ticket", version = 1)]
    /// struct MailTicket {
    ///     seat: String,
    /// }
    ///
    /// let mut then = Then::default();
    /// then.with_metadata([("tenant", "acme")]).task(MailTicket { seat: "B4".into() });
    /// then.task(MailTicket { seat: "B5".into() });
    /// let tasks = then.into_tasks().unwrap();
    /// assert_eq!(tasks[0].payload(), &json!({ "seat": "B4" }));
    /// assert_eq!(tasks[0].metadata(), &json!({ "tenant": "acme" }));
    /// assert_eq!(tasks[1].metadata(), &json!({}), "the metadata is of one task");
    /// ```
    pub fn with_metadata<K: Into<String>, V: Into<String>>(
        &mut self,
        entries: impl IntoIterator<Item = (K, V)>,
    ) -> TaskMetadataScope<'_> {
        let entries = entries.into_iter().map(|(key, value)| (key.into(), value.into()));
        TaskMetadataScope {
            then: self,
            entries: entries.collect(),
        }
    }

    /// The planned tasks in the order of the calls, or why the first refused one could not be built. Without the
    /// budgets of the policies: the planner sets them.
    pub fn into_tasks(self) -> Result<Vec<NewTask>, TaskValidationError> {
        match self.refused {
            Some(error) => Err(error),
            None => Ok(self.tasks),
        }
    }

    /// Builds the task of `payload` with its delay and its metadata, unless an earlier task refused the plan.
    fn plan(&mut self, payload: impl Task, delay: Option<Duration>, metadata: Vec<(String, String)>) {
        if self.refused.is_some() {
            return;
        }
        let schedule = delay.map_or_else(|| Ok(TaskSchedule::now()), TaskSchedule::after);
        let task = NewTask::try_new(payload).and_then(|task| Ok(task.with_schedule(schedule?).with_metadata(metadata)));
        match task {
            Ok(task) => self.tasks.push(task),
            Err(error) => self.refused = Some(error),
        }
    }
}

/// One task with the application's metadata, made by [`Then::with_metadata`].
#[derive(Debug)]
#[must_use]
pub struct TaskMetadataScope<'a> {
    then: &'a mut Then,
    entries: Vec<(String, String)>,
}

impl TaskMetadataScope<'_> {
    /// [`Then::task`] with the metadata of the scope.
    pub fn task(self, payload: impl Task) {
        self.then.plan(payload, None, self.entries);
    }

    /// [`Then::task_after`] with the metadata of the scope.
    pub fn task_after(self, delay: Duration, payload: impl Task) {
        self.then.plan(payload, Some(delay), self.entries);
    }
}

/// The task planner of an aggregate's reactions: builds the [`Decided`] of every decision, lets
/// [`Reactions::react`] plan, and gives every task the attempt budget of its type's policy (a type nobody registered
/// gets the budget of [`TaskPolicy::default`](crate::task::policy::TaskPolicy::default),
/// [`DEFAULT_MAX_ATTEMPTS`](crate::task::DEFAULT_MAX_ATTEMPTS)). A task that cannot be built refuses the command
/// (`TaskPlanError::Task`): it is unavailable and nothing is written.
pub struct ReactionsPlanner<A> {
    policies: Policies,
    aggregate: PhantomData<fn() -> A>,
}

// By hand: a derive would require `A` to be `Debug`.
impl<A> fmt::Debug for ReactionsPlanner<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactionsPlanner").field("policies", &self.policies).finish()
    }
}

impl<A: Reactions> ReactionsPlanner<A> {
    pub fn new(policies: Policies) -> Self {
        Self {
            policies,
            aggregate: PhantomData,
        }
    }
}

impl<A: Reactions> TaskPlanner<A> for ReactionsPlanner<A> {
    fn plan(&self, decision: &Decision<'_, A>) -> Result<Vec<NewTask>, TaskPlanError> {
        let decided = Decided::new(
            decision.aggregate_id,
            decision.state,
            decision.command,
            decision.event,
            decision.metadata,
        );
        let mut then = Then::default();
        A::react(&decided, &mut then);
        let tasks = then.into_tasks()?.into_iter().map(|task| {
            let budget = self.policies.max_attempts(task.format());
            task.with_max_attempts(budget)
        });
        Ok(tasks.collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::{
            CommandError, causation::Causation, executor::StoreCommandExecutor, locks::LockLimits, metadata::CommandMetadata,
            planner::Planning, retry::AggregateConflictRetryPolicy,
        },
        domain::{
            command::{CommandId, Decide},
            event::Events,
        },
        journal::repository::EventRepository,
        memory::event_repository::MemoryEventRepository,
        task::{
            DEFAULT_MAX_ATTEMPTS,
            format::TaskFormat,
            policy::{RetryPause, TaskPolicy},
        },
    };
    use serde::{Deserialize, Serialize, Serializer};
    use serde_json::json;
    use std::{
        num::NonZeroU16,
        sync::atomic::{AtomicUsize, Ordering},
    };

    /// A till: what it rang up so far.
    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    struct Till {
        total: u32,
    }

    /// A sale is its own event: every variant makes the reaction plan something else.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    enum Sale {
        /// A receipt of what the reaction saw.
        Rung(u32),
        /// `ping 1`, `pong`, `ping 2`.
        Burst,
        /// A pong now, a ping after the delay in seconds.
        Later(u64),
        /// A ping, a task that does not serialize, a counted task.
        Broken,
        /// A ping after a delay no schedule can hold.
        Overdue,
    }

    impl Events for Sale {
        fn event_type(&self) -> &'static str {
            "sale"
        }
        fn event_version(&self) -> i32 {
            1
        }
    }

    impl Aggregate for Till {
        const TYPE: &'static str = "till";
        type Id = String;
        type Command = Sale;
        type Event = Sale;
        type Rejection = std::convert::Infallible;
        type Rules = ();

        fn apply(&mut self, event: Sale) {
            if let Sale::Rung(amount) = event {
                self.total += amount;
            }
        }
    }

    impl Decide<Till> for Sale {
        fn decide(self, _: &Till, _: &()) -> Result<Sale, std::convert::Infallible> {
            Ok(self)
        }
    }

    #[derive(Debug, Serialize)]
    struct Receipt {
        till: String,
        total: u32,
        command: String,
        channel: Option<String>,
    }

    impl Task for Receipt {
        const TYPE: &'static str = "receipt";
        const VERSION: i32 = 1;
    }

    #[derive(Serialize)]
    struct Ping {
        value: u32,
    }

    impl Task for Ping {
        const TYPE: &'static str = "ping";
        const VERSION: i32 = 1;
    }

    #[derive(Serialize)]
    struct Pong {}

    impl Task for Pong {
        const TYPE: &'static str = "pong";
        const VERSION: i32 = 1;
    }

    /// Never serializes; what it would say is private.
    struct Unserializable;

    impl Serialize for Unserializable {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("private_reason"))
        }
    }

    impl Task for Unserializable {
        const TYPE: &'static str = "unserializable";
        const VERSION: i32 = 1;
    }

    /// How many times a [`Counted`] was serialized; only one test plans it.
    static COUNTED: AtomicUsize = AtomicUsize::new(0);

    struct Counted;

    impl Serialize for Counted {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            COUNTED.fetch_add(1, Ordering::SeqCst);
            serializer.serialize_unit_struct("Counted")
        }
    }

    impl Task for Counted {
        const TYPE: &'static str = "counted";
        const VERSION: i32 = 1;
    }

    impl Reactions for Till {
        fn react(decided: &Decided<'_, Self>, then: &mut Then) {
            match decided.event {
                Sale::Rung(_) => then.task(Receipt {
                    till: decided.aggregate_id.clone(),
                    total: decided.state.total,
                    command: format!("{:?}", decided.command),
                    channel: decided.metadata().get("channel").cloned(),
                }),
                Sale::Burst => {
                    then.task(Ping { value: 1 });
                    then.task(Pong {});
                    then.task(Ping { value: 2 });
                }
                Sale::Later(seconds) => {
                    then.task(Pong {});
                    then.task_after(Duration::from_secs(*seconds), Ping { value: 3 });
                }
                Sale::Broken => {
                    then.task(Ping { value: 1 });
                    then.task(Unserializable);
                    then.task(Counted);
                    then.task_after(Duration::from_secs(1), Counted);
                }
                Sale::Overdue => then.task_after(Duration::MAX, Ping { value: 4 }),
            }
        }
    }

    /// Pings are steps of six attempts; pongs and receipts are not registered.
    fn policies() -> Policies {
        let step = TaskPolicy::new(RetryPause::fixed(Duration::from_secs(1)), NonZeroU16::new(6).unwrap());
        Policies::builder().task::<Ping>(step).build().unwrap()
    }

    fn planner() -> ReactionsPlanner<Till> {
        ReactionsPlanner::new(policies())
    }

    /// What the planner plans for `event` decided by `sale` on till `t-1`, which had rung up 5 before.
    fn plan(sale: &Sale, event: &Sale, metadata: &HashMap<String, String>) -> Result<Vec<NewTask>, TaskPlanError> {
        let before = Till { total: 5 };
        let mut state = before.clone();
        state.apply(event.clone());
        planner().plan(&Decision {
            aggregate_id: &"t-1".into(),
            before: &before,
            state: &state,
            command: sale,
            event,
            metadata,
            causation: &causation(),
        })
    }

    fn causation() -> Causation {
        let command_id = CommandId::generate();
        Causation {
            command_id,
            correlation_id: command_id,
        }
    }

    fn formats(tasks: &[NewTask]) -> Vec<String> {
        tasks.iter().map(|task| task.format().to_string()).collect()
    }

    #[test]
    fn a_reaction_sees_the_id_the_state_after_the_event_the_command_the_event_and_the_metadata() {
        let metadata = HashMap::from([("channel".to_owned(), "ui".to_owned())]);
        let tasks = plan(&Sale::Rung(3), &Sale::Rung(3), &metadata).unwrap();
        let [receipt] = &tasks[..] else {
            panic!("one receipt: {tasks:?}");
        };
        assert_eq!(
            receipt.payload(),
            &json!({ "till": "t-1", "total": 8, "command": "Rung(3)", "channel": "ui" }),
            "the state after the event (5 + 3), not before it"
        );
        let (id, state, metadata) = ("t-2".to_owned(), Till { total: 1 }, HashMap::new());
        let decided = Decided::<Till>::new(&id, &state, &Sale::Burst, &Sale::Rung(1), &metadata);
        assert_eq!(
            (
                decided.aggregate_id,
                decided.state.total,
                decided.command,
                decided.event,
                decided.metadata()
            ),
            (&id, 1, &Sale::Burst, &Sale::Rung(1), &metadata)
        );
    }

    #[test]
    fn then_plans_in_call_order_and_the_core_numbers_the_tasks_of_each_format() {
        let causation = causation();
        let planning = Planning::new(planner());
        let decide = || {
            planning.plan(
                &"t-1".into(),
                "t-1",
                &Till::default(),
                &Till::default(),
                &Sale::Burst,
                &Sale::Burst,
                &HashMap::new(),
                &causation,
            )
        };
        let tasks = decide().unwrap();
        let (ping, pong) = (TaskFormat::of::<Ping>(), TaskFormat::of::<Pong>());
        assert_eq!(formats(&tasks), ["ping v1", "pong v1", "ping v1"]);
        assert_eq!(
            tasks.iter().map(|task| task.payload().clone()).collect::<Vec<_>>(),
            [json!({ "value": 1 }), json!({}), json!({ "value": 2 })]
        );
        assert_eq!(
            tasks.iter().map(NewTask::id).collect::<Vec<_>>(),
            [
                causation.task_id("till", "t-1", &ping, 0),
                causation.task_id("till", "t-1", &pong, 0),
                causation.task_id("till", "t-1", &ping, 1),
            ],
            "the ordinal counts the tasks of a format in the order of the calls"
        );
        assert_eq!(
            decide().unwrap().iter().map(NewTask::id).collect::<Vec<_>>(),
            tasks.iter().map(NewTask::id).collect::<Vec<_>>(),
            "every attempt plans the same ids"
        );
    }

    #[test]
    fn task_after_schedules_after_its_delay_and_task_plans_now() {
        let tasks = plan(&Sale::Later(90), &Sale::Later(90), &HashMap::new()).unwrap();
        assert_eq!(formats(&tasks), ["pong v1", "ping v1"]);
        assert_eq!(
            (tasks[0].schedule(), tasks[1].schedule()),
            (&TaskSchedule::now(), &TaskSchedule::after(Duration::from_secs(90)).unwrap())
        );
        assert_eq!(tasks[1].payload(), &json!({ "value": 3 }));
    }

    #[test]
    fn the_policy_of_a_task_type_sets_its_budget_and_a_type_without_one_keeps_the_default() {
        let tasks = plan(&Sale::Burst, &Sale::Burst, &HashMap::new()).unwrap();
        assert_eq!(
            tasks.iter().map(|task| task.max_attempts().get()).collect::<Vec<_>>(),
            [6, DEFAULT_MAX_ATTEMPTS.get(), 6]
        );
        let unbound = ReactionsPlanner::<Till>::new(Policies::default());
        let tasks = unbound
            .plan(&Decision {
                aggregate_id: &"t-1".into(),
                before: &Till::default(),
                state: &Till::default(),
                command: &Sale::Burst,
                event: &Sale::Burst,
                metadata: &HashMap::new(),
                causation: &causation(),
            })
            .unwrap();
        assert_eq!(
            tasks.iter().map(NewTask::max_attempts).collect::<Vec<_>>(),
            [DEFAULT_MAX_ATTEMPTS; 3]
        );
    }

    #[test]
    fn a_decision_prints_its_aggregate_and_event_and_a_planner_its_policies() {
        let metadata = HashMap::from([("token".to_owned(), "t0k3n".to_owned())]);
        let (id, till) = ("t-1".into(), Till::default());
        let decided = Decided::<Till>::new(&id, &till, &Sale::Burst, &Sale::Burst, &metadata);
        assert_eq!(
            format!("{decided:?}"),
            format!(
                r#"Decided {{ aggregate_type: "{}", aggregate_id: t-1, event: Burst, .. }}"#,
                Till::TYPE
            )
        );
        assert_eq!(
            format!("{:?}", ReactionsPlanner::<Till>::new(Policies::default())),
            format!("ReactionsPlanner {{ policies: {:?} }}", Policies::default())
        );
    }

    #[test]
    fn the_first_task_that_cannot_be_built_refuses_the_plan() {
        let mut counting = Then::default();
        counting.task(Counted);
        assert_eq!(COUNTED.load(Ordering::SeqCst), 1, "building a task serializes it");
        let broken = plan(&Sale::Broken, &Sale::Broken, &HashMap::new()).unwrap_err();
        assert!(matches!(broken, TaskPlanError::Task(TaskValidationError::Serialization)));
        assert_eq!(COUNTED.load(Ordering::SeqCst), 1, "nothing after the refused task is built");
        let overdue = plan(&Sale::Overdue, &Sale::Overdue, &HashMap::new()).unwrap_err();
        assert!(matches!(overdue, TaskPlanError::Task(TaskValidationError::DelayTooLong)));
        let mut then = Then::default();
        then.task(Unserializable);
        then.task_after(Duration::ZERO, Ping { value: 1 });
        then.with_metadata([("tenant", "acme")]).task(Ping { value: 2 });
        assert_eq!(then.into_tasks(), Err(TaskValidationError::Serialization));
        let mut then = Then::default();
        then.with_metadata([("tenant", "acme")])
            .task_after(Duration::MAX, Ping { value: 1 });
        assert_eq!(then.into_tasks(), Err(TaskValidationError::DelayTooLong));
    }

    #[test]
    fn the_metadata_of_a_scope_is_the_metadata_of_its_one_task_now_or_after_a_delay() {
        let mut then = Then::default();
        let scope = then.with_metadata([("tenant", "acme"), ("trace", "t-1")]);
        assert!(format!("{scope:?}").starts_with("TaskMetadataScope"), "{scope:?}");
        scope.task(Ping { value: 1 });
        then.with_metadata([("tenant".to_owned(), "zoo".to_owned())])
            .task_after(Duration::from_secs(90), Ping { value: 2 });
        then.task(Ping { value: 3 });
        let tasks = then.into_tasks().unwrap();
        assert_eq!(
            tasks.iter().map(NewTask::payload).collect::<Vec<_>>(),
            [&json!({ "value": 1 }), &json!({ "value": 2 }), &json!({ "value": 3 })],
            "the body of a task is its payload alone"
        );
        assert_eq!(
            tasks.iter().map(NewTask::metadata).collect::<Vec<_>>(),
            [
                &json!({ "tenant": "acme", "trace": "t-1" }),
                &json!({ "tenant": "zoo" }),
                &json!({})
            ]
        );
        assert_eq!(
            tasks.iter().map(|task| task.schedule().delay()).collect::<Vec<_>>(),
            [None, Some(Duration::from_secs(90)), None]
        );
    }

    #[tokio::test]
    async fn a_task_that_does_not_serialize_makes_the_command_unavailable_writes_nothing_and_is_logged_once() {
        let journal = MemoryEventRepository::default();
        let tills = StoreCommandExecutor::new(
            crate::journal::store::EventSourcedStore::new(journal.clone()),
            (),
            AggregateConflictRetryPolicy::default(),
            LockLimits::default(),
        )
        .with_task_planner(planner());
        let (_, log) = crate::diagnostics::test_support::capture(async {
            assert_eq!(
                tills
                    .execute(&"private_till".into(), CommandId::generate(), Sale::Broken)
                    .await,
                Err(CommandError::Unavailable)
            );
        })
        .await;
        assert!(
            journal.events::<Till>("private_till").await.unwrap().is_empty() && journal.outbox::<Till>().is_empty(),
            "nothing was committed"
        );
        assert_eq!(log.matches("command execution failed").count(), 1, "{log}");
        assert!(log.contains("category=\"task_plan\""), "{log}");
        assert!(!log.contains("private_"), "{log}");
        // The same executor commits a sale whose receipt builds: the event and its task, together.
        tills
            .execute(&"private_till".into(), CommandId::generate(), Sale::Rung(2))
            .await
            .unwrap();
        assert_eq!(
            (
                journal.events::<Till>("private_till").await.unwrap().len(),
                journal.outbox::<Till>().len()
            ),
            (1, 1)
        );
    }

    #[tokio::test]
    async fn the_metadata_of_the_application_given_with_a_command_reaches_its_reactions() {
        let tills = StoreCommandExecutor::new(
            crate::journal::store::EventSourcedStore::new(MemoryEventRepository::default()),
            (),
            AggregateConflictRetryPolicy::default(),
            LockLimits::default(),
        )
        .with_task_planner(planner());
        let metadata = CommandMetadata::default().with_entries([("channel", "ui")]);
        let report = tills
            .execute_with_metadata(&"t-1".into(), CommandId::generate(), Sale::Rung(2), metadata)
            .await
            .unwrap();
        assert_eq!(report.tasks[0].payload()["channel"], "ui");
        assert_eq!(report.events[0].metadata["channel"], "ui");
    }
}
