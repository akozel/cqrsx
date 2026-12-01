# Aggregate

An aggregate is a consistency boundary: one concert, one order. It holds the state rebuilt from its own
events and checks the invariants before anything changes.

- **Decides.** Given a command, the committed state and its rules, it decides one event or a rejection.
  The decision is pure and synchronous.
- **Runs no effects.** An effect is a task: the aggregate's reactions map the decided event to tasks,
  and the tasks commit with the event.
- **State is a fold of events.** Loading applies its events in order; a snapshot is only a checkpoint
  that shortens the load.
