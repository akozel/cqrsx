# Reaction

A reaction says what follows an event: after `SeatBooked`, record the ticket in the fan's ledger.

- **Only names tasks.** It is a pure function of the decided event: it reads nothing, calls nobody and
  runs no effect.
- **Commits with the event.** The event and the [tasks](/reference/task) planned from it are written
  together, all or nothing. A sold seat without its follow-up cannot exist.
- **Nothing follows a refusal.** A rejected command and a duplicate plan no tasks.

An aggregate decides events; its reactions plan tasks; a [task handler](/reference/task-handler) does the
work.
