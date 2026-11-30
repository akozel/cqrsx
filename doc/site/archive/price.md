# The price

These ideas are not free. Four things change for the developer.

- **Views lag.** A view follows the journal. Right after a command is accepted, a query may still see the
  state before it, and the screens have to be designed for that.
- **More parts.** One `UPDATE` becomes a command, a decision, an event and a view. The rules get a place
  of their own, and the code gets longer.
- **Events are forever.** A stored event is a contract. Its shape gets a new version; it is never edited
  in place.
- **Work after an event may run twice.** A task is delivered at least once, so sending an e-mail has to be
  safe to repeat.

## When CRUD is enough

Data without rules and without a history worth keeping: settings, reference lists, a prototype. Event
sourcing pays where the history is the business: bookings, money, orders, anything somebody will audit.

## What cqrsx takes over

- the journal of events and its snapshots;
- one command at a time per aggregate, and the retry after a conflict;
- a repeated command, recognised by its id and applied once;
- the event and its tasks in one commit;
- the retries of a task, by the policy of its type;
- the projections with their checkpoints, and the rebuild of a view from the history.

What is left to you is the business: commands, rules, events, views.
