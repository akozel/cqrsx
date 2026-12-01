# Event store

The event store is the journal of all events and the source of truth; views and snapshots can be rebuilt
from it.

- **One write, all or nothing.** A commit writes the event, the snapshot when one is due and the tasks in
  one statement.
- **Optimistic check.** The key of an event is its aggregate and sequence. Of two writers that loaded the
  same state, the second finds its sequence taken: a conflict, and its attempt starts over.
- **One event per command.** A second key over the aggregate and the command id refuses a repeat that
  the executor did not see.
