# Command id

Every command carries an id that its caller chose. The id is how a repeat is recognised, and how a chain
of work is followed afterwards.

- **Applied once.** The same id on the same aggregate a second time writes nothing: the answer is
  `Duplicate`, with the number of the event the first execution wrote. A caller that lost an answer
  simply sends the command again.
- **Kept with the event.** Every event stores the id of its command and the id of the first command of
  its chain, so a chain of commands and tasks reads back from the journal.
- **A task's command has the id of its task.** A [task](/reference/task) delivered twice is therefore a
  duplicate as well.

A rejected command wrote nothing, so the same id is decided again.
