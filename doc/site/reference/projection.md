# Projection

A projection builds a [view](/reference/view): its processor reads the journal and applies each event to
the document of the event's aggregate.

- **Follows a checkpoint.** It remembers its position in the journal and continues from there after a
  restart. One node owns a checkpoint at a time.
- **In order, nothing skipped.** The events of one aggregate reach its document in the order of the
  journal. A failure stops the checkpoint and is tried again; it never jumps over an event.
- **Safe to repeat.** A document remembers the last event it applied. An event delivered again is
  skipped; a document that missed one is built again from its history.
- **Never sends a command.** It writes its view and nothing else. What must follow an event is a
  [task](/reference/task).
