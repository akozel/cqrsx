---
aside: false
pageClass: wide
---

# An event the build cannot read

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if a row has a format this build does not read? A build that starts over a journal with a format outside its
list [does not start](/under-the-hood/event-versions/journal-check). A build that runs meets such a row in two cases:

- a node of a newer release writes a version this build does not list, such as `SeatBooked` v3;
- a payload no longer parses as its struct.

The build refuses that event and names it. It never guesses and never skips.

A **refusal to decode** (`DecodeError`) is one of four kinds:

- `unknown_format`: no variant of the aggregate's events reads the format;
- `payload`: the JSON does not parse as the struct of its format;
- `unlisted_format`: an enum of events written by hand, without the derive, decoded a format it does not list;
- `panic`: the application's code panicked while decoding, in a step or in a `Deserialize`.

<WhatIf scene="unreadable" />

Every reader goes through one function:

```scene cqrsx/cqrsx-core/src/journal/serialized_event.rs
@show pub(crate) fn decode_event<E: Events>

@block let event = unwinding::catch_unwind_sync
**A panic is caught here**, at the boundary with the application's code. It becomes the refusal of that one event,
of the kind `panic`.

@block if own != format && !E::FORMATS.contains(&format)
**A format outside the list is refused.** The format of a snapshot is built from that list and would not know of
this format.
```

- **Who sees it.**
  - The caller of a command gets `CommandError::Unavailable`, the error of a failure that is not the caller's.
  - The log gets the fields `decode`, `event_type` and `event_version`, never the payload or an id.
  - The [view](/reference/view) shows it in its status.
  - An observer of the processor, a hook the application may install for its metrics, gets `Failed::unread`.
- **How far it reaches.** One aggregate is closed to the build, and the others are served. A view stops at the event
  for every key. Its checkpoint is the position in the journal it has applied up to, and it never passes an event,
  so the later events of other concerts wait too.
- **A task follows its command.** A task handler that sends a command to such an aggregate gets `Unavailable` at
  every attempt. After the last attempt the task ends failed.
- **No quarantine.** No setting skips a row. A row that no build reads keeps its aggregate closed and the views of
  its type stopped. This lasts until the row is repaired by hand in the database or a build learns to read it.

Guarantees G-24, G-31, G-40 and G-46 of `doc/guarantees.md`.
