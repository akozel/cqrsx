# Command

A command is an intention to change the state of one aggregate: `BookSeat` asks a concert to book a seat.
It is a plain value and runs nothing itself.

- **Addressed to one aggregate**, by its type and id.
- **Carries a command id** chosen by the caller (the demo takes it from the `Idempotency-Key` header).
  A command id that was applied before is answered `Duplicate`, so a repeated request is safe.
- **Decided by the aggregate**: the answer is one event or a rejection.

## Five answers

| Answer | Meaning |
|---|---|
| Accepted | The event and its tasks are in the journal. |
| Rejected | The aggregate refused it; nothing was written. |
| Duplicate | This command id was applied before. |
| Conflict | Another writer won every attempt. |
| Unavailable | Not run, or its outcome is unknown. |
