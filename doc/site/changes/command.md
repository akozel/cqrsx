---
aside: false
pageClass: wide
---

# Changing a command

A [command](/getting-started/commands) lives for **one call**: the application builds the command, the
aggregate decides it, and the command is gone. Nothing stores a command, so a command has no version.

<Lifetimes lit="call" />

## What is free

Everything in the command itself. A field is renamed in place, a command is added or removed, and the compiler
finds every place that builds it:

```scene demo/ticketing-example/back-end/src/fan/domain/commands/record_ticket.rs
@show pub struct RecordTicket

@line pub price_cents: u64,
**Renamed in place.** Release 1 called the field `price`, in whole euros. No `RecordTicketV1` is kept.
```

A rule changes the same way and holds from the release on. A decision is never run again over the history:

<EventStrip scene="rule" />

## In code

What does outlive a release is the **request** of a client: a page opened yesterday still sends the request of
yesterday. The request is a type of the application, apart from the command:

```scene demo/ticketing-example/back-end/src/concert/presentation/http/commands/execute/request.rs
@lines #[serde(tag = "type", deny_unknown_fields)] .. pub enum ConcertCommandRequest {
@show BookSeat {
@lines impl ConcertCommandRequest {
@fold pub fn into_command(
the request becomes the command

@line #[serde(tag = "type", deny_unknown_fields)]
**Strict reading.** A request with a field this build does not know is refused, never read without the field.

@line pub fn into_command(
**The one place that knows both.** An old shape of a request is converted here, so the domain keeps one current
command.
```

A new field of a request is optional, so the server is released before its clients. A new meaning gets a new
name.

## When the old leaves

An old command leaves at once. An old shape of a request leaves when no client sends it. The same command sent
again, even to the next release, is still the same command: its [command id](/reference/command-id) answers
`Duplicate`. A command that waits inside a task is the matter of [Changing a task](/changes/tasks/handler).
