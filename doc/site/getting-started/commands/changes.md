---
aside: false
pageClass: wide
---

# A command changes

A [command](/getting-started/commands/command) lives for one call: the application builds the command, the aggregate
decides it, and the command is gone. Nothing stores a command and nothing reads it again, so a command has
**no version**. It changes as any code does, and the compiler finds every place that builds it. A version belongs to
what is stored: an [event](/getting-started/events/versions), a task.

## The command itself

Release 2 of the [box office](/getting-started/example-app) counts prices in euro cents. The command that records a
ticket in the ledger of a fan now carries cents:

```scene demo/ticketing-example/back-end/src/fan/domain/commands/record_ticket.rs
@show pub struct RecordTicket

@line pub price_cents: u64,
**Renamed in place.** Release 1 called the field `price`, in whole euros. No `RecordTicketV1` is kept: nothing holds
a command of release 1.
```

The rules of a command change the same way. A decision is never run again over the history: a new rule holds for the
commands that come after the release, and the events accepted before the release stay facts.

What does live longer than a release is what brings a command to its aggregate: a request of a client, and a task in
the queue.

## A request from a client

The request is a type of the application, apart from the command. It is a contract with the clients, and a client
changes later than the server: a page opened yesterday still sends the request of yesterday.

```scene demo/ticketing-example/back-end/src/concert/presentation/http/commands/execute/request.rs
@lines #[serde(tag = "type", deny_unknown_fields)] .. pub enum ConcertCommandRequest {
@show BookSeat {
@lines impl ConcertCommandRequest {
@fold pub fn into_command(
the request becomes the command

@line #[serde(tag = "type", deny_unknown_fields)]
**Strict reading.** A request with a field this build does not know is refused, never read without the field: a
server that drops a field writes a fact the client did not ask for.

@block BookSeat {
**The fields of the request**, as a client writes them. They are not the fields of the command.

@line pub fn into_command(
**The one place that knows both.** An old shape of the request is converted here, so the domain keeps one current
command.
```

Three rules keep the contract:

- **A new field is optional.** A client that does not send the field keeps working, so the server is released first
  and the clients after it.
- **A new meaning is a new name**: `price_cents`, never `price` in another unit. Nothing can tell two requests of one
  shape apart.
- **An old shape has an end.** An event must be read for ever; a command may be refused. A field or a command leaves
  the request when no client sends it any more.

## A task in the queue

A [task](/getting-started/tasks/reaction) carries a command to another aggregate, and it waits in the queue: a task
written by release 1 may run in release 2. A task is stored, so it has a version, and the
[handler](/getting-started/tasks/handler) of the old version stays:

```scene demo/ticketing-example/back-end/src/fan/application/record_ticket.rs
@lines #[task(name = "record_ticket", version = 1)] .. pub struct RecordTicketV1 {
@lines pub price: u32,
@lines pub async fn record_ticket_v1(
@lines price_cents: u64::from(price) * 100,

@line #[task(name = "record_ticket", version = 1)] .. pub struct RecordTicketV1 {
**The task of release 1** keeps its version and its struct, as the queue holds it: the price in whole euros.

@line pub async fn record_ticket_v1(
**The handler of version 1 stays** while the queue may hold such a task: waiting, in work or failed.

@line price_cents: u64::from(price) * 100,
**The old task becomes the command of today**: euros × 100, then the same `RecordTicket` as version 2.
```

The struct of version 1 is not edited again: the queue holds tasks of its shape. A test keeps a sample of every
stored task and fails when a struct no longer reads its sample:

```scene demo/ticketing-example/back-end/tests/samples.rs
@lines const RECORD_TICKET_V1
@lines async fn every_format_of_the_tasks_has_a_sample() .. TaskSample::of::<RecordTicketV1>("record_ticket", 1, RECORD_TICKET_V1),

@line const RECORD_TICKET_V1
**A task of release 1 as the queue holds it**: JSON written by hand, never made from the code.

@line cqrsx.dispatcher().unwrap().formats(),
**Every format with a handler needs a sample.** A new version without one fails the test, and so does a sample whose
handler left.

@line TaskSample::of::<RecordTicketV1>("record_ticket", 1, RECORD_TICKET_V1),
**The struct that reads the sample.** A renamed field fails the test: the sample no longer reads, or reads back as
another JSON.
```

The handler of version 1 leaves the code when the queue holds no task of version 1
([Two releases at once](/under-the-hood/event-versions/two-releases)). A task whose handler left too early is not
lost: the task waits in the queue, and the log warns that tasks wait for a handler the process does not have.

## The same command, again

A client that lost an answer sends its command again, perhaps to the next release. The
[command id](/reference/command-id) makes it the same command: the answer is `Duplicate`, whatever the body says now
([The same command twice](/under-the-hood/write-path/same-command-twice)).
