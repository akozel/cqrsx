---
aside: false
pageClass: wide
---

# A command

A **command** asks one [aggregate](/getting-started/aggregate/aggregate) for a change, in the words of
[the business](/getting-started/example-app): book seat B4 for Fox. A command is a plain value that runs
nothing itself, and the aggregate may refuse it. Next to the command stands its **decision**: the rules that
answer the command with one [event](/getting-started/events/event) or a rejection.

<TermPath path="write" lit="command" />

## In code

The commands of an aggregate are one enum, a variant each:

```scene demo/ticketing-example/back-end/src/concert/domain/commands.rs
@show pub enum ConcertCommand

@line #[derive(Command, Decide, …)]
**One type for all its commands.** The aggregate takes a `ConcertCommand`; the derive sends every variant
to the decision of its own command.

@line BookSeat(BookSeat),
**A variant per command**, holding the command's own type.
```

A variant holds the command itself:

```scene demo/ticketing-example/back-end/src/concert/domain/commands/book_seat.rs
@show pub struct BookSeat

@line #[derive(Command, …)] .. pub struct BookSeat
**A plain value**: what the caller asks, nothing more.
```

The decision of the command stands next to the command. Its rules run from the most fundamental to the
most specific: the first rule broken is the answer, and when no rule is broken, the answer is one event.

```scene demo/ticketing-example/back-end/src/concert/domain/commands/book_seat.rs
@show impl Decide<Concert> for BookSeat

@line fn decide(
**The decision is pure.** The command, the state of the concert and the rules of the concert go in. No store, no
clock, no network.

@block:orange if !concert.is_announced()
**The concert is announced.** A broken rule ends the decision: its rejection is a value, `ConcertNotFound` goes
back to the caller, and nothing is written.

@block:orange let seat = VENUE
**The hall has the seat** the caller wrote, or the answer is `UnknownSeat`.

@block:orange if concert.is_sold_out()
**Seats are left**, or the answer is `SoldOut`.

@block:orange if concert.bookings().contains_key(
**The seat is free**, or the answer is `SeatTaken`.

@block:darkorange if concert.tickets_of(
**The fan is under the ticket limit**, or the answer is `TicketLimit`. The rules above ask only the concert
and its hall; this rule also reads `ConcertRules`, a setting the [module](/getting-started/configuration)
gives the concert.

@block:green Ok(ConcertEvent::SeatBooked
**One event**, when no rule was broken.
```

## Executing a command

A command runs nothing itself: the application hands it to the [framework](/getting-started/configuration)
with the id of the concert and a [command id](/reference/command-id).

```scene demo/ticketing-example/back-end/src/concert/presentation/http/commands/execute.rs
@lines let answer = cqrsx .. .await;
an API entry point of the application

@line .execute::<Concert>(&concert_id, command_id, command)
**One call.** The answer is one of five, listed in the card [Command](/reference/command).
```
