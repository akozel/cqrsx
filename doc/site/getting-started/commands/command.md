---
aside: false
pageClass: wide
---

# A command

A **command** asks one [aggregate](/getting-started/aggregate/aggregate) for a change, in the words of the
business: book seat B4 for Fox. A command is a plain value that runs nothing itself, and the aggregate may
refuse it. Next to the command stands its **decision**: the rules that answer the command with one
[event](/getting-started/events/event) or a rejection.

<TermPath path="write" lit="command" />

The commands of an aggregate are one enum, a variant each:

```scene demo/ticketing-example/src/concert/domain/commands.rs
@show pub enum ConcertCommand

@line #[derive(Command, Decide, …)]
**One type for all its commands.** The aggregate takes a `ConcertCommand`; the derive sends every variant
to the decision of its own command.

@line BookSeat(BookSeat),
**A variant per command**, holding the command's own type.
```

A variant holds the command itself, with its decision next to it:

```scene demo/ticketing-example/src/concert/domain/commands/book_seat.rs
@show pub struct BookSeat
@lines impl Decide<Concert> for BookSeat {
@lines fn decide(
@show if concert.bookings().contains_key(
@show Ok(ConcertEvent::SeatBooked

@line #[derive(Command, …)] .. pub struct BookSeat
**A plain value**: what the caller asks, nothing more.

@line fn decide(
**The decision is pure.** The command, the state of the concert and the rules of the concert go in. No store, no
clock, no network.

@block if concert.bookings().contains_key(
**A rule.** Its rejection is a value: `SeatTaken` goes back to the caller, and nothing is written.

@block Ok(ConcertEvent::SeatBooked
**One event**, when no rule was broken.
```
