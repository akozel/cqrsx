---
aside: false
pageClass: wide
---

# A decision, line by line

`BookSeat` asks a concert for a seat. Its decision is a pure function: the committed state and the rules go
in, one event or a rejection comes out. The code below is the file of the ticketing example
(`demo/ticketing-example`), not a copy of it.

```scene demo/ticketing-example/src/concert/domain/commands/book_seat.rs
@show impl Decide<Concert> for BookSeat

@line fn decide(
**The inputs.** The command itself, the concert as its events left it, and the rules. No store, no clock, no
network: the same inputs always give the same answer.

@block if !concert.is_announced() .. if concert.tickets_of(
**The rules**, from the most fundamental to the most specific. The first broken one is the answer.

@block if concert.bookings().contains_key(
**A rejection is a value.** `SeatTaken` goes back to the caller with its parameters, and nothing is written.

@block Ok(ConcertEvent::SeatBooked
**One event.** No rule was broken, so the answer is a fact. It keeps the price that was paid: a later change
of the price list never rewrites history.
```

## Its test

The same file holds the tests of the rules. One of them, as given, when, then:

```scene demo/ticketing-example/src/concert/domain/commands/book_seat.rs
@show fn a_taken_seat_is_refused

@line .given(
**Given** a history: the concert was announced and Fox booked B4.

@line .when(
**When** Panda asks for the same seat.

@line .then_expect_error(
**Then** the answer is a rejection that names the seat. No store and no runtime took part.
```

## Where it plugs in

A module root registers what the module gives the framework, one line each. The fan's ledger gives it all
three kinds: an aggregate, tasks and a view.

```scene demo/ticketing-example/src/fan.rs
@show pub fn module

@line .aggregate::<Fan>
**An aggregate.** The framework gives it a journal and a command executor.

@line .provide(mailer) .. .task(issue_refund
**Tasks**, each with the policy of its type, and the mail service their handlers ask for.

@line .view::<FanWalletView, Fan>()
**A view.** The framework gives it a store and a projection processor that follows the journal.

@line .routes(
**Routes.** The HTTP API of the module, served next to the task runtime and the processors.
```
