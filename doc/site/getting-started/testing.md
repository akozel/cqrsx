---
aside: false
pageClass: wide
---

# Testing the aggregate

A **decision test** checks the rules of one command without a store or a runtime: **given** the events of
an [aggregate](/getting-started/aggregate/aggregate), **when** a command, **then** an event or a rejection.

<TermPath path="write" :lit="['aggregate', 'command', 'event']" />

## A command that succeeds

```scene demo/ticketing-example/back-end/src/concert/domain/commands/book_seat.rs
@show fn a_free_seat_is_booked_at_the_price_of_its_row

@line TestFramework::<Concert>::new(rules())
**The aggregate under test**, with its rules.

@line .given(vec![announced()])
**Given** a history: the concert was announced.

@line .when(book("b4", "fox", booking_id))
**When** [Fox](/getting-started/example-app) asks for B4, a free seat.

@line:green .then_expect_event(
**Then** the event: B4 is booked for Fox, at the price of its row.
```

## A command that is refused

```scene demo/ticketing-example/back-end/src/concert/domain/commands/book_seat.rs
@show fn a_taken_seat_is_refused

@line TestFramework::<Concert>::new(rules())
**The aggregate under test**, with its rules.

@line .given(
**Given** a history: the concert was announced and Fox booked B4.

@line .when(
**When** Panda asks for the same seat.

@line .then_expect_error(
**Then** a rejection that names the seat.
```

Every rule of `BookSeat` has such a test next to the decision, in the same file. `cargo test --lib`
runs them all in a moment.

## The whole module

A test can also run the whole [module](/getting-started/configuration), as the application does, with the event
store in memory. It builds the framework:

```scene demo/ticketing-example/back-end/tests/aggregate.rs
@show fn concert
@show async fn box_office

@line Ok(Module::new("concert").aggregate::<Concert>(ConcertRules { ticket_limit: 4 }))
**The module** as the application registers it: the aggregate with its rules.

@line Cqrsx::with_settings(Settings::default())
**Default settings**: the test reads no environment.

@line .event_store(InMemory)
**The event store in memory**: the same framework, no database.
```

and executes commands on it as an entry point of the application does. A command sent twice under one command id
is applied once:

```scene demo/ticketing-example/back-end/tests/aggregate.rs
@show async fn the_same_command_id_is_applied_once

@line let command_id = CommandId::generate();
**One command id** for both executions.

@block let again = cqrsx
**The same command again**: the caller did not get the first answer.

@block assert_eq!(
**The repeat is answered `Duplicate`**, with the number of the event the first execution wrote.

@line assert_eq!(written.len(), 2
**Nothing more is written**: two events in all, the announcement and one booking.
```
