---
aside: false
pageClass: wide
---

# Testing

A **decision test** checks the rules of one command without a store or a runtime: **given** the events of
an [aggregate](/getting-started/aggregate/aggregate), **when** a command, **then** an event or a rejection.

<TermPath path="write" :lit="['aggregate', 'command', 'event']" />

```scene demo/ticketing-example/src/concert/domain/commands/book_seat.rs
@show fn a_taken_seat_is_refused

@line TestFramework::<Concert>::new(rules())
**The aggregate under test**, with its rules.

@line .given(
**Given** a history: the concert was announced and [Fox](/getting-started/example-app) booked B4.

@line .when(
**When** Panda asks for the same seat.

@line .then_expect_error(
**Then** a rejection that names the seat.
```

Every rule of `BookSeat` has such a test next to the decision, in the same file. `cargo test --lib`
runs them all in a moment.

The whole [module](/getting-started/configuration) runs in a test as well, with the journal in memory: a
command executed twice under one command id is applied once.

```scene demo/ticketing-example/tests/aggregate.rs
@lines .event_store(InMemory)
@lines matches!(again, Err(CommandError::Duplicate

@line .event_store(InMemory)
**The journal in memory**: the same framework, no database.

@line matches!(again, Err(CommandError::Duplicate
**The repeat** is answered `Duplicate`, with the number of the event the first execution wrote.
```
