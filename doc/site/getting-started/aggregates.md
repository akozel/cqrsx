---
aside: false
pageClass: wide
---

# Aggregates

An **aggregate** is two things at once:

1. **A point of synchronisation.** Its [commands](/getting-started/commands) run one at a time, and the
   caller waits for the answer: the aggregate is synchronous by nature.

2. **A group of entities** that change together and keep their rules together. The aggregate is the **root** and
   owns its entities.

Both serve the decision. A command asks for a change; the aggregate checks its rules against a state that nobody
else can change, and answers with one [event](/getting-started/events) or a refusal. In the box office an
aggregate is one concert with all its bookings.

<TermPath path="write" lit="aggregate" />

## In code

The entities in code: the concert, marked indigo, and a booking, marked green.

```scene demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
@lines pub struct ConcertInfo { .. }
@lines pub struct Booking { .. }

@block:indigo pub struct ConcertInfo {
**The concert itself**: who plays, where and when. Its id is the id of the aggregate.

@block:green pub struct Booking {
**A booking**: an entity, with its own id, the fan who holds the seat and the price paid.
```

The aggregate itself is the root that owns both entities: they change only through the aggregate, and
only by its rules.

```scene demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
@lines pub struct Concert { .. }
@lines impl Aggregate for Concert { .. type Rules = ConcertRules
@fold fn apply(&mut self, event: ConcertEvent) {
how every event changes the concert

@line:indigo info: Option<ConcertInfo>,
**The root owns what the concert is**, empty until the concert is announced.

@line:green bookings: BTreeMap<SeatId, Booking>,
**and owns its bookings**, by seat. The concert and its bookings change together, one event at a time.
```

- `TYPE`: the name of the aggregate, stored with its events; a published name never changes.
- `Id`: the id of one concert, the key of its events.
- `Command`: a request to change the concert. The aggregate answers a command with one of two:
  - `Event`: the change is accepted and written as a fact.
  - `Rejection`: the change is refused, and nothing is written.
- `Rules`: what a decision depends on besides the state: here, the ticket limit of a fan.
