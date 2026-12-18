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

A command asks for a change; the aggregate checks its rules against a state that nobody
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
@lines #[aggregate(name = "Concert", version = 2)] .. type Rules = ConcertRules
@fold fn apply(&mut self, event: ConcertEvent) {
how every event changes the concert

@line:indigo info: Option<ConcertInfo>,
**The root owns what the concert is**, empty until the concert is announced.

@line:green bookings: BTreeMap<SeatId, Booking>,
**and owns its bookings**, by seat. The concert and its bookings change together, one event at a time.

@line #[aggregate(name = "Concert", version = 2)]
The name keeps the link to the stored records of the aggregate, even when its type is renamed in the code; the
version guards the integrity of its snapshot.
```

- `Id`: the id of one concert, the key of its events.
- `Command`: a request to change the concert. The aggregate answers a command with one of two:
  - `Event`: the change is accepted and written as a fact.
  - `Rejection`: the change is refused, and nothing is written.
- `Rules`: what a decision depends on besides the state: here, the ticket limit of a fan.

## The snapshot

A **snapshot** is the state of an aggregate as of one event: a load reads it and only the
[events](/getting-started/events) after it. The event store keeps it as a row of `snapshots`: the `name` and the id
of the aggregate, the number of that event, the `version` of the state and the state as JSON.

## Contract test

`snapshot_sample` is a contract test of the aggregate: it fixes how the state of one `version` is stored.
`#[aggregate]` does not let the tests compile without it.

```scene demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
@lines mod tests {
@show pub(super) fn snapshot_sample()

@line pub(super) fn snapshot_sample() {
**`pub(super)`**, so that the aggregate sees the test.

@block &[
**Stored events**: a name, a version and the JSON.

@line r#"{"info":
**The state they fold into**, as the snapshot stores it.
```
