---
aside: false
pageClass: wide
---

# An aggregate

An **aggregate** is a group of entities that change together and keep their rules together: one concert
with all its bookings. The concert is the **root** and owns the rest: what the concert is, and every
booking, an entity with its own id. Nothing outside reaches a booking but through its concert, so the
aggregate is the only judge of its own changes. A
[command](/getting-started/commands/command) asks the aggregate for one; the aggregate checks its rules against
its state and answers with one [event](/getting-started/events/event) or a refusal.

<TermPath path="write" lit="aggregate" />

In code, what belongs to the concert is marked indigo and what belongs to a booking green, as the
entities of an order are in [Real-world actions](/idea/real-world-actions).

```scene demo/ticketing-example/src/concert/domain/aggregate.rs
@lines pub struct ConcertInfo { .. }
@lines pub struct Booking { .. }
@lines pub struct Concert { .. }
@lines impl Aggregate for Concert {
@lines type Command = ConcertCommand .. type Rules = ConcertRules

@block:indigo pub struct ConcertInfo {
**The concert itself**: who plays, where and when. A value of the root, with no id of its own.

@block:green pub struct Booking {
**A booking**: an entity, with its own id, the fan who holds the seat and the price paid.

@line:indigo info: Option<ConcertInfo>,
**The root owns what the concert is**, empty until the concert is announced.

@line:green bookings: BTreeMap<SeatId, Booking>,
**and owns its bookings**, by seat. The concert and its bookings change together, one event at a time.

@line:grey type Command = ConcertCommand .. type Rules = ConcertRules
**Its types**: the commands it takes, the events it writes, how it refuses, the rules it is given.
```
