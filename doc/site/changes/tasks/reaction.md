---
aside: false
pageClass: wide
---

# Changing a reaction

A [reaction](/getting-started/tasks) is code and lives for **one call**: it runs once, when its event
is written, and the tasks it names are stored with the event. So a reaction changes freely, and the change holds
for the events to come.

<EventStrip scene="reaction" />

## What is free

A new reaction, a removed one, another task for the same event. No event of the past is reacted to again: a
booking of release 1 keeps the task it got and gets none that release 2 adds.

## In code

The reaction of release 2 plans the task of version 2, with the price in cents:

```scene demo/ticketing-example/back-end/src/concert/application/reactions.rs
@lines ConcertEvent::SeatBooked(booked) => then.task(RecordTicketV2 { .. fan_id: booked.fan_id.clone(),

@line ConcertEvent::SeatBooked(booked) => then.task(RecordTicketV2 {
**The task of today.** Nothing plans a task of version 1 any more.

@line price_cents: booked.price_cents,
**From the event of today**: the reaction sees every event in its current version.
```

## When the old leaves

The reaction of release 1 leaves with release 1. The tasks it planned do not: they wait in the queue, and
[their handler](/changes/tasks/handler) stays for them.
