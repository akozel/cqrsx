---
aside: false
pageClass: wide
---

# Testing

A [view](/getting-started/views-and-queries/view) is tested twice. As a **fold**: events in, a document
out, with no store and no processor. And **in memory**, where the framework follows the journal as a
process does, a step behind, until the test calls `catch_up`.

<TermPath path="read" :lit="['view', 'projection']" />

```scene demo/ticketing-example/back-end/src/concert/application/views/concert_hall.rs
@show let view = hall(vec![
@lines assert_eq!((view.sold, view.revenue_cents), (2, Some(20_000)));

@block let view = hall(vec![
**Events in**: an announcement and two bookings, applied to an empty hall.

@line assert_eq!((view.sold, view.revenue_cents), (2, Some(20_000)));
**A document out**, with its totals.
```

```scene demo/ticketing-example/back-end/tests/view.rs
@lines let before = cqrsx
@show assert!(
@lines cqrsx.catch_up().await.unwrap();
@show assert_eq!(

@line let before = .. before.is_none(),
**Not yet.** The commands have answered; the view follows on its own.

@line cqrsx.catch_up()
**`catch_up`** brings every view up to the journal: a test calls `catch_up` before it reads.

@line hall.last_sequence, 4,
**Four events folded**: announced, two bookings, a cancellation.
```
