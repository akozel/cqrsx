---
aside: false
pageClass: wide
---

# Changing a view

A [view](/getting-started/views) is a copy made from the events, and release 1 wrote its
documents. A document lives **until it is computed again**. It does not say which code wrote it, so a view whose
shape or meaning changes chooses how its old documents are replaced.

<Lifetimes lit="computed" />

## What is free

A **new view** is added as in Getting started. Its projection starts from the first event of the event store,
and the view is complete when it has caught up.

## Three roads

A view that changes takes one of three roads. They differ in where the new document comes from and in what
becomes of the old one:

<ShapeChange scene="view" />

## In code

The box office takes the first road. The hall keeps the fields of release 1 beside the new ones, all optional,
and `apply` writes cents only:

```scene demo/ticketing-example/back-end/src/concert/application/views/concert_hall.rs
@lines pub sold: u32, .. pub revenue_cents: Option<u64>,
@lines for seat in self.seats.values_mut() .. seat.price_cents.get_or_insert(

@line #[serde(default, skip_serializing_if = "Option::is_none")] .. pub revenue_cents: Option<u64>,
**A default lets a document of release 1 read.**

@block for seat in self.seats.values_mut()
**A document moves to cents when an event touches it.**
```

## When the old leaves

The fields `price` and `revenue` leave in a later release, once a
[rebuild](/changes/views-and-queries/rebuild) has moved the documents that no event touched.
