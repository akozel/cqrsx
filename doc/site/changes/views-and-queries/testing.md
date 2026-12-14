---
aside: false
pageClass: wide
---

# Testing a changed view

A document of release 1 is stored, so it has a **sample**: the JSON of a hall as release 1 wrote it. The tests
of the view start from the sample.

<ShapeChange scene="hall-sample" />

```scene demo/ticketing-example/back-end/src/concert/application/views/concert_hall.rs
@show fn a_document_of_release_1_still_reads
@lines fn an_event_moves_a_document_of_release_1_to_cents() { .. let mut view: ConcertHallView = serde_json::from_str(HALL_OF_RELEASE_1).unwrap();
@lines assert_eq!((view.revenue, view.revenue_cents), (None, Some(15_090)));

@line let view: ConcertHallView = serde_json::from_str(HALL_OF_RELEASE_1).unwrap();
**The sample must still read**, with the old field set and the new one empty.

@line assert_eq!((view.revenue, view.revenue_cents), (None, Some(15_090)));
**One event moves the whole document**: two seats at €50 and a new one at €50.90, in cents, and no `revenue`.
```

A third test folds the events with the code of release 2 and checks that the document holds no field of
release 1. After a rebuild in a real store, `verify` is the same check over every document.
