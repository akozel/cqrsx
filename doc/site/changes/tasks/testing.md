---
aside: false
pageClass: wide
---

# Testing a changed task

Every version of a task that has a handler has a **sample**: the JSON of the task as the queue holds it, written
by hand. The sample stays as long as the handler does.

<ShapeChange scene="task-samples" />

```scene demo/ticketing-example/back-end/tests/samples.rs
@lines const RECORD_TICKET_V1
@lines async fn every_format_of_the_tasks_has_a_sample() .. TaskSample::of::<RecordTicketV1>("record_ticket", 1, RECORD_TICKET_V1),

@line const RECORD_TICKET_V1
**A task of release 1 as the queue holds it.**

@line cqrsx.dispatcher().unwrap().formats(),
**Every format with a handler needs a sample.** A new version without one fails the test, and so does a sample
whose handler left.

@line TaskSample::of::<RecordTicketV1>("record_ticket", 1, RECORD_TICKET_V1),
**The struct that reads the sample.** A renamed field fails the test: the sample no longer reads, or reads back
as another JSON.
```

The test of [the history of release 1](/changes/testing#from-the-history-of-release-1) runs the old task on its
old handler: the ticket of seat E2, planned at €50, is recorded as 5000 cents. The price is the one the task
carries, not the €50.90 of row E today.
