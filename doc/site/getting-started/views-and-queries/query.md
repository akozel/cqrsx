---
aside: false
pageClass: wide
---

# A query

A **query** reads a [view](/getting-started/views-and-queries/view) and changes nothing: show the hall of
this concert. A query asks for one document by the id of the concert and never touches the journal.

<TermPath path="read" lit="query" />

```scene demo/ticketing-example/back-end/src/concert/presentation/http/queries/get.rs
@lines let found = cqrsx
@show match found.map_err(

@line let found = cqrsx
**One read** of one document. The journal is not touched.

@line Some(hall) =>
**The hall**, with `last_sequence`: the number of the last event it holds.

@block None => Err(
**No document**: nobody announced this concert.
```

A view follows the journal after the commit, so right after a command a query may see the state before
that command. [Testing](/getting-started/views-and-queries/testing) shows it.
