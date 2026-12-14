---
aside: false
pageClass: wide
---

# Changing a query

A [query](/getting-started/views#a-query) lives for **one call** and stores nothing, so its code
changes freely. Its **answer** is another matter. The answer is a contract with the clients, as the
[request of a command](/changes/command) is, and a client changes later than the server.

<Lifetimes lit="call" />

## In code

The query of a hall answers with the document of the view. While documents of release 1 last, an answer has
either shape, and the page of the box office reads both: `revenueCents(hall)` in `front-end/src/concert/concert.ts`.

<ShapeChange scene="answer" />

Three rules keep the contract:

- **A new meaning is a new field**: `revenue_cents` beside `revenue`, never cents in `revenue`.
- **The reader comes first.** A client that reads both fields is released before a document holds the new one.
- **Nothing is promised about a document in between.** A hall of release 1 has no `revenue_cents` until an event
  or a rebuild moves it.

## When the old leaves

The old field leaves the answer when no document holds it, and the client stops reading it after that.
