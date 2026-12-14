---
aside: false
pageClass: wide
---

# Rebuilding a view

A **rebuild** computes the documents of a view again from the events, while commands go on writing. It is how a
copy is "computed again": after a release, a rebuild moves every document that no event has touched.

<ShapeChange scene="rebuild" />

## In code

A rebuild is asked for by the name of the view: `cqrsx.views().request_rebuild("concert_halls", pace)`. The
projection that feeds the view takes the request on any node. `cqrsx.views().verify("concert_halls")` then
compares every document with the fold of its events. Both need the feature `operation-utils` of the framework.

## While it runs

- **Commands go on.** A rebuild never stops the writes, and a document that a new event touches is rebuilt at
  once.
- **Both shapes are there.** Until the rebuild ends, some documents are of release 1 and some of release 2. A
  view of the first road reads both.
- **A view that kept its name and reads one shape only** stops at the first old document, and a query of such a
  document fails until the rebuild reaches it. So that road asks for the rebuild right after the release.

What the engine does inside: [A view of another shape](/under-the-hood/event-versions/view-shape).
