---
aside: false
---

# Three ideas

An order [does not fit CRUD](/why/business-actions). Three ideas take it as it is: one describes the business,
two build the frame around it. Here is the same order under their names.

<DataShapes named />

## DDD: the business part

In CRUD the rules of an order hide in request handlers. *Domain-Driven Design* gives them a home and the
words of the business. What must stay consistent together is one [**aggregate**](/reference/aggregate):
the order with all its parts. A [**command**](/reference/command), such as `PayOrder`, asks; the aggregate
checks its rules and accepts or refuses. What it accepts is an [**event**](/reference/event), a fact:
`OrderPaid`.

## CQRS: the technical frame

In CRUD one set of tables serves every screen. *Command Query Responsibility Segregation* takes writing
and reading apart. Commands go to aggregates, the write side. Questions go to
[**views**](/reference/view), the read side: documents in the shape one reader wants. A
[**projection**](/reference/projection) keeps a view up to date, and a [**query**](/reference/query) only
reads it. A new screen is a new view; the aggregate stays as it is.

## Event Sourcing: what is kept

An update forgets what was. The write side keeps the events instead, in order, in the
[**event store**](/reference/event-store). The state of an aggregate is its events applied one after
another, and every view is built from the same events. Nothing is overwritten.

## Tasks: what follows an event

A row is saved, and the e-mail is not sent: two actions without a common commit. Here an e-mail, or a
change in another aggregate, is a [**task**](/reference/task). The [**reactions**](/reference/reaction) of
an aggregate name the tasks that follow an event, and both are written together or not at all. A
[**task handler**](/reference/task-handler) does the work later and retries when it fails.
