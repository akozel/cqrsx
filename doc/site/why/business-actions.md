---
aside: false
---

# Where we go: business actions

The relational model is tempting: a table for every entity, four operations for every table. But people
do not deal with each other in rows. They exchange documents: a customer sends a cart, a bank a receipt,
a courier a waybill. A single action may carry a document made of several entities, and a system has to
be designed for that.

An order has four entities, a colour each; a field carries the colour of its entity. The operations are
the actions of the business.

<DataShapes />

No sheet has the shape of a table: a document and a view mix the entities as their reader needs. Under
an action there is no single statement but a piece of a business process: rules to check, a status to
move. All that an order shares with a student is the id it is found by.

## Designing for documents

A design made for documents stands on three patterns that
[fit together](/why/three-patterns): Domain-Driven Design gives it the meaning, Event Sourcing the
memory, CQRS the frame.
