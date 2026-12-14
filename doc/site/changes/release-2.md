---
aside: false
pageClass: wide
---

# Release 2 of the box office

The [box office](/getting-started/example-app) is open: fans book seats, tickets land in their wallets, letters
go out. What runs is its first **release**, a version of the application that went out. It counts every price in
whole euros: row A costs €120, rows B and C €80, rows D and E €50.

Then the hall asks for a change. Rows D and E cost **€50.90** from now on. Nothing already sold changes.

<PriceRequest />

## Business requirements

The request of the hall as a list. The first requirement is the change itself; the others say what the change
must not touch. In the examples 🦖 Dino has seats E1 and E2, booked at €50 each before the change.

| Requirement | Example |
|---|---|
| From now on a seat in rows D and E costs €50.90. | 🦊 Fox books D1 and pays €50.90. |
| A ticket already sold keeps its price. | 🦖 Dino's two tickets still cost €50 each. |
| A refund returns what the fan paid. | Dino cancels E1 and gets €50 back. Fox cancels D1 and gets €50.90 back. |
| A cancelled seat is sold again at the new price. | Dino cancels E1. Fox books it and pays €50.90. |
| A seat booked just before the change still gets its ticket. | Dino booked E2 a moment before the change. The ticket comes to his wallet after it, at €50. |
| The totals count old and new tickets together. | The hall has sold E1 and E2 at €50 and D1 at €50.90: its takings are €150.90. |
| The history of sales is never edited. | After Dino cancels E1, the history still shows the sale of E1 at €50. The refund is added after it. |

The example has a test for every requirement; [Testing a change](/changes/testing#a-business-requirement) shows
one.

## What changes

Whole euros cannot hold the new price, so **release 2** counts in euro cents. The price is one number, but it
runs through the whole model of the box office.

For the business this is one change. For a developer it is four kinds of work, because the application has
already run: tickets are sold, and letters are on their way.

The figure is the model of the box office from [Model before code](/getting-started/model), updated for
release 2: the same parts in the same places, with what the change means for each.

<ModelChange />

## What the example stands for

Cents are only the case. The same kinds of work come with any change of what an application has already written:
a field renamed or split, a unit changed, a rule that needs a new fact. Adding a part is not such a change: a new
command, event, view or task is written as Getting started shows.

Which kind of work a part needs, one question tells: [Lifetime before change](/changes/lifetime). The chapters
after it take the parts in the order of Getting started and make this change in each, on the real code of the
example.
