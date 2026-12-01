---
aside: false
pageClass: wide
---

# Model before code

With cqrsx the work starts with a model, not with code. The model names the business in its own words:
what is asked (**commands**), who decides (**aggregates**), what happened (**events**), what follows
(**tasks**) and what people see (**views**).

This is not paperwork. Every name on the model becomes a type in the code, one to one, and the engine
runs exactly what the model shows: model, declare, run.

<BoxOfficeModel />

The box office has two aggregates. The **concert** decides the bookings; the **fan** keeps a ledger of
tickets. They never call each other: a task that follows an event of the concert sends a command to the
fan, and the fan decides on its own.

The chapters below declare the model one kind of part at a time, on the real code of the example: the
part, its configuration, its tests. What the engine does inside, [Under the hood](/under-the-hood/write-path/one-attempt)
shows after them.
