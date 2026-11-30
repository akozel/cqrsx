---
aside: false
pageClass: wide
---

# The box office

Every concept from here on is shown on one application: the **box office** of a small concert hall,
`demo/ticketing-example`. Its business fits on one figure.

The **hall** has five rows of eight seats: row A costs 120, rows B and C 80, rows D and E 50. An organiser
**announces** a concert; a fan **books** a seat or **cancels** a booking. The **concert** keeps the rules
of all three actions and may refuse any of them.

Two fans come back on every page: 🦊 **Fox** and 🐼 **Panda**. They are the fans of the example's own
tests, and two of them are enough for every case: one books, the other wants the same seat.

<BoxOffice />

What follows an action is not part of it. The booking is done when the seat is Fox's; the wallet and the
letter come a moment later, and a mail service that is down is simply asked again.

The chapters take the figure apart. The concert, its actions and its rules are the subject of
[CQRS](/concepts/cqrs/basics/aggregate); the hall and the wallet as a fan sees them, of
[Views and queries](/concepts/views-and-queries/basics/view); what follows an action, of
[Tasks](/concepts/tasks/basics/reaction).
