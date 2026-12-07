---
aside: false
pageClass: wide
---

# Example app: a box office

The rest of the book builds one application: the **box office** of a small concert hall. Every chapter
adds one part of it, in real code you can download: `demo/ticketing-example`. Its business fits on one
figure.

The **hall** has five rows of eight seats: row A costs 120, rows B and C 80, rows D and E 50.90. An organiser
**announces** a concert; a fan **books** a seat or **cancels** a booking. The **concert** keeps the rules
of all three actions and may refuse any of them.

Two fans come back on every page: 🦊 **Fox** and 🐼 **Panda**. They are the fans of the example's own
tests, and two of them are enough for every case: one books, the other wants the same seat.

<BoxOffice />

What follows an action is not part of it. The booking is done when the seat is Fox's; the wallet and the
letter come a moment later, and a mail service that is down is simply asked again.

Before any code, this business becomes a model: [Model before code](/getting-started/model).
