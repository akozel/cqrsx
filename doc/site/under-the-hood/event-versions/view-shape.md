---
aside: false
pageClass: wide
---

# A view of another shape

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if a view keeps its name and its documents must count in cents? The view `concert_halls` of the example keeps one
document per concert, with the seats sold and the revenue. Release 1 left the document of `metallica` with
`"revenue":100`, two seats at €50. Release 2 writes `"revenue_cents"`, so a document of release 1 has no such field.
Unless the type of the view allows that, the [view](/reference/view) stops at the first such document.

A **migration of a view** adds the new field beside the old one. A document moves to the new field as a whole when an
event touches it. The reader takes the new field where it is set and the old one in the other documents. A rebuild
moves the rest, and the next release drops the old field.

A **rebuild** computes the documents of a view again from the journal, while commands go on writing. A view that
changes takes one of three roads:

- a **migration**: the documents of release 1 are read as they are, and the events move them one by one;
- a **new name**: the new view is built from the start of the journal beside the old one, and the old one is dropped
  later;
- the **same name and a rebuild** after the release, then `verify`, which folds the journal again and compares the
  result with the stored documents.

<WhatIf scene="view-shape" />

The first road in code. The document of release 1 reads, because `revenue_cents` has a default. When the booking
of `D1` at €50.90 reaches it, the document holds `"revenue_cents":15090`, and `revenue` and `price` are gone:

```scene demo/ticketing-example/back-end/src/concert/application/views/concert_hall.rs
@lines pub sold: u32, .. pub revenue_cents: Option<u64>,
@lines for seat in self.seats.values_mut() .. seat.price_cents.get_or_insert(

@line #[serde(default, skip_serializing_if = "Option::is_none")] .. pub revenue_cents: Option<u64>,
**A default lets a document of release 1 read.**

@block for seat in self.seats.values_mut()
**A document moves to cents when an event touches it; a rebuild moves the rest.**
```

A rebuild replaces a document without reading it:

```scene cqrsx/cqrsx-core/src/view/projection.rs
@lines pub(crate) async fn replace(
@lines let stored = self.view_repository.load_meta(view_id).await?;
@lines reads_back(&view)?;
@lines match self.view_repository.update_view(view, context).await {

@line let stored = self.view_repository.load_meta(view_id).await?;
**The revision and the last applied event**, without the payload: a document of any shape has them.

@line reads_back(&view)?;
**The new document must read back** as the view's type before it is written.
```

- **Until the rebuild is asked for**, the view stops at the first event whose document does not decode, and its
  status says `deserialization`. No document is rewritten, and a query of an old document fails.
- **While the rebuild runs**, the documents mix both shapes, and a query of a document that the rebuild has not
  reached fails. A key the live feed touches is rebuilt at once, so the live feed goes on.
- **Outside a rebuild**, a document that does not decode is a failure and is never healed. Such a document is a
  defect to see, not to overwrite.
- **A new meaning in the same shape** decodes well, and nothing notices it. If the view had kept `revenue` and
  counted cents in it, the old documents would show euros as cents. So the new meaning gets a new field or a new
  view name, or a rebuild, as a rule of a release, and `verify` shows the differences afterwards.
- **A new name avoids the stop.** Nodes of the old release feed the old view while the new release builds the new
  one. The new view is complete once it has caught up with the journal.

Guarantees G-25 and G-26 of `doc/guarantees.md`.
