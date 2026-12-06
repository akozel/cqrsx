---
aside: false
pageClass: wide
---

# A view of another shape

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

What if a view keeps its name and its documents change shape? The view `concert_halls` of the example keeps one
document per concert, with the seats sold and the revenue. Release 1 writes the revenue in whole euros:
`"revenue":200` for two seats at 120 and 80. Release 2 writes it in cents, `"revenue_cents":20000` for the same seats. The documents
that release 1 wrote no longer decode as the view's type of release 2, and the [view](/reference/view) stops until
it is rebuilt.

A **rebuild** computes the documents of a view again from the journal, while commands go on writing. A view that
changes takes one of two roads:

- a **new name**: the new view is built from the start of the journal beside the old one, and the old one is dropped
  later;
- the **same name and a rebuild** after the release, then `verify`, which folds the journal again and compares the
  result with the stored documents.

<WhatIf scene="view-shape" />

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
  counted cents in it, the old documents would show euros as cents. So a rebuild or a new name is a rule of a
  release, and `verify` shows the differences afterwards.
- **A new name avoids the stop.** Nodes of the old release feed the old view while the new release builds the new
  one. The new view is complete once it has caught up with the journal.

Guarantees G-25 and G-26 of `doc/guarantees.md`.
