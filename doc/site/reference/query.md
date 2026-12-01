# Query

A query reads a [view](/reference/view) and changes nothing: show the hall of this concert, show the wallet
of this fan.

- **Reads a document that is ready.** It touches neither the journal nor an aggregate: the view already
  has the shape the screen wants.
- **By id, as a list or as a range of ids.**
- **Cheap to add.** A new question is a new view built from the same events. The aggregate and its rules
  stay as they are.

A query may be a moment behind the last command: see [view](/reference/view).
