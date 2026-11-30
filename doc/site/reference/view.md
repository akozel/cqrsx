# View

A view is a read model: a document in the shape one screen or one question wants, such as the hall of a
concert with its taken seats and its totals.

- **A fold of events.** It is built only from the events of one aggregate, applied in order. It holds no
  rules and decides nothing.
- **Disposable.** The [event store](/reference/event-store) is the truth. A view can be dropped and built
  again from the history, and a view added later starts from the first event.
- **A moment behind.** It follows the journal after the commit, so a query may see the state just before
  the last command.

One aggregate may have many views; a view is built by its [projection](/reference/projection).
