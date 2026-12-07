# Event

A domain event records an accepted fact: `SeatBooked`. It is written once and never changed.

- **Belongs to one aggregate** and has its number in that aggregate's history, the sequence.
- **Remembers its cause**: the command id and the correlation id of the chain it started or continued.
- **Is followed.** Projections read it from the journal to build the views; the tasks planned from it
  were committed together with it.
- **Changes by a new version.** A stored event is never edited: a changed meaning or shape is a new version, with an
  upcast from the old one ([An event changes](/getting-started/events/versions)).
