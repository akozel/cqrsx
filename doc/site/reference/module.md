# Module

A module is one part of the business with words of its own: the box office, the fan's ledger. In
Domain-Driven Design it is a bounded context.

- **Owns its pieces.** An aggregate with its commands, events and rules; the views built from it; the
  tasks it runs; its entry points.
- **Registers them in one place.** The root of a module lists what the module gives the
  [framework](/reference/framework), one line each.
- **Keeps to itself.** A module does not reach into the state of another. What one module asks of
  another travels as a [task](/reference/task).
