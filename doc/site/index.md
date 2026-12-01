---
aside: false
---

# cqrsx

cqrsx is a Rust library for applications built on CQRS and Event Sourcing. You write the rules of your
business; it keeps the events, builds the views and runs what follows each event.

- **New to these ideas?** Start from [CRUD](/idea/crud) and follow the road to business actions and the
  ideas that carry them.
- **Know them already?** [The engine](/idea/ddd-es-cqrs#the-engine) shows every part of the engine, and
  [the vocabulary](/reference/) defines each.

## The engine on one page

<EngineMap />

A command goes in. What it changes is written once, as an event; the views and the tasks follow from it.
