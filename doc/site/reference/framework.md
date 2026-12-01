# Framework

The framework assembles the [modules](/reference/module) into one running application.

- **Adds no logic.** It gives every aggregate a journal and a
  [command executor](/reference/command-executor), every view a store and a
  [projection](/reference/projection), every type of task a queue and workers.
- **Same modules, different stores.** In a test everything is in memory. In production the journal is in
  PostgreSQL, and the views are in PostgreSQL or MongoDB.
- **One process.** It serves the entry points of the modules next to the task workers and the projection
  processors, and stops them in order.
