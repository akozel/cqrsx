---
aside: false
pageClass: wide
---

# What a version does not do

::: warning Draft
A draft of the chapter on event versions: how the engine behaves when an event changes, and why.
:::

A version turns one stored event into one current event, using only that event and its envelope. Every change of an
application lands somewhere in this table. The middle column is what the application writes for the change; the last
column is what notices when the application forgets it or gets it wrong.

| The change | What the application writes | What notices a mistake |
|---|---|---|
| A field is renamed, retyped or made required | a new version and its step | a sample, if the version is forgotten: old rows no longer parse (`payload`); the compiler, if the step is |
| **A field changes meaning, same shape**: units, sign, time zone | a new version and its step | **nothing**: the old events parse, the samples pass |
| A new field with a default | no version and `#[serde(default)]`, only if old nodes may ignore the field | nothing: an old node drops the field and decides without it |
| A field is removed | no version | an old node, at the first new event: the field it requires is missing (`payload`) |
| An event type is renamed | a new version under the new name; the old version keeps the old name | the start of the build: it refuses the stored format of the old name |
| A new event type | a variant of version 1 | the engine: old nodes refuse it wherever it lies |
| An event is no longer written | its variant and its `apply` stay for good | the start of the build, if the variant is removed: it refuses the stored format |
| A step was wrong and is corrected | the fix, a raised version of the state, a rebuild of the views | the sample of the snapshot |
| The state's type or `apply` | a raised version of the state | the sample of the snapshot |
| A value type parses more strictly | not allowed: a value type may accept more values, never fewer | a sample that holds such a value; else the first read of an old row: it fails (`payload`) |
| A view's shape or `apply` | a new name; a field next to the old one, then a rebuild; or a rebuild and `verify` | the view's failure, for a shape; nothing, for a meaning |
| A task's payload | a new task version, with the old handler kept | the start of the build: it refuses a queue that holds a task of a version it has no handler for |

A new field with a default is safe only when code that ignores the field still decides right. For example, a
`discount` that changes what a seat costs is not such a field.

Some changes are made with new events, never with a version:

- **One event into several, or several into one.** The old type stays, the new events are written from the release
  on, and `apply` reads both.
- **A value that depends on other events of the aggregate.** `apply` and the fold of a view have the state for it;
  a step sees one event only.
- **An event that moves to another aggregate, id or `Aggregate::TYPE`.** The journal is never rewritten.

## What is not promised

- **No compatibility forward.** After the first event of a new version or type, the release cannot be rolled back
  for the aggregates that hold one.
- **No release without a stop** of the old nodes for such a change.
- **No step that refuses.** A step cannot reject a stored value.
- **No quarantine** of a row that no build reads.
- **No read of the events at start-up.** A build that starts compares formats only. A payload that no longer
  parses is found by a sample before the release, or by the first read of its event after it.
- **No format on a view.** A document does not say which code wrote it, so a changed view is noticed only when it
  fails to decode.
- **A whole history in memory.** A replay after a release holds all the events of one aggregate at once.
- **Formats only with the engine's own parts.**
  - A custom `AggregateStore` writes no format on its snapshots unless it builds one itself.
  - An enum of events written by hand that lists no formats (`FORMATS`) has only the first half of a snapshot's
    format checked, and its stored formats are not compared at start-up.

Rules 19–25 of `.claude/rules/cqrsx-application.md`; guarantees G-40 to G-44 and G-46 of `doc/guarantees.md`.
