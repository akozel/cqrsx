---
aside: false
---

# Vocabulary

Every term of the engine in one sentence. A card defines a term; the chapters of
[Getting started](/getting-started/example-app) show it at work.

## Write side: a command becomes an event

| Term | In one sentence |
|---|---|
| [Command](/reference/command) | An intention to change one aggregate: `BookSeat`. |
| [Command id](/reference/command-id) | Names a command, so that a repeat is applied once. |
| [Aggregate](/reference/aggregate) | A consistency boundary: it checks its rules and decides. |
| [Event](/reference/event) | An accepted fact, never changed: `SeatBooked`. |
| [Event store](/reference/event-store) | The journal of all events: the source of truth. |
| [Command executor](/reference/command-executor) | Runs a command against its aggregate, one at a time. |

## Read side: events become views

| Term | In one sentence |
|---|---|
| [Projection](/reference/projection) | Follows the journal and keeps a view up to date. |
| [View](/reference/view) | A document in the shape one screen wants. |
| [Query](/reference/query) | Reads a view and changes nothing. |

## Tasks: what follows an event

| Term | In one sentence |
|---|---|
| [Reaction](/reference/reaction) | Names the tasks that follow an event. |
| [Task](/reference/task) | Work that must happen after an event, stored with it. |
| [Task handler](/reference/task-handler) | Does the work: one command or one effect. |

## Assembly

| Term | In one sentence |
|---|---|
| [Module](/reference/module) | One part of the business, with its aggregate, views and tasks. |
| [Framework](/reference/framework) | Assembles the modules into a running application. |
