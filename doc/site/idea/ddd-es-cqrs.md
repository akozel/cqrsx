# DDD + ES + CQRS

Domain-Driven Design, Event Sourcing and CQRS are not three ways to build a system. They are three sides
of one, and each begins where another ends. Look at one side at a time.

<PatternTriangle />

Together the three make one cycle, and cqrsx is the engine that runs it: the rules of your business are
yours, the rest is its work.

## The engine

The engine has three paths. A command becomes an event; the events become views; an event is followed
by tasks. Only the first path is synchronous: the aggregate takes one command at a time, and the caller waits
for its answer. Views and tasks are reactive: they follow the event a moment later.
[Getting started](/getting-started/example-app) builds every part of it on an example app.

<EngineMap />
