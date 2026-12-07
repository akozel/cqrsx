---
aside: false
pageClass: wide
---

# Configuration

A [view](/getting-started/views-and-queries/view) is registered in the
[module](/getting-started/configuration) of the aggregate whose events it folds; the framework gives it a
projection and keeps its documents in the store of the **projections**.

**Register.** One line in the module of the box office.

```scene demo/ticketing-example/back-end/src/concert.rs
@lines Ok(Module::new("concert") .. .view::<ConcertHallView, Concert>()

@line .view::<ConcertHallView, Concert>()
**One line per view**: the view and the aggregate it follows. The framework runs its projection.
```

**Build.** The process names the store of the views, apart from the journal.

```scene demo/ticketing-example/back-end/src/main.rs
@lines .event_store(Postgres) .. .projections(MongoDb)

@line .projections(MongoDb)
**The views** live in MongoDB; the journal stays in PostgreSQL.
```
