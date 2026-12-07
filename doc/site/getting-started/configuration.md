---
aside: false
pageClass: wide
---

# Configuration

A **module** registers an [aggregate](/getting-started/aggregate/aggregate) with its rules; the **framework**
assembles the modules over a store and runs their commands. Two steps put the box office to work.

**Register.** The module of the box office names its aggregate and the rules it is given.

```scene demo/ticketing-example/back-end/src/concert.rs
@lines Ok(Module::new("concert") .. .aggregate::<Concert>(ConcertRules { ticket_limit })

@line .aggregate::<Concert>(ConcertRules { ticket_limit })
**One line per aggregate.** The framework gives it a journal and a command executor.
```

**Build.** The process gives the framework its modules and the store of the journal.

```scene demo/ticketing-example/back-end/src/main.rs
@lines let served = Cqrsx::from_env("TICKETING") .. .serve(cqrsx_framework::axum::server)

@line .event_store(Postgres)
**The journal** lives in PostgreSQL.

@line .module(concert::module)
**The module** of the box office.
```
