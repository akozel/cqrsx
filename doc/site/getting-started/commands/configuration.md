---
aside: false
pageClass: wide
---

# Configuration

A **module** registers an [aggregate](/getting-started/aggregate/aggregate) with its rules; the **framework**
assembles the modules over a store and runs their commands. Three steps put the box office to work.

**Register.** The module of the box office names its aggregate and the rules it is given.

```scene demo/ticketing-example/src/concert.rs
@lines Ok(Module::new("concert") .. .aggregate::<Concert>(ConcertRules { ticket_limit })

@line .aggregate::<Concert>(ConcertRules { ticket_limit })
**One line per aggregate.** The framework gives it a journal and a command executor.
```

**Build.** The process gives the framework its modules and the store of the journal.

```scene demo/ticketing-example/src/main.rs
@lines let served = Cqrsx::from_env("TICKETING") .. .serve(cqrsx_framework::axum::server)

@line .event_store(Postgres)
**The journal** lives in PostgreSQL.

@line .module(concert::module)
**The module** of the box office.
```

**Execute.** An entry point hands the framework the id of the aggregate, a
[command id](/reference/command-id) and the command.

```scene demo/ticketing-example/src/concert/presentation/http/commands/execute.rs
@lines let command_id = parse_command_id
@lines let answer = cqrsx .. .await;

@line let command_id
**The command id** the caller gave, or a new one.

@line .execute::<Concert>(&concert_id, command_id, command)
**One call.** The answer is one of five, listed in the card [Command](/reference/command).
```
