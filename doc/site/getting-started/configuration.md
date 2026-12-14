---
aside: false
pageClass: wide
---

# Configuration

A **module** registers what one aggregate brings: the [aggregate](/getting-started/aggregates) with its rules, its
[views](/getting-started/views) and the handlers of its [tasks](/getting-started/tasks). The **framework** assembles
the modules over its stores and runs them. Two steps put the box office to work.

## Register

The module of the box office names its aggregate, marked indigo, with the rules the aggregate is given, and its view,
marked blue.

```scene demo/ticketing-example/back-end/src/concert.rs
@lines Ok(Module::new("concert") .. .view::<ConcertHallView, Concert>()

@line:indigo .aggregate::<Concert>(ConcertRules { ticket_limit })
**One line per aggregate.** The framework gives it a journal and a command executor.

@line:blue .view::<ConcertHallView, Concert>()
**One line per view**: the view and the aggregate it follows. The framework runs its projection.
```

The module of the fan's ledger also registers its task handlers, marked plum, each with the **policy** of its task
type: how long a task waits before its next attempt, and how many attempts it gets. A reaction needs no line of its
own: it belongs to its aggregate, and `.aggregate::<Fan>` takes it along.

```scene demo/ticketing-example/back-end/src/fan.rs
@lines Ok(Module::new("fan") .. .view::<FanWalletView, Fan>()

@line:indigo .aggregate::<Fan>(())
**The aggregate**, with its reactions; the ledger has no rules of its own.

@line:plum .provide(mailer)
**What the handlers ask for**: the mail service, given once to the module.

@line:plum .task(record_ticket, policies.step) .. .task(record_cancellation_v1, policies.step)
**A step between the aggregates**: the same short pause, one second, every time.

@line:plum .task(send_e_ticket, policies.mail) .. .task(issue_refund_v1, policies.mail)
**An e-mail**: 1, 2, 4, 8, 8… seconds, so a mail service in trouble is left alone.

@line:blue .view::<FanWalletView, Fan>()
**The view** of the ledger: the wallet of a fan.
```

A handler that ends in `_v1` runs the tasks of the version before, with the policy of its type.

Both policies give a task six attempts unless `TICKETING_TASK_MAX_ATTEMPTS` says otherwise; after the last
one the task fails and waits for an operator.

## Build

The process gives the framework its modules and its stores: the journal, marked grey, and the store of the views
apart from it, marked blue.

```scene demo/ticketing-example/back-end/src/main.rs
@lines let served = Cqrsx::from_env("TICKETING") .. .serve(cqrsx_framework::axum::server)

@line:grey .event_store(Postgres)
**The journal** lives in PostgreSQL.

@line:blue .projections(MongoDb)
**The views** live in MongoDB; the journal stays in PostgreSQL.

@line:orange .module(concert::module) .. .module(fan::module)
**The modules** of the box office and of the fan's ledger.
```
