---
aside: false
pageClass: wide
---

# Configuration

A [task handler](/getting-started/tasks/handler) is registered in its [module](/getting-started/configuration)
with the **policy** of its task type: how long a task waits before its next attempt, and how many attempts it
gets. A reaction needs no line of its own: it belongs to its aggregate, and `.aggregate::<Fan>` takes it
along.

```scene demo/ticketing-example/back-end/src/fan.rs
@lines Ok(Module::new("fan") .. .task(issue_refund_v1, policies.mail)

@line .provide(mailer)
**What the handlers ask for**: the mail service, given once to the module.

@line .task(record_ticket, policies.step) .. .task(record_cancellation_v1, policies.step)
**A step between the aggregates**: the same short pause, one second, every time.

@line .task(send_e_ticket, policies.mail) .. .task(issue_refund_v1, policies.mail)
**An e-mail**: 1, 2, 4, 8, 8… seconds, so a mail service in trouble is left alone.
```

A handler that ends in `_v1` runs the tasks of the version before, with the policy of its type.

Both policies give a task six attempts unless `TICKETING_TASK_MAX_ATTEMPTS` says otherwise; after the last
one the task fails and waits for an operator.
