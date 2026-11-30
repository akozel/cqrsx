# Task

A task is work that must happen after an event: a command to another aggregate, an e-mail.

- **Durable.** It is stored with the event that caused it, so a crash does not lose it.
- **Delivered at least once.** A worker takes a task for a limited time. If the worker dies, the time
  runs out and another worker takes the task, so the work may run twice.
- **Retried by policy.** Every type of task has a policy: how long to wait before the next attempt, and
  how many attempts it gets. A task that used them up stays failed until an operator returns it to the
  queue.

Tasks are planned by a [reaction](/reference/reaction) and run by a
[task handler](/reference/task-handler).
