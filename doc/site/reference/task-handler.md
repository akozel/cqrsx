# Task handler

A task handler does the work of one type of [task](/reference/task): it records a ticket in the fan's
ledger, or it sends the e-ticket.

- **One command at most.** The command runs under the id of the task. When the task is delivered twice,
  the second command is a duplicate, and the aggregate changes once.
- **Answers done, retry or fail.** Retry when another attempt may help, fail when none will.
- **Effects must be safe to repeat.** An e-mail may be asked for twice: the handler gives the mail
  service a key that makes the second request the same e-mail.
- **The only way to another aggregate.** A command changes one aggregate. What it means for another one
  travels as a task.
