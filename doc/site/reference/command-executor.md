# Command executor

The command executor runs a command against its aggregate. There is one per aggregate type and process.

1. **Lock.** The commands of one aggregate wait for its lock, first in, first out; other aggregates run in
   parallel. A command waits at most 1 s, behind at most 128 others.
2. **Attempt.** Load the aggregate, compare the command id with the loaded events, let the aggregate
   decide, plan the tasks, commit.
3. **Retry.** Only a conflict is retried: three attempts in all, a pause of 5 ms before the second and
   10 ms before the third, each ±20 %. The lock stays held, so the next command never sees a half-done one.
4. **Report.** Release the lock, tell the observer the outcome, answer the caller.

The lock is local to the process. Between processes only the optimistic check of the
[event store](/reference/event-store) decides.
