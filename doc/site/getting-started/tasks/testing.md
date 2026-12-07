---
aside: false
pageClass: wide
---

# Testing

A [task](/getting-started/tasks/reaction) is tested in a framework in memory: `run_tasks` runs every task
that is due, and the test moves the clock to the next attempt itself. A stand-in mail service refuses as
often as the test says.

<TermPath path="tasks" :lit="['task', 'handler']" />

```scene demo/ticketing-example/back-end/tests/tasks.rs
@lines #[tokio::test(start_paused = true)] .. async fn a_booked_seat_reaches_the_wallet_and_the_mailbox
@lines let mailbox = Mailbox::refusing(2);
@lines assert_eq!(cqrsx.run_tasks().await.unwrap(), 2); .. assert!(mailbox.subjects().is_empty());
@lines tokio::time::advance(Duration::from_secs(1)).await; .. );
@lines tokio::time::advance(Duration::from_secs(2)).await; .. assert_eq!(cqrsx.run_tasks().await.unwrap(), 1);

@line #[tokio::test(start_paused = true)]
**A paused clock**: time moves only when the test moves it.

@line let mailbox = Mailbox::refusing(2);
**A mail service** that refuses twice before it delivers.

@line assert_eq!(cqrsx.run_tasks().await.unwrap(), 2);
**Two tasks ran**: the ledger recorded the ticket, and the first e-mail was refused.

@line tokio::time::advance(Duration::from_secs(1)).await;
**The clock moves** by the pause of the mail policy; the second attempt is refused too.

@line tokio::time::advance(Duration::from_secs(2)).await; .. assert_eq!(cqrsx.run_tasks().await.unwrap(), 1);
**Delivered** on the third attempt, after a pause twice as long.
```
