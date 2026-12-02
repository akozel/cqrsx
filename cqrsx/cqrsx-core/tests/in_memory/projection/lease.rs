//! Ownership: one owner, hand-over on a stop, a crash or a lost lease, stale owners, store outages.
use crate::projection::support::{Harness, LEASE, POLL, RETRY_BASE, config_builder, key, unread_delta};
use crate::support::ledger::Ledger;
use cqrsx_core::{
    journal::{feed::Position, repository::EventRepository},
    projection::checkpoint::CheckpointStore,
};
use std::time::Duration;
use tokio::time::Instant;

#[tokio::test(start_paused = true)]
async fn a_stale_owner_cannot_damage_the_view_or_the_checkpoint() {
    let h = Harness::new();
    h.commit("a", 1).await;
    let a_store = h.fork_checkpoints();
    let a = h.node_isolated("A", a_store.clone());
    h.caught_up(&["a"]).await;
    a_store.fail("extend", usize::MAX); // A loses touch with the store: its lease runs out
    a_store.fail("claim", usize::MAX); // and never gets the row back
    let gate = h.views.gate("a");
    h.commit("a", 2).await;
    gate.reached().await; // A holds the write of a:2 in its hands
    let b = h.node("B");
    h.until(async || h.status().await.owner.as_deref() == Some("B")).await;
    h.until(async || h.observer.count("lease:Lost") == 1).await;
    gate.release(); // the stale write lands now, next to B's work
    let status = h.caught_up(&["a"]).await;
    assert_eq!(
        h.view("a").await.unwrap().view.history,
        [(1, 1), (2, 2)],
        "applied exactly once"
    );
    assert_eq!((status.owner.as_deref(), status.position), (Some("B"), h.head().await));
    assert_eq!(
        a_store.calls("advance"),
        1,
        "A advanced once, for a:1; its stale job moved nothing"
    );
    b.stop().await;
    a.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_lost_store_is_retried_and_the_claim_is_renewed() {
    let h = Harness::new();
    h.commit("a", 1).await;
    let node = h.node("n1");
    h.caught_up(&["a"]).await;
    h.checkpoints.inner.set_unavailable(true);
    h.journal.fail("feed", usize::MAX);
    h.commit("b", 1).await;
    h.run_for(LEASE * 2).await;
    assert_eq!(
        h.observer.count("lease:Lost"),
        1,
        "the keeper could not extend past the deadline"
    );
    assert!(h.view("b").await.is_none());
    h.checkpoints.inner.set_unavailable(false);
    h.journal.fail("feed", 0);
    h.caught_up(&["a", "b"]).await;
    assert_eq!(h.observer.count("lease:Acquired"), 2, "claimed again after the outage");
    h.checkpoints.reply_lost("advance", 1);
    h.commit("c", 1).await;
    let status = h.caught_up(&["a", "b", "c"]).await;
    assert_eq!(
        h.observer.count("lease:Lost"),
        1,
        "a lost reply is repeated, not a lost lease"
    );
    assert_eq!(status.delivered, 3, "the repeated advance counted the events once");
    node.stop().await;
}

#[tokio::test(start_paused = true)]
async fn two_processors_share_one_checkpoint_one_works_the_other_waits() {
    let h = Harness::new();
    let a = h.node("A");
    let b = h.node("B");
    h.commit("a", 1).await;
    h.caught_up(&["a"]).await;
    h.run_for(POLL * 4).await;
    assert_eq!(h.observer.count("lease:Acquired"), 1, "one owner");
    let owner = h.status().await.owner.unwrap();
    let (owner, waiter) = if owner == "A" { (a, b) } else { (b, a) };
    waiter.stop().await;
    assert_eq!(h.observer.count("lease:Released"), 0, "the waiter never owned the row");
    owner.stop().await;
    assert_eq!(
        (h.observer.count("lease:Acquired"), h.observer.count("lease:Released")),
        (1, 1)
    );
}

#[tokio::test(start_paused = true)]
async fn a_graceful_stop_hands_the_checkpoint_over_at_once() {
    let h = Harness::new();
    let gate = h.views.gate("a");
    let a = h.node("A");
    h.commit("a", 1).await;
    gate.reached().await;
    let b = h.node("B");
    let stopping = tokio::spawn(a.stop());
    h.run_for(Duration::from_millis(50)).await;
    assert!(!stopping.is_finished(), "the stop waits for the job in flight");
    gate.release();
    stopping.await.unwrap();
    let released_at = Instant::now();
    assert_eq!(h.status().await.position, h.head().await, "advanced before the release");
    h.until(async || h.status().await.owner.as_deref() == Some("B")).await;
    assert!(
        Instant::now() - released_at <= POLL,
        "B took the row at its next poll, not after the lease"
    );
    assert_eq!(h.observer.count("lease:Released"), 1);
    b.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_with_a_stuck_key_releases_after_the_drain_deadline() {
    let h = Harness::new();
    let gate = h.views.gate("a");
    let a = h.node("A");
    h.commit("a", 1).await;
    gate.reached().await;
    h.commit("b", 1).await;
    h.until(async || h.view("b").await.is_some()).await;
    let started = Instant::now();
    a.stop().await;
    let waited = Instant::now() - started;
    assert!(waited >= LEASE && waited < LEASE + POLL, "{waited:?}");
    let status = h.status().await;
    assert_eq!(
        (status.owner, status.position),
        (None, Position::START),
        "released without moving past the stuck key"
    );
    gate.release(); // the stuck job of the stopped node finishes on its own
    let b = h.node("B");
    h.caught_up(&["a", "b"]).await;
    assert_eq!(
        h.view("a").await.unwrap().view.history,
        [(1, 1)],
        "the stale write and the repeat met at the contiguity rule"
    );
    assert_eq!(h.view("b").await.unwrap().revision, 1, "b was not written again");
    b.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_backoff_or_a_lost_lease_during_drain_ends_cleanly() {
    // A stop in a pause: nothing to drain, released at once.
    let h = Harness::new();
    h.views.fail_next("a", 10);
    let node = h.node("A");
    h.commit("a", 1).await;
    h.until(async || h.observer.count("failed:") == 1).await;
    node.stop().await;
    let status = h.status().await;
    assert_eq!((status.owner, status.failures, status.position), (None, 1, Position::START));
    assert_eq!(h.observer.count("lease:Released"), 1);

    // A lease lost while the drain waits: no advance, no release, the new owner's row stays its own.
    let h = Harness::new();
    let a_store = h.fork_checkpoints();
    let a = h.node_isolated("A", a_store.clone());
    h.commit("a", 1).await;
    h.caught_up(&["a"]).await;
    a_store.extend_lies(true);
    let gate = h.views.gate("a");
    h.commit("a", 2).await;
    gate.reached().await;
    let stopping = tokio::spawn(a.stop());
    h.checkpoints.inner.expire_lease(&key());
    let b = h.node("B");
    h.until(async || h.status().await.owner.as_deref() == Some("B")).await;
    gate.release();
    stopping.await.unwrap();
    assert_eq!((h.observer.count("lease:Lost"), h.observer.count("lease:Released")), (1, 0));
    assert_eq!(a_store.calls("release"), 0, "a lost owner releases nothing");
    let status = h.caught_up(&["a"]).await;
    assert_eq!(
        (status.owner.as_deref(), h.view("a").await.unwrap().view.history),
        (Some("B"), vec![(1, 1), (2, 2)])
    );
    b.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_killed_owner_is_replaced_after_the_lease_expires() {
    let h = Harness::new();
    let a = h.node("A");
    h.commit("a", 1).await;
    h.caught_up(&["a"]).await;
    let b = h.node("B");
    h.run_for(POLL * 2).await;
    a.crash();
    let crashed_at = Instant::now();
    h.commit("a", 2).await;
    h.commit("b", 1).await;
    let status = h.caught_up(&["a", "b"]).await;
    assert_eq!(status.owner.as_deref(), Some("B"));
    let acquired = h.observer.timed("lease:Acquired");
    assert_eq!(acquired.len(), 2);
    let waited = acquired[1] - crashed_at;
    assert!(
        waited >= LEASE - LEASE / 3 && waited <= LEASE + POLL,
        "took over when the lease ran out: {waited:?}"
    );
    assert_eq!(h.view("a").await.unwrap().view.history, [(1, 1), (2, 2)]);
    b.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_rejected_advance_stops_the_old_owner() {
    let h = Harness::new();
    let a_store = h.fork_checkpoints();
    let a = h.node_isolated("A", a_store.clone());
    h.commit("a", 1).await;
    h.caught_up(&["a"]).await;
    a_store.extend_lies(true); // A believes in a lease the store lets run out
    let gate = h.views.gate("a");
    h.commit("a", 2).await;
    gate.reached().await;
    h.run_for(LEASE + POLL).await;
    let b = h.node("B");
    h.until(async || h.status().await.owner.as_deref() == Some("B")).await;
    gate.release();
    h.until(async || h.observer.count("lease:Lost") == 1).await;
    let status = h.caught_up(&["a"]).await;
    assert_eq!(h.view("a").await.unwrap().view.history, [(1, 1), (2, 2)]);
    assert_eq!(status.owner.as_deref(), Some("B"));
    assert!(!a.is_finished(), "A keeps asking for the row");
    a.stop().await;
    b.stop().await;
}

#[tokio::test(start_paused = true)]
async fn store_errors_at_register_claim_and_release_are_retried() {
    let h = Harness::new();
    h.checkpoints.fail("register", 1);
    h.checkpoints.fail("claim", 1);
    let node = h.node("n1");
    h.commit("a", 1).await;
    h.caught_up(&["a"]).await;
    assert_eq!(
        (h.checkpoints.calls("register"), h.checkpoints.calls("claim")),
        (3, 2),
        "a failed registration, then one before each claim"
    );
    h.checkpoints.fail("take_rebuild_requests", 1);
    h.commit("b", 1).await;
    h.until(async || h.observer.count("failed:checkpoints:storage") == 1).await;
    h.caught_up(&["a", "b"]).await;
    h.checkpoints.fail("release", 1);
    node.stop().await;
    assert!(
        h.status().await.owner.is_some(),
        "the failed release leaves the row to its lease"
    );
    let node = h.node("n2");
    h.commit("c", 1).await;
    let status = h.caught_up(&["a", "b", "c"]).await;
    assert_eq!(status.owner.as_deref(), Some("n2"));
    node.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_wiped_checkpoint_row_is_registered_again_and_the_journal_is_read_from_the_start() {
    let h = Harness::new();
    let node = h.node("n1");
    for key in ["a", "b"] {
        h.commit(key, 1).await;
        h.commit(key, 2).await;
    }
    h.caught_up(&["a", "b"]).await;
    // The read side is dropped as a whole: the checkpoint row with the documents.
    h.checkpoints.inner.clear();
    h.views.clear();
    h.until(async || h.observer.count("lease:Lost") == 1).await;
    h.until(async || h.observer.count("lease:Acquired") == 2).await;
    let status = h.caught_up(&["a", "b"]).await;
    assert_eq!(
        (status.delivered, status.failures),
        (4, 0),
        "the journal was read again from the start"
    );
    assert_eq!(h.view("a").await.unwrap().view.history, [(1, 1), (2, 2)]);
    // Only the checkpoint row is dropped: the documents skip the events they already hold.
    let writes = h.views.writes();
    h.checkpoints.inner.clear();
    h.until(async || h.observer.count("lease:Acquired") == 3).await;
    h.commit("a", 3).await;
    let status = h.caught_up(&["a", "b"]).await;
    assert_eq!(status.delivered, 5);
    assert_eq!(h.view("a").await.unwrap().view.history, [(1, 1), (2, 2), (3, 3)]);
    assert_eq!(h.views.writes(), writes + 1, "only the new event was written");
    assert_eq!(h.observer.count("failed:"), 0);
    node.stop().await;
}

/// Events `a:1`, `b:1`, then one of `p` in a format the code does not read.
async fn with_an_unread_event(h: &Harness) {
    h.commit("a", 1).await;
    h.commit("b", 1).await;
    h.journal
        .inner
        .persist::<Ledger>(&[unread_delta("p", 1)], None)
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn one_node_that_cannot_read_gives_the_row_back_and_takes_it_again_with_a_growing_pause() {
    let h = Harness::new();
    with_an_unread_event(&h).await;
    let node = h.node("n1");
    h.until(async || h.observer.count("lease:Released") == 5).await;
    node.stop().await; // it sleeps out the pause: the stop is not a release
    let status = h.status().await;
    assert_eq!(status.position, Position::new(2), "stands before the event, as before");
    assert_eq!(
        status.last_error.as_deref(),
        Some("journal: deserialization: delta v3 unknown_format")
    );
    assert_eq!(status.failures, 5, "the count of failures lives in the row and grows");
    assert_eq!(status.owner, None);
    let events = h.observer.events();
    let round = ["lease:Acquired", "failed:", "lease:Released"];
    for (at, line) in events
        .iter()
        .filter(|line| !line.starts_with("applied:") && !line.starts_with("advanced:"))
        .enumerate()
    {
        assert!(line.starts_with(round[at % 3]), "round {}: {line}; all: {events:#?}", at / 3);
    }
    let acquired = h.observer.timed("lease:Acquired");
    assert_eq!(acquired.len(), 5);
    for (round, pair) in acquired.windows(2).enumerate() {
        let pause = RETRY_BASE * 2u32.pow(round as u32);
        let gap = pair[1] - pair[0];
        assert!(
            gap >= pause && gap <= pause + POLL,
            "round {round}: {gap:?} for a pause of {pause:?}"
        );
    }
    assert_eq!(
        h.journal.feed_reads(),
        5,
        "the journal is read once a round and not while the row is given back"
    );
}

#[tokio::test(start_paused = true)]
async fn two_nodes_that_cannot_read_take_turns_no_faster_than_the_pause_grows() {
    let h = Harness::new();
    with_an_unread_event(&h).await;
    let (a, b) = (h.node("A"), h.node("B"));
    h.run_for(Duration::from_secs(60)).await;
    a.stop().await;
    b.stop().await;
    let status = h.status().await;
    let acquired = h.observer.timed("lease:Acquired");
    assert_eq!(status.position, Position::new(2));
    assert_eq!(
        (h.observer.count("lease:Released"), acquired.len()),
        (acquired.len(), acquired.len()),
        "every ownership is given back"
    );
    // The count of failures lives in the row, so the pause grows with the ownerships of both nodes. Once it stands at
    // `retry_max` (10 s), each of the two nodes takes the row once per pause: no two ownerships are closer than half of it.
    for (round, pair) in acquired.windows(2).enumerate().skip(6) {
        let gap = pair[1] - pair[0];
        assert!(gap >= Duration::from_secs(5) - POLL, "round {round}: {gap:?}");
    }
    assert!(
        acquired.len() <= 16,
        "{} ownerships in a minute: {:#?}",
        acquired.len(),
        h.observer.events()
    );
    assert_eq!(u64::from(status.failures), acquired.len() as u64);
    assert_eq!(
        h.journal.feed_reads(),
        acquired.len(),
        "the journal is read once an ownership, never in a pause"
    );
}

#[tokio::test(start_paused = true)]
async fn a_failure_of_the_store_keeps_the_lease() {
    let h = Harness::new();
    h.commit("a", 1).await;
    let node = h.node("n1");
    h.caught_up(&["a"]).await;
    // The journal is down: a failure of another category keeps the row, the node pauses with its lease.
    h.journal.fail("feed", usize::MAX);
    h.commit("b", 1).await;
    h.until(async || h.observer.count("failed:journal:connection") >= 2).await;
    assert_eq!(h.status().await.owner.as_deref(), Some("n1"));
    h.journal.fail("feed", 0);
    h.caught_up(&["a", "b"]).await;
    // The store of the views is down: the same.
    h.views.fail_next("c", 2);
    h.commit("c", 1).await;
    h.until(async || h.observer.count("failed:balances:connection") >= 2).await;
    assert_eq!(h.status().await.owner.as_deref(), Some("n1"));
    h.caught_up(&["a", "b", "c"]).await;
    assert_eq!(
        (h.observer.count("lease:Acquired"), h.observer.count("lease:Released")),
        (1, 0),
        "the row was never given back"
    );
    node.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_the_pause_does_not_wait_for_its_end() {
    let h = Harness::with_config(
        config_builder()
            .retry(Duration::from_secs(30), Duration::from_secs(60))
            .build()
            .unwrap(),
    );
    with_an_unread_event(&h).await;
    let node = h.node("n1");
    h.until(async || h.observer.count("lease:Released") == 1).await;
    let stopped_at = Instant::now();
    node.stop().await;
    assert!(Instant::now() - stopped_at < POLL, "the pause is 30 s long");
    let status = h.status().await;
    assert_eq!((status.owner, status.failures), (None, 1));
    assert_eq!(
        (h.observer.count("lease:Acquired"), h.observer.count("lease:Released")),
        (1, 1),
        "the stop in the pause gives nothing back again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stop_while_the_owner_waits_for_a_paced_key_ends_it_as_a_stop_does() {
    let h = Harness::with_config(config_builder().rebuild_keys(1).build().unwrap());
    for delta in 1..=4 {
        h.commit("a", delta).await;
    }
    let node = h.node("n1");
    h.caught_up(&["a"]).await;
    h.journal
        .inner
        .persist::<Ledger>(&[unread_delta("p", 1)], None)
        .await
        .unwrap();
    h.checkpoints.request_rebuild(&key(), Duration::from_secs(1)).await.unwrap();
    // The paced rebuild of `a` takes three seconds; the failure of `p` came, and the owner waits for the key.
    h.until(async || h.observer.count("failed:") == 1).await;
    h.run_for(POLL).await;
    assert_eq!((h.observer.count("rebuilt:"), h.observer.count("lease:Released")), (0, 0));
    assert!(h.status().await.owner.is_some(), "the lease is kept meanwhile");

    node.stop().await;
    let events = h.observer.events();
    assert_eq!(
        h.observer.count("rebuilt:"),
        0,
        "the rebuild of the key was interrupted: {events:#?}"
    );
    assert_eq!(h.observer.count("rebuild:Interrupted"), 1);
    assert_eq!(
        (h.observer.count("lease:Acquired"), h.observer.count("lease:Released")),
        (1, 1),
        "the row is released once, as a stop does"
    );
    let status = h.status().await;
    assert_eq!((status.owner, status.rebuild_cursor.is_some()), (None, true));
}
