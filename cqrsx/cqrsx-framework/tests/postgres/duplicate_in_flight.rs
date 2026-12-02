//! A command whose write meets another write still in flight inside PostgreSQL, on both PostgreSQL repositories, with no
//! snapshot, the first snapshot or the next snapshot in the write. The race tests next to this module stop a node before
//! its write and let the other node commit, so the write always meets a committed row; here the write statement is
//! already waiting in PostgreSQL on a row (or the row lock) of a transaction that has not ended, and the test ends that
//! transaction only after it has seen the wait in `pg_stat_activity`. No sleep orders anything; every wait has a timeout.
use super::super::support::lost_acknowledgements::LostAcknowledgements;
use super::*;
use sqlx::{Postgres, Transaction};

/// A fragment of the write statement of both PostgreSQL repositories: the plain one inserts its event with it, the outbox
/// repository's one statement holds it whatever it waits on.
const WRITE: &str = "INSERT INTO events (aggregate_type";

/// Where the node's write stands with snapshots every second event: the commands accepted before it and the sequence it
/// writes. `None` writes event 1 with no snapshot, `First` event 2 with the first snapshot (an insert), `Next` event 4
/// with the next snapshot (the update of revision 1 to 2).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Write {
    None,
    First,
    Next,
}

impl Write {
    /// The commands accepted before, W, V and U being 3, 4 and 5.
    fn given(self) -> &'static [(u128, i32)] {
        match self {
            Write::None => &[],
            Write::First => &[(3, 1)],
            Write::Next => &[(3, 1), (4, 1), (5, 1)],
        }
    }

    /// The sequence the node writes.
    fn sequence(self) -> usize {
        self.given().len() + 1
    }

    /// The snapshot the commands before leave: `(last sequence, revision)`.
    fn given_snapshot(self) -> Option<(usize, usize)> {
        match self {
            Write::None | Write::First => None,
            Write::Next => Some((2, 1)),
        }
    }

    /// The snapshot a write at the node's sequence leaves, when it carries one.
    fn written_snapshot(self) -> Option<(usize, usize)> {
        match self {
            Write::None => None,
            Write::First => Some((2, 1)),
            Write::Next => Some((4, 2)),
        }
    }
}

/// Inserts an event of the ledger `id` as part of `tx`: the rows of the rival, written as a node writes them.
async fn rival_event(tx: &mut Transaction<'_, Postgres>, id: &str, sequence: usize, command_id: CommandId, value: i32) {
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, \
         recorded_at, payload, metadata) VALUES ($1, $2, $3, 'delta', 1, $4, $4, now(), $5::json, '{}'::json)",
    )
    .bind(Ledger::TYPE)
    .bind(id)
    .bind(i64::try_from(sequence).unwrap())
    .bind(Uuid::from(command_id))
    .bind(value.to_string())
    .execute(&mut **tx)
    .await
    .unwrap();
}

/// Writes the snapshot `(last_sequence, revision)` of the ledger `id`, the fold of `values`, as part of `tx`: the first one
/// inserted, a later one updated from the revision before, as the repositories do.
async fn rival_snapshot(tx: &mut Transaction<'_, Postgres>, id: &str, (last_sequence, revision): (usize, usize), values: &[i32]) {
    let payload = serde_json::to_value(Ledger(values.to_vec())).unwrap().to_string();
    let statement = if revision == 1 {
        "INSERT INTO snapshots (aggregate_type, aggregate_id, last_sequence, revision, format, payload) \
         VALUES ($1, $2, $3, $4, 'v1|delta.1', $5::json)"
    } else {
        "UPDATE snapshots SET last_sequence = $3, revision = $4, format = 'v1|delta.1', payload = $5::json \
         WHERE aggregate_type = $1 AND aggregate_id = $2 AND revision = $4 - 1"
    };
    let written = sqlx::query(statement)
        .bind(Ledger::TYPE)
        .bind(id)
        .bind(i64::try_from(last_sequence).unwrap())
        .bind(i64::try_from(revision).unwrap())
        .bind(payload)
        .execute(&mut **tx)
        .await
        .unwrap();
    assert_eq!(written.rows_affected(), 1, "the rival's snapshot");
}

/// What the rival transaction holds when the node's write meets it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Rival {
    /// X, the node's own command, at the node's sequence.
    X,
    /// Y at the node's sequence.
    Y,
    /// Y at the node's sequence and X at the next one.
    YThenX,
}

/// How the rival transaction ends.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Commit,
    Rollback,
}

/// The sequences of the tasks the outbox holds for the ledger `id`.
async fn task_sequences(pool: &PgPool, id: &str) -> Vec<usize> {
    let rows: Vec<i64> = sqlx::query_scalar(
        "SELECT aggregate_sequence FROM transactional_outbox WHERE aggregate_id = $1 ORDER BY aggregate_sequence",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter().map(|sequence| usize::try_from(sequence).unwrap()).collect()
}

/// Whether the write waiting on a lock holds the tuple lock of a row of `snapshots`: it waits to update that row.
async fn waits_on_the_snapshot_row(pool: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
         WHERE a.state = 'active' AND a.wait_event_type = 'Lock' AND a.pid <> pg_backend_pid() \
         AND l.locktype = 'tuple' AND l.relation = 'snapshots'::regclass)",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Every case of the rival in flight on `repository` over `pool`, `journal` naming the repository and `planned` whether the
/// node plans a task per decision (the outbox repository). The node, with snapshots every second event, runs X; its write
/// waits in PostgreSQL on the rival's rows; the rival ends; the node's answer, its calls, the journal, the snapshot and
/// the node's tasks are as the case says.
///
/// What the write waits on: the plain repository inserts its event first, so it always waits on the rival's uncommitted
/// event (the same sequence or the same command id). The outbox repository's one statement writes the snapshot first: with
/// a rival that wrote the snapshot of the same sequence it waits on the rival's uncommitted snapshot (the first: its
/// primary key; the next: the row lock of the update); with a rival that wrote its events only it writes the snapshot and
/// waits on the rival's uncommitted event. After a commit the write finds the key taken (no row written, or a unique
/// violation that rolls the snapshot back), after a rollback it goes through.
async fn rivals_in_flight<R: EventRepository + Clone + 'static>(pool: &PgPool, repository: &R, journal: &str, planned: bool) {
    let (x, y) = (command(1), command(2));
    let mut index = 0;
    for write in [Write::None, Write::First, Write::Next] {
        // The rival changes the snapshot at the node's sequence as a node with the same interval does, or writes its
        // events only (as a node with another interval would); with no snapshot in the write the two are one.
        let snapshot_kinds: &[bool] = if write == Write::None { &[false] } else { &[true, false] };
        for &rival_snapshot_too in snapshot_kinds {
            for (rival, end, attempts) in [
                (Rival::X, End::Commit, 3),
                (Rival::X, End::Rollback, 3),
                (Rival::Y, End::Commit, 3),
                (Rival::Y, End::Commit, 1),
                (Rival::Y, End::Rollback, 3),
                (Rival::YThenX, End::Commit, 3),
                (Rival::YThenX, End::Rollback, 3),
            ] {
                index += 1;
                let id = format!("{journal}-{index}");
                let case = format!(
                    "{journal}, {write:?} snapshot in the write, the rival's snapshot too: {rival_snapshot_too}, \
                     rival {rival:?}, {end:?}, {attempts} attempts"
                );
                let n = write.sequence();
                let others = node::<R, Ledger>(repository, 2);
                for &(name, value) in write.given() {
                    others.execute(&id, command(name), value).await.unwrap();
                }

                let mut tx = pool.begin().await.unwrap();
                let rows: Vec<(usize, CommandId)> = match rival {
                    Rival::X => vec![(n, x)],
                    Rival::Y => vec![(n, y)],
                    Rival::YThenX => vec![(n, y), (n + 1, x)],
                };
                for &(sequence, command_id) in &rows {
                    rival_event(&mut tx, &id, sequence, command_id, 1).await;
                }
                if rival_snapshot_too && let Some(snapshot) = write.written_snapshot() {
                    rival_snapshot(&mut tx, &id, snapshot, &vec![1; n]).await;
                }

                let mut held = Held::<R, Ledger>::new(repository, 2, attempts, (), &[]);
                if planned {
                    held = held.with_task_planner(DeltaPlanner::default());
                }
                let call = held.start(&id, x, 1);
                // The overlap, proven: the node's write waits in PostgreSQL on the open transaction.
                wait_for_blocked_queries(pool, WRITE, 1).await;
                // Only the outbox repository's update of the next snapshot waits on a row: it holds the tuple lock of the
                // rival's snapshot; every other write waits on the rival's transaction for a key (an event's, or the
                // first snapshot's).
                assert_eq!(
                    waits_on_the_snapshot_row(pool).await,
                    planned && write == Write::Next && rival_snapshot_too,
                    "{case}: what the write waits on"
                );
                match end {
                    End::Commit => tx.commit().await.unwrap(),
                    End::Rollback => tx.rollback().await.unwrap(),
                }
                let answered = answer(finished(call).await);

                let rival_left = if rival_snapshot_too {
                    write.written_snapshot()
                } else {
                    write.given_snapshot()
                };
                let (expected, counts, written, snapshot) = match (rival, end, attempts) {
                    (_, End::Rollback, _) => (accepted_by(n, planned), calls(1, 0, 1), vec![x], write.written_snapshot()),
                    (Rival::X, End::Commit, _) => (duplicate(n), calls(1, 1, 1), vec![x], rival_left),
                    (Rival::YThenX, End::Commit, _) => (duplicate(n + 1), calls(1, 1, 1), vec![y, x], rival_left),
                    (Rival::Y, End::Commit, 1) => (Answer::Conflict, calls(1, 1, 1), vec![y], rival_left),
                    // The retry writes event n + 1, which carries the first snapshot only when it is event 2.
                    (Rival::Y, End::Commit, _) => {
                        let snapshot = if write == Write::None { Some((2, 1)) } else { rival_left };
                        (accepted_by(n + 1, planned), calls(2, 1, 2), vec![y, x], snapshot)
                    }
                };
                assert_eq!(answered, expected, "{case}");
                assert_eq!(held.calls(), counts, "{case}: loads, lookups, commits");
                let events = assert_invariants(repository, std::slice::from_ref(&id)).await.remove(0);
                let commands: Vec<CommandId> = events.iter().map(|event| event.command_id).collect();
                let mut journal_expected: Vec<CommandId> = write.given().iter().map(|(name, _)| command(*name)).collect();
                journal_expected.extend(written);
                assert_eq!(commands, journal_expected, "{case}: the journal");
                assert_eq!(snapshot_of(repository, &id).await, snapshot, "{case}: the snapshot");
                if planned {
                    let tasks = match expected {
                        Answer::Accepted { sequence, .. } => vec![sequence],
                        _ => Vec::new(),
                    };
                    assert_eq!(task_sequences(pool, &id).await, tasks, "{case}: the node's tasks");
                }
            }
        }
    }
}

/// The answer of an accepted command at `sequence`, with the one task of its decision when the node plans one.
fn accepted_by(sequence: usize, planned: bool) -> Answer {
    Answer::Accepted {
        sequence,
        tasks: usize::from(planned),
    }
}

/// Round 3, item 1: the rival's transaction is still open when the node's write reaches PostgreSQL; how it ends decides
/// the node's answer. A commit of X is the duplicate in the same attempt, of Y a retry on the state after Y (or `Conflict`
/// on the last attempt), of Y and X the duplicate of X's own event; a rollback lets the node's write through, event,
/// snapshot and task, with no lookup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_waits_on_a_rival_transaction_in_flight_answers_by_how_the_rival_ends_in_both_postgres_repositories() {
    let db = Database::new().await;
    rivals_in_flight(&db.pool, &PostgresEventRepository::new(db.pool.clone()), "plain", false).await;
    rivals_in_flight(
        &db.pool,
        &PostgresEventRepositoryWithOutbox::new(db.pool.clone()),
        "outbox",
        true,
    )
    .await;
    db.close().await;
}

/// Runs `commands` (command id, value, attempts) at once on nodes of their own over `repository`, snapshots every
/// `snapshot_every` events, each node planning a task per decision when `planned`. The test holds
/// `LOCK TABLE events IN SHARE MODE`: the loads pass and every write waits on it; once PostgreSQL shows all of them
/// waiting the lock goes, and PostgreSQL picks the order. Answers and calls in the order of `commands`.
async fn at_once<R: EventRepository + Clone + 'static>(
    pool: &PgPool,
    repository: &R,
    snapshot_every: usize,
    planned: bool,
    id: &str,
    commands: &[(CommandId, i32, usize)],
) -> Vec<(Answer, Counted)> {
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE events IN SHARE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let mut nodes = Vec::new();
    for &(command_id, value, attempts) in commands {
        let mut held = Held::<R, Ledger>::new(repository, snapshot_every, attempts, (), &[]);
        if planned {
            held = held.with_task_planner(DeltaPlanner::default());
        }
        let call = held.start(id, command_id, value);
        nodes.push((held, call));
    }
    wait_for_blocked_queries(pool, WRITE, i64::try_from(commands.len()).unwrap()).await;
    gate.commit().await.unwrap();
    let mut results = Vec::new();
    for (held, call) in nodes {
        let answered = answer(finished(call).await);
        results.push((answered, held.calls()));
    }
    results
}

/// Round 3, item 2: real writes on every side, all waiting in PostgreSQL at once. The same X on four nodes with one attempt
/// each: one is accepted, every other is the duplicate of its event after one refused write and one lookup, never a
/// conflict; one event, the snapshot of that write, one task (the nodes plan the same task id). Then X, X and Y with
/// three attempts: one X accepted, the other the duplicate, Y applied; Y retries only when it lost to X. In rounds, since
/// PostgreSQL picks the winner, with no snapshot, the first and the next snapshot in the writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_of_one_command_id_waiting_at_once_in_postgres_apply_it_once_and_every_other_node_answers_the_duplicate() {
    let db = Database::new().await;
    let plain = PostgresEventRepository::new(db.pool.clone());
    let outbox = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    one_command_id_at_once(&db.pool, &plain, "plain", false).await;
    one_command_id_at_once(&db.pool, &outbox, "outbox", true).await;
    db.close().await;
}

async fn one_command_id_at_once<R: EventRepository + Clone + 'static>(
    pool: &PgPool,
    repository: &R,
    journal: &str,
    planned: bool,
) {
    for write in [Write::None, Write::First, Write::Next] {
        let n = write.sequence();
        for round in 0..4 {
            // The same X on four nodes, one attempt each.
            let id = format!("{journal}-{write:?}-same-{round}");
            let others = node::<R, Ledger>(repository, 2);
            for &(name, value) in write.given() {
                others.execute(&id, command(name), value).await.unwrap();
            }
            let x = CommandId::generate();
            let results = at_once(pool, repository, 2, planned, &id, &[(x, 1, 1); 4]).await;
            let case = format!("{journal}, {write:?}, round {round}: {results:?}");
            let winners: Vec<&(Answer, Counted)> = results
                .iter()
                .filter(|(answer, _)| *answer == accepted_by(n, planned))
                .collect();
            assert_eq!(winners.len(), 1, "{case}");
            assert_eq!(winners[0].1, calls(1, 0, 1), "{case}");
            let losers: Vec<&(Answer, Counted)> = results
                .iter()
                .filter(|(answer, _)| *answer != accepted_by(n, planned))
                .collect();
            assert!(
                losers.iter().all(|loser| **loser == (duplicate(n), calls(1, 1, 1))),
                "{case}: every other node the duplicate, after one refused write and one lookup"
            );
            let events = assert_invariants(repository, std::slice::from_ref(&id)).await.remove(0);
            assert_eq!(events.last().unwrap().command_id, x, "{case}");
            assert_eq!(events.len(), n, "{case}: one event of X");
            let snapshot = write.written_snapshot().or(write.given_snapshot());
            assert_eq!(
                snapshot_of(repository, &id).await,
                snapshot,
                "{case}: the snapshot of the write"
            );
            if planned {
                let ids: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM transactional_outbox WHERE aggregate_id = $1")
                    .bind(&id)
                    .fetch_all(pool)
                    .await
                    .unwrap();
                assert_eq!(ids, [task_id(&id, x)], "{case}: one task");
            }

            // X, X and Y, three attempts each.
            let id = format!("{journal}-{write:?}-mixed-{round}");
            for &(name, value) in write.given() {
                others.execute(&id, command(name), value).await.unwrap();
            }
            let (x, y) = (CommandId::generate(), CommandId::generate());
            let results = at_once(pool, repository, 2, planned, &id, &[(x, 1, 3), (x, 1, 3), (y, 1, 3)]).await;
            let case = format!("{journal}, {write:?}, round {round}: {results:?}");
            let [first, second, (y_answer, y_calls)]: [(Answer, Counted); 3] = results.try_into().unwrap();
            let y_won = y_answer == accepted_by(n, planned);
            if y_won {
                assert_eq!(y_calls, calls(1, 0, 1), "{case}: Y first");
            } else {
                assert_eq!(
                    (y_answer, y_calls),
                    (accepted_by(n + 1, planned), calls(2, 1, 2)),
                    "{case}: Y retried once after X"
                );
            }
            let x_sequence = if y_won { n + 1 } else { n };
            let mut x_results = [first, second];
            x_results.sort_by_key(|(answer, _)| matches!(answer, Answer::Duplicate { .. }));
            let [(won, won_calls), (lost, lost_calls)] = x_results;
            assert_eq!(
                (won, lost),
                (accepted_by(x_sequence, planned), duplicate(x_sequence)),
                "{case}"
            );
            if y_won {
                // Both X lost to Y and retried; the second either found X in its load or lost to it again.
                assert_eq!(won_calls, calls(2, 1, 2), "{case}");
                assert!(
                    lost_calls == calls(2, 1, 1) || lost_calls == calls(2, 2, 2),
                    "{case}: the duplicate in the retry's load or by its lookup"
                );
            } else {
                assert_eq!(
                    (won_calls, lost_calls),
                    (calls(1, 0, 1), calls(1, 1, 1)),
                    "{case}: no retry of X"
                );
            }
            let events = assert_invariants(repository, std::slice::from_ref(&id)).await.remove(0);
            let commands: HashSet<CommandId> = events[n - 1..].iter().map(|event| event.command_id).collect();
            assert_eq!(commands, HashSet::from([x, y]), "{case}: one event per id");
            assert_eq!(events.len(), n + 1, "{case}");
            if planned {
                let ids: HashSet<Uuid> = sqlx::query_scalar("SELECT id FROM transactional_outbox WHERE aggregate_id = $1")
                    .bind(&id)
                    .fetch_all(pool)
                    .await
                    .unwrap()
                    .into_iter()
                    .collect();
                assert_eq!(
                    ids,
                    HashSet::from([task_id(&id, x), task_id(&id, y)]),
                    "{case}: one task per id"
                );
            }
        }
    }
}

/// Round 3, item 3: X lies below the snapshot and its repeat passes the rules, so the repeat is decided and its write
/// (event 4, the next snapshot with snapshots every second event, none with every third) reaches PostgreSQL at once with
/// the write of a new command Y on another node, or with the same repeat on another node. The repeat never commits, so it
/// costs Y nothing: Y is accepted in its first attempt, the repeats are the duplicate of event 1 after one refused write
/// and one lookup, and the snapshot and the tasks are Y's alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_older_than_the_snapshot_in_flight_with_a_new_command_never_costs_it_a_retry_in_both_postgres_repositories() {
    let db = Database::new().await;
    let plain = PostgresEventRepository::new(db.pool.clone());
    let outbox = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    old_repeats_at_once(&db.pool, &plain, "plain", false).await;
    old_repeats_at_once(&db.pool, &outbox, "outbox", true).await;
    db.close().await;
}

async fn old_repeats_at_once<R: EventRepository + Clone + 'static>(pool: &PgPool, repository: &R, journal: &str, planned: bool) {
    // With every second event the snapshot stands at 2 and event 4 carries the next one; with every third it stands at 3
    // and event 4 carries none.
    for (every, before, after_y) in [(2, (2, 1), (4, 2)), (3, (3, 1), (3, 1))] {
        for round in 0..4 {
            for with_y in [true, false] {
                let id = format!("{journal}-every-{every}-{with_y}-{round}");
                let (x, y) = (CommandId::generate(), CommandId::generate());
                let others = node::<R, Ledger>(repository, every);
                for command_id in [x, CommandId::generate(), CommandId::generate()] {
                    others.execute(&id, command_id, 1).await.unwrap();
                }
                assert_eq!(snapshot_of(repository, &id).await, Some(before), "X lies below the snapshot");
                let second = if with_y { y } else { x };
                let results = at_once(pool, repository, every, planned, &id, &[(x, 1, 3), (second, 1, 3)]).await;
                let case = format!("{journal}, every {every}, with Y: {with_y}, round {round}: {results:?}");
                assert_eq!(results[0], (duplicate(1), calls(1, 1, 1)), "{case}: the repeat");
                let expected_second = if with_y {
                    (accepted_by(4, planned), calls(1, 0, 1))
                } else {
                    (duplicate(1), calls(1, 1, 1))
                };
                assert_eq!(results[1], expected_second, "{case}");
                let events = assert_invariants(repository, std::slice::from_ref(&id)).await.remove(0);
                assert_eq!(events.len(), if with_y { 4 } else { 3 }, "{case}");
                let snapshot = if with_y { after_y } else { before };
                assert_eq!(
                    snapshot_of(repository, &id).await,
                    Some(snapshot),
                    "{case}: Y's snapshot alone"
                );
                if planned {
                    let tasks = if with_y { vec![4] } else { Vec::new() };
                    assert_eq!(task_sequences(pool, &id).await, tasks, "{case}: Y's task alone");
                }
            }
        }
    }
}

/// Round 3, item 4: the write of X reaches PostgreSQL and its acknowledgement is lost. The command is unavailable after one
/// load and one write, with no lookup and no retry, though its event (and on the outbox repository its task) is in the
/// database; the same id on another node is the duplicate of that event. With no snapshot and the first snapshot in the
/// write.
#[tokio::test]
async fn a_write_whose_acknowledgement_is_lost_is_unavailable_without_a_retry_and_its_repeat_is_a_duplicate_on_postgres() {
    async fn lost_acknowledgements<R: EventRepository + Clone + 'static>(
        pool: &PgPool,
        repository: &R,
        journal: &str,
        planned: bool,
    ) {
        let lying = LostAcknowledgements {
            inner: repository.clone(),
        };
        for (given, n) in [(&[][..], 1), (&[(3, 1)][..], 2)] {
            let id = format!("{journal}-lost-{n}");
            let others = node::<R, Ledger>(repository, 2);
            for &(name, value) in given {
                others.execute(&id, command(name), value).await.unwrap();
            }
            let x = CommandId::generate();
            let mut held = Held::<_, Ledger>::new(&lying, 2, 3, (), &[]);
            if planned {
                held = held.with_task_planner(DeltaPlanner::default());
            }
            assert_eq!(
                answer(finished(held.start(&id, x, 1)).await),
                Answer::Unavailable,
                "{journal}, event {n}"
            );
            assert_eq!(held.calls(), calls(1, 0, 1), "{journal}, event {n}: no lookup, no retry");
            let events = assert_invariants(repository, std::slice::from_ref(&id)).await.remove(0);
            assert_eq!(
                events.last().unwrap().command_id,
                x,
                "{journal}, event {n}: the write is in the database"
            );
            if planned {
                assert_eq!(task_sequences(pool, &id).await, [n], "{journal}, event {n}: and its task");
            }
            assert_eq!(
                answer(others.execute(&id, x, 1).await),
                duplicate(n),
                "{journal}, event {n}: the repeat on another node"
            );
        }
    }
    let db = Database::new().await;
    lost_acknowledgements(&db.pool, &PostgresEventRepository::new(db.pool.clone()), "plain", false).await;
    lost_acknowledgements(
        &db.pool,
        &PostgresEventRepositoryWithOutbox::new(db.pool.clone()),
        "outbox",
        true,
    )
    .await;
    db.close().await;
}
