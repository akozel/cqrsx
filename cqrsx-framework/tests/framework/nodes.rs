//! Two nodes of the modules over one PostgreSQL 18.6, the views in it: the queue they share and the owner of the checkpoint.
use crate::{
    database::Database,
    modules::*,
    postgres::{HALLS_TABLE, SHOP, url, variables},
};
use cqrsx::projection::checkpoint::CheckpointStatus;
use cqrsx_framework::{Cqrsx, postgres::Postgres};
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, time::Instant};
use uuid::Uuid;

/// A node of the modules over the database `url`, the views in PostgreSQL, a lease of one second.
async fn node(url: String, name: &'static str, outbox: &Arc<Outbox>) -> Cqrsx {
    let mail: Arc<Mailer> = outbox.clone();
    let base = variables(url, "unused".to_owned());
    Cqrsx::from_lookup("SHOP", move |asked| match asked {
        "SHOP_NODE_NAME" => Some(name.to_owned()),
        "SHOP_PROJECTION_LEASE_MS" => Some("1000".to_owned()),
        other => base(other),
    })
    .defaults(SHOP)
    .event_store(Postgres)
    .projections(Postgres)
    .module(box_office)
    .module(wallets)
    .provide(mail)
    .build()
    .await
    .unwrap()
}

async fn book(cqrsx: &Cqrsx, show: &str, seat: &str, fan: &str) {
    let booking_id = Uuid::now_v7();
    let book = BookSeat {
        seat: seat.into(),
        fan: fan.into(),
        booking_id,
    };
    cqrsx
        .source("ui")
        .execute_with_id::<Show>(booking_id, &show.into(), book)
        .await
        .unwrap();
}

/// The only row of the halls' checkpoint, as this node sees it.
async fn halls_row(cqrsx: &Cqrsx) -> CheckpointStatus {
    let mut rows = cqrsx.views().status().await.unwrap();
    assert_eq!(rows.len(), 1, "one checkpoint, the halls'");
    rows.remove(0)
}

/// Waits until the checkpoint of the halls is owned by `owner`, as `cqrsx` sees it.
async fn wait_for_owner(cqrsx: &Cqrsx, owner: &str, within: Duration) {
    let deadline = Instant::now() + within;
    while halls_row(cqrsx).await.owner.as_deref() != Some(owner) {
        assert!(Instant::now() < deadline, "no {owner} as the owner within {within:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

enum FromA {
    Built,
    Booked,
    TasksRun(usize),
    Holding,
}

/// Two nodes of one application over one database share the queue (a task claimed once, by whoever asks), and exactly
/// one of them owns the checkpoint of a view, as both see; when the owner dies without giving its lease back, the
/// other one takes the checkpoint over after the lease and the views go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_nodes_share_the_queue_and_one_owner_holds_the_checkpoint() {
    let database = Database::new().await;
    sqlx::raw_sql(HALLS_TABLE).execute(&database.pool).await.unwrap();
    let outbox = Arc::new(Outbox::default());
    let url = url(&database);

    // Node a lives in a runtime of its own, on a thread of its own: the death of that runtime is the death of the node.
    let (from_a_tx, mut from_a) = mpsc::unbounded_channel();
    let (to_a, mut to_a_rx) = mpsc::unbounded_channel::<()>();
    let a_thread = std::thread::spawn({
        let (url, outbox) = (url.clone(), outbox.clone());
        move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let node_a = node(url, "node-a", &outbox).await;
                let description = node_a.settings().description();
                assert_eq!(description["SHOP_NODE_NAME"], "node-a");
                from_a_tx.send(FromA::Built).unwrap();
                to_a_rx.recv().await.unwrap();
                book(&node_a, "s-1", "A1", "fox").await;
                from_a_tx.send(FromA::Booked).unwrap();
                to_a_rx.recv().await.unwrap();
                from_a_tx.send(FromA::TasksRun(node_a.run_tasks().await.unwrap())).unwrap();
                // The processors start here and hold the checkpoint; the task runtime of `run` is not needed.
                node_a.catch_up().await.unwrap();
                from_a_tx.send(FromA::Holding).unwrap();
                to_a_rx.recv().await.unwrap();
                // A dropped framework cancels its token and gives the lease back: that is a stop, not a death.
                std::mem::forget(node_a);
            });
            // The processors' tasks are dropped where they stand: no code of the node runs, the lease stays.
            runtime.shutdown_background();
        }
    });

    let node_b = node(url, "node-b", &outbox).await;
    // Node a is built: its pools are open, and neither node has run a command yet.
    assert!(matches!(from_a.recv().await, Some(FromA::Built)));
    let opened: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'shop-test'")
        .fetch_one(&database.pool)
        .await
        .unwrap();
    assert_eq!(opened, 6, "three pools of each node, one connection each");
    to_a.send(()).unwrap();
    assert!(matches!(from_a.recv().await, Some(FromA::Booked)));
    assert_eq!(
        node_b.settings().description()["SHOP_NODE_NAME"],
        "node-b",
        "the node's own name"
    );

    assert_eq!(
        node_b.run_tasks().await.unwrap(),
        2,
        "b takes the step and the e-mail of a's command"
    );
    to_a.send(()).unwrap();
    assert!(
        matches!(from_a.recv().await, Some(FromA::TasksRun(0))),
        "the queue is shared: nothing is left for a"
    );
    assert_eq!(*outbox.0.lock().unwrap(), ["fox:A1"]);

    // Node a started its processors first and holds the checkpoint; b's processors start after.
    assert!(matches!(from_a.recv().await, Some(FromA::Holding)));
    node_b.catch_up().await.unwrap();
    let row = halls_row(&node_b).await;
    assert_eq!(row.owner.as_deref(), Some("node-a"), "one owner, the first to take it");
    assert_eq!(halls_row(&node_b).await.position, row.position);
    assert_eq!(node_b.views().lag("halls").await.unwrap(), 0);

    // The owner dies; its lease runs out by itself and b's processor takes the checkpoint over.
    to_a.send(()).unwrap();
    a_thread.join().unwrap();
    wait_for_owner(&node_b, "node-b", Duration::from_secs(5)).await;

    book(&node_b, "s-2", "B1", "owl").await;
    assert_eq!(node_b.run_tasks().await.unwrap(), 2);
    node_b.catch_up().await.unwrap();
    assert_eq!(node_b.views().lag("halls").await.unwrap(), 0, "the views go on through b");
    let hall = node_b.view::<Hall>().get(&"s-2").await.unwrap().unwrap();
    assert_eq!(hall.view.seats.get("B1").map(String::as_str), Some("owl"));
    assert_eq!(halls_row(&node_b).await.owner.as_deref(), Some("node-b"));
    drop(node_b);
    database.close().await;
}
