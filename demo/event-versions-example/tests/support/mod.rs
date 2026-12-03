//! The tools of the scenario tests: a PostgreSQL container with the schemas of the box office, one node of
//! each release over it, the commands of each release, and the reads of the rows the scenarios check.
#![allow(dead_code, clippy::unwrap_used)]
use async_trait::async_trait;
use cqrsx_framework::{
    Cqrsx,
    postgres::{
        EVENT_STORE_SCHEMA, PROJECTION_CHECKPOINTS_SCHEMA, Postgres, TRANSACTIONAL_OUTBOX_SCHEMA,
    },
};
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::Instant;

const VIEW_TABLE: &str = include_str!("../../sql/001-concert-halls.sql");

/// A port nobody in this process has handed out, so that tests starting their containers at the
/// same time never map the same one. The mapped port is fixed because the container engine behind
/// the socket may be a proxy that cannot report a random one.
fn lease_port() -> u16 {
    static TAKEN: Mutex<Vec<u16>> = Mutex::new(Vec::new());
    let mut taken = TAKEN.lock().unwrap();
    for port in (20_000..30_000)
        .step_by(37)
        .map(|p| p + (std::process::id() % 37) as u16)
    {
        if !taken.contains(&port)
            && std::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, port)).is_ok()
        {
            taken.push(port);
            return port;
        }
    }
    panic!("no free port")
}

/// A PostgreSQL container with the schemas of the framework and the table of the view.
pub struct Database {
    pub pool: PgPool,
    pub url: String,
    _container: ContainerAsync<GenericImage>,
}

impl Database {
    pub async fn new() -> Self {
        let container = GenericImage::new("docker.io/library/postgres", "18.6-alpine")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::Nothing)
            .with_mapped_port(lease_port(), 5432.tcp())
            .with_env_var("POSTGRES_DB", "box_office")
            .with_env_var("POSTGRES_USER", "box_office")
            .with_env_var("POSTGRES_PASSWORD", "box_office")
            .start()
            .await
            .unwrap();
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(5432.tcp()).await.unwrap();
        let url =
            format!("postgresql://box_office:box_office@{host}:{port}/box_office?sslmode=disable");
        let pool = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if let Ok(pool) = PgPoolOptions::new().max_connections(4).connect(&url).await
                    && sqlx::query("SELECT 1").execute(&pool).await.is_ok()
                {
                    break pool;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("PostgreSQL is not ready within 60 seconds"));
        for schema in [
            EVENT_STORE_SCHEMA,
            TRANSACTIONAL_OUTBOX_SCHEMA,
            PROJECTION_CHECKPOINTS_SCHEMA,
            VIEW_TABLE,
        ] {
            sqlx::raw_sql(schema).execute(&pool).await.unwrap();
        }
        Self {
            pool,
            url,
            _container: container,
        }
    }

    /// The row of the snapshot of a concert with the highest event: its format (the label of the
    /// code that wrote it), revision and last event.
    pub async fn snapshot(&self, concert: &str) -> Option<(String, i64, i64)> {
        sqlx::query_as(
            "SELECT format, revision, last_sequence FROM snapshots \
             WHERE aggregate_type = 'Concert' AND aggregate_id = $1 \
             ORDER BY last_sequence DESC LIMIT 1",
        )
        .bind(concert)
        .fetch_optional(&self.pool)
        .await
        .unwrap()
    }

    /// The tasks of the queue as (version, status), in the order they were planned.
    pub async fn tasks(&self) -> Vec<(i32, String)> {
        sqlx::query_as(
            "SELECT task_version, status FROM transactional_outbox \
             ORDER BY created_at, aggregate_id, aggregate_sequence",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }
}

/// Waits until `ready` holds, at most 30 seconds.
pub async fn until(what: &str, ready: impl AsyncFn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready().await {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Asks for a rebuild of the view `concert_halls`, as the release does once the new code runs, and
/// waits until it ends. The request waits in the row of the checkpoint; the processors, which the
/// first `catch_up` starts, take it and replace every document, whatever shape the old release left.
pub async fn rebuild_concert_halls(cqrsx: &Cqrsx) {
    let views = cqrsx.views();
    views
        .request_rebuild("concert_halls", Duration::ZERO)
        .await
        .unwrap();
    cqrsx.catch_up().await.unwrap();
    until("the rebuild does not end", async || {
        let status = views.status().await.unwrap().remove(0);
        status.failures == 0
            && status.last_error.is_none()
            && !status.rebuild_requested
            && status.rebuild_cursor.is_none()
    })
    .await;
}

/// What each release gives the tests: the receipts its double keeps, a node over the database and
/// the commands its application accepts. `$amount` reads the sum of a receipt in the unit of the
/// release.
macro_rules! release {
    ($module:ident, $krate:ident, $node_name:literal, $amount:expr) => {
        pub mod $module {
            use super::*;
            use cqrsx_core::domain::command::CommandId;
            use cqrsx_framework::command::CommandResult;
            use $krate::{
                DEFAULTS,
                box_office::{
                    self,
                    application::receipts::{Receipt, ReceiptService, Receipts},
                    domain::{
                        Concert, ConcertCommand,
                        commands::{AnnounceConcert, BookSeat, CancelBooking},
                    },
                },
            };

            /// The receipts a node of this release sent: concert, seat and sum.
            #[derive(Default)]
            pub struct Sent(Mutex<Vec<(String, String, u64)>>);

            impl Sent {
                pub fn all(&self) -> Vec<(String, String, u64)> {
                    self.0.lock().unwrap().clone()
                }
            }

            #[async_trait]
            impl ReceiptService for Sent {
                async fn send(&self, receipt: Receipt) {
                    let amount: fn(&Receipt) -> u64 = $amount;
                    let sum = amount(&receipt);
                    self.0
                        .lock()
                        .unwrap()
                        .push((receipt.concert, receipt.seat, sum));
                }
            }

            /// A node of this release over the database: the framework with its receipt double.
            pub struct Node {
                pub cqrsx: Cqrsx,
                pub sent: Arc<Sent>,
            }

            /// A node with a snapshot every second event.
            pub async fn node(database: &Database) -> Node {
                node_snapshotting(database, 2).await
            }

            /// A node with a snapshot every `every` events.
            pub async fn node_snapshotting(database: &Database, every: usize) -> Node {
                let url = database.url.clone();
                let sent = Arc::new(Sent::default());
                let receipts: Arc<Receipts> = sent.clone();
                let cqrsx = Cqrsx::from_lookup("BOX_OFFICE", move |name| match name {
                    "BOX_OFFICE_DATABASE_URL" => Some(url.clone()),
                    "BOX_OFFICE_NODE_NAME" => Some($node_name.to_owned()),
                    "BOX_OFFICE_SNAPSHOT_EVERY" => Some(every.to_string()),
                    "BOX_OFFICE_PROJECTION_LEASE_MS" => Some("1000".to_owned()),
                    _ => None,
                })
                .defaults(DEFAULTS)
                .event_store(Postgres)
                .projections(Postgres)
                .module(box_office::module)
                .provide(receipts)
                .build()
                .await
                .unwrap();
                Node { cqrsx, sent }
            }

            pub async fn announce(
                cqrsx: &Cqrsx,
                concert: &str,
                title: &str,
            ) -> CommandResult<Concert> {
                let command = ConcertCommand::AnnounceConcert(AnnounceConcert {
                    title: title.to_owned(),
                });
                cqrsx
                    .execute::<Concert>(&concert.to_owned(), CommandId::generate(), command)
                    .await
            }

            pub async fn book(
                cqrsx: &Cqrsx,
                concert: &str,
                seat: &str,
                fan: &str,
            ) -> CommandResult<Concert> {
                let command = ConcertCommand::BookSeat(BookSeat {
                    seat: seat.to_owned(),
                    fan: fan.to_owned(),
                });
                cqrsx
                    .execute::<Concert>(&concert.to_owned(), CommandId::generate(), command)
                    .await
            }

            pub async fn cancel(
                cqrsx: &Cqrsx,
                concert: &str,
                seat: &str,
            ) -> CommandResult<Concert> {
                let command = ConcertCommand::CancelBooking(CancelBooking {
                    seat: seat.to_owned(),
                });
                cqrsx
                    .execute::<Concert>(&concert.to_owned(), CommandId::generate(), command)
                    .await
            }
        }
    };
}

release!(release_one, release_1, "release-1", |receipt| u64::from(
    receipt.price
));
release!(release_two, release_2, "release-2", |receipt| receipt
    .price_cents);
