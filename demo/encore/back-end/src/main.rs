//! Encore back-end: the box office on the cqrsx framework. The framework reads its settings from the `ENCORE_*` variables
//! (and the library's `OUTBOX_*`), keeps the journal in PostgreSQL and the read models in MongoDB, and serves the HTTP
//! API of the modules next to the task runtime and the projection processors until a signal.
use cqrsx_framework::{Cqrsx, mongodb::MongoDb, postgres::Postgres};
use encore_backend::{DEMO_DEFAULTS, concert, fan, operations};
use std::process::ExitCode;

/// The exit code tells the supervisor whether a new start can help: 0 after the signal, 78 for the configuration, 70 for
/// a defect, 75 for a failure of the moment.
#[tokio::main]
async fn main() -> ExitCode {
    dotenvy::dotenv().ok();
    let served = Cqrsx::from_env("ENCORE")
        .defaults(DEMO_DEFAULTS)
        .event_store(Postgres)
        .projections(MongoDb)
        .module(concert::module)
        .module(fan::module)
        .module(operations::module)
        .serve(cqrsx_framework::axum::server)
        .await;
    let Err(error) = served else {
        return ExitCode::SUCCESS;
    };
    tracing::error!(cause = %error.cause(), "{error}");
    eprintln!("encore-backend: {error}");
    error.exit_code()
}
