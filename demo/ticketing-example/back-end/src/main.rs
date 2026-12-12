//! The box office as a process: it serves.
//!
//! The framework reads its settings from the `TICKETING_*` variables (and the library's `OUTBOX_*`), keeps the journal in
//! PostgreSQL and the views in MongoDB, and serves the HTTP API of the modules next to the task runtime and the
//! projection processors until a signal. The exit code tells the supervisor whether a new start can help: 0 after the
//! signal, 78 for the configuration, 70 for a defect, 75 for a failure of the moment.
use cqrsx_framework::{Cqrsx, mongodb::MongoDb, postgres::Postgres};
use std::process::ExitCode;
use ticketing_example::{DEFAULTS, concert, fan};

#[tokio::main]
async fn main() -> ExitCode {
    let served = Cqrsx::from_env("TICKETING")
        .defaults(DEFAULTS)
        .event_store(Postgres)
        .projections(MongoDb)
        .module(concert::module)
        .module(fan::module)
        .serve(cqrsx_framework::axum::server)
        .await;
    let Err(error) = served else {
        return ExitCode::SUCCESS;
    };
    eprintln!("{}: {error}", env!("CARGO_PKG_NAME"));
    error.exit_code()
}
