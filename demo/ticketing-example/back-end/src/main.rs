//! The box office as a process, in two modes.
//!
//! Without arguments it serves: the framework reads its settings from the `TICKETING_*` variables
//! (and the library's `OUTBOX_*`), keeps the journal in PostgreSQL and the views in MongoDB, and
//! serves the HTTP API of the modules next to the task runtime and the projection processors until
//! a signal. The exit code tells the supervisor whether a new start can help: 0 after the signal,
//! 78 for the configuration, 70 for a defect, 75 for a failure of the moment.
//!
//! With `check-journal` it reads the whole journal of every aggregate type of this build, event by event
//! (a start only compares the stored formats and refuses a journal that holds one it does not list), writes
//! nothing to the journal and prints what it found (`journal_report`). The exit code: 0 when the build reads
//! every event, 70 when it does not, 78 or 75 when the check could not run; 2 for any other arguments.
use cqrsx_core::journal::check::JournalCheck;
use cqrsx_framework::{Cqrsx, mongodb::MongoDb, postgres::Postgres, process::FailureCause};
use std::process::ExitCode;
use ticketing_example::{
    DEFAULTS, concert, fan,
    journal_report::{all_readable, journal_report},
};

#[tokio::main]
async fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        [] => serve().await,
        ["check-journal"] => check_journal().await,
        _ => {
            eprintln!("usage: {} [check-journal]", env!("CARGO_PKG_NAME"));
            ExitCode::from(2)
        }
    }
}

async fn serve() -> ExitCode {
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

async fn check_journal() -> ExitCode {
    match check_journals().await {
        Ok(checks) => {
            print!("{}", journal_report(&checks));
            if all_readable(&checks) {
                ExitCode::SUCCESS
            } else {
                FailureCause::Defect.exit_code()
            }
        }
        Err((cause, message)) => {
            eprintln!("{}: {message}", env!("CARGO_PKG_NAME"));
            cause.exit_code()
        }
    }
}

/// The framework of this build over the journal of the environment, and the check of every
/// aggregate type it names. A failure comes with its cause and its text.
async fn check_journals() -> Result<Vec<JournalCheck>, (FailureCause, String)> {
    let cqrsx = Cqrsx::from_env("TICKETING")
        .defaults(DEFAULTS)
        .event_store(Postgres)
        .projections(MongoDb)
        .module(concert::module)
        .module(fan::module)
        .build()
        .await
        .map_err(|error| (error.cause(), error.to_string()))?;
    cqrsx
        .check_journals()
        .await
        .map_err(|error| (FailureCause::Runtime, error.to_string()))
}
