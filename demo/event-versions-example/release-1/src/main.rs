//! The check of a journal before a release goes out or back: `<binary> check-journal` reads the
//! whole journal of every aggregate type of this build, writes nothing and prints what it found
//! (`journal_report`). The framework reads its settings from the `BOX_OFFICE_*` variables (and the
//! library's `OUTBOX_*`); the journal lives in PostgreSQL, and `BOX_OFFICE_DATABASE_URL` must be set.
//!
//! The exit code: 0 when the build reads every event, 70 when it does not (the code cannot go
//! out), 78 or 75 when the check could not run, 2 for the wrong arguments.
use cqrsx_core::journal::check::JournalCheck;
use cqrsx_framework::{Cqrsx, postgres::Postgres, process::FailureCause};
use release_1::{
    DEFAULTS, box_office,
    journal_report::{all_readable, journal_report},
};
use std::process::ExitCode;

const DATABASE_URL: &str = "BOX_OFFICE_DATABASE_URL";

#[tokio::main]
async fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    if arguments != ["check-journal"] {
        eprintln!("usage: {} check-journal", env!("CARGO_PKG_NAME"));
        return ExitCode::from(2);
    }
    if std::env::var_os(DATABASE_URL).is_none() {
        eprintln!(
            "{}: set {DATABASE_URL} to the database to check",
            env!("CARGO_PKG_NAME")
        );
        return FailureCause::Configuration.exit_code();
    }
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

/// The framework of this release over the journal of the environment, and the check of every
/// aggregate type it names. A failure comes with its cause and its text.
async fn check_journals() -> Result<Vec<JournalCheck>, (FailureCause, String)> {
    let cqrsx = Cqrsx::from_env("BOX_OFFICE")
        .defaults(DEFAULTS)
        .event_store(Postgres)
        .projections(Postgres)
        .module(box_office::module)
        .build()
        .await
        .map_err(|error| (error.cause(), error.to_string()))?;
    cqrsx
        .check_journals()
        .await
        .map_err(|error| (FailureCause::Runtime, error.to_string()))
}
