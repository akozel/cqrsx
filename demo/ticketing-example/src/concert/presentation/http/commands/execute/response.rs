//! The answer to `POST /api/concerts/{concert_id}/commands`: what became of the command, and the
//! status it picks.
use crate::{concert::domain::Concert, shared::presentation::http::error::ApiError};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use cqrsx_core::{
    command::CommandError,
    domain::{command::CommandId, rejection::Rejection},
};
use cqrsx_framework::command::CommandResult;
use serde::Serialize;

/// The five answers of a command: `201` accepted, `200` applied before, `422` rejected by a rule,
/// `409` conflict, `503` did not run. Every answer names the command.
#[derive(Debug)]
pub struct ConcertCommandResponse {
    command_id: CommandId,
    answer: CommandResult<Concert>,
}

/// The body of `201` and `200`: `{ outcome, command_id, sequence }`, the number of the command's
/// event in the history of its concert.
#[derive(Debug, Serialize)]
struct Applied {
    outcome: &'static str,
    command_id: CommandId,
    sequence: Option<usize>,
}

impl ConcertCommandResponse {
    pub fn new(command_id: CommandId, answer: CommandResult<Concert>) -> Self {
        Self { command_id, answer }
    }
}

impl IntoResponse for ConcertCommandResponse {
    fn into_response(self) -> Response {
        let Self { command_id, answer } = self;
        let applied = |outcome, sequence| Applied {
            outcome,
            command_id,
            sequence,
        };
        match answer {
            // The event and its tasks are in the journal; the views follow.
            Ok(report) => {
                let sequence = report.events.first().map(|event| event.sequence);
                (StatusCode::CREATED, Json(applied("accepted", sequence))).into_response()
            }
            // Applied before under this id: nothing was written, and for the caller the command is
            // done.
            Err(CommandError::Duplicate { sequence }) => {
                (StatusCode::OK, Json(applied("duplicate", Some(sequence)))).into_response()
            }
            // A rule refused it: nothing was written, and the same command will be refused again.
            Err(CommandError::Rejected(rejection)) => {
                let status = StatusCode::UNPROCESSABLE_ENTITY;
                ApiError::new(status, "rejected", rejection.code(), rejection.to_string())
                    .with_params(rejection.parameters())
                    .of_command(command_id)
                    .into_response()
            }
            // Another writer won every attempt: nothing was written; repeat later.
            Err(CommandError::Conflict) => {
                let message = "the concert changed concurrently: repeat the command";
                ApiError::new(StatusCode::CONFLICT, "conflict", "conflict", message)
                    .of_command(command_id)
                    .into_response()
            }
            // Not run, or its outcome is unknown: repeat under the same id, and it is applied once.
            Err(CommandError::Unavailable) => ApiError::unavailable(
                "the command did not run: repeat it under the same Idempotency-Key",
            )
            .of_command(command_id)
            .into_response(),
        }
    }
}
