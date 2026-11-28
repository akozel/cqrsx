//! `POST /api/concerts/{concert_id}/commands` — the only write endpoint. The UI never validates
//! business rules: every click becomes a command and the aggregate is the judge.
mod request;
mod response;

use crate::{
    concert::domain::Concert,
    shared::presentation::http::{error::ApiError, parse_concert_id},
};
use axum::{
    Json,
    extract::{Path, State, rejection::JsonRejection},
};
use cqrsx::domain::command::CommandId;
use cqrsx_framework::Cqrsx;
use request::ConcertCommandRequest;
use response::ConcertCommandResponse;
use serde_json::Value;
use std::sync::Arc;

/// The command goes to the framework with an id chosen here, so that every answer names it; the same id is the id of a
/// booking and a cancellation.
pub async fn handle(
    State(cqrsx): State<Arc<Cqrsx>>,
    Path(concert_id): Path<String>,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<ConcertCommandResponse, ApiError> {
    let concert_id = parse_concert_id(&concert_id)?;
    let request = ConcertCommandRequest::from_body(body)?;
    let command_id = CommandId::generate();
    let command = request.into_command(command_id.into())?;
    let outcome = cqrsx
        .execute::<Concert>(&concert_id, command_id, command)
        .await
        .map(|report| report.tasks.iter().map(|task| task.format().to_string()).collect());
    Ok(ConcertCommandResponse::new(command_id.into(), concert_id, outcome))
}
