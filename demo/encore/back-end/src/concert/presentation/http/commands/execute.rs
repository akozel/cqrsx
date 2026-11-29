//! `POST /api/concerts/{concert_id}/commands` — the only write endpoint. The UI never validates
//! business rules: every click becomes a command and the aggregate is the judge.
mod request;
mod response;

use crate::{
    concert::domain::Concert,
    shared::presentation::http::{error::ApiError, parse_command_id, parse_concert_id},
};
use axum::{
    Json,
    extract::{Path, State, rejection::JsonRejection},
    http::HeaderMap,
};
use cqrsx_core::domain::command::CommandId;
use cqrsx_framework::Cqrsx;
use request::ConcertCommandRequest;
use response::ConcertCommandResponse;
use serde_json::Value;
use std::sync::Arc;
use uuid::Uuid;

/// The command goes to the framework with the id the caller gave in `Idempotency-Key`, or one made here, so that every
/// answer names it. A booking and a cancellation get an id of their own: the id of a fact is data of the command.
pub async fn handle(
    State(cqrsx): State<Arc<Cqrsx>>,
    Path(concert_id): Path<String>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<ConcertCommandResponse, ApiError> {
    let concert_id = parse_concert_id(&concert_id)?;
    let command_id = parse_command_id(&headers)?.unwrap_or_else(CommandId::generate);
    let request = ConcertCommandRequest::from_body(body)?;
    let command = request.into_command(Uuid::now_v7())?;
    let answer = cqrsx.execute::<Concert>(&concert_id, command_id, command).await;
    Ok(ConcertCommandResponse::new(command_id, concert_id, answer))
}
