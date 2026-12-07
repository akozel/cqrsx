//! `POST /api/concerts/{concert_id}/commands`: the only write endpoint. It checks no rule of the
//! box office: every request becomes a command, and the aggregate is the judge.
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
use std::sync::Arc;
use uuid::Uuid;

/// The command goes to the framework under the id the caller gave in `Idempotency-Key`, or under
/// one made here, and the answer names it. A booking and a cancellation get an id of their own: the
/// id of a fact is data of the command.
pub async fn handle(
    State(cqrsx): State<Arc<Cqrsx>>,
    Path(concert_id): Path<String>,
    headers: HeaderMap,
    body: Result<Json<ConcertCommandRequest>, JsonRejection>,
) -> Result<ConcertCommandResponse, ApiError> {
    let concert_id = parse_concert_id(&concert_id)?;
    let command_id = parse_command_id(&headers)?.unwrap_or_else(CommandId::generate);
    let Json(request) = body.map_err(|rejection| ApiError::invalid(rejection.body_text()))?;
    let command = request.into_command(Uuid::now_v7())?;
    let answer = cqrsx
        .execute::<Concert>(&concert_id, command_id, command)
        .await;
    Ok(ConcertCommandResponse::new(command_id, answer))
}
