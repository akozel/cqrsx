//! What the HTTP API (axum) of both modules shares: the ids of a path, the id of a command and the
//! error shape.
pub mod error;

use crate::shared::{
    domain::{ConcertId, FanId},
    presentation::http::error::ApiError,
};
use axum::http::HeaderMap;
use cqrsx_core::domain::command::CommandId;

/// The header a caller names its command by: a UUID, the same for every attempt at the same
/// command.
pub const IDEMPOTENCY_KEY: &str = "Idempotency-Key";

/// A path segment as a concert id, or `400`.
pub fn parse_concert_id(raw: &str) -> Result<ConcertId, ApiError> {
    raw.parse::<ConcertId>()
        .map_err(|error| ApiError::invalid(error.to_string()))
}

/// A path segment as a fan id, or `400`.
pub fn parse_fan_id(raw: &str) -> Result<FanId, ApiError> {
    raw.parse::<FanId>()
        .map_err(|error| ApiError::invalid(error.to_string()))
}

/// The id of the command in the header `Idempotency-Key`: `None` without the header, `400` for a
/// value that is not a UUID.
pub fn parse_command_id(headers: &HeaderMap) -> Result<Option<CommandId>, ApiError> {
    let Some(value) = headers.get(IDEMPOTENCY_KEY) else {
        return Ok(None);
    };
    let invalid = || ApiError::invalid(format!("{IDEMPOTENCY_KEY} is not a UUID"));
    let text = value.to_str().map_err(|_| invalid())?;
    text.parse::<CommandId>().map(Some).map_err(|_| invalid())
}
