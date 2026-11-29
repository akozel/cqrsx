//! What the HTTP API (axum) of every module shares: path ids, the error shape and the dependencies of the modules.
pub mod error;

use crate::shared::{
    domain::{ConcertId, FanId},
    presentation::http::error::ApiError,
};
use axum::http::HeaderMap;
use cqrsx_core::domain::command::CommandId;
use cqrsx_framework::Cqrsx;
use std::sync::Arc;

/// The header a caller names its command by: a UUID, the same for every attempt at the same command.
pub const IDEMPOTENCY_KEY: &str = "Idempotency-Key";

/// Path segment → validated id, or `400 invalid_request`.
pub fn parse_concert_id(raw: &str) -> Result<ConcertId, ApiError> {
    ConcertId::parse(raw).map_err(|e| ApiError::invalid(e.to_string()))
}

pub fn parse_fan_id(raw: &str) -> Result<FanId, ApiError> {
    FanId::parse(raw).map_err(|e| ApiError::invalid(e.to_string()))
}

/// The id of the command in the header `Idempotency-Key`: `None` without the header, `400 invalid_request` for a value
/// that is not a UUID.
pub fn parse_command_id(headers: &HeaderMap) -> Result<Option<CommandId>, ApiError> {
    let Some(value) = headers.get(IDEMPOTENCY_KEY) else {
        return Ok(None);
    };
    let invalid = |reason: &str| ApiError::invalid(format!("invalid {IDEMPOTENCY_KEY}: {reason}"));
    let text = value.to_str().map_err(|_| invalid("not text"))?;
    text.parse::<CommandId>()
        .map(Some)
        .map_err(|e| invalid(&format!("{text:?} is not a UUID ({e})")))
}

/// The dependency of type `T` a module provided, or `503 unavailable` when the framework has none.
pub fn dependency<T: ?Sized + 'static>(cqrsx: &Cqrsx) -> Result<Arc<T>, ApiError> {
    cqrsx
        .dependency::<T>()
        .map_err(|missing| ApiError::unavailable(missing.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(value: Option<&[u8]>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(value) = value {
            headers.insert(IDEMPOTENCY_KEY, HeaderValue::from_bytes(value).unwrap());
        }
        headers
    }

    #[test]
    fn a_request_without_the_header_has_no_command_id() {
        assert_eq!(parse_command_id(&headers(None)).unwrap(), None);
    }

    #[test]
    fn the_header_names_the_command_id() {
        let id = CommandId::generate();
        assert_eq!(parse_command_id(&headers(Some(id.to_string().as_bytes()))).unwrap(), Some(id));
    }

    #[test]
    fn a_header_that_is_not_a_uuid_or_not_text_or_empty_is_a_bad_request() {
        for value in [&b"not-a-uuid"[..], b"", b"\xff\xfe"] {
            let error = parse_command_id(&headers(Some(value))).unwrap_err();
            assert_eq!(
                (error.status, error.code.as_str()),
                (axum::http::StatusCode::BAD_REQUEST, "invalid_request")
            );
            assert!(error.message.starts_with("invalid Idempotency-Key"), "{}", error.message);
        }
    }
}
