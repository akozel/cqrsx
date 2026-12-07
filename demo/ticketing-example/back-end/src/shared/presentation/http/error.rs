//! Error responses share one shape: `{ outcome, command_id?, error: { code, params, message } }`.
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use cqrsx_core::domain::command::CommandId;
use serde_json::{Value, json};

/// An answer that is not a success: its status, what became of the request (`outcome`) and why
/// (`code`, `params`, `message`).
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    outcome: &'static str,
    code: &'static str,
    message: String,
    params: Value,
    command_id: Option<CommandId>,
}

impl ApiError {
    pub fn new(
        status: StatusCode,
        outcome: &'static str,
        code: &'static str,
        message: impl Into<String>,
    ) -> Self {
        Self {
            status,
            outcome,
            code,
            message: message.into(),
            params: json!({}),
            command_id: None,
        }
    }

    /// `400`: the request itself is wrong, whatever the state.
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid",
            "invalid_request",
            message,
        )
    }

    /// `404`: no such document.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", "not_found", message)
    }

    /// `503`: not now; the same request may succeed later.
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "unavailable",
            message,
        )
    }

    /// The values the texts of the error interpolate, e.g. the parameters of a rejection.
    #[must_use]
    pub fn with_params(mut self, params: Value) -> Self {
        self.params = params;
        self
    }

    /// The command the error answers, so that the caller can repeat it under the same id.
    #[must_use]
    pub fn of_command(mut self, command_id: CommandId) -> Self {
        self.command_id = Some(command_id);
        self
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let error = json!({ "code": self.code, "params": self.params, "message": self.message });
        let body = match self.command_id {
            Some(command_id) => {
                json!({ "outcome": self.outcome, "command_id": command_id, "error": error })
            }
            None => json!({ "outcome": self.outcome, "error": error }),
        };
        (self.status, Json(body)).into_response()
    }
}
