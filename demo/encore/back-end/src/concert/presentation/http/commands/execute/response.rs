//! The answer to `POST /api/concerts/{concert_id}/commands`: the outcome of the command and the status it picks.
use crate::{
    concert::domain::Concert,
    shared::{domain::ConcertId, presentation::http::error::ApiError},
};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use cqrsx_core::{
    command::CommandError,
    domain::{command::CommandId, event::Events, rejection::Rejection},
};
use cqrsx_framework::command::CommandResult;
use serde::Serialize;

/// What became of a command. `201` with the first event it committed, `200` for a command that was applied before,
/// `422` with the code and the params of its rejection, `409` after a conflict, `503` when it did not run; every answer
/// names the command and the concert.
#[derive(Debug)]
pub struct ConcertCommandResponse {
    command_id: CommandId,
    concert_id: ConcertId,
    answer: CommandResult<Concert>,
}

/// The body of `201`: `{ outcome: "accepted", command_id, concert_id, event: { sequence, event_type } }`.
#[derive(Debug, Serialize)]
struct Accepted {
    outcome: &'static str,
    command_id: CommandId,
    concert_id: ConcertId,
    #[serde(skip_serializing_if = "Option::is_none")]
    event: Option<Event>,
}

/// The `event` of the body of `201`: the names `state-at` gives an event.
#[derive(Debug, Serialize)]
struct Event {
    sequence: usize,
    event_type: &'static str,
}

/// The body of `200`: `{ outcome: "duplicate", command_id, concert_id }`.
#[derive(Debug, Serialize)]
struct Duplicate {
    outcome: &'static str,
    command_id: CommandId,
    concert_id: ConcertId,
}

/// What every answer says of the command, next to the error of a failed one.
#[derive(Debug, Serialize)]
struct Ids {
    command_id: CommandId,
    concert_id: ConcertId,
}

impl ConcertCommandResponse {
    /// The answer to command `command_id` on `concert_id`, whose result is `answer`.
    pub fn new(command_id: CommandId, concert_id: ConcertId, answer: CommandResult<Concert>) -> Self {
        Self {
            command_id,
            concert_id,
            answer,
        }
    }
}

impl IntoResponse for ConcertCommandResponse {
    fn into_response(self) -> Response {
        let Self {
            command_id,
            concert_id,
            answer,
        } = self;
        let ids = Ids { command_id, concert_id };
        match answer {
            // Committed: the read models follow from the journal (D-17); the feed and the status tell when.
            Ok(report) => (
                StatusCode::CREATED,
                Json(Accepted {
                    outcome: "accepted",
                    command_id: ids.command_id,
                    concert_id: ids.concert_id,
                    event: report.events.first().map(|event| Event {
                        sequence: event.sequence,
                        event_type: event.payload.event_type(),
                    }),
                }),
            )
                .into_response(),
            // Applied before: nothing was written or published, and for the caller the command is done.
            Err(CommandError::Duplicate { .. }) => (
                StatusCode::OK,
                Json(Duplicate {
                    outcome: "duplicate",
                    command_id: ids.command_id,
                    concert_id: ids.concert_id,
                }),
            )
                .into_response(),
            Err(CommandError::Rejected(error)) => {
                ApiError::new(StatusCode::UNPROCESSABLE_ENTITY, "rejected", error.code(), error.to_string())
                    .with_params(error.parameters())
                    .with_extra(&ids)
                    .into_response()
            }
            Err(CommandError::Conflict) => ApiError::new(
                StatusCode::CONFLICT,
                "conflict",
                "conflict",
                "the concert changed concurrently; retries exhausted",
            )
            .with_extra(&ids)
            .into_response(),
            Err(CommandError::Unavailable) => {
                ApiError::unavailable("the command did not run: the event store is unavailable or the concert is busy; retry")
                    .with_extra(&ids)
                    .into_response()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::concert::domain::{ConcertError, ConcertEvent, events::ConcertAnnounced};
    use cqrsx_core::{command::CommitReport, domain::event::EventEnvelope};
    use serde_json::{Value, json};
    use std::collections::HashMap;

    /// The body of a response, as JSON.
    async fn body(response: Response) -> (StatusCode, Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    /// The report of a command that committed `payload` as event `sequence` of the concert `c-1`.
    fn committed(command_id: CommandId, sequence: usize, payload: ConcertEvent) -> CommitReport<Concert> {
        let envelope = EventEnvelope::<Concert> {
            aggregate_id: "c-1".to_owned(),
            sequence,
            command_id,
            correlation_id: command_id,
            recorded_at: chrono::Utc::now(),
            payload,
            metadata: HashMap::new(),
        };
        CommitReport {
            events: vec![envelope],
            tasks: Vec::new(),
        }
    }

    #[tokio::test]
    async fn every_outcome_answers_with_its_status_and_shape() {
        let (command_id, concert_id) = (CommandId::generate(), ConcertId::parse("c-1").unwrap());
        let respond = |answer| ConcertCommandResponse::new(command_id, concert_id.clone(), answer).into_response();
        let seat = crate::shared::domain::venue::SeatId::parse("B4").unwrap();
        let taken = ConcertError::SeatTaken { seat, by: "Fox".into() };
        let announced = ConcertEvent::ConcertAnnounced(ConcertAnnounced {
            artist: "Radiohead".into(),
            city: "Minsk".into(),
            date: chrono::NaiveDate::from_ymd_opt(2026, 11, 21).unwrap(),
            capacity: 10,
        });
        assert_eq!(
            body(respond(Ok(committed(command_id, 3, announced)))).await,
            (
                StatusCode::CREATED,
                json!({ "outcome": "accepted", "command_id": command_id, "concert_id": "c-1",
                        "event": { "sequence": 3, "event_type": "ConcertAnnounced" } })
            )
        );
        assert_eq!(
            body(respond(Ok(CommitReport::default()))).await,
            (
                StatusCode::CREATED,
                json!({ "outcome": "accepted", "command_id": command_id, "concert_id": "c-1" })
            ),
            "a report without an event is accepted without the field"
        );
        assert_eq!(
            body(respond(Err(CommandError::Duplicate { sequence: 3 }))).await,
            (
                StatusCode::OK,
                json!({ "outcome": "duplicate", "command_id": command_id, "concert_id": "c-1" })
            )
        );
        assert_eq!(
            body(respond(Err(CommandError::Rejected(taken)))).await,
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                json!({ "outcome": "rejected",
                        "error": { "code": "seat_taken", "params": { "seat": "B4", "by": "Fox" },
                                   "message": "seat B4 is already taken by Fox" },
                        "command_id": command_id, "concert_id": "c-1" })
            )
        );
        assert_eq!(
            body(respond(Err(CommandError::Conflict))).await,
            (
                StatusCode::CONFLICT,
                json!({ "outcome": "conflict",
                        "error": { "code": "conflict", "params": {},
                                   "message": "the concert changed concurrently; retries exhausted" },
                        "command_id": command_id, "concert_id": "c-1" })
            )
        );
        assert_eq!(
            body(respond(Err(CommandError::Unavailable))).await,
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "outcome": "unavailable",
                        "error": { "code": "unavailable", "params": {},
                                   "message": "the command did not run: the event store is unavailable or the concert is busy; retry" },
                        "command_id": command_id, "concert_id": "c-1" })
            )
        );
    }
}
