//! `GET /api/concerts/{concert_id}`: the hall document of a concert.
use crate::{
    concert::application::views::concert_hall::ConcertHallView,
    shared::presentation::http::{error::ApiError, parse_concert_id},
};
use axum::{
    Json,
    extract::{Path, State},
};
use cqrsx_core::view::repository::StoredView;
use cqrsx_framework::Cqrsx;
use serde::Serialize;
use std::sync::Arc;

/// `{ concert_id, last_sequence, view }`: the hall and the number of the last event of the concert
/// it holds.
#[derive(Debug, Serialize)]
pub struct ConcertHallResponse {
    concert_id: String,
    last_sequence: usize,
    view: ConcertHallView,
}

impl From<StoredView<ConcertHallView>> for ConcertHallResponse {
    fn from(stored: StoredView<ConcertHallView>) -> Self {
        Self {
            concert_id: stored.id,
            last_sequence: stored.last_sequence,
            view: stored.view,
        }
    }
}

pub async fn handle(
    State(cqrsx): State<Arc<Cqrsx>>,
    Path(concert_id): Path<String>,
) -> Result<Json<ConcertHallResponse>, ApiError> {
    let concert_id = parse_concert_id(&concert_id)?;
    let found = cqrsx.view::<ConcertHallView>().get(&concert_id).await;
    match found.map_err(|error| ApiError::unavailable(error.to_string()))? {
        Some(hall) => Ok(Json(hall.into())),
        None => Err(ApiError::not_found(
            "no hall for this concert: it was not announced",
        )),
    }
}
