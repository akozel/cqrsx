//! `GET /api/concerts`: every announced concert, as the halls know them.
use crate::{
    concert::application::views::concert_hall::ConcertHallView,
    shared::presentation::http::error::ApiError,
};
use axum::{Json, extract::State};
use chrono::NaiveDate;
use cqrsx_core::view::repository::StoredView;
use cqrsx_framework::Cqrsx;
use serde::Serialize;
use std::sync::Arc;

/// One entry per hall, ordered by the id of the concert: `{ concert_id, artist, date, capacity,
/// sold }`. The seats of a concert are in its hall document (`GET /api/concerts/{concert_id}`).
#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct ConcertHallListResponse(Vec<Entry>);

#[derive(Debug, Serialize)]
struct Entry {
    concert_id: String,
    artist: String,
    date: Option<NaiveDate>,
    capacity: u32,
    sold: u32,
}

impl From<Vec<StoredView<ConcertHallView>>> for ConcertHallListResponse {
    fn from(halls: Vec<StoredView<ConcertHallView>>) -> Self {
        let entry = |hall: StoredView<ConcertHallView>| Entry {
            concert_id: hall.id,
            artist: hall.view.artist,
            date: hall.view.date,
            capacity: hall.view.capacity,
            sold: hall.view.sold,
        };
        Self(halls.into_iter().map(entry).collect())
    }
}

pub async fn handle(
    State(cqrsx): State<Arc<Cqrsx>>,
) -> Result<Json<ConcertHallListResponse>, ApiError> {
    let halls = cqrsx.view::<ConcertHallView>().list().await;
    let halls = halls.map_err(|error| ApiError::unavailable(error.to_string()))?;
    Ok(Json(halls.into()))
}
