//! `GET /api/fans/{fan_id}/wallet`: the wallet document of a fan.
use crate::{
    fan::application::views::fan_wallet::FanWalletView,
    shared::presentation::http::{error::ApiError, parse_fan_id},
};
use axum::{
    Json,
    extract::{Path, State},
};
use cqrsx_core::view::repository::StoredView;
use cqrsx_framework::Cqrsx;
use serde::Serialize;
use std::sync::Arc;

/// `{ fan_id, last_sequence, view }`: the wallet and the number of the last event of the ledger it
/// holds.
#[derive(Debug, Serialize)]
pub struct FanWalletResponse {
    fan_id: String,
    last_sequence: usize,
    view: FanWalletView,
}

impl From<StoredView<FanWalletView>> for FanWalletResponse {
    fn from(stored: StoredView<FanWalletView>) -> Self {
        Self {
            fan_id: stored.id,
            last_sequence: stored.last_sequence,
            view: stored.view,
        }
    }
}

pub async fn handle(
    State(cqrsx): State<Arc<Cqrsx>>,
    Path(fan_id): Path<String>,
) -> Result<Json<FanWalletResponse>, ApiError> {
    let fan_id = parse_fan_id(&fan_id)?;
    let found = cqrsx.view::<FanWalletView>().get(&fan_id).await;
    match found.map_err(|error| ApiError::unavailable(error.to_string()))? {
        Some(wallet) => Ok(Json(wallet.into())),
        None => Err(ApiError::not_found("this fan has no tickets yet")),
    }
}
