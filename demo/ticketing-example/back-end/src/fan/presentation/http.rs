//! `/api/fans`: a fan's wallet. The ledger takes no command over HTTP: only task handlers command
//! it.
use axum::{Router, routing::get};
use cqrsx_framework::Cqrsx;
use std::sync::Arc;

/// Read a view: `cqrsx.view::<V>()`.
pub mod queries {
    pub mod wallet;
}

pub fn routes() -> Router<Arc<Cqrsx>> {
    Router::new().route("/api/fans/{fan_id}/wallet", get(queries::wallet::handle))
}
