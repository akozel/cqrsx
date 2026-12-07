//! `/api/concerts`: the box office, its one write endpoint, its concerts and the hall of each. A
//! handler lies in the directory of the kind of framework entry it uses.
use axum::{
    Router,
    routing::{get, post},
};
use cqrsx_framework::Cqrsx;
use std::sync::Arc;

/// Change the state: `cqrsx.execute`.
pub mod commands {
    pub mod execute;
}
/// Read a view: `cqrsx.view::<V>()`.
pub mod queries {
    pub mod get;
    pub mod list;
}

pub fn routes() -> Router<Arc<Cqrsx>> {
    Router::new()
        .route(
            "/api/concerts/{concert_id}/commands",
            post(commands::execute::handle),
        )
        .route("/api/concerts", get(queries::list::handle))
        .route("/api/concerts/{concert_id}", get(queries::get::handle))
}
