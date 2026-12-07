//! The projection processor over in-memory stores: the fault model of epic 03, ticket 03.
#[path = "projection/handover.rs"]
mod handover;
#[path = "projection/heal.rs"]
mod heal;
#[path = "projection/lease.rs"]
mod lease;
#[path = "projection/live.rs"]
mod live;
#[path = "projection/model.rs"]
mod model;
#[path = "projection/rebuild.rs"]
mod rebuild;
#[path = "projection/runtime.rs"]
mod runtime;
#[path = "projection/support.rs"]
pub(crate) mod support;
