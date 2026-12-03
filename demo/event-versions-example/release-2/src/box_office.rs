//! The box office: the `Concert` aggregate and its layers. The root registers what the box office
//! plugs into the framework, one line each: the aggregate, the receipt service its task sends
//! through, the task with its policy and the concert halls.
pub mod application;
pub mod domain;
pub mod infrastructure;

use self::{
    application::{
        policies::Policies,
        receipts::Receipts,
        send_receipt::{send_receipt, send_receipt_v1},
        views::concert_hall::ConcertHallView,
    },
    domain::Concert,
    infrastructure::log_receipts::LogReceipts,
};
use cqrsx_framework::{
    module::Module,
    setup::{Setup, SetupError},
};
use std::sync::Arc;

pub fn module(_: &Setup) -> Result<Module, SetupError> {
    let policies = Policies::default();
    let receipts: Arc<Receipts> = Arc::new(LogReceipts);
    Ok(Module::new("box_office")
        .aggregate::<Concert>(())
        .provide(receipts)
        .task(send_receipt, policies.receipt)
        .task(send_receipt_v1, policies.receipt)
        .view::<ConcertHallView, Concert>())
}
