//! The task `send_receipt`: sends the fan the receipt of a booked seat.
use super::receipts::{Receipt, Receipts};
use cqrsx_core::{
    task::Task,
    worker::{TaskResult, task_handler},
};
use serde::{Deserialize, Serialize};

/// The receipt of a booking, planned with the fact that made it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Task)]
#[task(name = "send_receipt", version = 1)]
pub struct SendReceiptV1 {
    pub concert: String,
    pub seat: String,
    pub fan: String,
    /// The price paid, in whole euros.
    pub price: u32,
}

/// Sends the receipt.
#[task_handler]
pub async fn send_receipt(task: SendReceiptV1, receipts: &Receipts) -> TaskResult {
    let SendReceiptV1 {
        concert,
        seat,
        fan,
        price,
    } = task;
    receipts
        .send(Receipt {
            concert,
            seat,
            fan,
            price,
        })
        .await;
    TaskResult::done()
}
