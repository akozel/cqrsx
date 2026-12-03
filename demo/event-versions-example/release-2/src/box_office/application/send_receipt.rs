//! The task `send_receipt`: sends the fan the receipt of a booked seat.
use super::receipts::{Receipt, Receipts};
use cqrsx_core::{
    task::Task,
    worker::{TaskResult, task_handler},
};
use serde::{Deserialize, Serialize};

/// The receipt of a booking, planned with the fact that made it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Task)]
#[task(name = "send_receipt", version = 2)]
pub struct SendReceiptV2 {
    pub concert: String,
    pub seat: String,
    pub fan: String,
    /// The price paid, in cents.
    pub price_cents: u64,
}

/// Sends the receipt.
#[task_handler]
pub async fn send_receipt(task: SendReceiptV2, receipts: &Receipts) -> TaskResult {
    let SendReceiptV2 {
        concert,
        seat,
        fan,
        price_cents,
    } = task;
    receipts
        .send(Receipt {
            concert,
            seat,
            fan,
            price_cents,
        })
        .await;
    TaskResult::done()
}

/// The receipt of a booking, as release 1 planned it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Task)]
#[task(name = "send_receipt", version = 1)]
pub struct SendReceiptV1 {
    pub concert: String,
    pub seat: String,
    pub fan: String,
    /// The price paid, in whole euros.
    pub price: u32,
}

/// Sends the receipt of a task of version 1: the sum in whole euros becomes cents. It stays
/// registered while the queue may hold a task of version 1 (pending, in work, or failed and to be
/// requeued): a task of a version without a handler stays pending and nothing reports it.
#[task_handler]
pub async fn send_receipt_v1(task: SendReceiptV1, receipts: &Receipts) -> TaskResult {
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
            price_cents: u64::from(price) * 100,
        })
        .await;
    TaskResult::done()
}
