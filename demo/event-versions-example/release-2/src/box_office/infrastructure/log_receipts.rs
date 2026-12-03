//! The receipt service of the example: a receipt is a line in the log. A real application calls its
//! mail or print provider here.
use crate::box_office::application::receipts::{Receipt, ReceiptService};
use async_trait::async_trait;

/// Logs every receipt.
#[derive(Debug, Default)]
pub struct LogReceipts;

#[async_trait]
impl ReceiptService for LogReceipts {
    async fn send(&self, receipt: Receipt) {
        tracing::info!(?receipt, "receipt");
    }
}
