use cqrsx_core::domain::rejection::Rejection;
use thiserror::Error;
use uuid::Uuid;

/// Technical rule R9. The workflow step maps `UnknownTicket` to "too early, retry" (see
/// `fan::application::record_cancellation`). The activity log reports it by its code, the variant in snake case, and
/// the booking (`#[derive(Rejection)]`).
#[derive(Debug, Clone, PartialEq, Eq, Error, Rejection)]
pub enum FanError {
    #[error("ticket {booking_id} is unknown (not recorded yet)")]
    UnknownTicket { booking_id: Uuid },
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::domain::rejection::Rejection;
    use serde_json::{Value, json};

    /// The codes are the contract of the activity log and the task-outcome mapping.
    #[test]
    fn rejection_codes_are_stable() {
        let booking_id = Uuid::nil();
        let codes: Vec<&str> = [FanError::UnknownTicket { booking_id }].iter().map(FanError::code).collect();
        assert_eq!(codes, ["unknown_ticket"]);
    }

    /// R9 as the activity feed reports it: the code and the booking.
    #[test]
    fn the_rejection_reports_its_code_and_its_booking() {
        let booking_id = Uuid::from_u128(1);
        let reported: Vec<(&str, Value)> = [FanError::UnknownTicket { booking_id }]
            .iter()
            .map(|error| (Rejection::code(error), Rejection::parameters(error)))
            .collect();
        let booking = json!({ "booking_id": "00000000-0000-0000-0000-000000000001" });
        assert_eq!(reported, [("unknown_ticket", booking)]);
    }
}
