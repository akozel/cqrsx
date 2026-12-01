//! What follows each fact of a fan's ledger: the reactions of `Fan`. They finish the two chains the
//! box office starts.
use crate::fan::{
    application::{issue_refund::IssueRefundV1, send_e_ticket::SendETicketV1},
    domain::{Fan, FanEvent},
};
use cqrsx_core::reactions::{Decided, Reactions, Then};

/// A ticket in the ledger is mailed; a ticket cancelled in the ledger is refunded.
impl Reactions for Fan {
    fn react(decided: &Decided<'_, Self>, then: &mut Then) {
        let fan_id = decided.aggregate_id;
        match decided.event {
            FanEvent::TicketRecorded(recorded) => then.task(SendETicketV1::of(fan_id, recorded)),
            FanEvent::TicketCancelled(cancelled) => then.task(IssueRefundV1::of(fan_id, cancelled)),
        }
    }
}
