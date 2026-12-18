use cqrsx_core::domain::{
    aggregate::Aggregate,
    command::Decide,
    event::{Events, event},
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Ledger {
    pub balance: i64,
    pub history: Vec<i32>,
}
/// The delta as the ledger first stored it: `{"amount": n}`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[event(name = "delta", version = 1, test = false)]
pub(crate) struct DeltaV1 {
    pub amount: i32,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[event(name = "delta", version = 2, previous = DeltaV1, test = false)]
pub(crate) struct Delta(pub i32);
impl From<DeltaV1> for Delta {
    fn from(v1: DeltaV1) -> Self {
        assert!(v1.amount != i32::MIN, "a defect of the step: it panics on this amount");
        Self(v1.amount)
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
pub(crate) enum LedgerEvent {
    Delta(Delta),
}
/// One delta: refused when it would take the balance below zero.
#[derive(Clone, Debug)]
pub(crate) enum Command {
    Adjust(i32),
}
#[derive(Debug, PartialEq, thiserror::Error)]
#[error("insufficient balance")]
pub(crate) struct Rejected;
#[derive(Clone, Default)]
pub(crate) struct Services(pub Arc<Mutex<Vec<&'static str>>>);
impl Aggregate for Ledger {
    const TYPE: &'static str = "ledger";
    type Id = String;
    type Command = Command;
    type Event = LedgerEvent;
    type Rejection = Rejected;
    type Rules = Services;
    fn apply(&mut self, event: LedgerEvent) {
        let LedgerEvent::Delta(Delta(value)) = event;
        self.balance += i64::from(value);
        self.history.push(value);
    }
}
impl Decide<Ledger> for Command {
    fn decide(self, ledger: &Ledger, services: &Services) -> Result<LedgerEvent, Rejected> {
        services.0.lock().unwrap().push("decide");
        let Command::Adjust(value) = self;
        if ledger.balance + i64::from(value) < 0 {
            return Err(Rejected);
        }
        Ok(LedgerEvent::Delta(Delta(value)))
    }
}
