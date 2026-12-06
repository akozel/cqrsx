//! A fan's ticket ledger: the `Fan` aggregate and its layers. The root registers what the ledger
//! plugs into the framework, one line each: the aggregate, the mail service its e-mails go through,
//! its tasks with the policies of their types, the fan wallets and the HTTP route of a wallet.
pub mod application;
pub mod domain;
pub mod presentation;

use crate::{
    fan::{
        application::{
            issue_refund::{issue_refund, issue_refund_v1},
            policies::Policies,
            record_cancellation::{record_cancellation, record_cancellation_v1},
            record_ticket::{record_ticket, record_ticket_v1},
            send_e_ticket::send_e_ticket,
            views::fan_wallet::FanWalletView,
        },
        domain::Fan,
    },
    shared::{application::mail::Mailer, infrastructure::log_mailer::LogMailer},
};
use cqrsx_framework::{
    module::Module,
    setup::{Setup, SetupError},
};
use std::sync::Arc;

pub fn module(setup: &Setup) -> Result<Module, SetupError> {
    let policies = Policies::from_setup(setup)?;
    let mailer: Arc<Mailer> = Arc::new(LogMailer::default());
    Ok(Module::new("fan")
        .aggregate::<Fan>(())
        .provide(mailer)
        .task(record_ticket, policies.step)
        .task(record_ticket_v1, policies.step)
        .task(record_cancellation, policies.step)
        .task(record_cancellation_v1, policies.step)
        .task(send_e_ticket, policies.mail)
        .task(issue_refund, policies.mail)
        .task(issue_refund_v1, policies.mail)
        .view::<FanWalletView, Fan>()
        .routes(presentation::http::routes()))
}
