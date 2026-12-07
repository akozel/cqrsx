//! The box office: the `Concert` aggregate and its layers. The root registers what the box office
//! plugs into the framework, one line each: the aggregate with its rules, the concert halls and the
//! HTTP routes.
pub mod application;
pub mod domain;
pub mod presentation;

use crate::concert::{
    application::views::concert_hall::ConcertHallView,
    domain::{Concert, ConcertRules},
};
use cqrsx_framework::{
    module::Module,
    setup::{Setup, SetupError},
};

/// The tickets one fan may hold for a concert without `TICKETING_TICKET_LIMIT`.
const DEFAULT_TICKET_LIMIT: usize = 4;

pub fn module(setup: &Setup) -> Result<Module, SetupError> {
    let ticket_limit = setup.env("TICKET_LIMIT", DEFAULT_TICKET_LIMIT)?;
    if ticket_limit == 0 {
        return Err(setup.invalid("TICKET_LIMIT", "must be positive"));
    }
    Ok(Module::new("concert")
        .aggregate::<Concert>(ConcertRules { ticket_limit })
        .view::<ConcertHallView, Concert>()
        .routes(presentation::http::routes()))
}
