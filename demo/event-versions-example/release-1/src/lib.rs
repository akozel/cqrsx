//! The box office before the release: the prices of the hall are whole euros. One module,
//! `box_office`, with its layers inside (`domain`, `application`, `infrastructure`) and its root
//! file next to it; [`journal_report`] is the text of the check of a journal, which the binary
//! prints.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
pub mod box_office;
pub mod journal_report;

use cqrsx_framework::settings::ApplicationDefaults;

/// The application's values of the framework's settings where they differ from the library's: none.
/// The name is that of its connections and log lines.
pub const DEFAULTS: ApplicationDefaults = ApplicationDefaults::new("box-office", &[]);
