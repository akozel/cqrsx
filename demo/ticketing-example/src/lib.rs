//! A box office on cqrsx, as small as it gets: the application the documentation walks through. One
//! module per part of the box office, each a directory with its layers inside (`domain`,
//! `application`, `presentation`) and its root file next to it, which registers what the module
//! plugs into the framework:
//!
//! - [`concert`]: the box office, the `Concert` aggregate: its commands and rules, what follows
//!   each of its facts, the concert halls;
//! - [`fan`]: a fan's ticket ledger, the `Fan` aggregate: the tasks it runs (the ledger's steps,
//!   the e-mails), the fan wallets;
//! - [`shared`]: what both modules need: the ids and the venue, the mail service, the HTTP error
//!   shape.
//!
//! The binary (`main.rs`) lists the modules for the framework with [`DEFAULTS`]; the framework does
//! the rest: settings, connections, executors, processors, task runtime, HTTP server, start and
//! stop.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
// `ApiError` is the body of an HTTP answer, built only on error paths: its size does not matter.
#![allow(clippy::result_large_err)]
pub mod concert;
pub mod fan;
pub mod journal_report;
pub mod shared;

use cqrsx_framework::settings::ApplicationDefaults;

/// The application's values of the framework's settings where they differ from the library's, used
/// only when the variable is absent: the databases of `compose.yaml` and the address of the HTTP
/// API. The name is that of its connections and log lines.
pub const DEFAULTS: ApplicationDefaults = ApplicationDefaults::new(
    "ticketing-example",
    &[
        (
            "DATABASE_URL",
            "postgresql://cqrsx:cqrsx@localhost:5435/ticketing",
        ),
        ("MONGODB_URI", "mongodb://localhost:27019"),
        ("MONGODB_DATABASE", "ticketing_read"),
        ("HTTP_ADDR", "127.0.0.1:8081"),
    ],
);
