//! One release of a small box office that changes the meaning of an event, as two states of the
//! same application, each a crate of its own in this workspace:
//!
//! - `release-1`: the application before the release. The prices of the hall are whole euros.
//! - `release-2`: the application after it. The prices are cents, so a seat can cost 12.50 euros:
//!   the events `SeatBooked` and `BookingCancelled` get a second version, the state of the concert
//!   a second version, the task `send_receipt` a second version, and the view `concert_halls` a new
//!   shape.
//!
//! The releases share no code. `diff -r release-1 release-2` is the release. This crate holds no
//! code: its tests run both releases over one database, and `sql/` holds the table of the view
//! that database needs.
