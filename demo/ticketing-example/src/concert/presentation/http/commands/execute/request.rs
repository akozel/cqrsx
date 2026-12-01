//! The body of `POST /api/concerts/{concert_id}/commands`: what a caller may ask, and the command
//! it becomes.
use crate::{
    concert::domain::{
        ConcertCommand,
        commands::{AnnounceConcert, BookSeat, CancelBooking},
    },
    shared::{domain::FanId, presentation::http::error::ApiError},
};
use chrono::NaiveDate;
use serde::Deserialize;
use uuid::Uuid;

/// The wire shape of a command: `{ "type": "BookSeat", "seat": "B4", "fan_id": "fox", "fan_name": "Fox" }`.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
pub enum ConcertCommandRequest {
    AnnounceConcert {
        artist: String,
        city: String,
        date: NaiveDate,
    },
    BookSeat {
        seat: String,
        fan_id: String,
        fan_name: String,
    },
    CancelBooking {
        seat: String,
        fan_id: String,
    },
}

impl ConcertCommandRequest {
    /// The command of the request, its text trimmed and checked (`400` otherwise). `fact_id` is the
    /// id of the booking or of the cancellation the command asks for.
    pub fn into_command(self, fact_id: Uuid) -> Result<ConcertCommand, ApiError> {
        let fan = |raw: &str| {
            raw.parse::<FanId>()
                .map_err(|error| ApiError::invalid(error.to_string()))
        };
        Ok(match self {
            Self::AnnounceConcert { artist, city, date } => {
                let (artist, city) = (artist.trim().to_owned(), city.trim().to_owned());
                if artist.is_empty() || city.is_empty() {
                    return Err(ApiError::invalid("artist and city must not be empty"));
                }
                ConcertCommand::AnnounceConcert(AnnounceConcert { artist, city, date })
            }
            Self::BookSeat {
                seat,
                fan_id,
                fan_name,
            } => {
                // A fan without a name books under the id.
                let fan_name = match fan_name.trim() {
                    "" => fan_id.trim().to_owned(),
                    name => name.to_owned(),
                };
                ConcertCommand::BookSeat(BookSeat {
                    seat,
                    fan_id: fan(&fan_id)?,
                    fan_name,
                    booking_id: fact_id,
                })
            }
            Self::CancelBooking { seat, fan_id } => ConcertCommand::CancelBooking(CancelBooking {
                seat,
                fan_id: fan(&fan_id)?,
                cancellation_id: fact_id,
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn announce(artist: &str, city: &str) -> ConcertCommandRequest {
        ConcertCommandRequest::AnnounceConcert {
            artist: artist.into(),
            city: city.into(),
            date: NaiveDate::from_ymd_opt(2026, 11, 21).unwrap_or_default(),
        }
    }

    fn book(fan_name: &str) -> ConcertCommandRequest {
        ConcertCommandRequest::BookSeat {
            seat: "B4".into(),
            fan_id: "fox".into(),
            fan_name: fan_name.into(),
        }
    }

    #[test]
    fn a_concert_needs_an_artist_and_a_city() {
        for (artist, city) in [(" ", "Tbilisi"), ("Radiohead", " ")] {
            let refused = announce(artist, city).into_command(Uuid::now_v7());
            assert!(refused.is_err(), "{artist:?} in {city:?}");
        }
        let accepted = announce(" Radiohead ", " Tbilisi ").into_command(Uuid::now_v7());
        assert!(matches!(
            accepted,
            Ok(ConcertCommand::AnnounceConcert(AnnounceConcert { ref artist, ref city, .. }))
                if artist == "Radiohead" && city == "Tbilisi"
        ));
    }

    #[test]
    fn a_fan_without_a_name_books_under_the_id() {
        for (given, kept) in [(" Fox ", "Fox"), ("  ", "fox")] {
            let command = book(given).into_command(Uuid::now_v7());
            assert!(
                matches!(command, Ok(ConcertCommand::BookSeat(BookSeat { ref fan_name, .. })) if fan_name == kept),
                "{given:?}"
            );
        }
    }
}
