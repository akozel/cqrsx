//! The hall every concert plays in: rows `A`–`E`, 8 seats each, and a seat costs what its row
//! costs, in cents. Reference data, not events.
use serde::{Deserialize, Serialize};
use std::fmt;

const ROWS: [char; 5] = ['A', 'B', 'C', 'D', 'E'];
const SEATS_PER_ROW: u8 = 8;

/// A validated seat such as `B4`. Plain text on the wire, so it can be the key of a map in a
/// snapshot and in a view.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SeatId(String);

impl fmt::Display for SeatId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A seat of the hall and what it costs today, in cents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seat {
    pub id: SeatId,
    pub price_cents: u64,
}

/// The one hall shared by every concert.
#[derive(Debug)]
pub struct Venue;

pub static VENUE: Venue = Venue;

impl Venue {
    pub fn capacity(&self) -> u32 {
        ROWS.len() as u32 * u32::from(SEATS_PER_ROW)
    }

    /// The seat `raw` names (`B4`, ` b4 `), or `None` for a seat the hall does not have.
    pub fn seat(&self, raw: &str) -> Option<Seat> {
        let mut text = raw.trim().chars();
        let row = text.next()?.to_ascii_uppercase();
        let number = text.next()?.to_digit(10)?;
        if text.next().is_some() || !(1..=u32::from(SEATS_PER_ROW)).contains(&number) {
            return None;
        }
        let price_cents = match row {
            'A' => 12_000,
            'B' | 'C' => 8_000,
            'D' | 'E' => 5_090,
            _ => return None,
        };
        Some(Seat {
            id: SeatId(format!("{row}{number}")),
            price_cents,
        })
    }

    /// Every seat of the hall, row by row.
    pub fn seats(&self) -> impl Iterator<Item = Seat> {
        ROWS.into_iter().flat_map(|row| {
            (1..=SEATS_PER_ROW).filter_map(move |number| VENUE.seat(&format!("{row}{number}")))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seat_is_a_row_and_a_number_of_the_hall() {
        assert_eq!(VENUE.seat("B4").unwrap().id.to_string(), "B4");
        assert_eq!(VENUE.seat(" e8 ").unwrap().id.to_string(), "E8");
        for bad in ["Z9", "A0", "A9", "AA", "B", "B44", "", "4B"] {
            assert_eq!(VENUE.seat(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_seat_costs_what_its_row_costs() {
        assert_eq!(VENUE.capacity(), 40);
        assert_eq!(VENUE.seats().count(), 40);
        let price = |seat: &str| VENUE.seat(seat).unwrap().price_cents;
        assert_eq!(
            (price("A1"), price("C7"), price("E8")),
            (12_000, 8_000, 5_090)
        );
        assert_eq!(
            serde_json::to_string(&VENUE.seat("e8").unwrap().id).unwrap(),
            "\"E8\""
        );
    }
}
