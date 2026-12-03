//! The price list of the hall: a constant of the domain, not a setting.

/// The price of `seat` in cents, by its row, the first letter of its name: `A` costs 12 000,
/// `B` costs 8 000, `C` costs 1 250. `None` for a seat of a row the hall does not have.
pub fn price_of(seat: &str) -> Option<u64> {
    match seat.chars().next()? {
        'A' => Some(12_000),
        'B' => Some(8_000),
        'C' => Some(1_250),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seat_costs_the_price_of_its_row() {
        assert_eq!(price_of("A1"), Some(12_000));
        assert_eq!(price_of("B4"), Some(8_000));
        assert_eq!(price_of("C3"), Some(1_250));
    }

    #[test]
    fn a_row_the_hall_does_not_have_has_no_price() {
        assert_eq!(price_of("Z9"), None);
        assert_eq!(price_of(""), None);
    }
}
