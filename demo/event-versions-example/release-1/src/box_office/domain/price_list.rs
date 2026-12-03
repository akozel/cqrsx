//! The price list of the hall: a constant of the domain, not a setting.

/// The price of `seat` in whole euros, by its row, the first letter of its name: `A` costs 120,
/// `B` costs 80. `None` for a seat of a row the hall does not have.
pub fn price_of(seat: &str) -> Option<u32> {
    match seat.chars().next()? {
        'A' => Some(120),
        'B' => Some(80),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seat_costs_the_price_of_its_row() {
        assert_eq!(price_of("A1"), Some(120));
        assert_eq!(price_of("B4"), Some(80));
    }

    #[test]
    fn a_row_the_hall_does_not_have_has_no_price() {
        assert_eq!(price_of("Z9"), None);
        assert_eq!(price_of(""), None);
    }
}
