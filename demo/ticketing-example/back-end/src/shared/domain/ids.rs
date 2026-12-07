//! Validated identifiers shared by both aggregates, the tasks and the HTTP layer. An id is plain
//! text on the wire, so a request or a stored document with a malformed id is refused at the
//! boundary, never deep inside a handler. The text of an id is the key of its aggregate's stream:
//! `Display` writes it, `FromStr` parses it back.
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

/// A text that is not an id: `[a-z0-9-]{1,64}` is expected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid id {0:?}: expected [a-z0-9-]{{1,64}}")]
pub struct InvalidId(String);

/// `raw` trimmed, when it is lowercase ASCII letters, digits and dashes, 1 to 64 of them.
fn slug(raw: &str) -> Result<String, InvalidId> {
    let raw = raw.trim();
    let allowed = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-';
    if (1..=64).contains(&raw.len()) && raw.chars().all(allowed) {
        Ok(raw.to_owned())
    } else {
        Err(InvalidId(raw.to_owned()))
    }
}

macro_rules! id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl FromStr for $name {
            type Err = InvalidId;

            fn from_str(raw: &str) -> Result<Self, InvalidId> {
                slug(raw).map(Self)
            }
        }

        impl TryFrom<String> for $name {
            type Error = InvalidId;

            fn try_from(raw: String) -> Result<Self, InvalidId> {
                raw.parse()
            }
        }

        impl From<$name> for String {
            fn from(id: $name) -> String {
                id.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

id! {
    /// A concert (`radiohead-2026-11-21`): the id of a `Concert` stream and of its hall document.
    ConcertId
}

id! {
    /// A fan (`fox`): the id of a `Fan` stream and of its wallet document.
    FanId
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_trimmed_lowercase_text_and_reads_back_as_written() {
        let fan: FanId = " fox-2 ".parse().unwrap();
        assert_eq!(fan.to_string(), "fox-2");
        assert_eq!(serde_json::to_string(&fan).unwrap(), "\"fox-2\"");
        assert_eq!(serde_json::from_str::<FanId>("\"fox-2\"").unwrap(), fan);
    }

    #[test]
    fn a_malformed_id_is_refused_at_the_boundary() {
        let too_long = "a".repeat(65);
        for bad in ["", "Fox", "fox:1", "fox 1", too_long.as_str()] {
            assert_eq!(
                bad.parse::<ConcertId>(),
                Err(InvalidId(bad.to_owned())),
                "{bad:?}"
            );
        }
        assert!(serde_json::from_str::<ConcertId>("\"Radiohead\"").is_err());
    }
}
