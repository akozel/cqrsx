//! The text of the check of a journal and whether the build reads all of it: what the binary prints
//! for `check-journal` and the code it exits with.
use cqrsx_core::journal::check::JournalCheck;

/// The report of the checks, one block per aggregate type: the events, the stored formats with the
/// events of each, the longest history and the events the build does not read, the first ones with
/// their place and the word of the failure.
pub fn journal_report(checks: &[JournalCheck]) -> String {
    let blocks: Vec<String> = checks.iter().map(block).collect();
    blocks.join("\n")
}

/// Whether the build reads every event of every journal the checks cover.
pub fn all_readable(checks: &[JournalCheck]) -> bool {
    checks.iter().all(JournalCheck::is_readable)
}

fn block(check: &JournalCheck) -> String {
    let mut lines = vec![format!("{}: {} events", check.aggregate_type, check.events)];
    for format in &check.formats {
        lines.push(format!(
            "  {} v{}: {}",
            format.event_type, format.event_version, format.events
        ));
    }
    lines.push(match &check.longest {
        Some(longest) => {
            format!(
                "  longest history: {} ({} events)",
                longest.aggregate_id, longest.events
            )
        }
        None => "  longest history: none".to_owned(),
    });
    lines.push(format!("  unreadable: {}", check.unreadable));
    for event in &check.first_unreadable {
        lines.push(format!(
            "    {} #{} {} v{}: {}",
            event.aggregate_id, event.sequence, event.event_type, event.event_version, event.kind
        ));
    }
    let hidden = check
        .unreadable
        .saturating_sub(check.first_unreadable.len() as u64);
    if hidden > 0 {
        lines.push(format!("    and {hidden} more"));
    }
    lines.push(String::new());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::journal::check::{FormatCount, LongestHistory, UnreadableEvent};

    fn format(event_type: &str, event_version: i32, events: u64) -> FormatCount {
        FormatCount {
            event_type: event_type.into(),
            event_version,
            events,
        }
    }

    fn readable() -> JournalCheck {
        JournalCheck {
            aggregate_type: "Concert",
            events: 3,
            formats: vec![format("ConcertAnnounced", 1, 1), format("SeatBooked", 1, 2)],
            unreadable: 0,
            first_unreadable: Vec::new(),
            longest: Some(LongestHistory {
                aggregate_id: "metallica".into(),
                events: 3,
            }),
        }
    }

    #[test]
    fn a_readable_journal_is_reported_by_its_formats() {
        let empty = JournalCheck {
            aggregate_type: "Fan",
            events: 0,
            formats: Vec::new(),
            unreadable: 0,
            first_unreadable: Vec::new(),
            longest: None,
        };
        let checks = [readable(), empty];
        let expected = "\
Concert: 3 events
  ConcertAnnounced v1: 1
  SeatBooked v1: 2
  longest history: metallica (3 events)
  unreadable: 0

Fan: 0 events
  longest history: none
  unreadable: 0
";
        assert_eq!(journal_report(&checks), expected);
        assert!(all_readable(&checks));
    }

    #[test]
    fn an_unreadable_event_is_named_in_the_report() {
        let unreadable = JournalCheck {
            events: 4,
            formats: vec![format("ConcertAnnounced", 1, 1), format("SeatBooked", 2, 3)],
            unreadable: 3,
            first_unreadable: vec![UnreadableEvent {
                aggregate_id: "metallica".into(),
                sequence: 2,
                event_type: "SeatBooked".into(),
                event_version: 2,
                kind: "unknown_format",
            }],
            ..readable()
        };
        let checks = [unreadable];
        let expected = "\
Concert: 4 events
  ConcertAnnounced v1: 1
  SeatBooked v2: 3
  longest history: metallica (3 events)
  unreadable: 3
    metallica #2 SeatBooked v2: unknown_format
    and 2 more
";
        assert_eq!(journal_report(&checks), expected);
        assert!(!all_readable(&checks));
        assert!(!all_readable(&[readable(), checks[0].clone()]));
    }
}
