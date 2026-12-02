use crate::support::ledger::*;
use cqrsx_core::testing::framework::TestFramework;

fn delta(value: i32) -> LedgerEvent {
    LedgerEvent::Delta(Delta(value))
}

#[test]
fn a_framework_prints_its_history_and_a_validator_its_result() {
    let framework = TestFramework::<Ledger>::new(Services::default()).given(vec![delta(4)]);
    assert_eq!(
        format!("{framework:?}"),
        r#"TestFramework { aggregate_type: "ledger", events: [Delta(Delta(4))], .. }"#
    );
    let validator = framework.when(Command::Adjust(-1));
    assert_eq!(
        format!("{validator:?}"),
        "AggregateResultValidator { result: Ok(Delta(Delta(-1))) }"
    );
    validator.then_expect_event(&delta(-1));
}

#[test]
fn typed_errors_and_success_can_be_inspected() {
    TestFramework::<Ledger>::new(Services::default())
        .given(vec![delta(4)])
        .and(vec![delta(3)])
        .when(Command::Adjust(-7))
        .then_expect_event(&delta(-7));
    TestFramework::<Ledger>::new(Services::default())
        .given_no_previous_events()
        .when(Command::Adjust(-1))
        .then_expect_error(&Rejected);
    assert_eq!(
        TestFramework::<Ledger>::new(Services::default())
            .given_no_previous_events()
            .when(Command::Adjust(2))
            .into_result()
            .unwrap(),
        delta(2)
    );
}

/// Given/when/then on an aggregate whose refusals carry a message.
mod guest_list {
    use crate::support::guest_list::*;
    use cqrsx_core::testing::framework::TestFramework;

    fn framework() -> TestFramework<GuestList> {
        TestFramework::new(())
    }

    #[test]
    fn an_empty_list_admits_its_first_guest() {
        framework()
            .given_no_previous_events()
            .when(admit("ada"))
            .then_expect_event(&admitted("ada"));
    }

    #[test]
    fn the_given_events_are_the_state_the_command_decides_on() {
        framework()
            .given(vec![admitted("ada")])
            .when(admit("ada"))
            .then_expect_error_message("ada is already on the list");
        framework()
            .given(vec![admitted("ada")])
            .when(admit("grace"))
            .then_expect_event(&admitted("grace"));
        // A command decides one event: closing a list with guests is the closing alone.
        framework()
            .given(vec![admitted("ada"), admitted("grace")])
            .when(GuestListCommand::Close)
            .then_expect_event(&GuestListEvent::Closed);
    }

    #[test]
    fn events_added_with_and_follow_the_given_ones() {
        framework()
            .given(vec![admitted("ada")])
            .and(vec![GuestListEvent::Closed])
            .when(admit("grace"))
            .then_expect_error_message("the list is closed");
        framework()
            .given(vec![admitted("ada")])
            .and(vec![admitted("grace")])
            .when(admit("grace"))
            .then_expect_error_message("grace is already on the list");
        framework()
            .given_no_previous_events()
            .and(vec![admitted("ada")])
            .when(admit("ada"))
            .then_expect_error_message("ada is already on the list");
    }

    #[test]
    #[should_panic(expected = "the command was rejected instead of deciding an event: the list is closed")]
    fn expecting_an_event_fails_on_a_refusal() {
        framework()
            .given(vec![GuestListEvent::Closed])
            .when(admit("ada"))
            .then_expect_event(&admitted("ada"));
    }

    #[test]
    #[should_panic(expected = "instead of being rejected")]
    fn expecting_a_refusal_fails_on_an_event() {
        framework()
            .given(vec![admitted("ada")])
            .when(admit("grace"))
            .then_expect_error_message("grace is already on the list");
    }
}
