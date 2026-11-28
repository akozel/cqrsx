//! Fixtures owned by the public CQRS integration suite.
#[path = "support/ledger.rs"]
pub(crate) mod ledger;
#[path = "support/scenario.rs"]
pub(crate) mod scenario;

/// A stamp for a commit made past the executor: fresh ids, the time of now in whole microseconds, `metadata`.
pub(crate) fn stamp(metadata: std::collections::HashMap<String, String>) -> cqrsx::journal::EventStamp {
    use chrono::SubsecRound;
    let command_id = cqrsx::domain::command::CommandId::generate();
    cqrsx::journal::EventStamp {
        command_id,
        correlation_id: command_id,
        recorded_at: chrono::Utc::now().trunc_subsecs(6),
        metadata,
    }
}

pub(crate) fn property_config() -> proptest::test_runner::Config {
    proptest::test_runner::Config {
        cases: 1024,
        failure_persistence: Some(Box::new(proptest::test_runner::FileFailurePersistence::Direct(
            "../target/proptest-regressions.txt",
        ))),
        ..Default::default()
    }
}
