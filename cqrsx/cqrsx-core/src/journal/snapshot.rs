//! Persisted snapshots, written with events and read back.

/// A snapshot of exactly the committed prefix ending at `last_sequence`, in both directions: the repository gets it
/// with the events that complete the prefix and returns it when it loads the aggregate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SerializedSnapshot {
    /// The aggregate whose state it holds.
    pub aggregate_id: String,
    /// The aggregate's state as JSON text, the fold of its events `1..=last_sequence`. Only JSON decodes, and
    /// PostgreSQL refuses to store other text.
    pub payload: String,
    /// The last event folded into the state.
    pub last_sequence: usize,
    /// The revision of the snapshot: the one to write (on a write) or the one stored (on a read).
    pub revision: usize,
    /// What the state was computed with. Before `|`: the version of the aggregate's state and the stored formats of
    /// its events above version 1. After it: the stored formats of the events the state folds. A store uses the
    /// snapshot when the first half is its own and it reads every format of the second; otherwise it replays the
    /// history.
    pub format: String,
}
