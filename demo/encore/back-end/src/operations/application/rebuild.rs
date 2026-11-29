//! The read side as an operator sees it: Encore! (every read model rebuilt from the journal while the box
//! office stays open, D-16), the rebuild of one concert hall, and the status of the projections: where their
//! checkpoints stand, how far behind the journal they are and who owns them.
//!
//! A rebuild is a request on the checkpoint rows (`CheckpointStore::request_rebuild`). The owner of each row,
//! on whatever node, walks the keys of the journal and replaces the documents in place through the same key
//! workers as the live events, so commands keep running and nothing is wiped. This service only asks, then
//! watches the rows until both rebuilds have ended and reports what it saw. It reads the rows through the port
//! [`Checkpoints`] and the journal through [`JournalStats`]: the framework's views in the process
//! ([`FrameworkReadSide`](super::framework::FrameworkReadSide)), doubles in the tests.
use crate::{
    operations::application::journal::JournalStats,
    shared::application::{StorageError, activity::ActivityHub},
};
use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use cqrsx_core::{
    mutex::lock,
    projection::checkpoint::{CheckpointError, CheckpointKey, CheckpointStatus, CheckpointStore, RebuildReply},
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// How often a running Encore! reads the checkpoint rows for its progress and its end.
pub const REBUILD_WATCH_INTERVAL: Duration = Duration::from_millis(250);
/// The longest pause between the events of one key a rebuild may ask for (`ENCORE_REBUILD_MAX_PACE_MS`): a
/// longer one would hold its keys, and through the window the whole projection, for hours.
pub const DEFAULT_MAX_PACE: Duration = Duration::from_secs(1);
/// The pause between the events of one key a slow-motion Encore! asks for (`ENCORE_REBUILD_SLOW_PACE_MS`): the
/// UI sends it as `pace_ms`, so the seats light up one by one.
pub const DEFAULT_SLOW_PACE: Duration = Duration::from_millis(80);

/// The pace of Encore! (`ENCORE_REBUILD_*`): the slow motion the UI asks for, at most the longest pause anybody may ask
/// for. The `operations` module reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RebuildPace {
    pub slow_pace: Duration,
    pub max_pace: Duration,
}

/// The bounds of the read side's operations: the lag cap and the status timeout of the framework, the longest pace of
/// [`RebuildPace`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadSideLimits {
    /// Events counted at most for one projection's lag.
    pub lag_cap: u64,
    pub max_pace: Duration,
    pub status_timeout: Duration,
}

/// The rows of the read models' checkpoints as the operations read and request them: every row, a rebuild of one.
#[async_trait]
pub trait Checkpoints: Send + Sync {
    /// Every row: `CheckpointStore::status(None)`.
    async fn rows(&self) -> Result<Vec<CheckpointStatus>, CheckpointError>;
    /// Asks the owner of the row `key` to rebuild every document: `CheckpointStore::request_rebuild`.
    async fn request_rebuild(&self, key: &CheckpointKey, pace: Duration) -> Result<RebuildReply, CheckpointError>;
}

#[async_trait]
impl<C: CheckpointStore> Checkpoints for C {
    async fn rows(&self) -> Result<Vec<CheckpointStatus>, CheckpointError> {
        self.status(None).await
    }

    async fn request_rebuild(&self, key: &CheckpointKey, pace: Duration) -> Result<RebuildReply, CheckpointError> {
        CheckpointStore::request_rebuild(self, key, pace).await
    }
}

/// Why a rebuild was not started.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RebuildRefused {
    #[error("a rebuild is already running")]
    AlreadyRunning,
    #[error("the pace must be at most {max_ms} ms")]
    PaceTooLong { max_ms: u64 },
    /// The checkpoint store failed, or the processors have not registered their rows yet.
    #[error("{0}")]
    Unavailable(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebuildStarted {
    pub rebuild_id: Uuid,
    pub pace: Duration,
}

/// How the last Encore! this node saw ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebuildResult {
    pub rebuild_id: Uuid,
    /// Documents rebuilt, as the checkpoint rows count them.
    pub keys: u64,
    pub duration_ms: u64,
    pub finished_at: String,
}

/// The Encore! this node started and has not seen end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Running {
    pub rebuild_id: Uuid,
    pub pace: Duration,
    pub started_at: String,
    pub keys_total: u64,
}

/// The state of a projection, the worst first: the overall state is the worst of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ProjectionState {
    /// Failing and behind the journal, or failing during a rebuild.
    Stalled,
    /// No live owner.
    Unclaimed,
    /// Its checkpoint is not registered yet.
    Starting,
    Rebuilding,
    Live,
}

/// Where the checkpoint row of a projection stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionRow {
    pub position: String,
    pub delivered: u64,
    /// Events of its aggregate type above the checkpoint, counted up to the lag cap.
    pub lag: u64,
    pub lag_capped: bool,
    pub owner: Option<String>,
    pub lease_until: Option<DateTime<Utc>>,
    pub failures: u32,
    pub last_error: Option<String>,
    pub rebuild: RowRebuild,
}

/// The rebuild of one projection as its row records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowRebuild {
    pub requested: bool,
    pub cursor: Option<String>,
    pub rebuilt: u64,
    pub pace: Duration,
}

/// One read model: its name, its aggregate type, its state and, once its row exists, the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionStatus {
    pub projection: String,
    pub aggregate_type: String,
    pub state: ProjectionState,
    /// `None` while the projection is `Starting`.
    pub row: Option<ProjectionRow>,
}

/// The read side as this node sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSideStatus {
    /// The worst state of the projections.
    pub state: ProjectionState,
    /// The checkpoint store did not answer in time: the rows are the ones seen last.
    pub from_cache: bool,
    pub projections: Vec<ProjectionStatus>,
    pub running: Option<Running>,
    pub last_result: Option<RebuildResult>,
}

#[derive(Default)]
struct State {
    running: Option<Running>,
    last_result: Option<RebuildResult>,
    /// The rows the last successful read returned, for a status while the store does not answer.
    last_rows: Vec<CheckpointStatus>,
}

/// What this node saw of the read side: the Encore! it started and the last one it saw finish, the rows it read last.
/// The `operations` module keeps one for the process; every [`ReadSideService`] of a request shares it.
#[derive(Default)]
pub struct ReadSideState(Mutex<State>);

/// Encore! and the status of the read side, over the checkpoint rows of `C`.
pub struct ReadSideService<C> {
    checkpoints: Arc<C>,
    /// Every read model's row, the concert halls first.
    read_models: Vec<CheckpointKey>,
    journal: Arc<dyn JournalStats>,
    activity: Arc<ActivityHub>,
    limits: ReadSideLimits,
    shutdown: CancellationToken,
    state: Arc<ReadSideState>,
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn is_row_of(key: &CheckpointKey, row: &CheckpointStatus) -> bool {
    row.projection == key.projection() && row.aggregate_type == key.aggregate_type()
}

fn is_rebuilding(row: &CheckpointStatus) -> bool {
    row.rebuild_requested || row.rebuild_cursor.is_some()
}

/// Documents rebuilt by the row's rebuild; a request its owner has not taken yet counts nothing (the count is
/// still the last rebuild's).
fn rebuilt(row: &CheckpointStatus) -> u64 {
    if row.rebuild_requested && row.rebuild_cursor.is_none() {
        0
    } else {
        row.rebuilt
    }
}

fn unavailable(error: CheckpointError) -> RebuildRefused {
    match error {
        CheckpointError::NotRegistered => {
            RebuildRefused::Unavailable("the read side is starting: its checkpoints are not registered yet".into())
        }
        CheckpointError::Storage(_) | CheckpointError::Corrupt(_) | CheckpointError::Invalid(_) => {
            RebuildRefused::Unavailable(error.to_string())
        }
    }
}

impl<C: Checkpoints + 'static> ReadSideService<C> {
    /// `read_models` are the rows of every read model, the concert halls first.
    pub fn new(
        checkpoints: Arc<C>,
        read_models: Vec<CheckpointKey>,
        journal: Arc<dyn JournalStats>,
        activity: Arc<ActivityHub>,
        limits: ReadSideLimits,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            checkpoints,
            read_models,
            journal,
            activity,
            limits,
            shutdown,
            state: Arc::default(),
        }
    }

    /// The same service over the state of this node `state`, shared with the services of the other requests.
    pub fn with_state(mut self, state: Arc<ReadSideState>) -> Self {
        self.state = state;
        self
    }

    /// The rows of the read models, or the ones seen last when the store does not answer in time.
    async fn rows(&self) -> (Vec<CheckpointStatus>, bool) {
        match tokio::time::timeout(self.limits.status_timeout, self.checkpoints.rows()).await {
            Ok(Ok(rows)) => {
                lock(&self.state.0, "read_side_state").last_rows = rows.clone();
                (rows, false)
            }
            Ok(Err(_)) | Err(_) => (lock(&self.state.0, "read_side_state").last_rows.clone(), true),
        }
    }

    async fn projection(&self, key: &CheckpointKey, row: Option<&CheckpointStatus>) -> Result<ProjectionStatus, StorageError> {
        let Some(row) = row else {
            return Ok(ProjectionStatus {
                projection: key.projection().to_owned(),
                aggregate_type: key.aggregate_type().to_owned(),
                state: ProjectionState::Starting,
                row: None,
            });
        };
        let lag = self
            .journal
            .count_after(key.aggregate_type(), row.position, self.limits.lag_cap)
            .await?;
        let rebuilding = is_rebuilding(row);
        let claimed = row.owner.is_some() && row.lease_until.is_some_and(|until| until > Utc::now());
        let state = if row.failures > 0 && (lag > 0 || rebuilding) {
            ProjectionState::Stalled
        } else if !claimed {
            ProjectionState::Unclaimed
        } else if rebuilding {
            ProjectionState::Rebuilding
        } else {
            ProjectionState::Live
        };
        Ok(ProjectionStatus {
            projection: row.projection.clone(),
            aggregate_type: row.aggregate_type.clone(),
            state,
            row: Some(ProjectionRow {
                position: row.position.to_string(),
                delivered: row.delivered,
                lag,
                lag_capped: lag >= self.limits.lag_cap,
                owner: row.owner.clone(),
                lease_until: row.lease_until,
                failures: row.failures,
                last_error: row.last_error.clone(),
                rebuild: RowRebuild {
                    requested: row.rebuild_requested,
                    cursor: row.rebuild_cursor.clone(),
                    rebuilt: row.rebuilt,
                    pace: row.rebuild_pace,
                },
            }),
        })
    }
}

/// Watches the rows of a running Encore! until neither is requested nor running (a dropped row counts as
/// ended), publishing the progress as the rows count it and the end.
async fn watch<C: Checkpoints>(
    checkpoints: Arc<C>,
    keys: Vec<CheckpointKey>,
    activity: Arc<ActivityHub>,
    state: Arc<ReadSideState>,
    shutdown: CancellationToken,
    rebuild_id: Uuid,
) {
    let started = Instant::now();
    let mut reported = 0;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(REBUILD_WATCH_INTERVAL) => {}
        }
        let Ok(rows) = checkpoints.rows().await else {
            continue;
        };
        let rows: Vec<&CheckpointStatus> = rows.iter().filter(|row| keys.iter().any(|key| is_row_of(key, row))).collect();
        let keys_done: u64 = rows.iter().map(|row| rebuilt(row)).sum();
        if keys_done != reported {
            reported = keys_done;
            activity.publish("rebuild.progress", json!({ "rebuild_id": rebuild_id, "keys": keys_done }));
        }
        if rows.iter().any(|row| is_rebuilding(row)) {
            continue;
        }
        let result = RebuildResult {
            rebuild_id,
            keys: keys_done,
            duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            finished_at: now(),
        };
        activity.publish(
            "rebuild.finished",
            json!({ "rebuild_id": rebuild_id, "keys": result.keys, "duration_ms": result.duration_ms }),
        );
        let mut state = lock(&state.0, "read_side_state");
        state.running = None;
        state.last_result = Some(result);
        return;
    }
}

impl<C: Checkpoints + 'static> ReadSideService<C> {
    /// Every projection's checkpoint, lag and state, plus the rebuild this node started.
    pub async fn status(&self) -> Result<ReadSideStatus, StorageError> {
        let (rows, from_cache) = self.rows().await;
        let mut projections = Vec::new();
        let mut worst = ProjectionState::Live;
        for key in &self.read_models {
            let projection = self.projection(key, rows.iter().find(|row| is_row_of(key, row))).await?;
            worst = worst.min(projection.state);
            projections.push(projection);
        }
        let state = lock(&self.state.0, "read_side_state");
        Ok(ReadSideStatus {
            state: worst,
            from_cache,
            projections,
            running: state.running.clone(),
            last_result: state.last_result.clone(),
        })
    }

    /// Encore!: asks the owners to rebuild every read model with `pace` between the events of one key.
    pub async fn rebuild(&self, pace: Duration) -> Result<RebuildStarted, RebuildRefused> {
        if pace > self.limits.max_pace {
            return Err(RebuildRefused::PaceTooLong {
                max_ms: u64::try_from(self.limits.max_pace.as_millis()).unwrap_or(u64::MAX),
            });
        }
        let mut accepted = false;
        for key in &self.read_models {
            match self.checkpoints.request_rebuild(key, pace).await.map_err(unavailable)? {
                RebuildReply::Accepted => accepted = true,
                RebuildReply::AlreadyRunning => {}
            }
        }
        if !accepted {
            return Err(RebuildRefused::AlreadyRunning);
        }
        // Progress figures only: a failed count is reported as zero.
        let totals = self.journal.totals().await.unwrap_or_default();
        let rebuild_id = Uuid::now_v7();
        lock(&self.state.0, "read_side_state").running = Some(Running {
            rebuild_id,
            pace,
            started_at: now(),
            keys_total: totals.aggregates,
        });
        self.activity.publish(
            "rebuild.started",
            json!({
                "rebuild_id": rebuild_id,
                "pace_ms": u64::try_from(pace.as_millis()).unwrap_or(u64::MAX),
                "keys_total": totals.aggregates,
                "events_total": totals.events,
            }),
        );
        tokio::spawn(watch(
            self.checkpoints.clone(),
            self.read_models.clone(),
            self.activity.clone(),
            self.state.clone(),
            self.shutdown.clone(),
            rebuild_id,
        ));
        Ok(RebuildStarted { rebuild_id, pace })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::{journal::feed::Position, memory::checkpoint_store::MemoryCheckpointStore};
    use cqrsx_framework::views::JournalTotals;
    use std::collections::HashMap;

    fn halls() -> CheckpointKey {
        CheckpointKey::new("concert_halls", "Concert")
    }

    fn wallets() -> CheckpointKey {
        CheckpointKey::new("fan_wallets", "Fan")
    }

    /// Fixed totals and a lag per aggregate type; `None` fails the count.
    struct Journal(Mutex<HashMap<&'static str, Option<u64>>>);

    impl Journal {
        fn new() -> Arc<Self> {
            Arc::new(Self(Mutex::new(HashMap::from([("Concert", Some(0)), ("Fan", Some(0))]))))
        }

        fn set_lag(&self, aggregate_type: &'static str, lag: Option<u64>) {
            self.0.lock().unwrap().insert(aggregate_type, lag);
        }
    }

    #[async_trait]
    impl JournalStats for Journal {
        async fn totals(&self) -> Result<JournalTotals, StorageError> {
            Ok(JournalTotals {
                events: 9,
                aggregates: 3,
            })
        }

        async fn count_after(&self, aggregate_type: &str, _: Position, cap: u64) -> Result<u64, StorageError> {
            match self.0.lock().unwrap().get(aggregate_type).copied().flatten() {
                Some(lag) => Ok(lag.min(cap)),
                None => Err(StorageError("journal unavailable".into())),
            }
        }
    }

    const LIMITS: ReadSideLimits = ReadSideLimits {
        lag_cap: 100,
        max_pace: Duration::from_secs(1),
        status_timeout: Duration::from_secs(1),
    };

    struct Setup {
        service: ReadSideService<MemoryCheckpointStore>,
        store: MemoryCheckpointStore,
        journal: Arc<Journal>,
        activity: Arc<ActivityHub>,
    }

    async fn setup(registered: &[CheckpointKey]) -> Setup {
        let store = MemoryCheckpointStore::default();
        for key in registered {
            store.register(key).await.unwrap();
        }
        let journal = Journal::new();
        let activity = Arc::new(ActivityHub::new(64, 64));
        let service = ReadSideService::new(
            Arc::new(store.clone()),
            vec![halls(), wallets()],
            journal.clone(),
            activity.clone(),
            LIMITS,
            CancellationToken::new(),
        );
        Setup {
            service,
            store,
            journal,
            activity,
        }
    }

    fn kinds(activity: &ActivityHub) -> Vec<String> {
        activity.subscribe().0.iter().map(|entry| entry.kind.clone()).collect()
    }

    /// Plays the owner of `key`: takes the request, rebuilds `keys` documents and finishes.
    async fn run_rebuild(store: &MemoryCheckpointStore, key: &CheckpointKey, keys: u64) {
        let owner = store.claim(key, "node-a", Duration::from_secs(10)).await.unwrap().unwrap();
        assert!(
            store
                .take_rebuild_requests(key, owner.token, 10)
                .await
                .unwrap()
                .unwrap()
                .rebuild_pace
                .is_some()
        );
        assert!(store.begin_rebuild(key, owner.token).await.unwrap());
        if keys > 0 {
            assert!(store.advance_rebuild(key, owner.token, "k", keys).await.unwrap());
        }
        assert!(store.finish_rebuild(key, owner.token).await.unwrap());
        store.release(key, owner.token).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_rebuild_asks_both_rows_and_is_refused_while_they_run_or_with_a_pace_too_long() {
        let s = setup(&[halls(), wallets()]).await;
        let started = s.service.rebuild(Duration::from_millis(80)).await.unwrap();
        assert_eq!(started.pace, Duration::from_millis(80));
        for row in s.store.status(None).await.unwrap() {
            assert_eq!((row.rebuild_requested, row.rebuild_pace), (true, Duration::from_millis(80)));
        }
        assert_eq!(s.service.rebuild(Duration::ZERO).await, Err(RebuildRefused::AlreadyRunning));
        assert_eq!(
            s.service.rebuild(Duration::from_millis(1001)).await,
            Err(RebuildRefused::PaceTooLong { max_ms: 1000 })
        );
        assert_eq!(kinds(&s.activity), ["rebuild.started"]);
        let started_entry = s.activity.subscribe().0[0].clone();
        assert_eq!(
            (
                started_entry.fields["pace_ms"].as_u64(),
                started_entry.fields["keys_total"].as_u64(),
                started_entry.fields["events_total"].as_u64()
            ),
            (Some(80), Some(3), Some(9))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn one_row_already_running_is_enough_and_a_missing_row_or_store_is_unavailable() {
        let s = setup(&[halls(), wallets()]).await;
        assert_eq!(
            CheckpointStore::request_rebuild(&s.store, &wallets(), Duration::ZERO)
                .await
                .unwrap(),
            RebuildReply::Accepted
        );
        assert!(s.service.rebuild(Duration::ZERO).await.is_ok(), "the halls were accepted");
        let s = setup(&[]).await;
        assert!(matches!(
            s.service.rebuild(Duration::ZERO).await,
            Err(RebuildRefused::Unavailable(message)) if message.contains("starting")
        ));
        let s = setup(&[halls(), wallets()]).await;
        s.store.set_unavailable(true);
        assert!(matches!(
            s.service.rebuild(Duration::ZERO).await,
            Err(RebuildRefused::Unavailable(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn the_watcher_waits_for_the_owners_reports_progress_and_the_end_once_both_rows_are_done() {
        let s = setup(&[halls(), wallets()]).await;
        let started = s.service.rebuild(Duration::ZERO).await.unwrap();
        tokio::time::sleep(REBUILD_WATCH_INTERVAL * 3).await;
        assert_eq!(kinds(&s.activity), ["rebuild.started"], "nobody took the requests yet");
        let running = s.service.status().await.unwrap().running.unwrap();
        assert_eq!(
            (running.rebuild_id, running.pace, running.keys_total),
            (started.rebuild_id, Duration::ZERO, 3)
        );
        run_rebuild(&s.store, &halls(), 2).await;
        tokio::time::sleep(REBUILD_WATCH_INTERVAL * 2).await;
        assert_eq!(kinds(&s.activity), ["rebuild.started", "rebuild.progress"]);
        run_rebuild(&s.store, &wallets(), 1).await;
        tokio::time::sleep(REBUILD_WATCH_INTERVAL * 2).await;
        assert_eq!(
            kinds(&s.activity),
            ["rebuild.started", "rebuild.progress", "rebuild.progress", "rebuild.finished"]
        );
        let finished = s.activity.subscribe().0.last().unwrap().clone();
        assert_eq!(finished.fields["keys"], json!(3));
        let status = s.service.status().await.unwrap();
        assert_eq!(status.running, None);
        let result = status.last_result.unwrap();
        assert_eq!((result.keys, result.rebuild_id), (3, started.rebuild_id));
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_dropped_during_the_rebuild_ends_it_and_a_shutdown_stops_the_watcher() {
        let s = setup(&[halls(), wallets()]).await;
        s.service.rebuild(Duration::ZERO).await.unwrap();
        s.store.clear();
        tokio::time::sleep(REBUILD_WATCH_INTERVAL * 2).await;
        assert_eq!(kinds(&s.activity), ["rebuild.started", "rebuild.finished"]);
        let s = setup(&[halls(), wallets()]).await;
        s.service.rebuild(Duration::ZERO).await.unwrap();
        s.service.shutdown.cancel();
        tokio::time::sleep(REBUILD_WATCH_INTERVAL * 2).await;
        run_rebuild(&s.store, &halls(), 1).await;
        run_rebuild(&s.store, &wallets(), 1).await;
        tokio::time::sleep(REBUILD_WATCH_INTERVAL * 2).await;
        assert_eq!(
            kinds(&s.activity),
            ["rebuild.started"],
            "the watcher stopped with the process"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_status_names_the_state_of_every_projection_and_the_worst_of_them() {
        let s = setup(&[halls()]).await;
        let status = s.service.status().await.unwrap();
        assert_eq!(
            status.projections[1].state,
            ProjectionState::Starting,
            "the wallets' row is not registered yet"
        );
        assert_eq!(status.projections[1].row, None);
        assert_eq!(
            status.projections[0].state,
            ProjectionState::Unclaimed,
            "nobody owns the halls"
        );
        assert_eq!(
            status.state,
            ProjectionState::Unclaimed,
            "an unowned projection is worse than one starting"
        );
        s.store.register(&wallets()).await.unwrap();
        let halls_owner = s
            .store
            .claim(&halls(), "node-a", Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let wallets_owner = s
            .store
            .claim(&wallets(), "node-a", Duration::from_secs(10))
            .await
            .unwrap()
            .unwrap();
        let status = s.service.status().await.unwrap();
        assert_eq!(status.state, ProjectionState::Live);
        let hall = status.projections[0].row.as_ref().unwrap();
        assert_eq!((hall.owner.as_deref(), hall.lag), (Some("node-a"), 0));
        s.journal.set_lag("Concert", Some(150));
        s.store
            .record_failure(&halls(), halls_owner.token, "concert_halls: connection")
            .await
            .unwrap();
        let status = s.service.status().await.unwrap();
        let hall = &status.projections[0];
        let row = hall.row.as_ref().unwrap();
        assert_eq!(
            (hall.state, row.lag, row.lag_capped, row.last_error.as_deref()),
            (ProjectionState::Stalled, 100, true, Some("concert_halls: connection"))
        );
        assert_eq!(status.state, ProjectionState::Stalled);
        s.journal.set_lag("Concert", Some(0));
        let status = s.service.status().await.unwrap();
        assert_eq!(
            status.projections[0].state,
            ProjectionState::Live,
            "a failure the journal has moved past is no stall"
        );
        CheckpointStore::request_rebuild(&s.store, &wallets(), Duration::from_millis(80))
            .await
            .unwrap();
        let status = s.service.status().await.unwrap();
        assert_eq!(status.projections[1].state, ProjectionState::Rebuilding);
        assert_eq!(
            status.projections[1].row.as_ref().unwrap().rebuild.pace,
            Duration::from_millis(80)
        );
        s.store.expire_lease(&wallets());
        tokio::time::sleep(Duration::from_millis(5)).await;
        let status = s.service.status().await.unwrap();
        assert_eq!(
            status.projections[1].state,
            ProjectionState::Unclaimed,
            "an expired lease has no owner"
        );
        s.store.release(&wallets(), wallets_owner.token).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_that_does_not_answer_gives_the_rows_seen_last_and_a_failed_count_is_an_error() {
        let s = setup(&[halls(), wallets()]).await;
        let fresh = s.service.status().await.unwrap();
        assert!(!fresh.from_cache);
        s.store.set_unavailable(true);
        let cached = s.service.status().await.unwrap();
        assert!(cached.from_cache);
        assert_eq!(cached.projections, fresh.projections);
        s.store.set_unavailable(false);
        s.journal.set_lag("Fan", None);
        assert_eq!(
            s.service.status().await.unwrap_err(),
            StorageError("journal unavailable".into())
        );
    }
}
