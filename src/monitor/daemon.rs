//! Monitor daemon - the main task scheduler.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::RwLock;
use tokio::task::JoinHandle;

use crate::services::WalletServices;
use crate::storage::{MonitorStorage, TaskTurn};
use crate::{Error, Result};

use super::caught::{caught, failed_by_panic};
use super::config::{MonitorOptions, TaskConfig};
use super::tasks::{
    ArcadeEventsTask, CheckForProofsTask, CheckNoSendsTask, ClockTask, CompactBeefTask,
    FailAbandonedTask, MonitorCallHistoryTask, MonitorTask, NewHeaderTask, PurgeTask, ReorgTask,
    ReviewProvenTxsTask, ReviewStatusTask, SendWaitingTask, SyncWhenIdleTask, TaskResult, TaskType,
    UnfailTask,
};

/// Health status for an individual monitor task.
#[derive(Debug, Clone, Default)]
pub struct TaskHealth {
    /// When the task last completed a run (success or failure).
    pub last_run: Option<Instant>,
    /// The result of the last successful run, or `None` if the task has never succeeded.
    pub last_result: Option<TaskResult>,
    /// The error message from the last failed run, if any. A run that
    /// panicked is a failed run: its message is here, after `panicked: `.
    pub last_error: Option<String>,
    /// Number of consecutive failed runs (resets on success).
    pub consecutive_errors: u32,
}

/// The health of each task, shared by the daemon and what reports to it.
pub(super) type HealthMap = Arc<RwLock<HashMap<TaskType, TaskHealth>>>;

/// How long after a start a task whose last run the store keeps first asks for
/// its turn, and how long after a cycle it could not ask in.
const SOON: Duration = Duration::from_secs(5 * 60);

/// When such a task is due again after a run it did not keep: one nobody
/// answered, or that was cut short.
const AGAIN: Duration = Duration::from_secs(60 * 60);

/// Writes the outcome of one run of a task into its health: an `Ok` clears the
/// error that stands there, so a task answers `Ok` only when what it last told
/// is over. The Arcade task, whose work is its events and not its runs, answers
/// an event's panic at every run until a later event is applied.
pub(super) async fn record_run(health: &HealthMap, task: TaskType, outcome: &Result<TaskResult>) {
    let mut health = health.write().await;
    let entry = health.entry(task).or_default();
    entry.last_run = Some(Instant::now());
    match outcome {
        Ok(result) => {
            entry.last_result = Some(result.clone());
            entry.last_error = None;
            entry.consecutive_errors = 0;
        }
        Err(e) => {
            entry.last_error = Some(e.to_string());
            entry.consecutive_errors = entry.consecutive_errors.saturating_add(1);
        }
    }
}

/// Aggregate health status for the entire monitor daemon.
#[derive(Debug, Clone)]
pub struct MonitorHealth {
    /// Whether the monitor daemon is currently running.
    pub running: bool,
    /// Number of spawned tasks.
    pub task_count: usize,
    /// Per-task health status.
    pub tasks: HashMap<TaskType, TaskHealth>,
}

impl MonitorHealth {
    /// Returns `true` if all tasks have run at least once without consecutive errors.
    pub fn all_tasks_healthy(&self) -> bool {
        self.tasks
            .values()
            .all(|h| h.consecutive_errors == 0 && h.last_run.is_some())
    }
}

/// Background task scheduler for wallet transaction lifecycle management.
///
/// The `Monitor` daemon spawns and manages recurring background tasks using `tokio`.
/// It handles the full transaction lifecycle from broadcasting through proof
/// verification, with automatic cleanup and recovery.
///
/// # Tasks
///
/// | Task | Default Interval | Purpose |
/// |------|-----------------|--------|
/// | `clock` | 1 second | Track minute boundaries for scheduling |
/// | `check_for_proofs` | 1 minute | Fetch merkle proofs for unconfirmed transactions |
/// | `new_header` | 1 minute | Poll for new block headers |
/// | `reorg` | 1 minute | Handle blockchain reorganizations |
/// | `send_waiting` | 5 minutes | Broadcast pending transactions |
/// | `fail_abandoned` | 5 minutes | Mark stale transactions as failed |
/// | `unfail` | 10 minutes | Recover incorrectly failed transactions, re-check the inputs failed ones hold |
/// | `monitor_call_history` | 12 minutes | Log service call diagnostics |
/// | `review_status` | 15 minutes | Synchronize transaction and proof status |
/// | `purge` | 1 hour | Delete expired data |
/// | `check_no_sends` | 24 hours | Check for externally mined nosend transactions |
/// | `sync_when_idle` | 1 minute | Synchronize storage when wallet is idle |
///
/// # Type Parameters
///
/// - `S`: Storage backend implementing [`MonitorStorage`]
/// - `V`: Services backend implementing [`WalletServices`]
///
/// # Example
///
/// ```rust,ignore
/// use bsv_wallet_toolbox_rs::monitor::{Monitor, MonitorOptions, TaskConfig};
/// use std::sync::Arc;
/// use std::time::Duration;
///
/// let monitor = Monitor::new(Arc::new(storage), Arc::new(services));
///
/// // Start all enabled background tasks
/// monitor.start().await?;
///
/// // Or run all tasks once (useful for testing)
/// let results = monitor.run_once().await?;
///
/// // Stop when done
/// monitor.stop().await?;
/// ```
pub struct Monitor<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    storage: Arc<S>,
    services: Arc<V>,
    options: MonitorOptions,
    /// The unfail task re-checks locked inputs.
    unfail_rechecks: bool,
    /// The status review gives coins back.
    review_gives_back: bool,
    running: Arc<AtomicBool>,
    task_handles: RwLock<HashMap<TaskType, JoinHandle<()>>>,
    /// Per-task health tracking, updated after each task run.
    task_health: HealthMap,
    /// Unique identifier for this monitor instance, used for distributed task locking.
    instance_id: String,
    /// Tests only: the next run of each task named here panics.
    #[cfg(test)]
    pub(super) panic_next: PanicNext,
}

/// Tests only: the tasks whose next run panics.
#[cfg(test)]
pub(super) type PanicNext = Arc<std::sync::Mutex<std::collections::HashSet<TaskType>>>;

impl<S, V> Monitor<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    /// Create a new Monitor with the given storage and services.
    pub fn new(storage: Arc<S>, services: Arc<V>) -> Self {
        Self::with_options(storage, services, MonitorOptions::default())
    }

    /// Create a new Monitor with custom options.
    pub fn with_options(storage: Arc<S>, services: Arc<V>, options: MonitorOptions) -> Self {
        // Generate a random 16-byte hex string as instance ID
        let mut bytes = [0u8; 16];
        crate::rng::os_fill(&mut bytes);
        let instance_id = hex::encode(bytes);

        // The storage's persisted broadcast memory drives the reduced sends
        // and the sticky provider order of `send_waiting` re-broadcasts too.
        if let Some(memory) =
            crate::storage::WalletStorageProvider::broadcast_memory(storage.as_ref())
        {
            crate::services::WalletServices::set_broadcast_memory(services.as_ref(), memory);
        }

        Self {
            storage,
            services,
            options,
            unfail_rechecks: true,
            review_gives_back: true,
            running: Arc::new(AtomicBool::new(false)),
            task_handles: RwLock::new(HashMap::new()),
            task_health: Arc::new(RwLock::new(HashMap::new())),
            instance_id,
            #[cfg(test)]
            panic_next: PanicNext::default(),
        }
    }

    /// This monitor with its `unfail` task run without the re-check of
    /// locked inputs ([`UnfailTask::without_recheck`]), by [`Monitor::start`]
    /// and [`Monitor::run_once`] alike. It is a method and no field of
    /// [`MonitorOptions`], which hosts write out in full:
    /// `Monitor::with_options(storage, services, options).unfail_without_recheck()`.
    pub fn unfail_without_recheck(mut self) -> Self {
        self.unfail_rechecks = false;
        self
    }

    fn unfail_task(&self) -> UnfailTask<S, V> {
        let task = UnfailTask::new(self.storage.clone(), self.services.clone());
        if self.unfail_rechecks {
            task
        } else {
            task.without_recheck()
        }
    }

    /// This monitor with its `review_status` task giving no coin back
    /// ([`ReviewStatusTask::without_give_back`]), by [`Monitor::start`] and
    /// [`Monitor::run_once`] alike.
    pub fn review_status_without_give_back(mut self) -> Self {
        self.review_gives_back = false;
        self
    }

    fn review_status_task(&self) -> ReviewStatusTask<S> {
        let task = ReviewStatusTask::new(self.storage.clone());
        if self.review_gives_back {
            task
        } else {
            task.without_give_back()
        }
    }

    /// Get this monitor instance's unique identifier.
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Start the monitor daemon.
    ///
    /// This spawns background tasks for each enabled monitor task.
    pub async fn start(&self) -> Result<()> {
        if self.running.swap(true, Ordering::SeqCst) {
            return Err(Error::StorageError(
                "Monitor is already running".to_string(),
            ));
        }

        // Set services on storage so storage-based operations (synchronize_transaction_statuses,
        // send_waiting_transactions, etc.) can access blockchain services.
        self.storage.set_services(self.services.clone());

        let mut handles = self.task_handles.write().await;

        // Start clock task
        if self.options.tasks.clock.enabled {
            let task = ClockTask::new();
            let handle =
                self.spawn_task(TaskType::Clock, Arc::new(task), &self.options.tasks.clock);
            handles.insert(TaskType::Clock, handle);
        }

        // Start new_header task and extract its trigger flag for check_for_proofs wiring.
        // TS pattern: NewHeaderTask sets checkNow flag → CheckForProofsTask reads it.
        // The header task and the reorg task share one deactivated-header
        // queue; the header task raises the storage's PERSISTED proof gate
        // (migration 004), which the review task and every proof store read.
        let reorg_queue = crate::monitor::reorg_ops::new_reorg_queue();
        let new_header_task = if self.options.tasks.new_header.enabled {
            let task = Arc::new(NewHeaderTask::with_queue(
                self.storage.clone(),
                self.services.clone(),
                reorg_queue.clone(),
            ));
            let handle = self.spawn_task(
                TaskType::NewHeader,
                task.clone(),
                &self.options.tasks.new_header,
            );
            handles.insert(TaskType::NewHeader, handle);
            Some(task)
        } else {
            None
        };

        // Start reorg task
        if self.options.tasks.reorg.enabled {
            let task = ReorgTask::with_queue(
                self.storage.clone(),
                self.services.clone(),
                reorg_queue.clone(),
            );
            let handle =
                self.spawn_task(TaskType::Reorg, Arc::new(task), &self.options.tasks.reorg);
            handles.insert(TaskType::Reorg, handle);
        }

        // Start the review_proven_txs task (the lagged audit).
        if self.options.tasks.review_proven_txs.enabled {
            let task = ReviewProvenTxsTask::new(self.storage.clone(), self.services.clone());
            let handle = self.spawn_task(
                TaskType::ReviewProvenTxs,
                Arc::new(task),
                &self.options.tasks.review_proven_txs,
            );
            handles.insert(TaskType::ReviewProvenTxs, handle);
        }

        // Shared CheckForProofs trigger flag. Raised by:
        // - NewHeaderTask when a new block header is detected (TS pattern:
        //   Monitor.processNewBlockHeader sets TaskCheckForProofs.checkNow), and
        // - ArcadeEventsTask on a MINED SSE event (event-driven proof fetch).
        let proofs_trigger: Arc<AtomicBool> = new_header_task
            .as_ref()
            .map(|nht| nht.new_header_received_flag())
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));

        // Start check_for_proofs task, wired to the shared trigger flag.
        if self.options.tasks.check_for_proofs.enabled {
            let task = CheckForProofsTask::with_trigger(
                self.storage.clone(),
                self.services.clone(),
                proofs_trigger.clone(),
            );
            let handle = self.spawn_task(
                TaskType::CheckForProofs,
                Arc::new(task),
                &self.options.tasks.check_for_proofs,
            );
            handles.insert(TaskType::CheckForProofs, handle);
        }

        // Start arcade_events task — ONLY when Arcade V2 is configured.
        // With classic ARC configured (options.arcade == None) the task is
        // never registered, so non-Arcade deployments are unaffected.
        if self.options.tasks.arcade_events.enabled {
            if let Some(ref arcade_cfg) = self.options.arcade {
                let task = ArcadeEventsTask::new(
                    self.storage.clone(),
                    arcade_cfg.url.clone(),
                    arcade_cfg.callback_token.clone(),
                    proofs_trigger.clone(),
                )
                .reporting_to(self.task_health.clone());
                let handle = self.spawn_task(
                    TaskType::ArcadeEvents,
                    Arc::new(task),
                    &self.options.tasks.arcade_events,
                );
                handles.insert(TaskType::ArcadeEvents, handle);
            }
        }

        // Start send_waiting task
        if self.options.tasks.send_waiting.enabled {
            let task = SendWaitingTask::new(self.storage.clone(), self.services.clone());
            let handle = self.spawn_task(
                TaskType::SendWaiting,
                Arc::new(task),
                &self.options.tasks.send_waiting,
            );
            handles.insert(TaskType::SendWaiting, handle);
        }

        // Start fail_abandoned task
        if self.options.tasks.fail_abandoned.enabled {
            let task =
                FailAbandonedTask::new(self.storage.clone(), self.options.fail_abandoned_timeout);
            let handle = self.spawn_task(
                TaskType::FailAbandoned,
                Arc::new(task),
                &self.options.tasks.fail_abandoned,
            );
            handles.insert(TaskType::FailAbandoned, handle);
        }

        // Start unfail task
        if self.options.tasks.unfail.enabled {
            let task = self.unfail_task();
            let handle =
                self.spawn_task(TaskType::UnFail, Arc::new(task), &self.options.tasks.unfail);
            handles.insert(TaskType::UnFail, handle);
        }

        // Start check_no_sends task
        if self.options.tasks.check_no_sends.enabled {
            let task = CheckNoSendsTask::new(self.storage.clone(), self.services.clone());
            let handle = self.spawn_task(
                TaskType::CheckNoSends,
                Arc::new(task),
                &self.options.tasks.check_no_sends,
            );
            handles.insert(TaskType::CheckNoSends, handle);
        }

        // Start review_status task
        if self.options.tasks.review_status.enabled {
            let task = self.review_status_task();
            let handle = self.spawn_task(
                TaskType::ReviewStatus,
                Arc::new(task),
                &self.options.tasks.review_status,
            );
            handles.insert(TaskType::ReviewStatus, handle);
        }

        // Start purge task
        if self.options.tasks.purge.enabled {
            let task = PurgeTask::new(self.storage.clone());
            let handle =
                self.spawn_task(TaskType::Purge, Arc::new(task), &self.options.tasks.purge);
            handles.insert(TaskType::Purge, handle);
        }

        // Start compact_beef task
        if self.options.tasks.compact_beef.enabled {
            let task = CompactBeefTask::new(self.storage.clone());
            let handle = self.spawn_task(
                TaskType::CompactBeef,
                Arc::new(task),
                &self.options.tasks.compact_beef,
            );
            handles.insert(TaskType::CompactBeef, handle);
        }

        // Start sync_when_idle task
        if self.options.tasks.sync_when_idle.enabled {
            let task = SyncWhenIdleTask::new();
            let handle = self.spawn_task(
                TaskType::SyncWhenIdle,
                Arc::new(task),
                &self.options.tasks.sync_when_idle,
            );
            handles.insert(TaskType::SyncWhenIdle, handle);
        }

        // Start monitor_call_history task
        if self.options.tasks.monitor_call_history.enabled {
            let task = MonitorCallHistoryTask::new(self.services.clone());
            let handle = self.spawn_task(
                TaskType::MonitorCallHistory,
                Arc::new(task),
                &self.options.tasks.monitor_call_history,
            );
            handles.insert(TaskType::MonitorCallHistory, handle);
        }

        Ok(())
    }

    /// Stop the monitor daemon.
    ///
    /// This cancels all running background tasks, waits until each is over and
    /// lets go of the locks they held, so a monitor started over the same store
    /// after it takes up a run that was cut short.
    pub async fn stop(&self) -> Result<()> {
        if !self.running.swap(false, Ordering::SeqCst) {
            return Ok(()); // Already stopped
        }

        let mut handles = self.task_handles.write().await;
        for handle in handles.values() {
            handle.abort();
        }
        for (task, handle) in handles.drain() {
            // Cancelled, which is what was asked of it.
            let _ = handle.await;
            let task = task.as_str();
            let released = self.storage.release_task_lock(task, &self.instance_id);
            if let Err(e) = released.await {
                tracing::warn!(task, error = %e, "Failed to release task lock");
            }
        }

        Ok(())
    }

    /// Check if the monitor is running.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// Returns a snapshot of the monitor's health status.
    ///
    /// Includes per-task health information such as last run time,
    /// last result, and consecutive error counts.
    pub async fn health(&self) -> MonitorHealth {
        let tasks = self.task_health.read().await.clone();
        let task_count = self.task_handles.read().await.len();
        MonitorHealth {
            running: self.is_running(),
            task_count,
            tasks,
        }
    }

    /// Run all enabled tasks once, then return each task's result.
    ///
    /// This is the one-shot equivalent of [`Monitor::start`] and is what an
    /// ephemeral wallet process (e.g. `bsv-wallet tick`) uses to advance
    /// pending work without holding a daemon open. Notably `check_for_proofs`
    /// is force-triggered below, so a single `run_once` CAN back-fill
    /// `transactions.proven_tx_id` for a tx that mined while nothing was
    /// running — it does not have to wait for a new block header.
    ///
    /// A task that panics does not stop the ones after it: its entry in the
    /// answer has no items and one error, `panicked: ` and the panic's
    /// message, and [`Monitor::health`] counts it as a failed run. A task
    /// that answers an error ends the run with that error.
    pub async fn run_once(&self) -> Result<HashMap<TaskType, TaskResult>> {
        // Same prerequisite `start()` establishes: storage-side operations
        // (synchronize_transaction_statuses, send_waiting_transactions, ...)
        // reach the blockchain through the services handle on storage. Without
        // this, run_once silently reports 0 processed for every storage-driven
        // task because `get_services()` fails.
        self.storage.set_services(self.services.clone());

        let mut results = HashMap::new();

        if self.options.tasks.clock.enabled {
            let task = ClockTask::new();
            let result = self.run_in_turn(TaskType::Clock, &task).await?;
            results.insert(TaskType::Clock, result);
        }

        // One-shot: the header tracker's state and the proof gate are
        // persisted, so two `run_once` calls behave like two daemon cycles
        // (the gate opens on the SECOND run). The deactivated-header queue
        // is per process; the review task below is the net for it.
        let reorg_queue = crate::monitor::reorg_ops::new_reorg_queue();
        if self.options.tasks.new_header.enabled {
            let task = NewHeaderTask::with_queue(
                self.storage.clone(),
                self.services.clone(),
                reorg_queue.clone(),
            );
            let result = self.run_in_turn(TaskType::NewHeader, &task).await?;
            results.insert(TaskType::NewHeader, result);
        }

        if self.options.tasks.reorg.enabled {
            let task = ReorgTask::with_queue(
                self.storage.clone(),
                self.services.clone(),
                reorg_queue.clone(),
            );
            let result = self.run_in_turn(TaskType::Reorg, &task).await?;
            results.insert(TaskType::Reorg, result);
        }

        if self.options.tasks.review_proven_txs.enabled {
            let task = ReviewProvenTxsTask::new(self.storage.clone(), self.services.clone());
            let result = self.run_in_turn(TaskType::ReviewProvenTxs, &task).await?;
            results.insert(TaskType::ReviewProvenTxs, result);
        }

        if self.options.tasks.check_for_proofs.enabled {
            let task = CheckForProofsTask::new(self.storage.clone(), self.services.clone());
            // In run_once, always trigger so proofs are checked
            task.trigger();
            let result = self.run_in_turn(TaskType::CheckForProofs, &task).await?;
            results.insert(TaskType::CheckForProofs, result);
        }

        if self.options.tasks.send_waiting.enabled {
            let task = SendWaitingTask::new(self.storage.clone(), self.services.clone());
            let result = self.run_in_turn(TaskType::SendWaiting, &task).await?;
            results.insert(TaskType::SendWaiting, result);
        }

        if self.options.tasks.fail_abandoned.enabled {
            let task =
                FailAbandonedTask::new(self.storage.clone(), self.options.fail_abandoned_timeout);
            let result = self.run_in_turn(TaskType::FailAbandoned, &task).await?;
            results.insert(TaskType::FailAbandoned, result);
        }

        if self.options.tasks.unfail.enabled {
            let task = self.unfail_task();
            let result = self.run_in_turn(TaskType::UnFail, &task).await?;
            results.insert(TaskType::UnFail, result);
        }

        if self.options.tasks.check_no_sends.enabled {
            let task = CheckNoSendsTask::new(self.storage.clone(), self.services.clone());
            let result = self.run_in_turn(TaskType::CheckNoSends, &task).await?;
            results.insert(TaskType::CheckNoSends, result);
        }

        if self.options.tasks.review_status.enabled {
            let task = self.review_status_task();
            let result = self.run_in_turn(TaskType::ReviewStatus, &task).await?;
            results.insert(TaskType::ReviewStatus, result);
        }

        if self.options.tasks.purge.enabled {
            let task = PurgeTask::new(self.storage.clone());
            let result = self.run_in_turn(TaskType::Purge, &task).await?;
            results.insert(TaskType::Purge, result);
        }

        if self.options.tasks.compact_beef.enabled {
            let task = CompactBeefTask::new(self.storage.clone());
            let result = self.run_in_turn(TaskType::CompactBeef, &task).await?;
            results.insert(TaskType::CompactBeef, result);
        }

        if self.options.tasks.sync_when_idle.enabled {
            let task = SyncWhenIdleTask::new();
            let result = self.run_in_turn(TaskType::SyncWhenIdle, &task).await?;
            results.insert(TaskType::SyncWhenIdle, result);
        }

        if self.options.tasks.monitor_call_history.enabled {
            let task = MonitorCallHistoryTask::new(self.services.clone());
            let result = self
                .run_in_turn(TaskType::MonitorCallHistory, &task)
                .await?;
            results.insert(TaskType::MonitorCallHistory, result);
        }

        Ok(results)
    }

    /// One task's run inside `run_once`, recorded in its health.
    async fn run_in_turn(&self, task_type: TaskType, task: &dyn MonitorTask) -> Result<TaskResult> {
        let ran = caught(async {
            #[cfg(test)]
            panic_if_planted(&self.panic_next, task_type);
            task.run().await
        })
        .await;
        let (outcome, answer) = match ran {
            Ok(Ok(result)) => (Ok(result.clone()), Ok(result)),
            Ok(Err(e)) => (Err(Error::Internal(e.to_string())), Err(e)),
            Err(message) => {
                let failed = failed_by_panic(&message);
                tracing::error!(task = task_type.as_str(), error = %failed, "Task failed");
                let mut told = TaskResult::new();
                told.add_error(failed.to_string());
                (Err(failed), Ok(told))
            }
        };
        record_run(&self.task_health, task_type, &outcome).await;
        answer
    }

    /// Spawn a task with the given configuration.
    ///
    /// The task is spawned as a tokio background task. Before the first run,
    /// the task's optional `setup()` method is called; one that fails is tried
    /// again at the next cycle. Each run acquires a distributed task lock (for
    /// multi-instance support) and logs results and any non-fatal errors
    /// encountered during execution. A panic in the setup or in a run is a
    /// failed run: it is recorded in the task's health, and the task runs
    /// again at its next cycle.
    fn spawn_task(
        &self,
        task_type: TaskType,
        task: Arc<dyn MonitorTask>,
        config: &TaskConfig,
    ) -> JoinHandle<()> {
        let interval = config.interval;
        let start_immediately = config.start_immediately;
        // A task that runs once a day sleeps longer than many a host is up: the
        // store keeps when it last ran.
        let kept = task_type == TaskType::CheckNoSends;
        let soon = if kept { SOON.min(interval) } else { interval };
        let running = self.running.clone();
        let task_name = task_type.as_str();
        let storage = self.storage.clone();
        let instance_id = self.instance_id.clone();
        let health = self.task_health.clone();
        #[cfg(test)]
        let panic_next = self.panic_next.clone();

        tokio::spawn(async move {
            // Use 2x interval as TTL so locks expire if an instance crashes
            let lock_ttl = interval * 2;
            let mut set_up = false;
            // Whether it has waited out an interval since the start, which a
            // store that keeps no last run asks of it.
            let mut waited = start_immediately;

            while running.load(Ordering::Relaxed) {
                // The optional setup, before the first run.
                if !set_up {
                    let ready = caught(task.setup())
                        .await
                        .unwrap_or_else(|message| Err(failed_by_panic(&message)));
                    if let Err(e) = ready {
                        tracing::error!(task = task_name, error = %e, "Task setup failed");
                        record_run(&health, task_type, &Err(e)).await;
                        tokio::time::sleep(interval).await;
                        continue;
                    }
                    set_up = true;
                    if !start_immediately {
                        tokio::time::sleep(soon).await;
                        continue;
                    }
                }

                // One cycle: the distributed lock, then its turn, then the run.
                // `None`: this cycle is skipped.
                let mut next = soon;
                let outcome = caught(async {
                    match storage
                        .try_acquire_task_lock(task_name, &instance_id, lock_ttl)
                        .await
                    {
                        Ok(true) => {}
                        Ok(false) => {
                            tracing::debug!(
                                task = task_name,
                                "Task lock held by another instance, skipping"
                            );
                            return Ok(None);
                        }
                        Err(e) => {
                            tracing::warn!(
                                task = task_name,
                                error = %e,
                                "Failed to acquire task lock, skipping run"
                            );
                            return Ok(None);
                        }
                    }
                    let mut after = interval;
                    if kept {
                        let again = AGAIN.min(interval);
                        let turn = storage.claim_task_run(task_name, interval, again).await?;
                        let first = !std::mem::replace(&mut waited, true);
                        let (runs, due_in) = match turn {
                            TaskTurn::DueIn(left) => (false, left),
                            TaskTurn::NotKept if first => (false, interval.saturating_sub(soon)),
                            TaskTurn::NotKept => (true, interval),
                            // Of a turn the run kept, the next look says how
                            // long is left.
                            TaskTurn::Taken => (true, again),
                        };
                        if !runs {
                            next = due_in;
                            storage.release_task_lock(task_name, &instance_id).await?;
                            return Ok(None);
                        }
                        after = due_in;
                    }
                    next = after;
                    #[cfg(test)]
                    panic_if_planted(&panic_next, task_type);
                    task.run().await.map(Some)
                })
                .await
                .unwrap_or_else(|message| Err(failed_by_panic(&message)));

                if let Some(outcome) = outcome.transpose() {
                    match &outcome {
                        Ok(result) => {
                            if result.items_processed > 0 {
                                tracing::info!(
                                    task = task_name,
                                    processed = result.items_processed,
                                    errors = result.errors.len(),
                                    "Task completed"
                                );
                            }
                            // Persistent error logging for non-fatal task errors
                            for error in &result.errors {
                                tracing::warn!(
                                    task = task_name,
                                    error = error.as_str(),
                                    "Task error"
                                );
                            }
                        }
                        Err(e) => {
                            tracing::error!(task = task_name, error = %e, "Task failed");
                        }
                    }
                    record_run(&health, task_type, &outcome).await;

                    // Release the lock after the run, whatever came of it
                    let released = caught(storage.release_task_lock(task_name, &instance_id))
                        .await
                        .unwrap_or_else(|message| Err(failed_by_panic(&message)));
                    if let Err(e) = released {
                        tracing::warn!(
                            task = task_name,
                            error = %e,
                            "Failed to release task lock"
                        );
                    }
                }

                tokio::time::sleep(next).await;
            }
        })
    }
}

/// Tests only: panics when the next run of `task` is planted to.
#[cfg(test)]
fn panic_if_planted(planted: &PanicNext, task: TaskType) {
    let planted = planted.lock().unwrap().remove(&task);
    if planted {
        panic!("planted in {task}");
    }
}

impl<S, V> Drop for Monitor<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    fn drop(&mut self) {
        self.running.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_monitor_options_default() {
        let opts = MonitorOptions::default();
        assert!(opts.tasks.check_for_proofs.enabled);
        assert!(opts.tasks.clock.enabled);
        assert!(opts.tasks.new_header.enabled);
        assert!(opts.tasks.reorg.enabled);
        assert!(opts.tasks.check_no_sends.enabled);
        assert!(opts.tasks.review_status.enabled);
        assert!(opts.tasks.purge.enabled);
        assert!(opts.tasks.monitor_call_history.enabled);
        assert!(opts.tasks.sync_when_idle.enabled);
        assert_eq!(opts.fail_abandoned_timeout, Duration::from_secs(5 * 60));
    }

    #[test]
    fn test_all_task_types_have_names() {
        let task_types = [
            TaskType::ArcadeEvents,
            TaskType::CheckForProofs,
            TaskType::SendWaiting,
            TaskType::FailAbandoned,
            TaskType::UnFail,
            TaskType::Clock,
            TaskType::CheckNoSends,
            TaskType::MonitorCallHistory,
            TaskType::NewHeader,
            TaskType::Purge,
            TaskType::Reorg,
            TaskType::ReviewStatus,
            TaskType::SyncWhenIdle,
        ];
        for tt in &task_types {
            assert!(!tt.as_str().is_empty());
        }
        assert_eq!(task_types.len(), 13);
    }

    #[test]
    fn test_monitor_instance_id_is_unique() {
        // Two OS draws should produce different values (#191)
        let id1 = {
            let mut bytes = [0u8; 16];
            crate::rng::os_fill(&mut bytes);
            hex::encode(bytes)
        };
        let id2 = {
            let mut bytes = [0u8; 16];
            crate::rng::os_fill(&mut bytes);
            hex::encode(bytes)
        };
        assert_ne!(id1, id2);
        assert_eq!(id1.len(), 32); // 16 bytes = 32 hex chars
    }

    #[test]
    fn test_task_health_default() {
        let health = TaskHealth::default();
        assert!(health.last_run.is_none());
        assert!(health.last_result.is_none());
        assert!(health.last_error.is_none());
        assert_eq!(health.consecutive_errors, 0);
    }

    #[test]
    fn test_monitor_health_all_tasks_healthy() {
        // Empty monitor is considered healthy (no tasks to be unhealthy)
        let health = MonitorHealth {
            running: true,
            task_count: 0,
            tasks: HashMap::new(),
        };
        assert!(health.all_tasks_healthy());

        // Task with successful run is healthy
        let mut tasks = HashMap::new();
        tasks.insert(
            TaskType::Clock,
            TaskHealth {
                last_run: Some(Instant::now()),
                last_result: Some(TaskResult::new()),
                last_error: None,
                consecutive_errors: 0,
            },
        );
        let health = MonitorHealth {
            running: true,
            task_count: 1,
            tasks,
        };
        assert!(health.all_tasks_healthy());

        // Task with consecutive errors is unhealthy
        let mut tasks = HashMap::new();
        tasks.insert(
            TaskType::Clock,
            TaskHealth {
                last_run: Some(Instant::now()),
                last_result: None,
                last_error: Some("test error".to_string()),
                consecutive_errors: 3,
            },
        );
        let health = MonitorHealth {
            running: true,
            task_count: 1,
            tasks,
        };
        assert!(!health.all_tasks_healthy());

        // Task that has never run is unhealthy
        let mut tasks = HashMap::new();
        tasks.insert(TaskType::Clock, TaskHealth::default());
        let health = MonitorHealth {
            running: true,
            task_count: 1,
            tasks,
        };
        assert!(!health.all_tasks_healthy());
    }
}

#[cfg(all(test, feature = "sqlite"))]
#[path = "panic_tests.rs"]
mod panic_tests;
